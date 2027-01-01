"""GroundTruth API access: one paced, retrying GET shared by every stream, and the per-campaign
report stream base (a bookmark per campaign, the day it was read through).

GroundTruth's servers answer 5xx often. The tap is a careful client:

- One request at a time, at least ``request_interval_seconds`` apart (default 0.5 s).
- A 429, a 5xx or a dropped connection is tried again ``MAX_TRIES`` times in all, waiting 15, 45
  then 90 seconds (Retry-After when GroundTruth sends one, up to 5 minutes), each plus up to a
  fifth at random.
- A run stops at the first request that still fails, or once ``max_server_errors`` failed
  attempts have added up over the run (default 12), instead of going on to the next campaign: it
  logs one ``REQUEST FAILED {json}`` line (no key, no response body) and exits non-zero. Every
  campaign window finished before then has its bookmark in a STATE message, so the runner loads
  what was read and its retry, later, goes on from there.
"""

from __future__ import annotations

import json
import random
import threading
import time
import typing as t
from datetime import date, datetime, timedelta

import requests
from singer_sdk.streams import Stream

if t.TYPE_CHECKING:
    from singer_sdk.helpers.types import Context

TAP_NAME = "tap-groundtruth"
RESOURCE_API = "https://ads.groundtruth.com/api"
REPORTING_V1 = "https://reporting.groundtruth.com/demand/v1"
REPORTING_V2 = "https://reporting.groundtruth.com/demand/v2"
DEFAULT_USER_AGENT = "tap-groundtruth"

MAX_TRIES = 4
RETRY_WAITS_SECONDS = (15, 45, 90)
MAX_RETRY_AFTER_SECONDS = 300
CONNECT_TIMEOUT_SECONDS = 15
READ_TIMEOUT_SECONDS = 180
RETRY_STATUSES = frozenset({408, 425, 429, 500, 502, 503, 504})
# GroundTruth's reporting API sometimes answers 404 for one campaign-day it answers normally
# before and after (Nulogic's account 346347, campaign 1666449, 2026-11-22, on 2027-01-01; Marsh
# Walk's location report for 2026-12-23 on 2026-12-28, fine 2.5 hours later): retried, not
# counted against the run's server-error budget. The resource API's 404 is a real "not found".
REPORTING_HOST = "reporting.groundtruth.com"
NOT_FOUND_TRIES = 3
NOT_FOUND_WAITS_SECONDS = (10, 30)
DEFAULT_REQUEST_INTERVAL_SECONDS = 0.5
DEFAULT_MAX_SERVER_ERRORS = 12
DEFAULT_LOOKBACK_DAYS = 7
# Visits are attributed for weeks after an impression: a campaign is read until this many days
# after its end date, then left alone (its rows stay as loaded).
DEFAULT_POST_END_DAYS = 30


class GroundTruthRequestError(RuntimeError):
    """A request that failed for good. The message never carries the key or a response body."""

    def __init__(self, message: str, status: int | None = None) -> None:
        super().__init__(message)
        self.status = status


def parse_day(value: t.Any) -> date | None:
    """A config, bookmark or API value as a day: YYYY-MM-DD, or an ISO date-time's date."""
    if value in (None, ""):
        return None
    if isinstance(value, datetime):
        return value.date()
    if isinstance(value, date):
        return value
    text = str(value).strip()
    try:
        return datetime.fromisoformat(text.replace("Z", "+00:00")).date()
    except ValueError:
        try:
            return date.fromisoformat(text[:10])
        except ValueError:
            return None


def day_timestamp(day: date) -> str:
    """The day as the tables have it: midnight, no zone (Hotglue's TIMESTAMP column)."""
    return f"{day.isoformat()}T00:00:00"


def id_list(raw: t.Any) -> list[str]:
    """Config ids as strings: a comma list ("1, 2") or a JSON list."""
    if raw in (None, "", []):
        return []
    values = raw if isinstance(raw, list) else str(raw).split(",")
    out: list[str] = []
    for value in values:
        text = str(value).strip()
        if text and text not in out:
            out.append(text)
    return out


def _range_refused(response: t.Any) -> bool:
    """A 401 whose message says the date range is too long (only that is read from the body)."""
    try:
        body = response.json()
    except Exception:  # noqa: BLE001
        return False
    message = body.get("message") if isinstance(body, dict) else None
    return isinstance(message, str) and "date range" in message.lower()


class GroundTruthAPI:
    """The tap's one HTTP client: paced, retried, counting server errors over the run."""

    def __init__(self, config: t.Mapping[str, t.Any], logger: t.Any, session: t.Any = None, sleep: t.Callable[[float], None] = time.sleep) -> None:
        self.config = config
        self.logger = logger
        self.session = session or requests.Session()
        self.sleep = sleep
        self.interval = float(config.get("request_interval_seconds", DEFAULT_REQUEST_INTERVAL_SECONDS) or 0)
        self.max_server_errors = int(config.get("max_server_errors") or DEFAULT_MAX_SERVER_ERRORS)
        self.server_errors = 0
        self.requests = 0
        self._last = 0.0
        self._lock = threading.Lock()

    def _headers(self, account_id: str | None) -> dict[str, str]:
        headers = {
            "Accept": "application/json",
            "Accept-Encoding": "gzip, deflate",
            "User-Agent": str(self.config.get("user_agent") or DEFAULT_USER_AGENT),
            "X-GT-USER-ID": str(self.config.get("user_id") or ""),
            "X-GT-API-KEY": str(self.config.get("api_key") or ""),
        }
        if account_id:
            headers["X-GT-ACCOUNT-ID"] = str(account_id)
        return headers

    def _pace(self) -> None:
        with self._lock:
            wait = self._last + self.interval - time.monotonic()
            if wait > 0:
                self.sleep(wait)
            self._last = time.monotonic()

    def get(
        self,
        url: str,
        *,
        stream: str,
        params: dict[str, t.Any] | None = None,
        account_id: str | None = None,
        campaign_id: str | None = None,
    ) -> t.Any:
        """GET url and return its JSON; retried on 429 / 5xx / dropped connections, then raised.

        A request that fails for good logs one REQUEST FAILED line and raises
        GroundTruthRequestError: a run never silently skips a campaign or a day.
        """
        params = dict(params or {})
        status: int | None = None
        error: str | None = None
        started = time.monotonic()
        attempt = 0
        while True:
            attempt += 1
            self._pace()
            self.requests += 1
            retry_after: float | None = None
            try:
                response = self.session.get(
                    url,
                    headers=self._headers(account_id),
                    params=params,
                    timeout=(CONNECT_TIMEOUT_SECONDS, READ_TIMEOUT_SECONDS),
                )
            except requests.RequestException as exc:
                status, error = None, type(exc).__name__
            else:
                status, error = response.status_code, None
                if status == 401 and _range_refused(response):
                    # GroundTruth answers 401 to a date range over its limit: a request it
                    # refuses, not a refused login.
                    error = "DateRangeTooLong"
                    break
                if status < 400:
                    try:
                        return response.json()
                    except ValueError:
                        status, error = status, "InvalidJSON"
                        # GroundTruth sometimes answers 200 with an HTML error page: as a 5xx.
                elif status == 404 and REPORTING_HOST in url:
                    if attempt >= NOT_FOUND_TRIES:
                        error = "NotFoundRepeated"
                        break
                    wait = NOT_FOUND_WAITS_SECONDS[min(attempt - 1, len(NOT_FOUND_WAITS_SECONDS) - 1)]
                    self.logger.warning(
                        "groundtruth %s: 404 from reporting (try %s of %s), waiting %.0fs", stream, attempt, NOT_FOUND_TRIES, wait
                    )
                    self.sleep(wait)
                    continue
                elif status not in RETRY_STATUSES:
                    break
                header = response.headers.get("Retry-After") if hasattr(response, "headers") else None
                if header and str(header).strip().isdigit():
                    retry_after = min(float(header), MAX_RETRY_AFTER_SECONDS)
            self.server_errors += 1
            spent = self.server_errors >= self.max_server_errors
            if attempt >= MAX_TRIES or spent:
                if spent and attempt < MAX_TRIES:
                    self.logger.warning(
                        "groundtruth: %s failed attempts this run (limit %s): stopping now, the runner retries later",
                        self.server_errors,
                        self.max_server_errors,
                    )
                break
            wait = RETRY_WAITS_SECONDS[min(attempt - 1, len(RETRY_WAITS_SECONDS) - 1)]
            if retry_after is not None:
                wait = max(wait, retry_after)
            wait = wait * random.uniform(1.0, 1.2)
            self.logger.warning(
                "groundtruth %s: %s (try %s of %s), waiting %.0fs",
                stream,
                status or error,
                attempt,
                MAX_TRIES,
                wait,
            )
            self.sleep(wait)
        detail = self.failure(
            stream=stream,
            status=status,
            error=error,
            params=params,
            account_id=account_id,
            campaign_id=campaign_id,
            attempts=attempt,
            seconds=time.monotonic() - started,
        )
        # One line: the runner reads the last REQUEST FAILED line.
        self.logger.error("REQUEST FAILED %s", json.dumps(detail, sort_keys=True, default=str))
        if status == 401 and error == "DateRangeTooLong":
            raise GroundTruthRequestError(f"GroundTruth refused a {stream} request: its date range is over GroundTruth's limit", status)
        if error == "NotFoundRepeated":
            raise GroundTruthRequestError(
                f"GroundTruth reporting answered 404 for a {stream} request {attempt} times: "
                "a passing not-found on GroundTruth's side, retried later",
                status,
            )
        if status == 401:
            raise GroundTruthRequestError("GroundTruth refused the user id and API key: 401 Unauthorized", status)
        if status is None or status in RETRY_STATUSES or error == "InvalidJSON":
            what = f"status {status} server error" if status and status >= 500 else (f"status {status}" if status else f"{error} (connection reset)")
            raise GroundTruthRequestError(f"GroundTruth was unavailable: {what} for {stream}, after {attempt} attempts", status)
        raise GroundTruthRequestError(f"GroundTruth refused a {stream} request: status {status}", status)

    @staticmethod
    def failure(
        *,
        stream: str,
        status: int | None,
        error: str | None,
        params: dict[str, t.Any],
        account_id: str | None,
        campaign_id: str | None,
        attempts: int,
        seconds: float,
    ) -> dict[str, t.Any]:
        """The fields of one REQUEST FAILED line: fixed shapes only, never the key or a body."""
        out: dict[str, t.Any] = {"tap": TAP_NAME, "stream": stream, "attempts": attempts, "seconds": round(seconds, 1)}
        if status is not None:
            out["status"] = status
        if account_id:
            out["account_id"] = str(account_id)
        if campaign_id:
            out["campaign_id"] = str(campaign_id)
        for key in ("start_date", "end_date"):
            if params.get(key):
                out[key] = str(params[key])
        if error:
            out["error"] = error
        if status == 429:
            out["cause"] = "quota"
        elif status is None and error and "Timeout" in error:
            out["cause"] = "timeout"
        elif status is None:
            out["cause"] = "connection_reset"
        elif status >= 500 or error == "InvalidJSON":
            out["cause"] = "server_error"
        elif error == "NotFoundRepeated":
            out["cause"] = "not_found"
        elif error == "DateRangeTooLong":
            out["cause"] = "request_rejected"
        elif status in (401, 403):
            out["cause"] = "permission_denied"
        else:
            out["cause"] = "request_rejected"
        return out


class GroundTruthStream(Stream):
    """A GroundTruth stream: the tap's shared client and its per-run account and campaign lists."""

    @property
    def api(self) -> GroundTruthAPI:
        return self._tap.api  # type: ignore[attr-defined]

    def accounts(self) -> list[dict[str, t.Any]]:
        return self._tap.accounts()  # type: ignore[attr-defined]

    def campaigns(self) -> list[dict[str, t.Any]]:
        return self._tap.campaigns()  # type: ignore[attr-defined]

    def clean(self, row: dict[str, t.Any]) -> dict[str, t.Any]:
        """Empty strings in number columns become null (GroundTruth sends "" for none)."""
        props = self.schema.get("properties", {})
        for key, value in list(row.items()):
            if value == "" and key in props:
                kinds = props[key].get("type")
                kinds = kinds if isinstance(kinds, list) else [kinds]
                if "integer" in kinds or "number" in kinds:
                    row[key] = None
        return row


class CampaignReportStream(GroundTruthStream):
    """A daily report read per campaign, with a bookmark per campaign: the last day read.

    Each campaign is read from its bookmark less lookback_days (or start_date) to end_date
    (default today), within its flight: from its start date to post_end_days after its end
    date. A campaign whose flight is over before that window is not asked for at all. After
    each window the bookmark moves to the window's last day and a STATE is written, so a run
    stopped by GroundTruth's errors keeps every window it finished.
    """

    replication_key = "date"
    is_sorted = True
    # Rows of a lookback window come before the bookmark: the bookmark is set per window below.
    check_sorted = False
    state_partitioning_keys: t.ClassVar[list[str]] = ["campaign_id"]
    window_days = 1

    @property
    def partitions(self) -> list[dict[str, t.Any]]:
        return [{"account_id": str(c["account_id"]), "campaign_id": str(c["id"])} for c in self.campaigns()]

    def campaign(self, context: Context) -> dict[str, t.Any]:
        for c in self.campaigns():
            if str(c["id"]) == str(context["campaign_id"]):
                return c
        return {}

    def window(self, context: Context) -> tuple[date, date] | None:
        """The days to read for this campaign, or None: nothing to read."""
        config = self.config
        lookback = int(config.get("lookback_days", DEFAULT_LOOKBACK_DAYS) or 0)
        post_end = int(config.get("post_end_days", DEFAULT_POST_END_DAYS) or 0)
        bookmark = parse_day(self.get_context_state(context).get("replication_key_value"))
        start = parse_day(config.get("start_date"))
        if bookmark:
            from_bookmark = bookmark - timedelta(days=lookback)
            start = max(start, from_bookmark) if start else from_bookmark
        end = parse_day(config.get("end_date")) or date.today()
        campaign = self.campaign(context)
        flight_start = parse_day(campaign.get("start_date"))
        flight_end = parse_day(campaign.get("end_date"))
        if flight_start and (start is None or flight_start > start):
            start = flight_start
        if flight_end:
            end = min(end, flight_end + timedelta(days=post_end))
        if start is None or start > end:
            return None
        return start, end

    def read_window(self, context: Context, start: date, end: date) -> list[dict[str, t.Any]]:
        raise NotImplementedError

    def get_records(self, context: Context | None) -> t.Iterable[dict[str, t.Any]]:
        if not context:
            return
        window = self.window(context)
        if window is None:
            return
        start, end = window
        # The bookmark only moves forward: a lookback's rows come before it, and a run with an
        # earlier end_date must not pull it back.
        before = parse_day(self.get_context_state(context).get("replication_key_value"))
        account = str(context["account_id"])
        day = start
        while day <= end:
            last = min(day + timedelta(days=self.window_days - 1), end)
            rows = self.read_window(context, day, last)
            for row in sorted(rows, key=lambda r: str(r.get("date") or "")):
                row["account_id"] = int(account) if account.isdigit() else account
                yield self.clean(row)
            self.mark_read(context, max(last, before) if before else last)
            day = last + timedelta(days=1)

    def mark_read(self, context: Context, day: date) -> None:
        """The campaign is read through day: its bookmark, then a STATE (a checkpoint)."""
        state = self.get_context_state(context)
        state["replication_key"] = self.replication_key
        state["replication_key_value"] = day_timestamp(day)
        self._write_state_message()
