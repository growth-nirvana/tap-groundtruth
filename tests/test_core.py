"""Offline tests: a fake GroundTruth answers every request (no network, no key)."""

from __future__ import annotations

import json
import logging
from datetime import date, timedelta

import pytest

from tap_groundtruth import client
from tap_groundtruth.client import GroundTruthAPI, GroundTruthRequestError
from tap_groundtruth.tap import TapGroundTruth

TODAY = date.today()


class FakeResponse:
    def __init__(self, status: int, body=None, headers=None):
        self.status_code = status
        self._body = body
        self.headers = headers or {}

    def json(self, **_):
        if isinstance(self._body, Exception):
            raise self._body
        return self._body


class FakeGroundTruth:
    """Routes GETs by URL. fail: {(path fragment, start_date or None): [statuses to answer first]}."""

    def __init__(self, campaigns, fail=None, max_days=7):
        self.campaigns = campaigns
        self.fail = {k: list(v) for k, v in (fail or {}).items()}
        self.calls: list[tuple[str, dict]] = []
        self.max_days = max_days

    def get(self, url, headers=None, params=None, timeout=None):
        params = params or {}
        self.calls.append((url, dict(params)))
        assert headers["X-GT-API-KEY"] == "k"
        for (fragment, day), statuses in self.fail.items():
            if fragment in url and (day is None or params.get("start_date") == day) and statuses:
                return FakeResponse(statuses.pop(0), {})
        if url.endswith("/organizations/9/accounts"):
            return FakeResponse(200, {"accounts": [{"id": 1, "name": "A", "status": {"id": 1}}, {"id": 2, "name": "B"}]})
        if url.endswith("/api/campaigns"):
            account = int(headers["X-GT-ACCOUNT-ID"])
            return FakeResponse(200, {"campaigns": [c for c in self.campaigns if c["account"] == account]})
        if "/creatives/" in url:
            campaign = int(url.split("/creatives/")[1].split("/")[0])
            start = date.fromisoformat(params["start_date"])
            end = date.fromisoformat(params["end_date"])
            if (end - start).days + 1 > self.max_days:
                return FakeResponse(401, {"message": "Daily reports API call supplied a date range of more than 7 days."})
            days = [(start + timedelta(days=i)) for i in range((end - start).days + 1)]
            return FakeResponse(200, [{"date": d.isoformat(), "campaign_id": campaign, "creative_id": 5, "adgroup_id": 6, "impressions": 10.0, "external_adgroup_id": ""} for d in reversed(days)])
        if "/campaign/locations/" in url or "/campaign/demographic/" in url:
            return FakeResponse(200, [{"zip": "10001", "dma": 501, "impressions": 3, "age": "18-24", "gender": "f", "adgroup_id": 6}])
        if "/campaign/publisher/" in url:
            return FakeResponse(200, {"publisher_name": "p", "imp": 4})
        raise AssertionError(f"unexpected {url}")


def campaign(cid, account, start, end=None):
    return {"id": cid, "account": account, "name": f"c{cid}", "start_date": start.isoformat(), "end_date": (end or TODAY + timedelta(days=30)).isoformat()}


@pytest.fixture(autouse=True)
def no_sleep(monkeypatch):
    monkeypatch.setattr(client.random, "uniform", lambda a, b: 1.0)


def make_tap(fake, state=None, **config):
    cfg = {
        "user_id": "u",
        "api_key": "k",
        "organization_id": "9",
        "start_date": (TODAY - timedelta(days=5)).isoformat(),
        "request_interval_seconds": 0,
        **config,
    }
    tap = TapGroundTruth(config=cfg, state=state, validate_config=True)
    tap._api = GroundTruthAPI(tap.config, tap.logger, session=fake, sleep=lambda s: None)
    return tap


def select(tap, names):
    for stream in tap.streams.values():
        selected = stream.name in names
        stream.selected = selected  # type: ignore[misc]
        for key in stream.metadata:
            if key:
                stream.metadata[key].selected = selected


def messages(capsys):
    out = []
    for line in capsys.readouterr().out.splitlines():
        if line.startswith("{"):
            out.append(json.loads(line))
    return out


def test_retries_then_succeeds():
    fake = FakeGroundTruth([], fail={("/accounts", None): [500, 503]})
    waits = []
    api = GroundTruthAPI({"api_key": "k", "request_interval_seconds": 0}, logging.getLogger("t"), session=fake, sleep=waits.append)
    body = api.get("https://ads.groundtruth.com/api/organizations/9/accounts", stream="accounts")
    assert body["accounts"]
    assert waits == [15, 45]


def test_gives_up_with_one_request_failed_line(caplog):
    fake = FakeGroundTruth([], fail={("/accounts", None): [500] * 10})
    api = GroundTruthAPI({"api_key": "k", "request_interval_seconds": 0}, logging.getLogger("t"), session=fake, sleep=lambda s: None)
    with pytest.raises(GroundTruthRequestError) as err, caplog.at_level(logging.ERROR):
        api.get("https://ads.groundtruth.com/api/organizations/9/accounts", stream="accounts", account_id="7")
    assert "status 500 server error" in str(err.value)
    assert len(fake.calls) == client.MAX_TRIES
    line = [r.getMessage() for r in caplog.records if "REQUEST FAILED" in r.getMessage()]
    detail = json.loads(line[0].split("REQUEST FAILED ", 1)[1])
    assert detail["status"] == 500 and detail["cause"] == "server_error" and detail["account_id"] == "7"
    assert "k" not in json.dumps({k: v for k, v in detail.items() if k != "tap"}).replace("seconds", "")


def test_error_budget_stops_the_run_early():
    fake = FakeGroundTruth([], fail={("/accounts", None): [500, 500, 500]})
    api = GroundTruthAPI({"api_key": "k", "request_interval_seconds": 0, "max_server_errors": 2}, logging.getLogger("t"), session=fake, sleep=lambda s: None)
    with pytest.raises(GroundTruthRequestError):
        api.get("https://ads.groundtruth.com/api/organizations/9/accounts", stream="accounts")
    assert len(fake.calls) == 2


def test_refused_key_reads_as_a_sign_in_problem():
    fake = FakeGroundTruth([], fail={("/accounts", None): [401]})
    api = GroundTruthAPI({"api_key": "k", "request_interval_seconds": 0}, logging.getLogger("t"), session=fake, sleep=lambda s: None)
    with pytest.raises(GroundTruthRequestError) as err:
        api.get("https://ads.groundtruth.com/api/organizations/9/accounts", stream="accounts")
    assert "401 Unauthorized" in str(err.value)
    assert len(fake.calls) == 1


def test_bad_request_is_not_retried():
    fake = FakeGroundTruth([], fail={("/accounts", None): [400]})
    api = GroundTruthAPI({"api_key": "k", "request_interval_seconds": 0}, logging.getLogger("t"), session=fake, sleep=lambda s: None)
    with pytest.raises(GroundTruthRequestError):
        api.get("https://ads.groundtruth.com/api/organizations/9/accounts", stream="accounts")
    assert len(fake.calls) == 1


def test_sync_rows_bookmarks_and_flights(capsys):
    ended = campaign(12, 1, TODAY - timedelta(days=300), TODAY - timedelta(days=200))
    late = campaign(13, 2, TODAY - timedelta(days=1))
    fake = FakeGroundTruth([campaign(11, 1, TODAY - timedelta(days=60)), ended, late])
    tap = make_tap(fake, account_ids="1, 2")
    select(tap, {"creative_stats", "location_zipcode_stats", "campaign_publisher_stats"})
    tap.sync_all()
    out = messages(capsys)
    rows = [m["record"] for m in out if m["type"] == "RECORD"]
    creative = [r for r in rows if "creative_id" in r]
    # Campaign 11: the 6 days from start_date; 13 from its own start; 12 ended long ago: never asked.
    assert sorted({r["campaign_id"] for r in creative}) == [11, 13]
    assert len([r for r in creative if r["campaign_id"] == 11]) == 6
    assert len([r for r in creative if r["campaign_id"] == 13]) == 2
    assert not [u for u, _ in fake.calls if "/12/" in u or u.endswith("/12")]
    assert all(r["account_id"] in (1, 2) for r in rows)
    assert creative[0]["date"].endswith("T00:00:00")
    assert creative[0]["external_adgroup_id"] is None
    zips = [r for r in rows if r.get("zip") == "10001"]
    assert len(zips) == 6 + 2 and {r["campaign_name"] for r in zips} == {"c11", "c13"}
    pubs = [r for r in rows if r.get("publisher_name") == "p"]
    assert len(pubs) == 8 and pubs[0]["campaign_id"] in (11, 13)
    # Day reports: one request per campaign and day.
    assert len([u for u, _ in fake.calls if "/campaign/locations/" in u]) == 8
    state = [m["value"] for m in out if m["type"] == "STATE"][-1]
    parts = state["bookmarks"]["creative_stats"]["partitions"]
    marks = {p["context"]["campaign_id"]: p.get("replication_key_value") for p in parts}
    # The ended campaign has no bookmark: it is never asked for.
    assert marks == {"11": f"{TODAY.isoformat()}T00:00:00", "12": None, "13": f"{TODAY.isoformat()}T00:00:00"}


def test_next_run_reads_from_bookmark_less_lookback(capsys):
    fake = FakeGroundTruth([campaign(11, 1, TODAY - timedelta(days=60))])
    bookmark = (TODAY - timedelta(days=2)).isoformat() + "T00:00:00"
    state = {"bookmarks": {"location_dma_stats": {"partitions": [{"context": {"campaign_id": "11"}, "replication_key": "date", "replication_key_value": bookmark}]}}}
    tap = make_tap(fake, state=state, account_ids="1", start_date="2020-01-01", lookback_days=3)
    select(tap, {"location_dma_stats"})
    tap.sync_all()
    days = [p["start_date"] for u, p in fake.calls if "/campaign/locations/" in u]
    assert days[0] == (TODAY - timedelta(days=5)).isoformat() and days[-1] == TODAY.isoformat()
    assert len(days) == 6


def test_a_500_mid_run_keeps_finished_campaigns(capsys):
    fake = FakeGroundTruth(
        [campaign(11, 1, TODAY - timedelta(days=60)), campaign(14, 2, TODAY - timedelta(days=60))],
        fail={("/campaign/locations/14", (TODAY - timedelta(days=2)).isoformat()): [500] * 10},
    )
    tap = make_tap(fake, account_ids="1,2")
    select(tap, {"location_zipcode_stats"})
    with pytest.raises(GroundTruthRequestError):
        tap.sync_all()
    out = messages(capsys)
    states = [m["value"] for m in out if m["type"] == "STATE"]
    parts = states[-1]["bookmarks"]["location_zipcode_stats"]["partitions"]
    marks = {p["context"]["campaign_id"]: p["replication_key_value"] for p in parts}
    # Campaign 11 is read through today; 14 through the day before the one that kept failing.
    assert marks["11"] == f"{TODAY.isoformat()}T00:00:00"
    assert marks["14"] == f"{(TODAY - timedelta(days=3)).isoformat()}T00:00:00"
    # The failing day was asked MAX_TRIES times, and nothing after it.
    failed_day = (TODAY - timedelta(days=2)).isoformat()
    asked = [p["start_date"] for u, p in fake.calls if "/campaign/locations/14" in u]
    assert asked.count(failed_day) == client.MAX_TRIES and asked[-1] == failed_day


def test_accounts_listed_once_per_run(capsys):
    fake = FakeGroundTruth([campaign(11, 1, TODAY - timedelta(days=1))])
    tap = make_tap(fake)
    select(tap, {"accounts", "campaigns", "creative_stats", "location_dma_stats"})
    tap.sync_all()
    assert len([u for u, _ in fake.calls if u.endswith("/accounts")]) == 1
    assert len([u for u, _ in fake.calls if u.endswith("/api/campaigns")]) == 2
    rows = [m["record"] for m in messages(capsys) if m["type"] == "RECORD" and m["stream"] == "accounts"]
    assert {r["id"] for r in rows} == {1, 2} and rows[0]["status"] == '{"id": 1}'


def test_creative_windows_stay_within_seven_days(capsys):
    fake = FakeGroundTruth([campaign(11, 1, TODAY - timedelta(days=60))])
    tap = make_tap(fake, account_ids="1", start_date=(TODAY - timedelta(days=20)).isoformat())
    select(tap, {"creative_stats"})
    tap.sync_all()
    windows = [(date.fromisoformat(p["start_date"]), date.fromisoformat(p["end_date"])) for u, p in fake.calls if "/creatives/" in u]
    assert len(windows) == 3 and all((e - s).days + 1 <= 7 for s, e in windows)
    assert windows[0][0] == TODAY - timedelta(days=20) and windows[-1][1] == TODAY


def test_a_range_refusal_is_not_a_refused_login():
    fake = FakeGroundTruth([], max_days=7)
    api = GroundTruthAPI({"api_key": "k", "request_interval_seconds": 0}, logging.getLogger("t"), session=fake, sleep=lambda s: None)
    with pytest.raises(GroundTruthRequestError) as err:
        api.get("https://reporting.groundtruth.com/demand/v1/creatives/5/daily", stream="creative_stats", params={"start_date": "2026-11-01", "end_date": "2026-11-20"})
    assert "Unauthorized" not in str(err.value) and "over GroundTruth's limit" in str(err.value)
    assert len(fake.calls) == 1


REPORT_URL = "https://reporting.groundtruth.com/demand/v1/campaign/demographic/1666449"


def test_a_reporting_404_is_retried_then_read():
    fake = FakeGroundTruth([], fail={("/campaign/demographic/", None): [404]})
    waits = []
    api = GroundTruthAPI({"api_key": "k", "request_interval_seconds": 0}, logging.getLogger("t"), session=fake, sleep=waits.append)
    body = api.get(REPORT_URL, stream="campaign_demographic_stats", params={"start_date": "2026-11-22", "end_date": "2026-11-22"})
    assert body
    assert waits == [10]
    assert api.server_errors == 0


def test_a_reporting_404_that_stays_says_it_passes(caplog):
    fake = FakeGroundTruth([], fail={("/campaign/demographic/", None): [404] * 5})
    waits = []
    api = GroundTruthAPI({"api_key": "k", "request_interval_seconds": 0}, logging.getLogger("t"), session=fake, sleep=waits.append)
    with pytest.raises(GroundTruthRequestError) as err, caplog.at_level(logging.ERROR):
        api.get(REPORT_URL, stream="campaign_demographic_stats", account_id="346347", campaign_id="1666449")
    assert "reporting answered 404" in str(err.value) and "passing" in str(err.value)
    assert len(fake.calls) == client.NOT_FOUND_TRIES and waits == [10, 30]
    line = [r.getMessage() for r in caplog.records if "REQUEST FAILED" in r.getMessage()]
    detail = json.loads(line[0].split("REQUEST FAILED ", 1)[1])
    assert detail["status"] == 404 and detail["cause"] == "not_found" and detail["attempts"] == 3


def test_a_resource_404_is_not_retried():
    fake = FakeGroundTruth([], fail={("/accounts", None): [404]})
    api = GroundTruthAPI({"api_key": "k", "request_interval_seconds": 0}, logging.getLogger("t"), session=fake, sleep=lambda s: None)
    with pytest.raises(GroundTruthRequestError) as err:
        api.get("https://ads.groundtruth.com/api/organizations/9/accounts", stream="accounts")
    assert "status 404" in str(err.value)
    assert len(fake.calls) == 1
