"""GroundTruth tap class."""

from __future__ import annotations

import typing as t

from singer_sdk import Tap
from singer_sdk import typing as th

from tap_groundtruth import streams
from tap_groundtruth.client import (
    DEFAULT_LOOKBACK_DAYS,
    DEFAULT_MAX_SERVER_ERRORS,
    DEFAULT_POST_END_DAYS,
    DEFAULT_REQUEST_INTERVAL_SECONDS,
    RESOURCE_API,
    GroundTruthAPI,
    id_list,
)


class TapGroundTruth(Tap):
    """GroundTruth tap class."""

    name = "tap-groundtruth"

    config_jsonschema = th.PropertiesList(
        th.Property("user_id", th.StringType, required=True, title="User ID", description="The user ID for API authentication"),
        th.Property("api_key", th.StringType, required=True, secret=True, title="API Key", description="The API key for authentication"),
        th.Property("organization_id", th.StringType, required=True, title="Organization ID", description="The organization whose accounts are synced"),
        th.Property(
            "account_ids",
            th.CustomType({"type": ["string", "array", "null"], "items": {"type": ["string", "integer"]}}),
            title="Account IDs",
            description="Accounts to sync (a comma list or a list). Empty: every account of the organization.",
        ),
        th.Property("start_date", th.DateTimeType, description="The first day read for a campaign with no bookmark"),
        th.Property("end_date", th.DateTimeType, description="The last day read (default today)"),
        th.Property(
            "lookback_days",
            th.IntegerType,
            default=DEFAULT_LOOKBACK_DAYS,
            description="Days before each campaign's bookmark read again on every run (late visits and spend).",
        ),
        th.Property(
            "post_end_days",
            th.IntegerType,
            default=DEFAULT_POST_END_DAYS,
            description="Days after a campaign's end date it is still read (visits attributed late). After that it is left alone.",
        ),
        th.Property(
            "request_interval_seconds",
            th.NumberType,
            default=DEFAULT_REQUEST_INTERVAL_SECONDS,
            description="Least time between two requests (one at a time).",
        ),
        th.Property(
            "max_server_errors",
            th.IntegerType,
            default=DEFAULT_MAX_SERVER_ERRORS,
            description="Failed attempts (5xx, 429, dropped connections) a run tolerates in all before it stops, keeping what it finished.",
        ),
        th.Property("user_agent", th.StringType, description="User-Agent sent with each request"),
    ).to_dict()

    _api: GroundTruthAPI | None = None
    _accounts: list[dict[str, t.Any]] | None = None
    _campaigns: list[dict[str, t.Any]] | None = None

    @property
    def api(self) -> GroundTruthAPI:
        if self._api is None:
            self._api = GroundTruthAPI(self.config, self.logger)
        return self._api

    def accounts(self) -> list[dict[str, t.Any]]:
        """The organization's accounts the config names (all of them when it names none),
        listed once per run."""
        if self._accounts is None:
            org = str(self.config.get("organization_id") or "").strip()
            body = self.api.get(f"{RESOURCE_API}/organizations/{org}/accounts", stream="accounts")
            listed = [a for a in (body or {}).get("accounts") or [] if isinstance(a, dict) and a.get("id") is not None]
            wanted = id_list(self.config.get("account_ids"))
            if wanted:
                by_id = {str(a["id"]): a for a in listed}
                missing = [i for i in wanted if i not in by_id]
                if missing:
                    self.logger.warning("groundtruth: %s account(s) not in organization %s: %s", len(missing), org, ",".join(missing))
                listed = [by_id[i] for i in wanted if i in by_id]
            self._accounts = listed
            self.logger.info("groundtruth: %s accounts to sync", len(listed))
        return self._accounts

    def campaigns(self) -> list[dict[str, t.Any]]:
        """Every campaign of the accounts synced (with account_id), listed once per run."""
        if self._campaigns is None:
            found: list[dict[str, t.Any]] = []
            for account in self.accounts():
                account_id = str(account["id"])
                body = self.api.get(f"{RESOURCE_API}/campaigns", stream="campaigns", account_id=account_id)
                for campaign in (body or {}).get("campaigns") or []:
                    if isinstance(campaign, dict) and campaign.get("id") is not None:
                        found.append({**campaign, "account_id": int(account_id) if account_id.isdigit() else account_id})
            self._campaigns = found
            self.logger.info("groundtruth: %s campaigns in %s accounts", len(found), len(self.accounts()))
        return self._campaigns

    def discover_streams(self) -> list[streams.GroundTruthStream]:
        return [
            streams.AccountsStream(self),
            streams.CampaignsStream(self),
            *(cls(self) for cls in streams.REPORT_STREAMS),
        ]


if __name__ == "__main__":
    TapGroundTruth.cli()
