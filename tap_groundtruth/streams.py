"""GroundTruth streams.

Columns and types are those of the tables Hotglue's GroundTruth syncs load (INT64 -> integer,
FLOAT64 -> number, TIMESTAMP -> date-time), so a table moved from Hotglue keeps its shape. Every
report row also carries account_id.
"""

from __future__ import annotations

import json
import typing as t
from datetime import date

from singer_sdk import typing as th

from tap_groundtruth.client import (
    REPORTING_V1,
    REPORTING_V2,
    CampaignReportStream,
    GroundTruthStream,
    day_timestamp,
    parse_day,
)

if t.TYPE_CHECKING:
    from singer_sdk.helpers.types import Context

_TYPES = {
    "INT64": th.IntegerType,
    "FLOAT64": th.NumberType,
    "STRING": th.StringType,
    "TIMESTAMP": th.DateTimeType,
}


def columns(spec: str) -> dict:
    """A schema from "name:TYPE, ..." (BigQuery types)."""
    props = []
    for part in spec.split(","):
        name, _, kind = part.strip().partition(":")
        props.append(th.Property(name, _TYPES[kind]))
    return th.PropertiesList(*props).to_dict()


def as_day(value: t.Any, fallback: date) -> str:
    """A row's date as midnight (the tables' TIMESTAMP), else the day it was asked for."""
    day = parse_day(value) or fallback
    return day_timestamp(day)


def records(body: t.Any) -> list[dict[str, t.Any]]:
    """A report answer as rows: a list, one object, or nothing."""
    if isinstance(body, list):
        return [r for r in body if isinstance(r, dict)]
    if isinstance(body, dict):
        for key in ("data", "results", "rows"):
            if isinstance(body.get(key), list):
                return [r for r in body[key] if isinstance(r, dict)]
        return [body] if body else []
    return []


class AccountsStream(GroundTruthStream):
    """The organization's accounts the connection syncs."""

    name = "accounts"
    primary_keys: t.ClassVar[list[str]] = ["id"]
    schema = th.PropertiesList(
        th.Property("id", th.IntegerType),
        th.Property("name", th.StringType),
        th.Property("status", th.StringType),
        th.Property("timezone", th.StringType),
        th.Property("currency", th.StringType),
        th.Property("account_vertical", th.IntegerType),
        th.Property("domain", th.StringType),
        th.Property("accountType", th.StringType),
        th.Property("country_code", th.StringType),
        th.Property("distance_unit", th.StringType),
        th.Property("organization_id", th.IntegerType),
    ).to_dict()

    def get_records(self, context: Context | None) -> t.Iterable[dict[str, t.Any]]:
        org = str(self.config.get("organization_id") or "")
        for account in self.accounts():
            row = dict(account)
            for key in ("status", "accountType"):
                if isinstance(row.get(key), (dict, list)):
                    row[key] = json.dumps(row[key], sort_keys=True)
            row["organization_id"] = int(org) if org.isdigit() else None
            yield self.clean(row)


class CampaignsStream(GroundTruthStream):
    """Every campaign of the accounts synced."""

    name = "campaigns"
    primary_keys: t.ClassVar[list[str]] = ["id"]
    schema = th.PropertiesList(
        th.Property("id", th.IntegerType),
        th.Property("name", th.StringType),
        th.Property("status", th.ObjectType(th.Property("id", th.IntegerType), th.Property("name", th.StringType))),
        th.Property("start_date", th.StringType),
        th.Property("end_date", th.StringType),
        th.Property("pacing", th.IntegerType),
        th.Property("users", th.ObjectType()),
        th.Property("salesforce_number", th.StringType),
        th.Property("budget_type", th.IntegerType),
        th.Property("account_id", th.IntegerType),
    ).to_dict()

    def get_records(self, context: Context | None) -> t.Iterable[dict[str, t.Any]]:
        for campaign in self.campaigns():
            yield self.clean(dict(campaign))


class CreativeStatsStream(CampaignReportStream):
    """Daily stats per creative (/demand/v1/creatives/{campaign}/daily), 7 days a request: GroundTruth
    refuses a longer range (with a 401)."""

    name = "creative_stats"
    primary_keys: t.ClassVar[list[str]] = ["account_id", "campaign_id", "adgroup_id", "creative_id", "date"]
    window_days = 7
    schema = columns(
        "date:TIMESTAMP, organization_name:STRING, account_id:INT64, account_name:STRING, campaign_id:INT64, "
        "campaign_name:STRING, adgroup_id:INT64, adgroup_name:STRING, creative_id:INT64, creative_name:STRING, "
        "creative_size:STRING, creative_url:STRING, campaign_start_date:STRING, campaign_end_date:STRING, "
        "advertiser_bid_type:STRING, budget_type:STRING, impressions:FLOAT64, imp:INT64, clks:INT64, clicks:FLOAT64, "
        "daily_reach:FLOAT64, ctr:FLOAT64, cpm:FLOAT64, cpv:FLOAT64, visits:FLOAT64, vst:INT64, vid_50:INT64, "
        "vid_75:INT64, vid_25:INT64, vid_0:INT64, vid_100:INT64, video_start:FLOAT64, video_first_quartile:FLOAT64, "
        "video_midpoint:FLOAT64, video_third_quartile:FLOAT64, video_end:FLOAT64, total_sa:FLOAT64, coupon:FLOAT64, "
        "website:FLOAT64, moreinfo:FLOAT64, directions:FLOAT64, click_to_call:FLOAT64, sar:INT64, spend:FLOAT64, "
        "market:STRING, contract_id:STRING, campaign_budget:FLOAT64, total_imp_contracted:INT64, "
        "external_adgroup_id:FLOAT64, oh_vst:INT64, prj_vst:INT64, vcr:FLOAT64, ltr:FLOAT64, "
        # GroundTruth's short names, sent beside the long ones (Hotglue's tables drop them).
        "sa:FLOAT64, dir:FLOAT64, ctc:FLOAT64, web:FLOAT64, info:FLOAT64, cpn:FLOAT64, spt:FLOAT64, d_rch:FLOAT64"
    )

    def read_window(self, context: Context, start: date, end: date) -> list[dict[str, t.Any]]:
        campaign = context["campaign_id"]
        params = {"start_date": start.isoformat(), "end_date": end.isoformat()}
        body = self.api.get(
            f"{REPORTING_V1}/creatives/{campaign}/daily",
            stream=self.name,
            params=params,
            account_id=context["account_id"],
            campaign_id=campaign,
        )
        rows = records(body)
        for row in rows:
            row["date"] = as_day(row.get("date"), start)
        return rows


class _DayReportStream(CampaignReportStream):
    """A report GroundTruth sums over the dates asked for: asked one day at a time, each row
    dated that day, with the campaign's id and name."""

    window_days = 1
    url = ""
    extra_params: t.ClassVar[dict[str, t.Any]] = {}

    def read_window(self, context: Context, start: date, end: date) -> list[dict[str, t.Any]]:
        campaign = context["campaign_id"]
        params = {"start_date": start.isoformat(), "end_date": end.isoformat(), **self.extra_params}
        body = self.api.get(
            self.url.format(campaign=campaign),
            stream=self.name,
            params=params,
            account_id=context["account_id"],
            campaign_id=campaign,
        )
        name = self.campaign(context).get("name")
        rows = records(body)
        for row in rows:
            row["date"] = day_timestamp(start)
            row.setdefault("campaign_id", int(campaign) if str(campaign).isdigit() else campaign)
            if name is not None:
                row.setdefault("campaign_name", name)
        return rows


_LOCATION_COLUMNS = (
    "date:TIMESTAMP, account_id:INT64, account_name:STRING, campaign_id:INT64, campaign_name:STRING, zip:STRING, "
    "latitude:FLOAT64, longitude:FLOAT64, dma:{dma}, city:STRING, state:STRING, country:STRING, impressions:INT64, "
    "clicks:INT64, spend:FLOAT64, ctr:FLOAT64, secondary_actions:INT64, visits:INT64, coupon:{n}, website:{n}, "
    "moreinfo:{n}, directions:{n}, click_to_call:{n}, vcr:FLOAT64, ltr:FLOAT64"
)


class LocationZipcodeStatsStream(_DayReportStream):
    name = "location_zipcode_stats"
    primary_keys: t.ClassVar[list[str]] = ["account_id", "campaign_id", "zip", "date"]
    url = REPORTING_V1 + "/campaign/locations/{campaign}"
    extra_params: t.ClassVar[dict[str, t.Any]] = {"location_type": "zipcode"}
    schema = columns(_LOCATION_COLUMNS.format(dma="FLOAT64", n="INT64"))


class LocationDMAStatsStream(_DayReportStream):
    name = "location_dma_stats"
    primary_keys: t.ClassVar[list[str]] = ["account_id", "campaign_id", "dma", "date"]
    url = REPORTING_V1 + "/campaign/locations/{campaign}"
    extra_params: t.ClassVar[dict[str, t.Any]] = {"location_type": "dma"}
    schema = columns(_LOCATION_COLUMNS.format(dma="INT64", n="FLOAT64"))


class CampaignPublisherStatsStream(_DayReportStream):
    name = "campaign_publisher_stats"
    primary_keys: t.ClassVar[list[str]] = ["account_id", "campaign_id", "publisher_name", "date"]
    url = REPORTING_V2 + "/campaign/publisher/{campaign}"
    schema = columns(
        "date:TIMESTAMP, account_id:INT64, campaign_id:INT64, campaign_name:STRING, publisher_name:STRING, imp:INT64, "
        "video_start:INT64, video_first_quartile:INT64, video_midpoint:INT64, video_third_quartile:INT64, "
        "video_end:INT64, vcr:INT64"
    )


class CampaignDemographicStatsStream(_DayReportStream):
    name = "campaign_demographic_stats"
    primary_keys: t.ClassVar[list[str]] = ["account_id", "campaign_id", "adgroup_id", "age", "gender", "date"]
    url = REPORTING_V1 + "/campaign/demographic/{campaign}"
    extra_params: t.ClassVar[dict[str, t.Any]] = {"all_adgroups": 1, "key": 3}
    schema = columns(
        "date:TIMESTAMP, account_id:INT64, account_name:STRING, campaign_id:INT64, campaign_name:STRING, "
        "adgroup_id:INT64, adgroup_name:STRING, age:STRING, gender:STRING, impressions:INT64, clicks:INT64, "
        "spend:FLOAT64, ctr:FLOAT64, cpm:FLOAT64, total_sa:INT64, sar:INT64, click_to_call:INT64, directions:INT64, "
        "website:INT64, moreinfo:INT64, coupon:INT64, video:INT64, cumulative_reach:INT64, visits:INT64, "
        "open_hour_visits:INT64, projected_visits:INT64, projected_open_hour_visits:INT64, vcr:FLOAT64, ltr:FLOAT64, "
        "video_start:INT64, video_first_quartile:INT64, video_midpoint:INT64, video_third_quartile:INT64, video_end:INT64"
    )


REPORT_STREAMS = (
    CreativeStatsStream,
    LocationZipcodeStatsStream,
    LocationDMAStatsStream,
    CampaignPublisherStatsStream,
    CampaignDemographicStatsStream,
)

__all__ = [
    "AccountsStream",
    "CampaignsStream",
    *[s.__name__ for s in REPORT_STREAMS],
    "REPORT_STREAMS",
]
