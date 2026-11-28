"""The streams: one per Fivetran LinkedIn Company Pages table (schemas.TABLES), with its columns.

Every row of a Page's table also has organization_id (the Page's numeric id, as text), so a
loader can replace one Page's rows. The lookup tables (geo, country, region, function, industry,
seniority) are not per Page.

How each group is read:
- organization*: the Pages (organizations batch get), replaced whole each run.
- followers_by_*, page_statistic_by_*, total_page_statistic, total_share_statistic: lifetime
  totals and breakdowns, replaced whole per Page each run.
- total_follower_statistic: today's follower count (networkSizes), one row per Page per day.
- time_bound_*: a row a day; each Page keeps its own bookmark and re-reads lookback_days before it.
- ugc_post_history, share_history: one row per version of a post (key id + last_modified_time);
  incremental by last modified time per Page. Their content, target and media tables follow.
- share_statistic, image, video, document: for posts modified within social_data_months.
"""

from __future__ import annotations

import logging
import typing as t
from collections.abc import Iterable

from singer_sdk import Stream
from singer_sdk import typing as th

from tap_linkedin_pages.schemas import TABLES
from tap_linkedin_pages.source import (
    ORG_URN,
    STATS_DAYS,
    VIDEO_DAYS,
    FOLLOWER_LAG_DAYS,
    APIError,
    as_int,
    as_json,
    digits,
    fid,
    localized_name,
    ms_to_day,
    ms_to_iso,
    snake,
)

if t.TYPE_CHECKING:
    from tap_linkedin_pages.source import Source
    from tap_linkedin_pages.tap import TapLinkedInPages

log = logging.getLogger("tap-linkedin-pages")

ORG_COLUMN = "organization_id"
LOOKUPS = ("geo", "country", "region", "function", "industry", "seniority")
# Daily columns: a DATE (Fivetran's are timestamps at midnight UTC).
DAY_COLUMNS = {"time_bound_follower_statistic", "time_bound_page_statistic", "time_bound_share_statistic", "time_bound_video_analytics", "total_follower_statistic"}
# Tables LinkedIn no longer serves (kept, with Fivetran's columns, so models reading them still
# run): Brands were folded into Showcase Pages, and the country/region breakdowns were replaced
# by geo/geo_country in 2024 (their lookups with them).
NO_LONGER_SERVED = {
    "brand", "brand_alternative_names", "brand_industries", "brand_localized_specialties",
    "followers_by_country", "followers_by_region", "page_statistic_by_country", "page_statistic_by_region",
    "country", "region",
}  # fmt: skip

_TYPES = {
    "Long": th.IntegerType,
    "Int": th.IntegerType,
    "Double": th.NumberType,
    "Float": th.NumberType,
    "Boolean": th.BooleanType,
    "Instant": th.DateTimeType,
    "String": th.StringType,
    "Json": th.StringType,
}


# Fivetran keys these tables by organization_id alone (one row per value of a list); these
# columns make each row's key unique. organization_locations gets a _fivetran_id for it.
EXTRA_KEYS = {
    "organization_groups": ["group_urn"],
    "organization_localized_specialties": ["specialty"],
    "organization_alternative_names": ["locale_language", "name"],
    "organization_locations": ["_fivetran_id"],
    "post_distribution_target_interface_locales": ["country", "language"],
    "share_distribution_target_interface_locales": ["country", "language"],
}


def build_schema(table: str) -> tuple[dict, list[str]]:
    props, keys = [], []
    columns = list(TABLES[table])
    if table == "organization_locations":
        columns.append(("_fivetran_id", "String", False))
    for column, kind, key in columns:
        key = key or column in EXTRA_KEYS.get(table, [])
        if column == ORG_COLUMN:
            continue
        typ = th.DateType if column == "day" and table in DAY_COLUMNS else _TYPES[kind]
        props.append(th.Property(column, typ, required=key))
        if key:
            keys.append(column)
    if table not in LOOKUPS:
        props.append(th.Property(ORG_COLUMN, th.StringType, required=True, description="The LinkedIn Page's organization id."))
        if any(c == ORG_COLUMN and k for c, _, k in TABLES[table]):
            keys.append(ORG_COLUMN)
    return th.PropertiesList(*props).to_dict(), keys


class LinkedInStream(Stream):
    """A Fivetran table. rows() yields dicts; columns not in the table are dropped, missing ones null."""

    replication_key = None

    def __init__(self, tap: TapLinkedInPages) -> None:
        schema, keys = build_schema(self.name)
        super().__init__(tap=tap, schema=schema, name=self.name)
        self.primary_keys = keys

    @property
    def src(self) -> Source:
        return self._tap.source

    def rows(self, context: dict | None) -> Iterable[dict]:
        return []

    def get_records(self, context: dict | None) -> Iterable[dict]:
        columns = list(self.schema["properties"])
        for row in self.rows(context):
            yield {c: row.get(c) for c in columns}


def stream(name: str, base: type = LinkedInStream, **attrs: t.Any) -> type:
    return type("".join(p.title() for p in name.split("_")) + "Stream", (base,), {"name": name, **attrs})


# --- organizations ----------------------------------------------------------------------------


def _image(prefix: str, value: t.Any) -> dict:
    value = value if isinstance(value, dict) else {}
    crop = value.get("cropInfo") or {}
    return {
        f"{prefix}_crop_info_height": crop.get("height"),
        f"{prefix}_crop_info_width": crop.get("width"),
        f"{prefix}_crop_info_x": crop.get("x"),
        f"{prefix}_crop_info_y": crop.get("y"),
        f"{prefix}_cropped": value.get("cropped"),
        f"{prefix}_original": value.get("original"),
    }


def _multi(prefix: str, value: t.Any) -> dict:
    value = value if isinstance(value, dict) else {}
    locale = value.get("preferredLocale") or {}
    return {
        f"{prefix}_localized": as_json(value.get("localized")),
        f"{prefix}_preferred_locale_country": locale.get("country"),
        f"{prefix}_preferred_locale_language": locale.get("language"),
    }


def organization_row(org: str, o: dict) -> dict:
    parent = o.get("parentRelationship") or {}
    founded = o.get("foundedOn") or {}
    locale = o.get("defaultLocale") or {}
    school = o.get("schoolAttributes") or {}
    return {
        "id": as_int(o.get("id") or org),
        ORG_COLUMN: org,
        "parent_relationship_parent_id": as_int(parent.get("parent")),
        "parent_relationship_status": parent.get("relationshipStatus"),
        "parent_relationship_type": parent.get("relationshipType"),
        **_image("cover_photo_v_2", o.get("coverPhotoV2")),
        **_image("logo_v_2", o.get("logoV2")),
        **_image("overview_photo_v_2", o.get("overviewPhotoV2")),
        "default_locale_country": locale.get("country"),
        "default_locale_language": locale.get("language"),
        **_multi("description", o.get("description")),
        **_multi("name", o.get("name")),
        **_multi("website", o.get("website")),
        "founded_on_day": founded.get("day"),
        "founded_on_month": founded.get("month"),
        "founded_on_year": founded.get("year"),
        "localized_description": o.get("localizedDescription"),
        "localized_name": o.get("localizedName"),
        "localized_website": o.get("localizedWebsite"),
        "organization_status": o.get("organizationStatus"),
        "organization_type": o.get("organizationType"),
        "primary_organization_type": o.get("primaryOrganizationType"),
        "staff_count_range": o.get("staffCountRange"),
        "vanity_name": o.get("vanityName"),
        "version_tag": o.get("versionTag"),
        "school_attributes_hierarchy_classification": school.get("hierarchyClassification"),
        "school_attributes_legacy_school": school.get("legacySchool"),
        "school_attributes_type": school.get("type"),
        "school_attributes_year_level": school.get("yearLevel"),
    }


class OrganizationPart(LinkedInStream):
    """A table of each Page's organization record."""

    def rows(self, context: dict | None) -> Iterable[dict]:
        details = self.src.organization_details()
        for org in self.src.organizations():
            yield from self.of(org, details.get(org) or {})

    def of(self, org: str, o: dict) -> Iterable[dict]:
        return []


class OrganizationStream(OrganizationPart):
    name = "organization"

    def of(self, org: str, o: dict) -> Iterable[dict]:
        if o:
            yield organization_row(org, o)


class OrganizationLocationsStream(OrganizationPart):
    name = "organization_locations"

    def of(self, org: str, o: dict) -> Iterable[dict]:
        for i, loc in enumerate(o.get("locations") or []):
            address = loc.get("address") or {}
            yield {
                ORG_COLUMN: org,
                "_fivetran_id": fid(org, "location", i),
                **_multi("description", loc.get("description")),
                "geo_location": as_int(loc.get("geoLocation")),
                "localized_description": loc.get("localizedDescription"),
                "location_type": loc.get("locationType"),
                "street_address_field_state": loc.get("streetAddressFieldState"),
                "address_city": address.get("city"),
                "address_country": address.get("country"),
                "address_geographic_area": address.get("geographicArea"),
                "address_line_1": address.get("line1"),
                "address_line_2": address.get("line2"),
                "address_postal_code": address.get("postalCode"),
            }


class OrganizationGroupsStream(OrganizationPart):
    name = "organization_groups"

    def of(self, org: str, o: dict) -> Iterable[dict]:
        for group in o.get("groups") or []:
            yield {ORG_COLUMN: org, "group_urn": group}


class OrganizationAlternativeNamesStream(OrganizationPart):
    name = "organization_alternative_names"

    def of(self, org: str, o: dict) -> Iterable[dict]:
        for alt in o.get("alternativeNames") or []:
            if not isinstance(alt, dict):
                continue
            if isinstance(alt.get("localized"), dict):  # a MultiLocaleString
                for key, value in alt["localized"].items():
                    language, _, country = key.partition("_")
                    yield {ORG_COLUMN: org, "locale_country": country or None, "locale_language": language, "name": value}
            else:
                locale = alt.get("locale") or {}
                yield {ORG_COLUMN: org, "locale_country": locale.get("country"), "locale_language": locale.get("language"), "name": alt.get("value") or alt.get("name")}


class OrganizationLocalizedSpecialtiesStream(OrganizationPart):
    name = "organization_localized_specialties"

    def of(self, org: str, o: dict) -> Iterable[dict]:
        for specialty in o.get("localizedSpecialties") or []:
            yield {ORG_COLUMN: org, "specialty": specialty}


class OrganizationIndustriesStream(OrganizationPart):
    name = "organization_industries"

    def of(self, org: str, o: dict) -> Iterable[dict]:
        for industry in dict.fromkeys(o.get("industriesV2") or o.get("industries") or []):
            if as_int(industry) is not None:
                yield {ORG_COLUMN: org, "industry_id": as_int(industry)}


# --- lifetime breakdowns ------------------------------------------------------------------------

# Fivetran table -> (the facet's list in LinkedIn's answer, the facet's field, its column).
FOLLOWER_FACETS = {
    "followers_by_association_type": ("followerCountsByAssociationType", "associationType", "association_type"),
    "followers_by_function": ("followerCountsByFunction", "function", "function_id"),
    "followers_by_geo": ("followerCountsByGeo", "geo", "geo"),
    "followers_by_geo_country": ("followerCountsByGeoCountry", "geo", "geo"),
    "followers_by_industry": ("followerCountsByIndustry", "industry", "industry_id"),
    "followers_by_seniority": ("followerCountsBySeniority", "seniority", "seniority_id"),
    "followers_by_staff_count_range": ("followerCountsByStaffCountRange", "staffCountRange", "staff_count_range"),
}
PAGE_FACETS = {
    "page_statistic_by_function": ("pageStatisticsByFunction", "function", "function_id"),
    "page_statistic_by_geo": ("pageStatisticsByGeo", "geo", "geo_id"),
    "page_statistic_by_geo_country": ("pageStatisticsByGeoCountry", "geo", "geo_id"),
    "page_statistic_by_industry": ("pageStatisticsByIndustryV2", "industryV2", "industry_id"),
    "page_statistic_by_seniority": ("pageStatisticsBySeniority", "seniority", "seniority_id"),
    "page_statistic_by_staff_count_range": ("pageStatisticsByStaffCountRange", "staffCountRange", "staff_count_range"),
}
# A facet LinkedIn may still name the older way.
FACET_FALLBACK = {"pageStatisticsByIndustryV2": ("pageStatisticsByIndustry", "industry")}


def facet_value(column: str, value: t.Any, kind: str) -> t.Any:
    """A facet's value in its column: ids for *_id and geo columns (Long or text, as Fivetran types
    them), the enum as it comes for the others."""
    if column in ("association_type", "staff_count_range"):
        return value
    return as_int(value) if kind in ("Long", "Int") else digits(value)


def page_views(stats: dict) -> dict:
    """pageStatistics -> Fivetran's columns: <view>_page_views (pageViews), <view>_unique_page_views
    (uniquePageViews), careers page clicks (mobile_ ones prefixed)."""
    out: dict = {}
    for key, value in (stats.get("views") or {}).items():
        if not isinstance(value, dict):
            continue
        column = snake(key)
        out[column] = value.get("pageViews")
        if value.get("uniquePageViews") is not None:
            out[column.replace("_page_views", "_unique_page_views")] = value.get("uniquePageViews")
    clicks = stats.get("clicks") or {}
    for group, prefix in (("careersPageClicks", ""), ("mobileCareersPageClicks", "mobile_")):
        for key, value in (clicks.get(group) or {}).items():
            out[prefix + snake(key)] = value
    return out


def share_counts(stats: dict) -> dict:
    return {snake(k): v for k, v in (stats or {}).items()}


class BreakdownStream(LinkedInStream):
    facets: t.ClassVar[dict] = {}

    def answer(self, org: str) -> dict:
        raise NotImplementedError

    def counts(self, item: dict) -> dict:
        raise NotImplementedError

    def rows(self, context: dict | None) -> Iterable[dict]:
        listed, field, column = self.facets[self.name]
        kind = next(k for c, k, _ in TABLES[self.name] if c == column)
        for org in self.src.organizations():
            answer = self.answer(org)
            items = answer.get(listed)
            if items is None and listed in FACET_FALLBACK:
                listed_old, field = FACET_FALLBACK[listed]
                items = answer.get(listed_old)
            for item in items or []:
                value = facet_value(column, item.get(field), kind)
                yield {
                    "_fivetran_id": fid(self.name, org, value),
                    "_organization_entity_urn": ORG_URN.format(org),
                    ORG_COLUMN: org,
                    column: value,
                    **self.counts(item),
                }


class FollowersByStream(BreakdownStream):
    facets = FOLLOWER_FACETS

    def answer(self, org: str) -> dict:
        return self.src.follower_lifetime(org)

    def counts(self, item: dict) -> dict:
        counts = item.get("followerCounts") or {}
        return {
            "follower_counts_organic_follower_count": counts.get("organicFollowerCount"),
            "follower_counts_paid_follower_count": counts.get("paidFollowerCount"),
        }


class PageStatisticByStream(BreakdownStream):
    facets = PAGE_FACETS

    def answer(self, org: str) -> dict:
        return self.src.page_lifetime(org)

    def counts(self, item: dict) -> dict:
        return page_views(item.get("pageStatistics") or {})


class NoLongerServedStream(LinkedInStream):
    """Offered with Fivetran's columns; LinkedIn no longer serves its data, so it stays empty."""


class TotalPageStatisticStream(LinkedInStream):
    name = "total_page_statistic"

    def rows(self, context: dict | None) -> Iterable[dict]:
        for org in self.src.organizations():
            stats = self.src.page_lifetime(org).get("totalPageStatistics")
            if stats:
                yield {"_fivetran_id": fid(self.name, org), "_organization_entity_urn": ORG_URN.format(org), ORG_COLUMN: org, **page_views(stats)}


class TotalShareStatisticStream(LinkedInStream):
    name = "total_share_statistic"

    def rows(self, context: dict | None) -> Iterable[dict]:
        for org in self.src.organizations():
            stats = self.src.share_lifetime(org).get("totalShareStatistics")
            if stats:
                yield {"_fivetran_id": fid(self.name, org), "_organization_entity_urn": ORG_URN.format(org), ORG_COLUMN: org, **share_counts(stats)}


class TotalFollowerStatisticStream(LinkedInStream):
    """Today's follower total: LinkedIn keeps no history of it, so it starts at the first sync."""

    name = "total_follower_statistic"

    def rows(self, context: dict | None) -> Iterable[dict]:
        day = self.src.today.isoformat()
        for org in self.src.organizations():
            size = self.src.network_size(org)
            yield {"_fivetran_id": fid(self.name, org, day), "_organization_entity_urn": ORG_URN.format(org), ORG_COLUMN: org, "day": day, "first_degree_size": size}


# --- daily statistics -----------------------------------------------------------------------------


class PerOrganizationStream(LinkedInStream):
    """Synced Page by Page, each with its own bookmark. Rows go back before the bookmark
    (lookback), so the bookmark moves when a Page is done, not row by row."""

    state_partitioning_keys: t.ClassVar[list[str]] = [ORG_COLUMN]
    is_sorted = False

    @property
    def partitions(self) -> list[dict] | None:
        return [{ORG_COLUMN: org} for org in self.src.organizations()]

    def bookmark(self, context: dict) -> str | None:
        # The Page's own bookmark (None before its first sync), not start_date.
        return self.get_context_state(context).get("replication_key_value")


class TimeBoundStream(PerOrganizationStream):
    replication_key = "day"
    endpoint = ""
    finder = ""
    keep_days = STATS_DAYS
    lag_days = 0

    def rows(self, context: dict | None) -> Iterable[dict]:
        assert context is not None
        org = context[ORG_COLUMN]
        first, last = self.src.daily_range(self.bookmark(context), keep_days=self.keep_days, lag_days=self.lag_days)
        if first > last:
            return
        for item in self.src.daily(org, self.endpoint, self.finder, first, last):
            start = (item.get("timeRange") or {}).get("start")
            if start is None:
                continue
            yield {"_fivetran_id": fid(self.name, org), "day": ms_to_day(start), ORG_COLUMN: org, **self.values(org, item)}

    def values(self, org: str, item: dict) -> dict:
        raise NotImplementedError


class TimeBoundFollowerStatisticStream(TimeBoundStream):
    name = "time_bound_follower_statistic"
    endpoint, finder = "organizationalEntityFollowerStatistics", "organizationalEntity"
    lag_days = FOLLOWER_LAG_DAYS

    def values(self, org: str, item: dict) -> dict:
        gains = item.get("followerGains") or {}
        return {
            "organization_entity": item.get("organizationalEntity") or ORG_URN.format(org),
            "follower_gains_organic_follower_gain": gains.get("organicFollowerGain"),
            "follower_gains_paid_follower_gain": gains.get("paidFollowerGain"),
        }


class TimeBoundPageStatisticStream(TimeBoundStream):
    name = "time_bound_page_statistic"
    endpoint, finder = "organizationPageStatistics", "organization"

    def values(self, org: str, item: dict) -> dict:
        return {"organization_entity": item.get("organization") or ORG_URN.format(org), **page_views(item.get("totalPageStatistics") or {})}


class TimeBoundShareStatisticStream(TimeBoundStream):
    name = "time_bound_share_statistic"
    endpoint, finder = "organizationalEntityShareStatistics", "organizationalEntity"

    def values(self, org: str, item: dict) -> dict:
        return {"organization_entity": item.get("organizationalEntity") or ORG_URN.format(org), **share_counts(item.get("totalShareStatistics") or {})}


class TimeBoundVideoAnalyticsStream(PerOrganizationStream):
    """Daily views, viewers and watch time of each video post (LinkedIn keeps 6 months)."""

    name = "time_bound_video_analytics"
    replication_key = "day"

    def rows(self, context: dict | None) -> Iterable[dict]:
        assert context is not None
        org = context[ORG_COLUMN]
        first, last = self.src.daily_range(self.bookmark(context), keep_days=VIDEO_DAYS)
        if first > last:
            return
        for item in self.src.video_analytics(org, first, last):
            start = (item.get("timeRange") or {}).get("start")
            if start is None:
                continue
            yield {
                "_fivetran_id": fid(self.name, item.get("entity"), item.get("type")),
                "day": ms_to_day(start),
                "entity": item.get("entity"),
                "statistics_type": item.get("type"),
                "value": item.get("value"),
                ORG_COLUMN: org,
            }


# --- posts ------------------------------------------------------------------------------------------

SHARE = "urn:li:share:"
UGC = "urn:li:ugcPost:"


def is_share(post: dict) -> bool:
    return str(post.get("id") or "").startswith(SHARE)


def post_row(post: dict) -> dict:
    lifecycle = post.get("lifecycleStateInfo") or {}
    distribution = post.get("distribution") or {}
    reshare = post.get("reshareContext") or post.get("responseContext") or {}
    ad = post.get("adContext") or {}
    return {
        "id": as_int(post["id"]) if is_share(post) else post["id"],
        "last_modified_time": ms_to_iso(post.get("lastModifiedAt") or post.get("createdAt")),
        "author": post.get("author"),
        "commentary": post.get("commentary"),
        "container_entity": post.get("container"),
        "content_call_to_action_label": post.get("contentCallToActionLabel"),
        "content_landing_page": post.get("contentLandingPage"),
        "created_time": ms_to_iso(post.get("createdAt")),
        "distribution_external_distribution_channels": as_json(distribution.get("thirdPartyDistributionChannels")),
        "distribution_feed_distribution": distribution.get("feedDistribution"),
        "first_published_at": ms_to_iso(post.get("publishedAt")),
        "is_reshare_disabled_by_author": post.get("isReshareDisabledByAuthor"),
        "lifecycle_state": post.get("lifecycleState"),
        "lifecycle_state_info_content_status": lifecycle.get("contentStatus"),
        "lifecycle_state_info_is_edited_by_author": lifecycle.get("isEditedByAuthor"),
        "lifecycle_state_info_review_status": lifecycle.get("reviewStatus"),
        "response_context_parent": reshare.get("parent"),
        "response_context_root": reshare.get("root"),
        "visibility": post.get("visibility"),
        "ad_context_dsc_ad_account": ad.get("dscAdAccount"),
        "ad_context_dsc_ad_type": ad.get("dscAdType"),
        "ad_context_dsc_name": ad.get("dscName"),
        "ad_context_dsc_status": ad.get("dscStatus"),
        "ad_context_is_dsc": ad.get("isDsc"),
    }


class PostHistoryStream(PerOrganizationStream):
    """One row per version of each post (key id + last_modified_time)."""

    replication_key = "last_modified_time"
    shares = False

    def rows(self, context: dict | None) -> Iterable[dict]:
        assert context is not None
        org = context[ORG_COLUMN]
        for post in reversed(self.src.new_posts(org)):
            if post.get("id") and is_share(post) == self.shares:
                yield {**post_row(post), ORG_COLUMN: org}


class UgcPostHistoryStream(PostHistoryStream):
    name = "ugc_post_history"


class ShareHistoryStream(PostHistoryStream):
    name = "share_history"
    shares = True


class PostPart(LinkedInStream):
    """A table of each new post version's parts (content, targets), ugcPosts or shares."""

    shares = False

    def rows(self, context: dict | None) -> Iterable[dict]:
        for org in self.src.organizations():
            for post in self.src.new_posts(org):
                if post.get("id") and is_share(post) == self.shares:
                    for row in self.parts(post):
                        yield {**row, ORG_COLUMN: org}

    def post_key(self, post: dict) -> dict:
        if self.shares:
            return {"share_id": as_int(post["id"])}
        return {"post_id": post["id"]}

    def parts(self, post: dict) -> Iterable[dict]:
        return []


def content_id(post: dict) -> str:
    return fid("content", post["id"])


def content_type(content: dict) -> str | None:
    for key in ("article", "media", "multiImage", "poll", "carousel", "celebration", "reference"):
        if content.get(key):
            return snake(key)
    return None


class ContentStream(PostPart):
    def parts(self, post: dict) -> Iterable[dict]:
        content = post.get("content") or {}
        if not content:
            return
        article = content.get("article") or {}
        media = content.get("media") or {}
        poll = content.get("poll") or {}
        settings = poll.get("settings") or {}
        yield {
            "_fivetran_id": content_id(post),
            **self.post_key(post),
            "type": content_type(content),
            "article_description": article.get("description"),
            "article_source": article.get("source"),
            "article_thumbnail": article.get("thumbnail"),
            "article_thumbnail_alt_text": article.get("thumbnailAltText"),
            "article_title": article.get("title"),
            "carousel_id": as_int((content.get("carousel") or {}).get("id")),
            "media_alt_text": media.get("altText"),
            "media_id": media.get("id"),
            "media_title": media.get("title"),
            "multi_image_alt_text": (content.get("multiImage") or {}).get("altText"),
            "poll_question": poll.get("question"),
            "poll_settings_duration": settings.get("duration"),
            "poll_settings_is_voter_visible_to_author": settings.get("isVoterVisibleToAuthor"),
            "poll_settings_vote_selection_type": settings.get("voteSelectionType"),
            "poll_unique_voters_count": poll.get("uniqueVotersCount"),
            "reference_id": (content.get("reference") or {}).get("id"),
        }


class PollOptionStream(PostPart):
    def parts(self, post: dict) -> Iterable[dict]:
        for option in ((post.get("content") or {}).get("poll") or {}).get("options") or []:
            yield {"_fivetran_id": content_id(post), "text": option.get("text"), "is_voted_by_viewer": option.get("isVotedByViewer"), "vote_count": option.get("voteCount")}


class CarouselCardStream(PostPart):
    def parts(self, post: dict) -> Iterable[dict]:
        for card in ((post.get("content") or {}).get("carousel") or {}).get("cards") or []:
            media = card.get("media") or {}
            yield {
                "_fivetran_id": content_id(post),
                "media_id": media.get("id"),
                "media_alt_text": media.get("altText"),
                "media_title": media.get("title"),
                "landing_page": card.get("landingPage"),
            }


class MultiImageStream(PostPart):
    def parts(self, post: dict) -> Iterable[dict]:
        for image in ((post.get("content") or {}).get("multiImage") or {}).get("images") or []:
            yield {"_fivetran_id": content_id(post), "id": image.get("id"), "alt_text": image.get("altText"), "title": image.get("title")}


# Fivetran target table suffix -> (targetEntities field, column, how the value is kept).
TARGETS = {
    "industries": ("industries", "industry_id", as_int),
    "job_functions": ("jobFunctions", "function_id", as_int),
    "locations": ("locations", "location", str),
    "seniorities": ("seniorities", "seniority_id", as_int),
    "staff_count_ranges": ("staffCountRanges", "staff_count_range", str),
}


class TargetStream(PostPart):
    target = ""

    def parts(self, post: dict) -> Iterable[dict]:
        modified = ms_to_iso(post.get("lastModifiedAt") or post.get("createdAt"))
        base = {**self.post_key(post), "last_modified_time": modified}
        seen: set = set()
        for entity in (post.get("distribution") or {}).get("targetEntities") or []:
            if self.target == "interface_locales":
                for locale in entity.get("interfaceLocales") or []:
                    key = (locale.get("country"), locale.get("language"))
                    if key not in seen:
                        seen.add(key)
                        yield {**base, "country": locale.get("country"), "language": locale.get("language")}
                continue
            field, column, keep = TARGETS[self.target]
            for value in entity.get(field) or []:
                kept = keep(value)
                if kept is not None and kept not in seen:
                    seen.add(kept)
                    yield {**base, column: kept}


# --- per-post statistics, media and mapping tables ----------------------------------------------


class ShareStatisticStream(LinkedInStream):
    """Lifetime statistics of each post modified within social_data_months."""

    name = "share_statistic"

    def rows(self, context: dict | None) -> Iterable[dict]:
        for org in self.src.organizations():
            for item in self.src.post_statistics(org):
                post = item.get("share") or item.get("ugcPost")
                if not post:
                    continue
                yield {
                    "_fivetran_id": fid(self.name, org, post),
                    "_organization_entity_urn": item.get("organizationalEntity") or ORG_URN.format(org),
                    "_share_entity_urn": post,
                    ORG_COLUMN: org,
                    **share_counts(item.get("totalShareStatistics") or {}),
                }


class MappingStream(LinkedInStream):
    """Fivetran's dbt package's link tables (Page -> post, post -> its statistics row)."""

    shares = False
    statistics = False

    def rows(self, context: dict | None) -> Iterable[dict]:
        prefix = SHARE if self.shares else UGC
        for org in self.src.organizations():
            if self.statistics:
                for item in self.src.post_statistics(org):
                    post = str(item.get("share") or item.get("ugcPost") or "")
                    if post.startswith(prefix):
                        yield {"share_statistic_id": fid("share_statistic", org, post), **self.post(post), ORG_COLUMN: org}
            else:
                for post in self.src.timeframe_posts(org):
                    urn = str(post.get("id") or "")
                    if urn.startswith(prefix):
                        yield {**self.post(urn), ORG_COLUMN: org}

    def post(self, urn: str) -> dict:
        return {"share_id": as_int(urn)} if self.shares else {"ugc_post_id": urn}


class MediaStream(LinkedInStream):
    kind = ""

    def rows(self, context: dict | None) -> Iterable[dict]:
        for item in self.src.media(self.kind):
            ratio = item.get("aspectRatio") or {}
            yield {
                "id": item.get("id"),
                ORG_COLUMN: item.get("_organization_id"),
                "alt_text": item.get("altText"),
                "aspect_ratio_height": item.get("aspectRatioHeight", ratio.get("heightAspect")),
                "aspect_ratio_width": item.get("aspectRatioWidth", ratio.get("widthAspect")),
                "captions": as_json(item.get("captions")),
                "download_url": item.get("downloadUrl"),
                "download_url_expires_at": ms_to_iso(item.get("downloadUrlExpiresAt")),
                "duration": item.get("duration"),
                "owner": item.get("owner"),
                "processing_failure_reason": item.get("processingFailureReason"),
                "status": item.get("status"),
                "thumbnail": item.get("thumbnail"),
            }


# --- lookups ------------------------------------------------------------------------------------------


class LookupStream(LinkedInStream):
    """Standardized data (/v2), whole each run. A lookup LinkedIn refuses is left empty (logged):
    the Page's own tables still sync."""

    def rows(self, context: dict | None) -> Iterable[dict]:
        try:
            yield from self.lookup()
        except APIError as exc:
            log.warning("%s lookup not available (HTTP %s); left empty", self.name, exc.status)

    def lookup(self) -> Iterable[dict]:
        return []

    def referenced(self, columns: tuple[str, ...], posts_field: str | None = None) -> list[str]:
        """Ids this run's breakdown rows (and, when already read, post targets) refer to."""
        found: list[str] = []
        for org in self.src.organizations():
            for table, (listed, field, column) in {**FOLLOWER_FACETS, **PAGE_FACETS}.items():
                if column not in columns:
                    continue
                answer = self.src.follower_lifetime(org) if table.startswith("followers") else self.src.page_lifetime(org)
                found += [digits(i.get(field)) for i in answer.get(listed) or [] if isinstance(i, dict)]
            if posts_field:
                posts = self.src.cached_only(("posts", org)) or []
                for post in posts:
                    for entity in (post.get("distribution") or {}).get("targetEntities") or []:
                        found += [digits(v) for v in entity.get(posts_field) or []]
        return sorted({f for f in found if f}, key=int)


class GeoStream(LookupStream):
    name = "geo"

    def lookup(self) -> Iterable[dict]:
        ids = self.referenced(("geo", "geo_id"), "locations")
        details = self.src.organization_details()
        for org in self.src.organizations():
            ids += [digits(loc.get("geoLocation")) for loc in (details.get(org) or {}).get("locations") or []]
        ids = sorted({i for i in ids if i}, key=int)
        for key, value in self.src.batch_get("geo", ids, "list").items():
            yield {"id": int(key), "value": localized_name(value.get("defaultLocalizedName"))}


class AllOfStream(LookupStream):
    path = ""

    def lookup(self) -> Iterable[dict]:
        for item in self.src.all_of(self.path):
            yield {"id": as_int(item.get("id") or item.get("$URN")), "name": localized_name(item.get("name"))}


class FunctionStream(AllOfStream):
    name = "function"
    path = "functions"


class SeniorityStream(AllOfStream):
    name = "seniority"
    path = "seniorities"


class IndustryStream(LookupStream):
    name = "industry"

    def lookup(self) -> Iterable[dict]:
        ids = self.referenced(("industry_id",), "industries")
        details = self.src.organization_details()
        for org in self.src.organizations():
            o = details.get(org) or {}
            ids += [digits(i) for i in o.get("industriesV2") or o.get("industries") or []]
        ids = sorted({i for i in ids if i}, key=int)
        for key, value in self.src.batch_get("industries", ids, "repeat").items():
            yield {"id": int(key), "name": localized_name(value.get("name"))}


# --- the list, in sync order (lookups last: they read what the others found) --------------------


def _streams() -> list[type]:
    out: list[type] = [
        OrganizationStream,
        OrganizationLocationsStream,
        OrganizationGroupsStream,
        OrganizationAlternativeNamesStream,
        OrganizationLocalizedSpecialtiesStream,
        OrganizationIndustriesStream,
    ]
    out += [stream(n, NoLongerServedStream) for n in ("brand", "brand_alternative_names", "brand_industries", "brand_localized_specialties")]
    out += [stream(n, FollowersByStream) for n in FOLLOWER_FACETS]
    out += [stream(n, NoLongerServedStream) for n in ("followers_by_country", "followers_by_region")]
    out += [stream(n, PageStatisticByStream) for n in PAGE_FACETS]
    out += [stream(n, NoLongerServedStream) for n in ("page_statistic_by_country", "page_statistic_by_region")]
    out += [TotalPageStatisticStream, TotalShareStatisticStream, TotalFollowerStatisticStream]
    out += [TimeBoundFollowerStatisticStream, TimeBoundPageStatisticStream, TimeBoundShareStatisticStream]
    out += [UgcPostHistoryStream, ShareHistoryStream]
    for prefix, shares in (("post", False), ("share", True)):
        out.append(stream(f"{prefix}_content", ContentStream, shares=shares))
        out.append(stream(f"{prefix}_content_poll_option", PollOptionStream, shares=shares))
        out.append(stream(f"{prefix}_carousel_card", CarouselCardStream, shares=shares))
        out.append(stream(f"{prefix}_multi_image", MultiImageStream, shares=shares))
        for target in ("industries", "interface_locales", "job_functions", "locations", "seniorities", "staff_count_ranges"):
            out.append(stream(f"{prefix}_distribution_target_{target}", TargetStream, shares=shares, target=target))
    out += [ShareStatisticStream]
    out += [stream("image", MediaStream, kind="images"), stream("video", MediaStream, kind="videos"), stream("document", MediaStream, kind="documents")]
    out += [TimeBoundVideoAnalyticsStream]
    out += [
        stream("organization_ugc_post", MappingStream),
        stream("organization_share", MappingStream, shares=True),
        stream("ugc_post_share_statistic", MappingStream, statistics=True),
        stream("share_share_statistic", MappingStream, shares=True, statistics=True),
    ]
    out += [GeoStream, stream("country", NoLongerServedStream), stream("region", NoLongerServedStream), FunctionStream, IndustryStream, SeniorityStream]
    return out


STREAMS = _streams()

__all__ = ["NO_LONGER_SERVED", "STREAMS"]
