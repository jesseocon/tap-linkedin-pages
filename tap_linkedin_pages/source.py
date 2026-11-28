"""What the streams read from LinkedIn, fetched once per run and shared between streams.

Several Fivetran tables come from one call (the lifetime follower statistics feed nine
followers_by_* tables; one posts walk feeds the post, share, content, target, media and
statistics tables), so the calls are made here, once per Page, and cached for the run.
"""

from __future__ import annotations

import base64
import hashlib
import json
import logging
import re
import threading
from collections.abc import Iterable
from datetime import date, datetime, timedelta, timezone
from typing import Any

from tap_linkedin_pages.client import (
    REST_API,
    V2_API,
    AccessLost,
    APIError,
    LinkedInClient,
    enc,
    urn_list,
)

log = logging.getLogger("tap-linkedin-pages")

ORG_URN = "urn:li:organization:{}"
ADMINISTRATOR = "ADMINISTRATOR"
# Statistics LinkedIn keeps: 12 rolling months (share and follower statistics; page statistics are
# asked for over the same span), video analytics 6 months. Follower gains end 2 days ago.
STATS_DAYS = 364
VIDEO_DAYS = 182
FOLLOWER_LAG_DAYS = 2
# Days per statistics request (each returns a row a day).
WINDOW_DAYS = 30
BATCH = 20
VIDEO_TYPES = ("VIDEO_VIEW", "VIEWER", "TIME_WATCHED", "TIME_WATCHED_FOR_VIDEO_VIEWS")
# Streams whose bookmarks bound the posts walk.
POST_STREAMS = ("ugc_post_history", "share_history")

_DIGITS = re.compile(r"(\d+)$")
_CAMEL = re.compile(r"(?<=[a-z0-9])([A-Z])")


def snake(name: str) -> str:
    return _CAMEL.sub(r"_\1", name).lower()


def digits(value: Any) -> str | None:
    """The numeric id at the end of a URN (urn:li:organization:123 -> 123), or of an id."""
    if value is None:
        return None
    match = _DIGITS.search(str(value))
    return match.group(1) if match else None


def as_int(value: Any) -> int | None:
    found = digits(value)
    return int(found) if found is not None else None


def fid(*parts: Any) -> str:
    """A stable row id, shaped like Fivetran's _fivetran_id (base64 of a SHA-1)."""
    raw = "|".join("" if p is None else str(p) for p in parts).encode()
    return base64.b64encode(hashlib.sha1(raw).digest()).decode()  # noqa: S324 (an id, not security)


def as_json(value: Any) -> str | None:
    return None if value is None else json.dumps(value, separators=(",", ":"), sort_keys=True)


def ms_to_iso(value: Any) -> str | None:
    if value in (None, ""):
        return None
    return datetime.fromtimestamp(int(value) / 1000, tz=timezone.utc).isoformat().replace("+00:00", "Z")


def ms_to_day(value: Any) -> str:
    return datetime.fromtimestamp(int(value) / 1000, tz=timezone.utc).date().isoformat()


def day_ms(day: date) -> int:
    return int(datetime(day.year, day.month, day.day, tzinfo=timezone.utc).timestamp() * 1000)


def parse_day(value: Any) -> date:
    return date.fromisoformat(str(value)[:10])


def months_ago(today: date, months: int) -> date:
    year, month = divmod(today.year * 12 + (today.month - 1) - months, 12)
    month += 1
    day = min(today.day, [31, 29 if year % 4 == 0 and (year % 100 != 0 or year % 400 == 0) else 28, 31, 30, 31, 30, 31, 31, 30, 31, 30, 31][month - 1])
    return date(year, month, day)


def windows(first: date, last: date, size: int = WINDOW_DAYS) -> Iterable[tuple[date, date]]:
    """[first, last] in inclusive chunks of at most size days."""
    start = first
    while start <= last:
        end = min(last, start + timedelta(days=size - 1))
        yield start, end
        start = end + timedelta(days=1)


def time_intervals(first: date, last: date) -> str:
    """timeIntervals for daily rows from first to last (inclusive): the end is exclusive."""
    return f"timeIntervals=(timeRange:(start:{day_ms(first)},end:{day_ms(last + timedelta(days=1))}),timeGranularityType:DAY)"


def localized_name(value: Any) -> str | None:
    """A MultiLocaleString ({localized: {en_US: ..}}), a LocaleString ({value}) or text."""
    if isinstance(value, str):
        return value
    if not isinstance(value, dict):
        return None
    if value.get("value") is not None:
        return str(value["value"])
    localized = value.get("localized")
    if isinstance(localized, dict) and localized:
        return str(localized.get("en_US") or next(iter(localized.values())))
    return None


def utc_today() -> date:
    return datetime.now(timezone.utc).date()


class Source:
    """LinkedIn data for one run, cached per Page."""

    def __init__(self, client: LinkedInClient, config: dict[str, Any], initial_state: dict[str, Any], today: date | None = None) -> None:
        self.li = client
        self.config = config
        self.initial_state = initial_state or {}
        self.today = today or utc_today()
        self._lock = threading.RLock()
        self._cache: dict[Any, Any] = {}

    def _cached(self, key: Any, make: Any) -> Any:
        with self._lock:
            if key not in self._cache:
                self._cache[key] = make()
            return self._cache[key]

    def cached_only(self, key: Any) -> Any:
        with self._lock:
            return self._cache.get(key)

    # --- the Pages ---------------------------------------------------------------------------
    def organizations(self) -> list[str]:
        """The Pages this run syncs: organization_ids, each checked against the member's roles
        (organizationAcls), else every Page the member is an approved ADMINISTRATOR of."""
        return self._cached("organizations", self._organizations)

    def _organizations(self) -> list[str]:
        roles: dict[str, set[str]] = {}
        for acl in self.li.elements(f"{REST_API}/organizationAcls", "q=roleAssignee&state=APPROVED"):
            org = digits(acl.get("organization") or acl.get("organizationTarget"))
            if org and (acl.get("state") in (None, "APPROVED")):
                roles.setdefault(org, set()).add(str(acl.get("role") or ""))
        wanted = [d for d in (digits(x) for x in self.config.get("organization_ids") or []) if d]
        if wanted:
            for org in dict.fromkeys(wanted):
                if ADMINISTRATOR not in roles.get(org, set()):
                    held = ", ".join(sorted(r for r in roles.get(org, set()) if r)) or "none"
                    raise AccessLost(org, f"the signed-in member's approved roles on this Page: {held}")
            orgs = list(dict.fromkeys(wanted))
        else:
            orgs = sorted((o for o, r in roles.items() if ADMINISTRATOR in r), key=int)
        log.info("%s LinkedIn Pages: %s", len(orgs), ", ".join(orgs))
        return orgs

    def org_get(self, org: str, url: str, query: str, *, finder: bool = True) -> dict[str, Any]:
        """A Page's statistics call: a 403 means the member lost admin access to it."""
        try:
            return self.li.get(url, query, finder=finder)
        except APIError as exc:
            if exc.status == 403:
                raise AccessLost(org, f"LinkedIn refused {url.rsplit('/', 1)[-1]} (HTTP 403)") from exc
            raise

    # --- organizations ---------------------------------------------------------------------
    def organization_details(self) -> dict[str, dict[str, Any]]:
        return self._cached("organization_details", self._organization_details)

    def _organization_details(self) -> dict[str, dict[str, Any]]:
        orgs = self.organizations()
        found: dict[str, dict[str, Any]] = {}
        for i in range(0, len(orgs), 50):
            chunk = orgs[i : i + 50]
            body = self.li.get(f"{REST_API}/organizations", f"ids=List({','.join(chunk)})")
            for key, value in (body.get("results") or {}).items():
                if isinstance(value, dict):
                    found[digits(key) or str(key)] = value
            for key, error in (body.get("errors") or {}).items():
                log.warning("organization %s not returned: %s", key, error)
        return found

    # --- lifetime statistics ---------------------------------------------------------------
    def _first(self, org: str, endpoint: str, finder: str, extra: str = "") -> dict[str, Any]:
        urn = enc(ORG_URN.format(org))
        query = f"q={finder}&{finder}={urn}" + (f"&{extra}" if extra else "")
        body = self.org_get(org, f"{REST_API}/{endpoint}", query)
        elements = body.get("elements") or []
        return elements[0] if elements and isinstance(elements[0], dict) else {}

    def follower_lifetime(self, org: str) -> dict[str, Any]:
        return self._cached(("followers", org), lambda: self._first(org, "organizationalEntityFollowerStatistics", "organizationalEntity"))

    def page_lifetime(self, org: str) -> dict[str, Any]:
        return self._cached(("pages", org), lambda: self._first(org, "organizationPageStatistics", "organization"))

    def share_lifetime(self, org: str) -> dict[str, Any]:
        return self._cached(("shares", org), lambda: self._first(org, "organizationalEntityShareStatistics", "organizationalEntity"))

    def network_size(self, org: str) -> int | None:
        def make() -> int | None:
            body = self.org_get(
                org, f"{REST_API}/networkSizes/{enc(ORG_URN.format(org))}", "edgeType=COMPANY_FOLLOWED_BY_MEMBER", finder=False
            )
            return body.get("firstDegreeSize")

        return self._cached(("network", org), make)

    # --- daily statistics ------------------------------------------------------------------
    def end_day(self) -> date:
        end = self.config.get("end_date")
        return min(parse_day(end), self.today) if end else self.today

    def daily_range(self, bookmark: str | None, *, keep_days: int = STATS_DAYS, lag_days: int = 0) -> tuple[date, date]:
        """The days a daily stream reads: from the bookmark less lookback_days (first sync:
        start_date), never earlier than LinkedIn keeps, to end_date or today (less lag_days)."""
        first = parse_day(self.config["start_date"])
        if bookmark:
            first = max(first, parse_day(bookmark) - timedelta(days=int(self.config.get("lookback_days", 4))))
        first = max(first, self.today - timedelta(days=keep_days))
        last = min(self.end_day(), self.today - timedelta(days=lag_days))
        return first, last

    def daily(self, org: str, endpoint: str, finder: str, first: date, last: date) -> list[dict[str, Any]]:
        urn = enc(ORG_URN.format(org))
        out: list[dict[str, Any]] = []
        for start, end in windows(first, last):
            query = f"q={finder}&{finder}={urn}&{time_intervals(start, end)}"
            body = self.org_get(org, f"{REST_API}/{endpoint}", query)
            out += [e for e in body.get("elements") or [] if isinstance(e, dict)]
        return out

    # --- posts -------------------------------------------------------------------------------
    def _initial_bookmark(self, stream: str, org: str) -> str | None:
        state = (self.initial_state.get("bookmarks") or {}).get(stream) or {}
        for part in state.get("partitions") or []:
            if (part.get("context") or {}).get("organization_id") == org:
                return part.get("replication_key_value")
        return None

    def post_bookmark(self, org: str) -> int | None:
        """The posts walk's bookmark (epoch ms): the older of ugc_post_history's and share_history's
        at the start of the run, None when either has none (a first sync)."""
        values = [self._initial_bookmark(s, org) for s in POST_STREAMS]
        if any(v is None for v in values):
            return None
        return min(int(datetime.fromisoformat(str(v).replace("Z", "+00:00")).timestamp() * 1000) for v in values)

    def timeframe_ms(self) -> int:
        """Posts modified since this are in the timeframe: their media and statistics refresh."""
        return day_ms(months_ago(self.today, int(self.config.get("social_data_months", 12))))

    def posts(self, org: str) -> list[dict[str, Any]]:
        """The Page's posts (posts?q=author, newest edit first), until one modified before both
        the bookmark and the timeframe."""

        def make() -> list[dict[str, Any]]:
            bookmark = self.post_bookmark(org)
            cutoff = self.timeframe_ms() if bookmark is None else min(bookmark, self.timeframe_ms())
            query = f"author={enc(ORG_URN.format(org))}&q=author&sortBy=LAST_MODIFIED"
            out = []
            try:
                for post in self.li.elements(f"{REST_API}/posts", query):
                    modified = post.get("lastModifiedAt") or post.get("createdAt") or 0
                    if int(modified) < cutoff:
                        break
                    out.append(post)
            except APIError as exc:
                if exc.status == 403:
                    raise AccessLost(org, "LinkedIn refused posts (HTTP 403)") from exc
                raise
            log.info("organization %s: %s posts modified since %s", org, len(out), ms_to_iso(cutoff))
            return out

        return self._cached(("posts", org), make)

    def new_posts(self, org: str) -> list[dict[str, Any]]:
        """Post versions to write: every walked post on a first sync, else those modified at or
        after the bookmark."""
        bookmark = self.post_bookmark(org)
        posts = self.posts(org)
        if bookmark is None:
            return posts
        return [p for p in posts if int(p.get("lastModifiedAt") or 0) >= bookmark]

    def timeframe_posts(self, org: str) -> list[dict[str, Any]]:
        frame = self.timeframe_ms()
        return [p for p in self.posts(org) if int(p.get("lastModifiedAt") or p.get("createdAt") or 0) >= frame]

    def post_statistics(self, org: str) -> list[dict[str, Any]]:
        """Lifetime statistics of each post in the timeframe (batched shares= / ugcPosts=)."""

        def make() -> list[dict[str, Any]]:
            urns = [str(p["id"]) for p in self.timeframe_posts(org) if p.get("id")]
            shares = [u for u in urns if u.startswith("urn:li:share:")]
            ugc = [u for u in urns if u.startswith("urn:li:ugcPost:")]
            base = f"q=organizationalEntity&organizationalEntity={enc(ORG_URN.format(org))}"
            out: list[dict[str, Any]] = []
            for key, group in (("shares", shares), ("ugcPosts", ugc)):
                for i in range(0, len(group), BATCH):
                    body = self.org_get(org, f"{REST_API}/organizationalEntityShareStatistics", f"{base}&{key}={urn_list(group[i : i + BATCH])}")
                    out += [e for e in body.get("elements") or [] if isinstance(e, dict)]
            return out

        return self._cached(("post_statistics", org), make)

    # --- media -------------------------------------------------------------------------------
    def media_urns(self, org: str) -> list[str]:
        found: list[str] = []
        for post in self.timeframe_posts(org):
            content = post.get("content") or {}
            found.append((content.get("media") or {}).get("id"))
            found.append((content.get("article") or {}).get("thumbnail"))
            found += [i.get("id") for i in (content.get("multiImage") or {}).get("images") or [] if isinstance(i, dict)]
            found += [((c.get("media") or {}).get("id")) for c in (content.get("carousel") or {}).get("cards") or [] if isinstance(c, dict)]
        return list(dict.fromkeys(u for u in found if isinstance(u, str) and u.startswith("urn:li:")))

    def media(self, kind: str) -> list[dict[str, Any]]:
        """images, videos or documents of the timeframe's posts (batch get), each with its Page."""

        def make() -> list[dict[str, Any]]:
            prefix = {"images": "urn:li:image:", "videos": "urn:li:video:", "documents": "urn:li:document:"}[kind]
            out: list[dict[str, Any]] = []
            for org in self.organizations():
                urns = [u for u in self.media_urns(org) if u.startswith(prefix)]
                for i in range(0, len(urns), BATCH):
                    try:
                        body = self.li.get(f"{REST_API}/{kind}", f"ids={urn_list(urns[i : i + BATCH])}")
                    except APIError as exc:
                        if exc.status in (400, 403, 404):
                            log.warning("%s of organization %s not readable (HTTP %s); skipped", kind, org, exc.status)
                            continue
                        raise
                    for urn, value in (body.get("results") or {}).items():
                        if isinstance(value, dict):
                            out.append({**value, "id": value.get("id") or urn, "_organization_id": org})
            return out

        return self._cached(("media", kind), make)

    # --- video analytics -----------------------------------------------------------------------
    def video_posts(self, org: str) -> list[str]:
        return [
            str(p["id"])
            for p in self.posts(org)
            if str(((p.get("content") or {}).get("media") or {}).get("id") or "").startswith("urn:li:video:")
        ]

    def video_analytics(self, org: str, first: date, last: date) -> list[dict[str, Any]]:
        out: list[dict[str, Any]] = []
        time_range = f"timeRange=(start:{day_ms(first)},end:{day_ms(last + timedelta(days=1))})"
        for post in self.video_posts(org):
            for kind in VIDEO_TYPES:
                query = f"q=entity&entity={enc(post)}&type={kind}&aggregation=DAY&{time_range}"
                try:
                    out += list(self.li.elements(f"{REST_API}/videoAnalytics", query))
                except APIError as exc:
                    if exc.status in (400, 404):
                        log.warning("videoAnalytics %s for %s not available (HTTP %s); skipped", kind, post, exc.status)
                        continue
                    if exc.status == 403:
                        raise AccessLost(org, "LinkedIn refused videoAnalytics (HTTP 403)") from exc
                    raise
        return out

    # --- standardized data ---------------------------------------------------------------------
    def all_of(self, path: str) -> list[dict[str, Any]]:
        return self._cached(("all", path), lambda: list(self.li.elements(f"{V2_API}/{path}", "", finder=False)))

    def batch_get(self, path: str, ids: list[str], style: str) -> dict[str, dict[str, Any]]:
        """/v2 batch get: style "list" (ids=List(1,2), what /v2/industries and /v2/geo take) or "repeat" (ids=1&ids=2)."""
        found: dict[str, dict[str, Any]] = {}
        for i in range(0, len(ids), 50):
            chunk = ids[i : i + 50]
            query = f"ids=List({','.join(chunk)})" if style == "list" else "&".join(f"ids={c}" for c in chunk)
            body = self.li.get(f"{V2_API}/{path}", query)
            for key, value in (body.get("results") or {}).items():
                if isinstance(value, dict):
                    found[digits(key) or str(key)] = value
        return found
