"""The tap against a fake LinkedIn answering with recorded-shape fixtures (tests/fixtures, shaped
like LinkedIn's documented 202611 responses): the requests it makes, the rows and the state."""

from __future__ import annotations

import json
from datetime import date
from pathlib import Path
from typing import Any
from urllib.parse import unquote, urlparse

import pytest

from tap_linkedin_pages import client as client_mod
from tap_linkedin_pages import source as source_mod
from tap_linkedin_pages.client import ACCESS_LOST_MARKER, AccessLost, LinkedInClient
from tap_linkedin_pages.streams import NO_LONGER_SERVED, STREAMS
from tap_linkedin_pages.tap import TapLinkedInPages

FIXTURES = Path(__file__).parent / "fixtures"
TODAY = date(2026, 11, 27)
CONFIG = {
    "client_id": "cid",
    "client_secret": "csecret",
    "refresh_token": "rtoken",
    "start_date": "2026-11-20",
    "requests_per_minute": 0,
}


def fixture(name: str) -> Any:
    return json.loads((FIXTURES / f"{name}.json").read_text())


class Response:
    def __init__(self, status: int, body: Any) -> None:
        self.status_code = status
        self._body = body
        self.content = json.dumps(body).encode()
        self.text = self.content.decode()

    def json(self) -> Any:
        return self._body


class FakeLinkedIn:
    """LinkedIn for member abc: ADMINISTRATOR of Page 1001, ANALYST of 1002."""

    def __init__(self) -> None:
        self.calls: list[str] = []
        self.headers: list[dict] = []
        self.token_posts = 0
        self.fail_once: dict[str, int] = {}
        self.forbidden: set[str] = set()

    def post(self, url: str, data: dict, timeout: int) -> Response:
        assert url == client_mod.TOKEN_URL
        assert data == {"client_id": "cid", "client_secret": "csecret", "refresh_token": "rtoken", "grant_type": "refresh_token"}
        self.token_posts += 1
        return Response(200, {"access_token": f"at{self.token_posts}", "expires_in": 5183999})

    def get(self, url: str, headers: dict, timeout: int) -> Response:
        assert headers["Authorization"].startswith("Bearer at")
        assert headers["X-Restli-Protocol-Version"] == "2.0.0"
        self.calls.append(url)
        self.headers.append(headers)
        parsed = urlparse(url)
        path, query = parsed.path, unquote(parsed.query)
        if path.startswith("/rest/"):
            assert headers["LinkedIn-Version"] == "202611"
        if self.fail_once.get(path):
            self.fail_once[path] -= 1
            return Response(429, {"status": 429, "message": "Resource level throttle limit"})
        if path in self.forbidden:
            return Response(403, {"status": 403, "serviceErrorCode": 100, "message": "Not enough permissions"})
        if path == "/rest/organizationAcls":
            assert "q=roleAssignee" in query and "state=APPROVED" in query
            return Response(200, fixture("organization_acls"))
        if path == "/rest/organizations":
            assert query == "ids=List(1001)"
            return Response(200, fixture("organizations"))
        if path == "/rest/organizationalEntityFollowerStatistics":
            return Response(200, fixture("follower_daily" if "timeIntervals" in query else "follower_lifetime"))
        if path == "/rest/organizationPageStatistics":
            assert "organization=urn:li:organization:1001" in query
            return Response(200, fixture("page_daily" if "timeIntervals" in query else "page_lifetime"))
        if path == "/rest/organizationalEntityShareStatistics":
            if "ugcPosts=List(" in query or "shares=List(" in query:
                body = fixture("post_statistics")
                wanted = "share" if "shares=List(" in query else "ugcPost"
                return Response(200, {**body, "elements": [e for e in body["elements"] if wanted in e]})
            return Response(200, fixture("share_daily" if "timeIntervals" in query else "share_lifetime"))
        if path.startswith("/rest/networkSizes/"):
            assert unquote(path).endswith("urn:li:organization:1001") and "edgeType=COMPANY_FOLLOWED_BY_MEMBER" in query
            return Response(200, fixture("network_size"))
        if path == "/rest/posts":
            assert headers.get("X-RestLi-Method") == "FINDER" and "q=author" in query and "sortBy=LAST_MODIFIED" in query
            return Response(200, fixture("posts"))
        if path in ("/rest/images", "/rest/videos"):
            return Response(200, fixture(path.rsplit("/", 1)[-1]))
        if path == "/rest/videoAnalytics":
            if "type=VIDEO_VIEW" in query:
                return Response(200, fixture("video_analytics"))
            if "type=TIME_WATCHED&" in query:
                return Response(400, {"status": 400, "message": "aggregation not supported"})
            return Response(200, {"elements": [], "paging": {"count": 100, "start": 0}})
        if path in ("/v2/functions", "/v2/seniorities"):
            return Response(200, fixture(path.rsplit("/", 1)[-1]))
        if path == "/v2/industries":
            assert query == "ids=List(31)"  # LinkedIn answers 400 to ids=31&ids=32 (checked live 2026-11-27)
            return Response(200, fixture("industries"))
        if path == "/v2/geo":
            assert query == "ids=List(90000064,103644278)"
            return Response(200, fixture("geo"))
        raise AssertionError(f"unexpected GET {url}")


def run(monkeypatch, capsys, fake: FakeLinkedIn, config: dict | None = None, state: dict | None = None) -> list[dict]:
    def make_client(self):  # noqa: ANN001, ANN202
        c = self.config
        return LinkedInClient(
            client_id=c.get("client_id"), client_secret=c.get("client_secret"), refresh_token=c.get("refresh_token"),
            access_token=c.get("access_token"), requests_per_minute=0, session=fake, sleep=lambda s: None,
        )

    monkeypatch.setattr(TapLinkedInPages, "make_client", make_client)
    monkeypatch.setattr(source_mod, "utc_today", lambda: TODAY)
    tap = TapLinkedInPages(config={**CONFIG, **(config or {})}, state=state or {}, setup_mapper=True)
    tap.sync_all()
    return [json.loads(line) for line in capsys.readouterr().out.splitlines() if line.startswith("{")]


def records(messages: list[dict], stream: str) -> list[dict]:
    return [m["record"] for m in messages if m["type"] == "RECORD" and m["stream"] == stream]


def last_state(messages: list[dict]) -> dict:
    return [m for m in messages if m["type"] == "STATE"][-1]["value"]


def bookmark(state: dict, stream: str, org: str = "1001") -> Any:
    parts = state["bookmarks"][stream]["partitions"]
    return next(p["replication_key_value"] for p in parts if p["context"]["organization_id"] == org)


def test_full_first_sync(monkeypatch, capsys):
    fake = FakeLinkedIn()
    fake.fail_once["/rest/organizationalEntityShareStatistics"] = 1
    messages = run(monkeypatch, capsys, fake)

    # Every row of a Page's table names the Page; nothing for 1002 (not an admin of it).
    org_rows = [m["record"] for m in messages if m["type"] == "RECORD" and m["stream"] not in ("geo", "function", "industry", "seniority")]
    assert org_rows and {r["organization_id"] for r in org_rows} == {"1001"}

    org = records(messages, "organization")[0]
    assert org["id"] == 1001 and org["localized_name"] == "Acme Hotels" and org["vanity_name"] == "acme-hotels"
    assert org["logo_v_2_original"] == "urn:li:digitalmediaAsset:C4D0BAQ" and org["logo_v_2_crop_info_width"] == 400
    assert org["name_localized"] == '{"en_US":"Acme Hotels"}' and org["name_preferred_locale_country"] == "US"
    assert org["founded_on_year"] == 1999 and org["staff_count_range"] == "SIZE_51_TO_200"
    loc = records(messages, "organization_locations")[0]
    assert loc["geo_location"] == 103644278 and loc["address_city"] == "Austin" and loc["address_line_1"] == "1 Main St"
    assert records(messages, "organization_industries") == [{"industry_id": 31, "organization_id": "1001"}]
    assert {r["specialty"] for r in records(messages, "organization_localized_specialties")} == {"Hospitality", "Revenue management"}
    assert records(messages, "organization_groups") == [{"group_urn": "urn:li:group:777", "organization_id": "1001"}]
    assert records(messages, "organization_alternative_names")[0]["name"] == "Hôtels Acme"

    by_assoc = records(messages, "followers_by_association_type")
    assert {(r["association_type"], r["follower_counts_organic_follower_count"]) for r in by_assoc} == {("EMPLOYEE", 5), (None, 900)}
    assert by_assoc[0]["_organization_entity_urn"] == "urn:li:organization:1001"
    assert records(messages, "followers_by_seniority")[0]["seniority_id"] == 4
    assert records(messages, "followers_by_geo_country")[0]["geo"] == "103644278"
    assert records(messages, "page_statistic_by_industry")[0]["industry_id"] == 31
    assert records(messages, "page_statistic_by_geo")[0]["geo_id"] == "90000064"
    assert records(messages, "page_statistic_by_staff_count_range")[0]["all_page_views"] == 7

    total_page = records(messages, "total_page_statistic")[0]
    assert total_page["all_page_views"] == 120 and total_page["mobile_about_page_views"] == 3
    assert total_page["careers_page_jobs_clicks"] == 4 and total_page["mobile_careers_page_jobs_clicks"] == 2
    total_share = records(messages, "total_share_statistic")[0]
    assert total_share["unique_impressions_count"] == 800 and total_share["engagement"] == 0.031
    assert records(messages, "total_follower_statistic")[0] | {"_fivetran_id": None} == {
        "_fivetran_id": None, "_organization_entity_urn": "urn:li:organization:1001", "day": "2026-11-27",
        "first_degree_size": 1234, "organization_id": "1001",
    }

    # Daily: from start_date (the first sync), a DATE day column, followers ending 2 days ago.
    follower_days = records(messages, "time_bound_follower_statistic")
    assert [r["day"] for r in follower_days] == ["2026-11-24", "2026-11-25"]
    assert follower_days[0]["follower_gains_organic_follower_gain"] == 3
    follower_q = unquote(next(u for u in fake.calls if "FollowerStatistics" in u and "timeIntervals" in u))
    assert f"start:{source_mod.day_ms(date(2026, 11, 20))}" in follower_q and f"end:{source_mod.day_ms(date(2026, 11, 26))}" in follower_q
    page_days = records(messages, "time_bound_page_statistic")
    assert page_days[0]["all_page_views"] == 12 and page_days[0]["all_unique_page_views"] == 9
    assert page_days[0]["desktop_about_unique_page_views"] == 2
    assert records(messages, "time_bound_share_statistic")[0]["share_mentions_count"] == 0

    # Posts: walked newest first, stopped at the one older than social_data_months.
    ugc = records(messages, "ugc_post_history")
    assert [r["id"] for r in ugc] == ["urn:li:ugcPost:7200000000000000003", "urn:li:ugcPost:7300000000000000001"]
    assert ugc[1]["last_modified_time"] == "2026-11-20T00:00:00Z" and ugc[1]["lifecycle_state_info_is_edited_by_author"] is True
    assert ugc[1]["distribution_external_distribution_channels"] == "[]" and ugc[1]["ad_context_is_dsc"] is False
    shares = records(messages, "share_history")
    assert [r["id"] for r in shares] == [7290000000000000002]
    assert records(messages, "post_content")[0]["type"] in ("media", "carousel")
    poll = records(messages, "share_content")[0]
    assert poll["type"] == "poll" and poll["share_id"] == 7290000000000000002 and poll["poll_unique_voters_count"] == 10
    assert {o["text"] for o in records(messages, "share_content_poll_option")} == {"Pool", "Gym"}
    assert records(messages, "post_carousel_card")[0]["media_id"] == "urn:li:image:C4E10AQ"
    targets = records(messages, "post_distribution_target_seniorities")
    assert targets == [{"last_modified_time": "2026-11-20T00:00:00Z", "post_id": "urn:li:ugcPost:7300000000000000001", "seniority_id": 4, "organization_id": "1001"}]
    assert records(messages, "post_distribution_target_interface_locales")[0]["language"] == "en"
    assert records(messages, "post_distribution_target_locations")[0]["location"] == "urn:li:geo:103644278"

    stats = records(messages, "share_statistic")
    assert {r["_share_entity_urn"] for r in stats} == {"urn:li:ugcPost:7300000000000000001", "urn:li:share:7290000000000000002"}
    stat_ids = {r["_share_entity_urn"]: r["_fivetran_id"] for r in stats}
    assert records(messages, "ugc_post_share_statistic") == [
        {"share_statistic_id": stat_ids["urn:li:ugcPost:7300000000000000001"], "ugc_post_id": "urn:li:ugcPost:7300000000000000001", "organization_id": "1001"}
    ]
    assert {r["ugc_post_id"] for r in records(messages, "organization_ugc_post")} == {"urn:li:ugcPost:7300000000000000001", "urn:li:ugcPost:7200000000000000003"}
    assert records(messages, "share_share_statistic")[0]["share_id"] == 7290000000000000002

    assert records(messages, "video")[0]["duration"] == 42000 and records(messages, "video")[0]["download_url_expires_at"] == "2026-12-01T00:00:00Z"
    assert records(messages, "image")[0]["id"] == "urn:li:image:C4E10AQ"
    assert records(messages, "document") == []
    views = records(messages, "time_bound_video_analytics")
    assert views == [{**views[0], "day": "2026-11-25", "entity": "urn:li:ugcPost:7300000000000000001", "statistics_type": "VIDEO_VIEW", "value": 31}]

    # Lookups name the codes the Page's tables used.
    assert {r["id"]: r["value"] for r in records(messages, "geo")} == {103644278: "United States", 90000064: "Austin, Texas Metropolitan Area"}
    assert records(messages, "function") == [{"id": 12, "name": "Marketing"}]
    assert records(messages, "seniority") == [{"id": 4, "name": "Senior"}]
    assert records(messages, "industry") == [{"id": 31, "name": "Hospitality"}]
    for name in NO_LONGER_SERVED:
        assert records(messages, name) == []

    state = last_state(messages)
    assert bookmark(state, "time_bound_follower_statistic") == "2026-11-25"
    assert bookmark(state, "ugc_post_history") == "2026-11-20T00:00:00Z"
    assert fake.token_posts == 1


def test_incremental_lookback_and_posts_bookmark(monkeypatch, capsys):
    fake = FakeLinkedIn()
    state = {"bookmarks": {
        "time_bound_page_statistic": {"partitions": [{"context": {"organization_id": "1001"}, "replication_key": "day", "replication_key_value": "2026-11-25"}]},
        "ugc_post_history": {"partitions": [{"context": {"organization_id": "1001"}, "replication_key": "last_modified_time", "replication_key_value": "2026-11-15T00:00:00Z"}]},
        "share_history": {"partitions": [{"context": {"organization_id": "1001"}, "replication_key": "last_modified_time", "replication_key_value": "2026-11-15T00:00:00Z"}]},
    }}
    messages = run(monkeypatch, capsys, fake, {"start_date": "2025-01-01", "lookback_days": 3}, state)
    page_q = unquote(next(u for u in fake.calls if "organizationPageStatistics" in u and "timeIntervals" in u))
    assert f"start:{source_mod.day_ms(date(2026, 11, 22))}" in page_q
    # No bookmark: from start_date, but never earlier than LinkedIn keeps (12 months).
    share_q = unquote(next(u for u in fake.calls if "ShareStatistics" in u and "timeIntervals" in u))
    assert f"start:{source_mod.day_ms(date(2025, 11, 28))}" in share_q
    # Only post versions modified since the bookmark are written; statistics still cover the timeframe.
    assert [r["id"] for r in records(messages, "ugc_post_history")] == ["urn:li:ugcPost:7300000000000000001"]
    assert records(messages, "share_history") == [] and records(messages, "share_content") == []
    assert len(records(messages, "share_statistic")) == 2


def test_access_lost_for_a_page_the_member_does_not_administer(monkeypatch, capsys, caplog):
    fake = FakeLinkedIn()
    with pytest.raises(AccessLost) as exc:
        run(monkeypatch, capsys, fake, {"organization_ids": ["urn:li:organization:1001", "1002"]})
    assert f"{ACCESS_LOST_MARKER} organization=1002" in str(exc.value) and "ANALYST" in str(exc.value)
    assert "invalid_grant" not in str(exc.value)
    assert any(f"{ACCESS_LOST_MARKER} organization=1002" in r.message for r in caplog.records)
    # Nothing was synced before the check.
    assert not [u for u in fake.calls if "organizationAcls" not in u]


def test_403_on_statistics_is_access_lost(monkeypatch, capsys):
    fake = FakeLinkedIn()
    fake.forbidden.add("/rest/organizationalEntityFollowerStatistics")
    with pytest.raises(AccessLost, match=f"{ACCESS_LOST_MARKER} organization=1001"):
        run(monkeypatch, capsys, fake, {"organization_ids": ["1001"]})


def test_revoked_refresh_token(monkeypatch, capsys):
    class Revoked(FakeLinkedIn):
        def post(self, url, data, timeout):  # noqa: ANN001, ANN202
            return Response(400, {"error": "invalid_grant", "error_description": "The provided authorization grant is invalid"})

    with pytest.raises(client_mod.AuthError, match="invalid_grant"):
        run(monkeypatch, capsys, Revoked())


def test_401_refreshes_once_and_access_token_is_used_as_is():
    class Expired(FakeLinkedIn):
        first = True

        def get(self, url, headers, timeout):  # noqa: ANN001, ANN202
            if self.first:
                self.first = False
                return Response(401, {"status": 401, "message": "Expired access token"})
            return super().get(url, headers, timeout)

    fake = Expired()
    li = LinkedInClient(client_id="cid", client_secret="csecret", refresh_token="rtoken", requests_per_minute=0, session=fake, sleep=lambda s: None)
    assert li.get(f"{client_mod.REST_API}/networkSizes/urn%3Ali%3Aorganization%3A1001", "edgeType=COMPANY_FOLLOWED_BY_MEMBER") == {"firstDegreeSize": 1234}
    assert fake.token_posts == 2

    plain = FakeLinkedIn()
    li = LinkedInClient(access_token="at-given", requests_per_minute=0, session=plain)
    plain.get = lambda url, headers, timeout: Response(200, {"ok": headers["Authorization"]})  # type: ignore[method-assign]
    assert li.get(f"{client_mod.V2_API}/functions") == {"ok": "Bearer at-given"} and plain.token_posts == 0


def test_retries_and_paging():
    sleeps: list[float] = []

    class Paged(FakeLinkedIn):
        def get(self, url, headers, timeout):  # noqa: ANN001, ANN202
            self.calls.append(url)
            if len(self.calls) == 1:
                return Response(503, {"message": "Service unavailable"})
            start = int(url.split("start=")[1].split("&")[0])
            items = [{"n": i} for i in range(start, min(start + 2, 5))]
            return Response(200, {"elements": items, "paging": {"start": start, "count": 2, "total": 5}})

    fake = Paged()
    li = LinkedInClient(client_id="cid", client_secret="csecret", refresh_token="rtoken", requests_per_minute=0, session=fake, sleep=sleeps.append)
    assert [e["n"] for e in li.elements(f"{client_mod.REST_API}/organizationAcls", "q=roleAssignee", count=2)] == [0, 1, 2, 3, 4]
    assert len(sleeps) == 1 and len(fake.calls) == 4


def test_pace_spreads_requests(monkeypatch):
    clock = [100.0]
    slept: list[float] = []
    monkeypatch.setattr(client_mod.time, "monotonic", lambda: clock[0])
    monkeypatch.setattr(client_mod.time, "sleep", slept.append)
    pace = client_mod.Pace(120)
    for _ in range(3):
        pace.wait()
    assert slept == [0.5, 1.0]


def test_helpers():
    assert source_mod.months_ago(date(2026, 3, 31), 1) == date(2026, 2, 28)
    assert list(source_mod.windows(date(2026, 1, 1), date(2026, 2, 5), 30)) == [(date(2026, 1, 1), date(2026, 1, 30)), (date(2026, 1, 31), date(2026, 2, 5))]
    assert client_mod.urn_list(["urn:li:share:1", "urn:li:ugcPost:2"]) == "List(urn%3Ali%3Ashare%3A1,urn%3Ali%3AugcPost%3A2)"
    assert source_mod.fid("a", 1) == source_mod.fid("a", 1) != source_mod.fid("a", 2)


def test_discover_needs_no_api():
    tap = TapLinkedInPages(config=CONFIG, setup_mapper=False)
    streams = {s["tap_stream_id"]: s for s in tap.catalog_dict["streams"]}
    assert len(streams) == len(STREAMS) == 70
    assert "comment_history" not in streams and "social_metadata_summary" not in streams
    assert streams["ugc_post_history"]["key_properties"] == ["id", "last_modified_time"]
    assert streams["time_bound_page_statistic"]["replication_key"] == "day"
    props = streams["time_bound_page_statistic"]["schema"]["properties"]
    assert props["day"]["format"] == "date" and "organization_id" in props
    assert "organization_id" not in streams["geo"]["schema"]["properties"]
