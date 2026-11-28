# tap-linkedin-pages

Singer tap for LinkedIn Company Pages, built with the Meltano Singer SDK. Its streams are
Fivetran's LinkedIn Company Pages tables, with Fivetran's column names (its schema ERD,
`connector-schema.md`), so models written for Fivetran read them. It runs on aria-runner through
aria-singer-taps (connector `linkedin_pages`).

Phase 1: every Fivetran table except `comment_history` and `social_metadata_summary`, which need
LinkedIn's Community Management API (`r_organization_social_feed`). The rest needs only the
Advertising API product's scopes: `r_organization_admin`, `rw_organization_admin`,
`r_organization_social`. The signed-in member must be an **ADMINISTRATOR** of each Page.

Every call sends `LinkedIn-Version: 202611` (one constant, `client.LINKEDIN_VERSION`) and
`X-Restli-Protocol-Version: 2.0.0`. Standardized data (functions, seniorities, industries, geo) is
read from LinkedIn's unversioned `/v2`.

## Streams

Every row of a Page's table also has `organization_id` (the Page's numeric id, as text). The
lookup tables (`geo`, `country`, `region`, `function`, `industry`, `seniority`) are not per Page.
`_fivetran_id` columns are stable hashes of the row's identity (same shape as Fivetran's).

| Streams | LinkedIn API | Key | How it syncs |
|---|---|---|---|
| `organization` | `organizations` batch get | `id` | whole per Page each run |
| `organization_locations`, `_groups`, `_alternative_names`, `_localized_specialties`, `_industries` | same | `organization_id` + the value (`_fivetran_id` for locations) | whole per Page each run |
| `followers_by_association_type`, `_function`, `_geo`, `_geo_country`, `_industry`, `_seniority`, `_staff_count_range` | `organizationalEntityFollowerStatistics` (lifetime) | `_fivetran_id` | whole per Page each run (LinkedIn's breakdowns are lifetime only, top 100 per facet) |
| `page_statistic_by_function`, `_geo`, `_geo_country`, `_industry`, `_seniority`, `_staff_count_range`, `total_page_statistic` | `organizationPageStatistics` (lifetime) | `_fivetran_id` | whole per Page each run |
| `total_share_statistic` | `organizationalEntityShareStatistics` (lifetime) | `_fivetran_id` | whole per Page each run |
| `total_follower_statistic` | `networkSizes` (`COMPANY_FOLLOWED_BY_MEMBER`) | `_fivetran_id` (Page + day) | one row per Page per run day, `day` = the run's UTC date (LinkedIn keeps no history: it starts at the first sync) |
| `time_bound_follower_statistic` | `organizationalEntityFollowerStatistics` + `timeIntervals` DAY | `_fivetran_id`, `day` | daily; per-Page bookmark on `day`, re-read `lookback_days` before it; ends 2 days ago |
| `time_bound_page_statistic` | `organizationPageStatistics` + `timeIntervals` DAY | `_fivetran_id`, `day` | daily, as above, to today |
| `time_bound_share_statistic` | `organizationalEntityShareStatistics` + `timeIntervals` DAY | `_fivetran_id`, `day` | daily, as above, to today (organic only) |
| `time_bound_video_analytics` | `videoAnalytics` (`VIDEO_VIEW`, `VIEWER`, `TIME_WATCHED`, `TIME_WATCHED_FOR_VIDEO_VIEWS`, DAY) | `_fivetran_id` (post + type), `day` | daily per video post; per-Page bookmark; LinkedIn keeps 6 months |
| `ugc_post_history`, `share_history` | `posts?q=author` (newest edit first) | `id`, `last_modified_time` | one row per version; per-Page bookmark on `last_modified_time` |
| `post_content`, `post_content_poll_option`, `post_carousel_card`, `post_multi_image` (and `share_*`) | the post's `content` | `_fivetran_id` (+ text / media id / image id) | from the versions written this run; merge on the key (latest content) |
| `post_distribution_target_*`, `share_distribution_target_*` (industries, interface_locales, job_functions, locations, seniorities, staff_count_ranges) | the post's `distribution.targetEntities` | post id, `last_modified_time` + the value | from the versions written this run |
| `share_statistic` | `organizationalEntityShareStatistics` with `shares=List(..)` / `ugcPosts=List(..)` (batches of 20) | `_fivetran_id` | lifetime per post, for posts modified within `social_data_months`; merge on the key |
| `image`, `video`, `document` | `images`, `videos`, `documents` batch get | `id` | the media of posts in the timeframe (download URLs expire); merge on the key |
| `organization_ugc_post`, `organization_share`, `ugc_post_share_statistic`, `share_share_statistic` | (derived) | both columns | not in Fivetran's ERD; read by Fivetran's `dbt_linkedin_pages` package |
| `geo` | `/v2/geo` batch get | `id` | the geos this run's rows refer to |
| `function`, `seniority` | `/v2/functions`, `/v2/seniorities` | `id` | every one |
| `industry` | `/v2/industries` batch get | `id` | the industries this run's rows refer to |

`day` columns are DATEs (Fivetran's are timestamps at midnight UTC).

**The posts walk.** `posts?q=author` is read newest edit first until a post last modified before
both the posts bookmark (the older of `ugc_post_history`'s and `share_history`'s) and the
timeframe (`social_data_months` ago). A first sync writes every post in the timeframe.

**Always empty** (offered with Fivetran's columns so models that read them still run):
`brand`, `brand_alternative_names`, `brand_industries`, `brand_localized_specialties` (LinkedIn
folded Brand pages into Showcase Pages; there is no Brands API), `followers_by_country`,
`followers_by_region`, `page_statistic_by_country`, `page_statistic_by_region` (LinkedIn replaced
them with the `_geo` and `_geo_country` breakdowns in 2024) and their lookups `country`, `region`.

**Access.** Each run first lists the member's roles (`organizationAcls?q=roleAssignee&state=APPROVED`).
A configured Page the member is not an ADMINISTRATOR of, or a 403 from a Page's statistics, stops
the run with a stderr line `LINKEDIN PAGE ACCESS LOST organization=<id>: ...`; the Page is never
synced as empty. A refresh token LinkedIn refuses fails with its `invalid_grant`.

Requests are paced (`requests_per_minute`); 429 and 5xx answers back off and retry; a 401
refreshes the token once.

## Config

| Key | |
|---|---|
| `client_id`, `client_secret`, `refresh_token` | LinkedIn OAuth (the tap refreshes at `https://www.linkedin.com/oauth/v2/accessToken`) |
| `access_token` | used as is instead of refreshing, when given |
| `organization_ids` | Pages to sync (ids or `urn:li:organization:<id>`); empty: every Page the member is an approved ADMINISTRATOR of |
| `start_date` | first day of a Page's daily statistics (required) |
| `end_date` | default today (UTC) |
| `lookback_days` | default 4 |
| `social_data_months` | default 12 |
| `api_version` | default `202611` |
| `user_agent` | default `tap-linkedin-pages` |
| `requests_per_minute` | default 120 |

## Development

```bash
uv sync
uv run pytest
```

Tests run against a fake LinkedIn answering with fixtures shaped like LinkedIn's documented
202611 responses (`tests/fixtures`).
