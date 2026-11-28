"""LinkedIn Company Pages tap class."""

from __future__ import annotations

import copy
import logging
from typing import Any

from singer_sdk import Tap
from singer_sdk import typing as th

from tap_linkedin_pages import streams
from tap_linkedin_pages.client import LINKEDIN_VERSION, USER_AGENT, AccessLost, LinkedInClient
from tap_linkedin_pages.source import Source

log = logging.getLogger("tap-linkedin-pages")


class TapLinkedInPages(Tap):
    """LinkedIn Company Pages: the Pages, their posts and their follower, page and share statistics."""

    name = "tap-linkedin-pages"

    config_jsonschema = th.PropertiesList(
        th.Property("client_id", th.StringType, secret=True, description="The LinkedIn app's client id (to refresh the token)."),
        th.Property("client_secret", th.StringType, secret=True, description="The LinkedIn app's client secret."),
        th.Property("refresh_token", th.StringType, secret=True, description="The member's refresh token."),
        th.Property("access_token", th.StringType, secret=True, description="Used as is instead of refreshing, when given."),
        th.Property(
            "organization_ids",
            th.ArrayType(th.StringType),
            description="Pages to sync (numeric ids, or urn:li:organization:<id>); the member must be an ADMINISTRATOR of each. "
            "Empty: every Page the member is an approved ADMINISTRATOR of.",
        ),
        th.Property("start_date", th.DateType, required=True, description="First day of a Page's daily statistics on its first sync."),
        th.Property("end_date", th.DateType, description="Last day (default today, UTC)."),
        th.Property(
            "lookback_days",
            th.IntegerType,
            default=4,
            description="Days before each daily stream's bookmark read again every run (LinkedIn restates recent days).",
        ),
        th.Property(
            "social_data_months",
            th.IntegerType,
            default=12,
            description="Posts modified within this many months have their media and statistics refreshed; a first sync reads posts this far back.",
        ),
        th.Property("api_version", th.StringType, default=LINKEDIN_VERSION, description="LinkedIn-Version header (YYYYMM)."),
        th.Property("user_agent", th.StringType, default=USER_AGENT),
        th.Property("requests_per_minute", th.IntegerType, default=120, description="Most requests a run sends per minute."),
    ).to_dict()

    def __init__(self, *args: Any, **kwargs: Any) -> None:
        self._source: Source | None = None
        super().__init__(*args, **kwargs)
        # The state the run started with: the posts walk is bounded by it, however far the
        # post streams' bookmarks move during the run.
        self._initial_state = copy.deepcopy(self.state)

    def make_client(self) -> LinkedInClient:
        rpm = self.config.get("requests_per_minute")
        return LinkedInClient(
            client_id=self.config.get("client_id"),
            client_secret=self.config.get("client_secret"),
            refresh_token=self.config.get("refresh_token"),
            access_token=self.config.get("access_token"),
            api_version=self.config.get("api_version") or LINKEDIN_VERSION,
            user_agent=self.config.get("user_agent") or USER_AGENT,
            requests_per_minute=120 if rpm is None else int(rpm),
        )

    @property
    def source(self) -> Source:
        if self._source is None:
            self._source = Source(self.make_client(), dict(self.config), self._initial_state)
        return self._source

    def discover_streams(self) -> list[streams.LinkedInStream]:
        return [cls(tap=self) for cls in streams.STREAMS]

    def load_streams(self) -> list[streams.LinkedInStream]:
        # In streams.STREAMS order, not by name (the SDK's): the lookups go last, so they name
        # the codes the Pages' other tables used.
        return self.discover_streams()

    def sync_all(self) -> None:
        try:
            # The Pages first: a Page the member no longer administers stops the run before any
            # stream writes it as empty.
            self.source.organizations()
            super().sync_all()
        except AccessLost as exc:
            log.error("%s", exc)
            raise
        finally:
            if self._source is not None:
                log.info("LinkedIn requests: %s", self._source.li.calls)


if __name__ == "__main__":
    TapLinkedInPages.cli()
