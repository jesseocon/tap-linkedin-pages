"""LinkedIn Marketing API calls: one OAuth token, paced and retried, safe across threads.

Every versioned endpoint (https://api.linkedin.com/rest/...) gets the LinkedIn-Version and
X-Restli-Protocol-Version headers. Standardized data (functions, seniorities, industries, geo) is
only served unversioned, under /v2. LinkedIn's limits are per app and per member per day; it
publishes no numbers, so requests are paced (requests_per_minute) and a 429 backs off and retries.

Query strings are built here, not by requests: Rest.li 2.0 syntax (List(...), (start:..,end:..))
must reach LinkedIn with its brackets, colons and commas as they are, and only the values inside
(URNs) encoded.
"""

from __future__ import annotations

import logging
import random
import threading
import time
from collections.abc import Iterator
from typing import Any
from urllib.parse import quote, urlparse

import requests

TOKEN_URL = "https://www.linkedin.com/oauth/v2/accessToken"
REST_API = "https://api.linkedin.com/rest"
V2_API = "https://api.linkedin.com/v2"
# The Marketing API version every call sends (202601 is sunset on 2027-01-15).
LINKEDIN_VERSION = "202611"
USER_AGENT = "tap-linkedin-pages"

RETRY_STATUS = {429, 500, 502, 503, 504}
MAX_TRIES = 8
MAX_BACKOFF = 120.0

# The stderr marker the connector reads when a Page can no longer be synced by this sign-in.
ACCESS_LOST_MARKER = "LINKEDIN PAGE ACCESS LOST"

log = logging.getLogger("tap-linkedin-pages")


class AuthError(RuntimeError):
    """LinkedIn refused the sign-in itself (the refresh token was revoked or expired)."""


class APIError(RuntimeError):
    def __init__(self, status: int, message: str, url: str) -> None:
        self.status = status
        super().__init__(f"HTTP {status} from {urlparse(url).netloc}{urlparse(url).path}: {message}")


class AccessLost(RuntimeError):
    """The member is no longer an ADMINISTRATOR of a Page the run must sync."""

    def __init__(self, organization_id: str, why: str) -> None:
        self.organization_id = organization_id
        super().__init__(
            f"{ACCESS_LOST_MARKER} organization={organization_id}: {why}. The person who signed in must be an "
            "ADMINISTRATOR of this LinkedIn Page; sign in again with a Page admin, or stop syncing this Page."
        )


def urn_list(urns: list[str]) -> str:
    """List(urn,urn) with each URN encoded, as Rest.li 2.0 wants it."""
    return "List(" + ",".join(quote(u, safe="") for u in urns) + ")"


def enc(value: Any) -> str:
    return quote(str(value), safe="")


class Pace:
    """At most `per_minute` request starts per minute, spread evenly, across threads."""

    def __init__(self, per_minute: int) -> None:
        self.interval = 60.0 / per_minute if per_minute > 0 else 0.0
        self._next = 0.0
        self._lock = threading.Lock()

    def wait(self) -> None:
        if not self.interval:
            return
        with self._lock:
            now = time.monotonic()
            start = max(now, self._next)
            self._next = start + self.interval
        if start > now:
            time.sleep(start - now)


class LinkedInClient:
    def __init__(
        self,
        *,
        client_id: str | None = None,
        client_secret: str | None = None,
        refresh_token: str | None = None,
        access_token: str | None = None,
        api_version: str = LINKEDIN_VERSION,
        user_agent: str = USER_AGENT,
        requests_per_minute: int = 120,
        session: requests.Session | None = None,
        sleep: Any = time.sleep,
    ) -> None:
        if not access_token and not (client_id and client_secret and refresh_token):
            raise ValueError("config needs access_token, or client_id, client_secret and refresh_token")
        self._creds = {"client_id": client_id, "client_secret": client_secret, "refresh_token": refresh_token}
        self._given_token = access_token
        self._token: str | None = access_token
        self._token_expires = float("inf") if access_token else 0.0
        self.api_version = api_version or LINKEDIN_VERSION
        self.user_agent = user_agent or USER_AGENT
        self._pace = Pace(requests_per_minute)
        self._session = session or requests.Session()
        self._lock = threading.Lock()
        self._sleep = sleep
        self.calls = 0

    # --- auth -----------------------------------------------------------------------------
    def _can_refresh(self) -> bool:
        return bool(self._creds["client_id"] and self._creds["client_secret"] and self._creds["refresh_token"])

    def _access_token(self, *, force: bool = False) -> str:
        with self._lock:
            if not force and self._token and time.monotonic() < self._token_expires - 300:
                return self._token
            if not self._can_refresh():
                if force:
                    raise AuthError("LinkedIn refused the access token (HTTP 401) and there is no refresh token to renew it")
                assert self._token
                return self._token
            response = self._session.post(
                TOKEN_URL, data={**self._creds, "grant_type": "refresh_token"}, timeout=60
            )
            try:
                body = response.json()
            except ValueError:
                body = {}
            if response.status_code in (400, 401):
                error = body.get("error") if isinstance(body, dict) else None
                detail = body.get("error_description") if isinstance(body, dict) else None
                raise AuthError(f"LinkedIn refused the sign-in: {error or response.status_code} ({detail or ''})")
            if response.status_code >= 400 or not isinstance(body, dict) or not body.get("access_token"):
                raise APIError(response.status_code, "token refresh failed", TOKEN_URL)
            self._token = body["access_token"]
            self._token_expires = time.monotonic() + float(body.get("expires_in") or 3600)
            return self._token

    # --- requests -----------------------------------------------------------------------
    def get(self, url: str, query: str = "", *, finder: bool = False) -> dict[str, Any]:
        """GET a JSON body. query is a ready query string (no '?'). Retries 429/5xx and dropped
        connections; a 401 refreshes the token once."""
        full = f"{url}?{query}" if query else url
        refreshed = False
        for attempt in range(1, MAX_TRIES + 1):
            self._pace.wait()
            self.calls += 1
            headers = {
                "Authorization": f"Bearer {self._access_token()}",
                "X-Restli-Protocol-Version": "2.0.0",
                "User-Agent": self.user_agent,
            }
            if url.startswith(REST_API):
                headers["LinkedIn-Version"] = self.api_version
            if finder:
                headers["X-RestLi-Method"] = "FINDER"
            try:
                response = self._session.get(full, headers=headers, timeout=120)
            except (requests.ConnectionError, requests.Timeout) as exc:
                if attempt == MAX_TRIES:
                    raise
                self._backoff(attempt, url, type(exc).__name__)
                continue
            if response.status_code == 401 and not refreshed:
                refreshed = True
                self._access_token(force=True)
                continue
            if response.status_code in RETRY_STATUS and attempt < MAX_TRIES:
                self._backoff(attempt, url, f"HTTP {response.status_code}")
                continue
            if response.status_code >= 400:
                raise APIError(response.status_code, _message(response), url)
            if not response.content:
                return {}
            return response.json()
        raise AssertionError("unreachable")

    def _backoff(self, attempt: int, url: str, why: str) -> None:
        delay = min(MAX_BACKOFF, 2**attempt) + random.uniform(0, 1)  # noqa: S311
        log.info("retrying %s after %s (attempt %s, %.0f s)", urlparse(url).path, why, attempt, delay)
        self._sleep(delay)

    def elements(self, url: str, query: str, *, count: int = 100, finder: bool = True) -> Iterator[dict[str, Any]]:
        """Every element of a start/count paged collection."""
        start = 0
        while True:
            sep = "&" if query else ""
            body = self.get(url, f"{query}{sep}start={start}&count={count}", finder=finder)
            items = [e for e in body.get("elements") or [] if isinstance(e, dict)]
            yield from items
            paging = body.get("paging") or {}
            total = paging.get("total")
            start += len(items)
            if not items or len(items) < count or (isinstance(total, int) and start >= total):
                return


def _message(response: requests.Response) -> str:
    try:
        body = response.json()
    except ValueError:
        return response.text[:200]
    if isinstance(body, dict):
        return str(body.get("message") or body.get("error_description") or body.get("error") or body)[:300]
    return str(body)[:300]
