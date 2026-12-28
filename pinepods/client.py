"""Authenticated access to the configured PinePods server."""

from __future__ import annotations

import asyncio
import hashlib
import time
from collections.abc import AsyncIterator
from typing import Any

from aiohttp import ClientError, ClientSession, ClientTimeout
from music_assistant_models.errors import LoginFailed, MediaNotFoundError, ProviderUnavailableError
from yarl import URL

MAX_CONCURRENT_REQUESTS = 10
PAGE_SIZE = 1000


class PinePodsClient:
    """Scope all API requests to one user's server."""

    def __init__(self, session: ClientSession, origin: str, key: str) -> None:
        """Bind the API key to a validated HTTP origin."""
        url = URL(origin.strip())
        if url.scheme not in {"http", "https"} or not url.host or url.user or url.password:
            raise LoginFailed("Enter a PinePods HTTP or HTTPS origin")
        if url.path != "/" or url.query_string or url.fragment:
            raise LoginFailed("Enter the PinePods origin without a path, query or fragment")
        self.origin = url.origin()
        self.session = session
        self._key = key
        self.user_id = 0
        self._semaphore = asyncio.Semaphore(MAX_CONCURRENT_REQUESTS)
        self.retry_after = 0.0

    async def login(self) -> None:
        """Resolve the account from its key."""
        result = await self.request("get_user")
        self.user_id = int(result["retrieved_id"])
        if self.user_id <= 0:
            raise LoginFailed("PinePods did not recognize this API key")

    @property
    def account(self) -> str:
        """Identify the library to PinePods' speaker bridge without publishing the key."""
        return hashlib.sha256(f"{self.origin}/{self.user_id}".encode()).hexdigest()

    async def request(
        self,
        route: str,
        params: dict[str, Any] | None = None,
        body: dict[str, Any] | None = None,
        *,
        method: str | None = None,
    ) -> dict[str, Any]:
        """Request JSON without forwarding the key on redirects."""
        if time.monotonic() < self.retry_after:
            raise ProviderUnavailableError("PinePods requested a retry later")
        async with self._semaphore:
            if time.monotonic() < self.retry_after:
                raise ProviderUnavailableError("PinePods requested a retry later")
            try:
                async with self.session.request(
                    method or ("GET" if body is None else "POST"),
                    self.origin.with_path(f"/api/data/{route}"),
                    headers={"Api-Key": self._key},
                    params=params,
                    json=body,
                    allow_redirects=False,
                    timeout=ClientTimeout(total=30),
                ) as response:
                    if response.status in (401, 403):
                        raise LoginFailed("PinePods denied access")
                    if response.status == 404:
                        raise MediaNotFoundError("PinePods could not find this item")
                    if response.status == 429:
                        delay = response.headers.get("Retry-After", "")
                        self.retry_after = time.monotonic() + (
                            int(delay) if delay.isdigit() else 60
                        )
                    if response.status != 200:
                        raise ProviderUnavailableError(f"PinePods returned HTTP {response.status}")
                    result: dict[str, Any] = await response.json()
                    return result
            except (ClientError, TimeoutError) as err:
                raise ProviderUnavailableError("Could not reach PinePods") from err

    async def rows(
        self,
        route: str,
        field: str,
        params: dict[str, Any] | None = None,
    ) -> AsyncIterator[dict[str, Any]]:
        """Read lists with and without PinePods' offset/total envelope."""
        offset = 0
        while True:
            data = await self.request(
                route, {**(params or {}), "offset": offset, "limit": PAGE_SIZE}
            )
            rows = data[field]
            for row in rows:
                yield {key.lower(): value for key, value in row.items()}
            offset += len(rows)
            if not rows or offset >= data.get("total", offset):
                break

    async def metadata(self, episode_id: str) -> dict[str, Any]:
        """Get current episode details, including its latest playback position."""
        data = await self.request(
            "get_episode_metadata",
            body={
                "user_id": self.user_id,
                "episode_id": int(episode_id),
                "is_youtube": False,
            },
        )
        return dict(data["episode"])

    async def stream_url(self, row: dict[str, Any]) -> str:
        """Give the player an enclosure or a stream scoped to one podcast."""
        enclosure = URL(row["episodeurl"])
        if row.get("is_downloaded") or enclosure.scheme == "local":
            data = await self.request(
                "get_rss_key",
                {
                    "user_id": self.user_id,
                    "podcast_id": int(row["podcastid"]),
                },
            )
            return str(
                self.origin.with_path(f"/api/data/stream/{int(row['episodeid'])}").with_query(
                    api_key=data["rss_key"],
                    user_id=str(self.user_id),
                )
            )
        if enclosure.scheme not in {"http", "https"} or not enclosure.host or enclosure.user:
            raise MediaNotFoundError("Download this episode in PinePods to stream it")
        return str(enclosure)
