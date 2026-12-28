"""PinePods music source for Music Assistant."""

from __future__ import annotations

import asyncio
import time
from collections.abc import AsyncGenerator, Sequence
from contextlib import suppress
from datetime import UTC, datetime
from typing import TYPE_CHECKING, Any, override

from music_assistant_models.enums import (
    ContentType,
    ImageType,
    MediaType,
    ProviderFeature,
    StreamType,
)
from music_assistant_models.errors import MediaNotFoundError, ProviderUnavailableError
from music_assistant_models.media_items import (
    AudioFormat,
    BrowseFolder,
    ItemMapping,
    MediaItemImage,
    MediaItemMetadata,
    MediaItemType,
    Playlist,
    Podcast,
    PodcastEpisode,
    ProviderMapping,
    RecommendationFolder,
    SearchResults,
    UniqueList,
)
from music_assistant_models.streamdetails import StreamDetails
from yarl import URL

from music_assistant.constants import PlaylistPlayableItem
from music_assistant.models.music_provider import MusicProvider

from .client import PinePodsClient

if TYPE_CHECKING:
    from music_assistant_models.config_entries import ProviderConfig
    from music_assistant_models.provider import ProviderManifest

    from music_assistant.mass import MusicAssistant

FEATURES = {
    ProviderFeature.LIBRARY_PODCASTS,
    ProviderFeature.LIBRARY_PODCASTS_EDIT,
    ProviderFeature.LIBRARY_PLAYLISTS,
    ProviderFeature.RECOMMENDATIONS,
    ProviderFeature.SEARCH,
    ProviderFeature.BROWSE,
}
PROGRESS_SYNC_LIMIT = 50
RECOMMENDATION_LIMIT = 20
FOLDERS = {
    "podcasts": "Podcasts",
    "queue": "Queue",
    "progress": "In progress",
    "saved": "Saved",
    "downloads": "Downloaded",
    "recent": "Recent",
    "playlists": "Playlists",
}


def _parse_utc(value: Any) -> datetime | None:
    """Parse an ISO timestamp string as UTC, returning None when absent or invalid."""
    if not value:
        return None
    try:
        parsed = datetime.fromisoformat(str(value))
    except ValueError:
        return None
    return parsed.astimezone(UTC) if parsed.tzinfo else parsed.replace(tzinfo=UTC)


async def setup(
    mass: MusicAssistant, manifest: ProviderManifest, config: ProviderConfig
) -> MusicProvider:
    """Create a separate source per PinePods account."""
    return PinePodsProvider(mass, manifest, config, FEATURES)


class PinePodsProvider(MusicProvider):
    """Expose subscriptions as native podcasts and report progress back to their owner."""

    @property
    def is_streaming_provider(self) -> bool:
        """Each instance owns a distinct library."""
        return False

    async def handle_async_init(self) -> None:
        """Validate the credentials before exposing a library."""
        self.client = PinePodsClient(
            self.mass.http_session,
            str(self.get_setup_value("server_url")),
            str(self.get_setup_value("api_key")),
        )
        await self.client.login()
        self._reports: dict[str, tuple[float, int]] = {}
        self._report_lock = asyncio.Lock()
        self._podcast_ids_by_name: dict[str, str | None] = {}

    def to_dict(self) -> dict[str, Any]:
        """Advertise an account match for the optional PinePods bridge."""
        return {**super().to_dict(), "pinepods_account": self.client.account}

    def _mapping(self, item_id: str) -> set[ProviderMapping]:
        return {
            ProviderMapping(
                item_id=item_id, provider_domain=self.domain, provider_instance=self.instance_id
            )
        }

    def _metadata(self, description: str | None, artwork: str | None) -> MediaItemMetadata:
        metadata = MediaItemMetadata(description=description)
        if artwork:
            image = self.client.origin.join(URL(artwork))
            if image.scheme in {"http", "https"} and not image.user:
                metadata.images = UniqueList(
                    [
                        MediaItemImage(
                            type=ImageType.THUMB,
                            path=str(image),
                            provider=self.instance_id,
                            remotely_accessible=True,
                        )
                    ]
                )
        return metadata

    def _podcast(self, row: dict[str, Any]) -> Podcast:
        item_id = str(row["podcastid"])
        return Podcast(
            item_id=item_id,
            provider=self.instance_id,
            name=row["podcastname"],
            publisher=row.get("author"),
            total_episodes=int(row.get("episodecount") or 0),
            provider_mappings=self._mapping(item_id),
            metadata=self._metadata(row.get("description"), row.get("artworkurl")),
        )

    def _episode(self, row: dict[str, Any], podcast_id: str | None = None) -> PodcastEpisode:
        item_id = str(row["episodeid"])
        duration = int(row.get("episodeduration") or 0)
        finished = bool(row.get("completed"))
        published = _parse_utc(row.get("episodepubdate"))
        position = int(published.timestamp()) if published else int(item_id)
        metadata = self._metadata(row.get("episodedescription"), row.get("episodeartwork"))
        metadata.release_date = published
        return PodcastEpisode(
            item_id=item_id,
            provider=self.instance_id,
            name=row["episodetitle"],
            podcast=ItemMapping(
                media_type=MediaType.PODCAST,
                item_id=podcast_id or str(row["podcastid"]),
                provider=self.instance_id,
                name=row["podcastname"],
            ),
            position=position,
            duration=duration,
            fully_played=finished,
            resume_position_ms=0 if finished else int(row.get("listenduration") or 0) * 1000,
            provider_mappings=self._mapping(item_id),
            metadata=metadata,
        )

    async def get_library_podcasts(self) -> AsyncGenerator[Podcast]:
        """List subscribed podcasts."""
        podcast_ids: dict[str, str | None] = {}
        async for row in self.client.rows(f"return_pods_extra/{self.client.user_id}", "pods"):
            if not row.get("is_youtube"):
                name = str(row["podcastname"])
                podcast_ids[name] = None if name in podcast_ids else str(row["podcastid"])
                yield self._podcast(row)
        self._podcast_ids_by_name = podcast_ids

    @override
    async def sync_library(self, media_type: MediaType) -> None:
        """Sync the library and mirror PinePods listening progress into MA's playlog."""
        await super().sync_library(media_type)
        if media_type == MediaType.PODCAST:
            await self._sync_progress()

    async def _ensure_podcast_ids(self) -> None:
        if not self._podcast_ids_by_name:
            async for _ in self.get_library_podcasts():
                pass

    async def _episode_from_row(self, row: dict[str, Any]) -> PodcastEpisode:
        if row.get("podcastid"):
            return self._episode(row)
        podcast_id = self._podcast_ids_by_name.get(str(row.get("podcastname") or ""))
        if podcast_id:
            return self._episode(row, podcast_id)
        return await self.get_podcast_episode(str(row["episodeid"]))

    async def _rows_to_episodes(self, rows: Sequence[dict[str, Any]]) -> list[PodcastEpisode]:
        if any(not row.get("podcastid") for row in rows):
            await self._ensure_podcast_ids()
        episodes: list[PodcastEpisode] = []
        for row in rows:
            with suppress(MediaNotFoundError):
                episodes.append(await self._episode_from_row(row))
        return episodes

    async def _history_page(self, filter_name: str, limit: int) -> list[dict[str, Any]]:
        data = await self.client.request(
            f"user_history/{self.client.user_id}",
            {
                "user_id": self.client.user_id,
                "filter": filter_name,
                "offset": 0,
                "limit": limit,
            },
        )
        return [{key.lower(): value for key, value in row.items()} for row in data["data"]]

    async def _sync_progress(self) -> None:
        try:
            in_progress = await self._history_page("in_progress", PROGRESS_SYNC_LIMIT)
            recent = await self._history_page("all", PROGRESS_SYNC_LIMIT)
        except (MediaNotFoundError, ProviderUnavailableError) as err:
            self.logger.debug("Skipping PinePods progress sync: %s", err)
            return
        seen: dict[str, dict[str, Any]] = {}
        for row in (*in_progress, *recent):
            if not row.get("is_youtube"):
                seen.setdefault(str(row["episodeid"]), row)
        rows = list(seen.values())
        if any(not row.get("podcastid") for row in rows):
            await self._ensure_podcast_ids()
        for row in rows:
            with suppress(MediaNotFoundError):
                episode = await self._episode_from_row(row)
                await self._apply_history_progress(episode, row)

    async def _apply_history_progress(self, episode: PodcastEpisode, row: dict[str, Any]) -> None:
        listened_at = _parse_utc(row.get("listendate"))
        progress_timestamp = int(listened_at.timestamp()) if listened_at else None
        completed = bool(row.get("completed"))
        seconds = int(row.get("listenduration") or 0)
        if not completed and seconds == 0:
            await self.mass.music.mark_item_unplayed(
                episode,
                provider_instance_id=self.instance_id,
                progress_timestamp=progress_timestamp,
            )
        else:
            await self.mass.music.mark_item_played(
                episode,
                fully_played=completed,
                seconds_played=int(episode.duration) if completed else seconds,
                user_initiated=False,
                provider_instance_id=self.instance_id,
                progress_timestamp=progress_timestamp,
            )

    async def get_podcast(self, prov_podcast_id: str) -> Podcast:
        """Load an individual podcast."""
        data = await self.client.request(
            "get_podcast_details",
            {"user_id": self.client.user_id, "podcast_id": int(prov_podcast_id)},
        )
        return self._podcast(data["details"])

    async def get_podcast_episodes(self, prov_podcast_id: str) -> AsyncGenerator[PodcastEpisode]:
        """Yield episodes a page at a time with their listening state."""
        async for row in self.client.rows(
            "podcast_episodes",
            "episodes",
            {"user_id": self.client.user_id, "podcast_id": int(prov_podcast_id)},
        ):
            if not row.get("is_youtube"):
                yield self._episode(row, prov_podcast_id)

    async def get_podcast_episode(self, prov_item_id: str) -> PodcastEpisode:
        """Resolve a playable episode."""
        return self._episode(await self.client.metadata(prov_item_id))

    def _playlist(self, row: dict[str, Any]) -> Playlist:
        item_id = str(row["playlist_id"])
        previews = row.get("preview_episodes") or []
        return Playlist(
            item_id=item_id,
            provider=self.instance_id,
            name=row["name"],
            owner=self.name,
            supported_mediatypes={MediaType.PODCAST_EPISODE},
            provider_mappings=self._mapping(item_id),
            metadata=self._metadata(
                row.get("description"), previews[0].get("artwork") if previews else None
            ),
        )

    async def get_library_playlists(self) -> AsyncGenerator[Playlist]:
        """List the account's smart playlists, which PinePods fills by its own rules."""
        data = await self.client.request("get_playlists", {"user_id": self.client.user_id})
        for row in data["playlists"]:
            yield self._playlist(row)

    async def get_playlist(self, prov_playlist_id: str) -> Playlist:
        """Load an individual playlist; PinePods only serves them as a list."""
        async for playlist in self.get_library_playlists():
            if playlist.item_id == prov_playlist_id:
                return playlist
        raise MediaNotFoundError("PinePods could not find this playlist")

    async def get_playlist_tracks(
        self, prov_playlist_id: str, page: int = 0
    ) -> Sequence[PlaylistPlayableItem]:
        """Return the episodes a playlist currently holds, in its own order."""
        if page > 0:
            return []
        episodes = await self._episodes(
            "get_playlist_episodes",
            "episodes",
            {"user_id": self.client.user_id, "playlist_id": int(prov_playlist_id)},
        )
        for position, episode in enumerate(episodes, 1):
            episode.position = position
        return episodes

    async def _episodes(
        self, route: str, field: str, params: dict[str, Any]
    ) -> list[PodcastEpisode]:
        rows = [
            row async for row in self.client.rows(route, field, params) if not row.get("is_youtube")
        ]
        return await self._rows_to_episodes(rows)

    @override
    async def get_recommendations(self) -> list[RecommendationFolder]:
        """Return Home/Discover rows backed by PinePods listening lists."""
        return [
            RecommendationFolder(
                item_id="in_progress",
                provider=self.instance_id,
                name="In progress",
                translation_key="in_progress",
                icon="mdi-motion-play",
                enabled_by_default=True,
            ),
            RecommendationFolder(
                item_id="recent",
                provider=self.instance_id,
                name="Recent episodes",
                translation_key="recent_episodes",
                icon="mdi-podcast",
                enabled_by_default=True,
                supports_hide_played=True,
            ),
            RecommendationFolder(
                item_id="queue",
                provider=self.instance_id,
                name="Queue",
                translation_key="queue",
                icon="mdi-playlist-play",
                enabled_by_default=False,
            ),
        ]

    @override
    async def get_recommendation_items(
        self, item_id: str
    ) -> UniqueList[MediaItemType | ItemMapping | BrowseFolder]:
        """Fetch live episodes for one PinePods Home/Discover row."""
        uid = self.client.user_id
        if item_id == "in_progress":
            rows = [
                row
                for row in await self._history_page("in_progress", RECOMMENDATION_LIMIT)
                if not row.get("is_youtube")
            ]
        elif item_id == "recent":
            data = await self.client.request(
                f"return_episodes/{uid}",
                {"user_id": uid, "offset": 0, "limit": RECOMMENDATION_LIMIT},
            )
            rows = [
                {key.lower(): value for key, value in row.items()}
                for row in data["episodes"]
                if not row.get("is_youtube")
            ]
        elif item_id == "queue":
            data = await self.client.request("get_queued_episodes", {"user_id": uid})
            rows = [
                {key.lower(): value for key, value in row.items()}
                for row in data["data"]
                if not row.get("is_youtube")
            ][:RECOMMENDATION_LIMIT]
        else:
            return UniqueList()
        return UniqueList(await self._rows_to_episodes(rows))

    async def get_stream_details(self, item_id: str, media_type: MediaType) -> StreamDetails:
        """Resolve the signed stream only at playback time."""
        if media_type != MediaType.PODCAST_EPISODE:
            raise MediaNotFoundError("Only podcast episodes are playable")
        row = await self.client.metadata(item_id)
        path = await self.client.stream_url(row)
        return StreamDetails(
            provider=self.instance_id,
            item_id=item_id,
            media_type=media_type,
            audio_format=AudioFormat(
                content_type=ContentType.try_parse(URL(row["episodeurl"]).suffix.lstrip("."))
            ),
            stream_type=StreamType.HTTP,
            path=path,
            duration=row.get("episodeduration"),
            can_seek=True,
            allow_seek=True,
        )

    async def get_resume_position(
        self, item_id: str, media_type: MediaType
    ) -> tuple[bool, int, datetime | None]:
        """Read the phone or web player's most recent position."""
        row = await self.client.metadata(item_id)
        updated = row.get("progress_updated_at")
        completed = bool(row.get("completed"))
        return (
            completed,
            0 if completed else int(row.get("listenduration") or 0) * 1000,
            datetime.fromtimestamp(updated, UTC) if updated else None,
        )

    @override
    async def on_played(
        self,
        media_type: MediaType,
        prov_item_id: str,
        fully_played: bool,
        position: int,
        media_item: MediaItemType,
        is_playing: bool = False,
    ) -> None:
        """Save stops immediately and throttle progress during continuous playback."""
        if not isinstance(media_item, PodcastEpisode):
            return
        observed = time.time_ns() // 1_000_000
        async with self._report_lock:
            now = time.monotonic()
            last = self._reports.get(prov_item_id)
            if is_playing and last and now - last[0] < 5 and not fully_played:
                return
            listened = 0 if not last else max(0, min(position - last[1], round(now - last[0]), 60))
            duration = media_item.duration
            finished = fully_played and bool(duration) and position >= duration * 0.9
            await self.client.request(
                "progress",
                body={
                    "client": "music_assistant",
                    "sent_at": time.time_ns() // 1_000_000,
                    "updates": [
                        {
                            "episode_id": int(prov_item_id),
                            "at": observed,
                            "position": position,
                            "duration": duration,
                            "listened": listened,
                            "finished": finished,
                        }
                    ],
                },
            )
            if is_playing and not finished:
                self._reports[prov_item_id] = (now, position)
            else:
                self._reports.pop(prov_item_id, None)

    def _folder(self, key: str, name: str) -> BrowseFolder:
        return BrowseFolder(
            item_id=key, provider=self.instance_id, path=f"{self.instance_id}://{key}", name=name
        )

    async def browse(self, path: str) -> list[MediaItemType | BrowseFolder]:
        """Browse the user's collections and dynamic playlists."""
        key = path.split("://", 1)[-1]
        uid = self.client.user_id
        if not key:
            return [self._folder(k, v) for k, v in FOLDERS.items()]
        if key == "podcasts":
            return [pod async for pod in self.get_library_podcasts()]
        if key == "playlists":
            return [playlist async for playlist in self.get_library_playlists()]
        routes = {
            "queue": ("get_queued_episodes", "data"),
            "saved": (f"saved_episode_list/{uid}", "saved_episodes"),
            "recent": (f"return_episodes/{uid}", "episodes"),
            "progress": (f"user_history/{uid}", "data"),
            "downloads": ("download_episode_list", "downloaded_episodes"),
        }
        if key not in routes:
            raise MediaNotFoundError("Unknown PinePods folder")
        route, field = routes[key]
        params: dict[str, Any] = {"user_id": uid}
        if key == "progress":
            params["filter"] = "in_progress"
        return [*await self._episodes(route, field, params)]

    async def search(
        self, search_query: str, media_types: list[MediaType], limit: int = 5
    ) -> SearchResults:
        """Search the subscribed shows and their episodes."""
        results = SearchResults()
        if media_types and MediaType.PODCAST not in media_types:
            return results
        # MA returns podcasts in SearchResults. Include shows whose episodes
        # match a query as well as subscriptions with matching names.
        data = await self.client.request(
            "search_data",
            {"limit": limit},
            {"user_id": self.client.user_id, "search_term": search_query},
        )
        matched = {str(row["podcastid"]) for row in data["data"] if not row.get("is_youtube")}
        results.podcasts = [
            pod
            async for pod in self.get_library_podcasts()
            if search_query.casefold() in pod.name.casefold() or pod.item_id in matched
        ][:limit]
        return results

    async def library_add(self, item: MediaItemType) -> bool:
        """Subscribe to a podcast with a feed URL."""
        if not isinstance(item, Podcast):
            return await super().library_add(item)
        if item.provider == self.instance_id:
            row = (
                await self.client.request(
                    "get_podcast_details",
                    {"user_id": self.client.user_id, "podcast_id": int(item.item_id)},
                )
            )["details"]
            feed = row.get("feedurl")
        else:
            feed = next(
                (
                    m.item_id
                    for m in item.provider_mappings
                    if m.provider_domain in {"itunes_podcasts", "podcastfeed"}
                    and m.item_id.startswith(("https://", "http://"))
                ),
                None,
            )
        if not isinstance(feed, str) or not feed.startswith(("https://", "http://")):
            return False
        await self.client.request(
            "add_custom_podcast", body={"user_id": self.client.user_id, "feed_url": feed}
        )
        return True

    async def library_remove(self, prov_item_id: str, media_type: MediaType) -> bool:
        """Remove the user's subscription."""
        if media_type != MediaType.PODCAST:
            return await super().library_remove(prov_item_id, media_type)
        await self.client.request(
            "remove_podcast_id",
            body={"user_id": self.client.user_id, "podcast_id": int(prov_item_id)},
        )
        return True
