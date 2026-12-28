"""Load PinePods in a real Music Assistant server against a test HTTP service."""

import asyncio
import time
from datetime import UTC, datetime, timedelta
from typing import Any

import pytest
from aiohttp import ClientSession, web
from aiohttp.test_utils import TestServer
from music_assistant_models.enums import MediaType, ProviderTier
from music_assistant_models.errors import MediaNotFoundError, ProviderUnavailableError
from music_assistant_models.media_items import (
    ItemMapping,
    MediaItemType,
    Podcast,
    ProviderMapping,
)

from music_assistant.mass import MusicAssistant
from music_assistant.models.music_provider import MusicProvider
from pinepods.client import MAX_CONCURRENT_REQUESTS, PAGE_SIZE, PinePodsClient
from tests import DOMAIN


async def test_provider_loads(mass: MusicAssistant) -> None:
    """The server discovers the community manifest."""
    assert mass.get_provider_manifest(DOMAIN).tier == ProviderTier.COMMUNITY


async def test_playback(mass: MusicAssistant) -> None:
    """A paged library, stream, completion and external resume use one account."""
    episode: dict[str, Any] = {
        "episodeid": 9,
        "podcastid": 3,
        "podcastname": "Example",
        "episodetitle": "Pilot",
        "episodeurl": "https://example.org/file.mp3",
        "episodeduration": 900,
        "completed": False,
        "listenduration": 30,
    }
    count = 2
    writes = []
    pages = []

    async def api(request: web.Request) -> web.Response:
        assert request.headers["Api-Key"] == "test-personal-key"
        route = request.match_info["route"]
        if route == "get_user":
            return web.json_response({"retrieved_id": 7})
        if route == "return_pods_extra/7":
            return web.json_response(
                {"pods": [{"podcastid": 3, "podcastname": "Example", "episodecount": count}]}
            )
        if route == "podcast_episodes":
            offset = int(request.query["offset"])
            pages.append(offset)
            return web.json_response(
                {
                    "episodes": [
                        {"Episodeid": 9 + offset, "Episodetitle": "Pilot", "podcastname": "Example"}
                    ],
                    "total": 2,
                }
            )
        if route == "get_episode_metadata":
            assert (await request.json())["user_id"] == 7
            return web.json_response({"episode": episode})
        if route == "get_rss_key":
            assert request.query["podcast_id"] == "3"
            return web.json_response({"rss_key": "scoped"})
        if route == "progress":
            writes.append(await request.json())
            return web.json_response({"results": []})
        raise web.HTTPNotFound

    app = web.Application()
    app.router.add_route("*", "/api/data/{route:.+}", api)
    async with TestServer(app) as server:
        step = await mass.config.setup_provider(DOMAIN)
        step = await mass.config.submit_setup_flow(
            step.flow_id, {"server_url": str(server.make_url("/")), "api_key": "test-personal-key"}
        )
        assert step.result, step.errors
        provider = mass.get_provider(step.result["instance_id"])
        assert isinstance(provider, MusicProvider)
        assert [p.name async for p in provider.get_library_podcasts()] == ["Example"]
        assert [e.item_id async for e in provider.get_podcast_episodes("3")] == ["9", "10"]
        for count in (2, 3):
            await provider.sync_library(MediaType.PODCAST)
            stored = await mass.music.podcasts.get_library_item_by_prov_id(
                "3", step.result["instance_id"]
            )
            assert getattr(stored, "total_episodes", None) == count
        assert pages[-2:] == [0, 1]
        kind = MediaType.PODCAST_EPISODE
        item = await provider.get_podcast_episode("9")
        assert item.resume_position_ms == 30000
        assert (await provider.get_stream_details("9", kind)).path == episode["episodeurl"]
        episode["is_downloaded"] = True
        stream = (await provider.get_stream_details("9", kind)).path
        assert stream
        assert "/api/data/stream/9?" in stream
        assert "scoped" in stream
        assert "test-personal-key" not in stream
        await provider.on_played(kind, "9", fully_played=False, position=300, media_item=item)
        assert writes[-1]["updates"][0]["position"] == 300
        await provider.on_played(kind, "9", fully_played=True, position=900, media_item=item)
        assert writes[-1]["updates"][0]["finished"]
        episode["listenduration"] = 540
        assert (await provider.get_resume_position("9", kind))[:2] == (False, 540000)


async def test_playlists(mass: MusicAssistant) -> None:
    """Playlists sync to the library and list their episodes in the playlist's order."""
    rows = [
        {"episodeid": 12, "podcastid": 3, "podcastname": "Example", "episodetitle": "Second"},
        {"episodeid": 11, "podcastid": 3, "podcastname": "Example", "episodetitle": "First"},
        {"episodeid": 13, "podcastid": 3, "podcastname": "Example", "is_youtube": True},
    ]

    async def api(request: web.Request) -> web.Response:
        route = request.match_info["route"]
        if route == "get_user":
            return web.json_response({"retrieved_id": 7})
        if route == "get_playlists":
            assert request.query["user_id"] == "7"
            return web.json_response(
                {
                    "playlists": [
                        {
                            "playlist_id": 5,
                            "name": "Quick Listens",
                            "description": "Short episodes",
                            "preview_episodes": [{"title": "Second", "artwork": "/art.png"}],
                        },
                        {"playlist_id": 6, "name": "Empty", "preview_episodes": []},
                    ]
                }
            )
        if route == "get_playlist_episodes":
            assert request.query["playlist_id"] == "5"
            offset = int(request.query["offset"])
            return web.json_response({"episodes": rows[offset : offset + 2], "total": len(rows)})
        raise web.HTTPNotFound

    app = web.Application()
    app.router.add_route("*", "/api/data/{route:.+}", api)
    async with TestServer(app) as server:
        step = await mass.config.setup_provider(DOMAIN)
        step = await mass.config.submit_setup_flow(
            step.flow_id, {"server_url": str(server.make_url("/")), "api_key": "test-personal-key"}
        )
        assert step.result, step.errors
        instance_id = step.result["instance_id"]
        provider = mass.get_provider(instance_id)
        assert isinstance(provider, MusicProvider)
        playlist = await provider.get_playlist("5")
        assert playlist.name == "Quick Listens"
        assert playlist.supported_mediatypes == {MediaType.PODCAST_EPISODE}
        assert not playlist.is_editable
        assert playlist.metadata.images
        assert playlist.metadata.images[0].path == str(server.make_url("/art.png"))
        with pytest.raises(MediaNotFoundError):
            await provider.get_playlist("99")
        episodes = [e async for e in provider.iter_playlist_tracks("5")]
        assert [(e.item_id, e.position) for e in episodes] == [("12", 1), ("11", 2)]
        browsed = await provider.browse(f"{instance_id}://playlists")
        assert [(p.media_type, p.name) for p in browsed] == [
            (MediaType.PLAYLIST, "Quick Listens"),
            (MediaType.PLAYLIST, "Empty"),
        ]
        await provider.sync_library(MediaType.PLAYLIST)
        stored = await mass.music.playlists.get_library_item_by_prov_id("5", instance_id)
        assert stored
        assert stored.name == "Quick Listens"
        listed = await mass.music.playlists.tracks(stored.item_id, "library")
        assert [e.name for e in listed] == ["Second", "First"]


async def test_episode_pages_request_large_limit(mass: MusicAssistant) -> None:
    """Episode fetches request large pages while still paginating capped responses."""
    requests: list[tuple[int, int]] = []
    total = 5

    async def api(request: web.Request) -> web.Response:
        route = request.match_info["route"]
        if route == "get_user":
            return web.json_response({"retrieved_id": 7})
        if route == "podcast_episodes":
            offset = int(request.query["offset"])
            limit = int(request.query["limit"])
            requests.append((offset, limit))
            end = min(offset + 2, total)
            return web.json_response(
                {
                    "episodes": [
                        {
                            "Episodeid": 10 + idx,
                            "Episodetitle": f"Episode {idx}",
                            "podcastname": "Example",
                        }
                        for idx in range(offset, end)
                    ],
                    "total": total,
                }
            )
        raise web.HTTPNotFound

    app = web.Application()
    app.router.add_route("*", "/api/data/{route:.+}", api)
    async with TestServer(app) as server:
        step = await mass.config.setup_provider(DOMAIN)
        step = await mass.config.submit_setup_flow(
            step.flow_id,
            {"server_url": str(server.make_url("/")), "api_key": "test-personal-key"},
        )
        assert step.result, step.errors
        provider = mass.get_provider(step.result["instance_id"])
        assert isinstance(provider, MusicProvider)
        ids = [ep.item_id async for ep in provider.get_podcast_episodes("3")]
        assert ids == ["10", "11", "12", "13", "14"]
        assert PAGE_SIZE == 1000
        assert requests == [(0, PAGE_SIZE), (2, PAGE_SIZE), (4, PAGE_SIZE)]


async def test_burst_requests_use_concurrency_limit_and_respect_retry_after() -> None:
    """Bursts past 10 requests run concurrently up to the cap while still honoring HTTP 429."""
    in_flight = 0
    peak_in_flight = 0
    return_429 = False
    hits = 0

    async def api(_request: web.Request) -> web.Response:
        nonlocal in_flight, peak_in_flight, hits
        hits += 1
        if return_429:
            return web.Response(status=429, headers={"Retry-After": "30"})
        in_flight += 1
        peak_in_flight = max(peak_in_flight, in_flight)
        try:
            await asyncio.sleep(0.02)
            return web.json_response({"ok": True})
        finally:
            in_flight -= 1

    app = web.Application()
    app.router.add_route("*", "/api/data/{route:.+}", api)
    async with TestServer(app) as server, ClientSession() as session:
        client = PinePodsClient(session, str(server.make_url("/")), "test-personal-key")
        started = time.monotonic()
        results = await asyncio.gather(*(client.request("ping") for _ in range(15)))
        elapsed = time.monotonic() - started
        assert len(results) == 15
        assert elapsed < 0.8
        assert 1 < peak_in_flight <= MAX_CONCURRENT_REQUESTS

        return_429 = True
        with pytest.raises(ProviderUnavailableError, match="429"):
            await client.request("ping")
        hits_after_429 = hits
        return_429 = False
        with pytest.raises(ProviderUnavailableError, match="retry later"):
            await client.request("ping")
        assert hits == hits_after_429


async def test_library_add(mass: MusicAssistant) -> None:
    """Only HTTP(S) feeds are sent to PinePods when adding a podcast to the library."""
    feeds = {
        3: "single://episodes",
        4: "local://show/ep.mp3",
        5: "https://example.org/feed.xml",
    }
    added: list[dict[str, Any]] = []

    async def api(request: web.Request) -> web.Response:
        route = request.match_info["route"]
        if route == "get_user":
            return web.json_response({"retrieved_id": 7})
        if route == "get_podcast_details":
            podcast_id = int(request.query["podcast_id"])
            return web.json_response({"details": {"feedurl": feeds[podcast_id]}})
        if route == "add_custom_podcast":
            added.append(await request.json())
            return web.json_response({"ok": True})
        raise web.HTTPNotFound

    app = web.Application()
    app.router.add_route("*", "/api/data/{route:.+}", api)
    async with TestServer(app) as server:
        step = await mass.config.setup_provider(DOMAIN)
        step = await mass.config.submit_setup_flow(
            step.flow_id, {"server_url": str(server.make_url("/")), "api_key": "test-personal-key"}
        )
        assert step.result, step.errors
        instance_id = step.result["instance_id"]
        provider = mass.get_provider(instance_id)
        assert isinstance(provider, MusicProvider)

        def _pod(provider_id: str, item_id: str, mappings: set[ProviderMapping]) -> Podcast:
            return Podcast(
                item_id=item_id,
                provider=provider_id,
                name="Example",
                provider_mappings=mappings,
            )

        for podcast_id in (3, 4):
            item_id = str(podcast_id)
            own_pod = _pod(
                instance_id,
                item_id,
                {
                    ProviderMapping(
                        item_id=item_id,
                        provider_domain=DOMAIN,
                        provider_instance=instance_id,
                    )
                },
            )
            assert not await provider.library_add(own_pod)
        assert added == []

        valid_pod = _pod(
            instance_id,
            "5",
            {
                ProviderMapping(
                    item_id="5",
                    provider_domain=DOMAIN,
                    provider_instance=instance_id,
                )
            },
        )
        assert await provider.library_add(valid_pod)
        assert added == [{"user_id": 7, "feed_url": "https://example.org/feed.xml"}]

        external_pod = _pod(
            "itunes_podcasts",
            "ext-1",
            {
                ProviderMapping(
                    item_id="single://episodes",
                    provider_domain="podcastfeed",
                    provider_instance="podcastfeed--1",
                ),
                ProviderMapping(
                    item_id="https://example.org/external.xml",
                    provider_domain="itunes_podcasts",
                    provider_instance="itunes_podcasts",
                ),
            },
        )
        assert await provider.library_add(external_pod)
        assert added[-1] == {"user_id": 7, "feed_url": "https://example.org/external.xml"}


async def test_batch_mark_older_episodes_played_and_unplayed(mass: MusicAssistant) -> None:
    """Batch marks chunk progress writes, clear completion in bulk, and fall back on 404."""
    base_date = datetime(2025, 1, 1, tzinfo=UTC)
    episodes = [
        {
            "episodeid": idx,
            "podcastid": 3,
            "podcastname": "Example",
            "episodetitle": f"Episode {idx}",
            "episodeurl": f"https://example.org/ep{idx}.mp3",
            "episodeduration": 0 if idx == 1 else 900,
            "episodepubdate": (base_date + timedelta(days=idx)).isoformat(),
            "completed": False,
            "listenduration": 0,
        }
        for idx in range(1, 506)
    ]
    progress_calls: list[dict[str, Any]] = []
    bulk_uncomplete_calls: list[dict[str, Any]] = []
    single_uncomplete_calls: list[dict[str, Any]] = []
    bulk_supported = True
    reported = asyncio.Event()

    async def api(request: web.Request) -> web.Response:
        route = request.match_info["route"]
        if route == "get_user":
            return web.json_response({"retrieved_id": 7})
        if route == "podcast_episodes":
            offset, limit = int(request.query["offset"]), int(request.query["limit"])
            return web.json_response(
                {"episodes": episodes[offset : offset + limit], "total": len(episodes)}
            )
        if route == "progress":
            progress_calls.append(await request.json())
            if sum(len(call["updates"]) for call in progress_calls) >= 504:
                reported.set()
            return web.json_response({"results": []})
        if route == "bulk_mark_episodes_uncompleted" and bulk_supported:
            bulk_uncomplete_calls.append(await request.json())
            return web.json_response({"message": "ok", "processed_count": 3})
        if route == "mark_episode_uncompleted":
            single_uncomplete_calls.append(await request.json())
            return web.json_response({"detail": "Episode marked as uncompleted."})
        raise web.HTTPNotFound

    app = web.Application()
    app.router.add_route("*", "/api/data/{route:.+}", api)
    async with TestServer(app) as server:
        step = await mass.config.setup_provider(DOMAIN)
        step = await mass.config.submit_setup_flow(
            step.flow_id, {"server_url": str(server.make_url("/")), "api_key": "test-personal-key"}
        )
        assert step.result, step.errors
        instance_id = step.result["instance_id"]
        provider = mass.get_provider(instance_id)
        assert isinstance(provider, MusicProvider)

        assert await mass.music.podcasts.mark_older_episodes_played("3", instance_id, "505") == 504
        async with asyncio.timeout(5):
            await reported.wait()

        assert [len(call["updates"]) for call in progress_calls] == [500, 4]
        all_updates = [u for call in progress_calls for u in call["updates"]]
        assert all(u["listened"] == 0 and u["finished"] is True for u in all_updates)
        assert any(u["episode_id"] == 1 and u["duration"] == 0 for u in all_updates)

        by_id = {ep.item_id: ep async for ep in provider.get_podcast_episodes("3")}
        batch: list[MediaItemType | ItemMapping] = [by_id["1"], by_id["2"], by_id["3"]]

        await mass.music.mark_items_unplayed(batch)
        assert bulk_uncomplete_calls == [
            {"episode_ids": [1, 2, 3], "user_id": 7, "is_youtube": False}
        ]
        assert single_uncomplete_calls == []

        bulk_supported = False
        await mass.music.mark_items_unplayed(batch)
        assert [call["episode_id"] for call in single_uncomplete_calls] == [1, 2, 3]
        assert all(
            call["user_id"] == 7 and call["is_youtube"] is False for call in single_uncomplete_calls
        )


async def test_on_played_uncomplete_and_zero_duration(mass: MusicAssistant) -> None:
    """Single unplay calls mark_episode_uncompleted and zero-duration marks finish."""
    episodes = {
        "1": {
            "episodeid": 1,
            "podcastid": 3,
            "podcastname": "Example",
            "episodetitle": "Zero length",
            "episodeurl": "https://example.org/ep1.mp3",
            "episodeduration": 0,
        },
        "2": {
            "episodeid": 2,
            "podcastid": 3,
            "podcastname": "Example",
            "episodetitle": "Normal",
            "episodeurl": "https://example.org/ep2.mp3",
            "episodeduration": 900,
        },
    }
    progress_calls: list[dict[str, Any]] = []
    uncomplete_calls: list[dict[str, Any]] = []

    async def api(request: web.Request) -> web.Response:
        route = request.match_info["route"]
        if route == "get_user":
            return web.json_response({"retrieved_id": 7})
        if route == "get_episode_metadata":
            ep_id = str((await request.json())["episode_id"])
            return web.json_response({"episode": episodes[ep_id]})
        if route == "progress":
            progress_calls.append(await request.json())
            return web.json_response({"results": []})
        if route == "mark_episode_uncompleted":
            uncomplete_calls.append(await request.json())
            return web.json_response({"detail": "Episode marked as uncompleted."})
        raise web.HTTPNotFound

    app = web.Application()
    app.router.add_route("*", "/api/data/{route:.+}", api)
    async with TestServer(app) as server:
        step = await mass.config.setup_provider(DOMAIN)
        step = await mass.config.submit_setup_flow(
            step.flow_id, {"server_url": str(server.make_url("/")), "api_key": "test-personal-key"}
        )
        assert step.result, step.errors
        provider = mass.get_provider(step.result["instance_id"])
        assert isinstance(provider, MusicProvider)

        ep_one = await provider.get_podcast_episode("1")
        ep_two = await provider.get_podcast_episode("2")
        kind = MediaType.PODCAST_EPISODE

        await provider.on_played(
            kind, "2", fully_played=False, position=0, media_item=ep_two, is_playing=False
        )
        assert uncomplete_calls == [{"episode_id": 2, "user_id": 7, "is_youtube": False}]
        assert progress_calls == []

        uncomplete_calls.clear()
        await provider.on_played(
            kind, "2", fully_played=False, position=0, media_item=ep_two, is_playing=True
        )
        assert uncomplete_calls == []
        assert len(progress_calls) == 1

        progress_calls.clear()
        await provider.on_played(
            kind, "1", fully_played=True, position=0, media_item=ep_one, is_playing=False
        )
        assert progress_calls[0]["updates"][0]["finished"] is True
