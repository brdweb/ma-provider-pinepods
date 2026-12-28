"""Load PinePods in a real Music Assistant server against a test HTTP service."""

import asyncio
import time
from datetime import UTC, datetime
from typing import Any

import pytest
from aiohttp import ClientSession, web
from aiohttp.test_utils import TestServer
from music_assistant_models.enums import LinkType, MediaType, ProviderTier
from music_assistant_models.errors import MediaNotFoundError, ProviderUnavailableError
from music_assistant_models.media_items import (
    ItemMapping,
    Podcast,
    PodcastEpisode,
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


async def test_episode_release_date(mass: MusicAssistant) -> None:
    """Episode release_date parses naive and aware ISO dates as UTC."""
    episodes = {
        "1": {
            "episodeid": 1,
            "podcastid": 3,
            "podcastname": "Example",
            "episodetitle": "Naive",
            "episodepubdate": "2026-12-27T10:15:00",
        },
        "2": {
            "episodeid": 2,
            "podcastid": 3,
            "podcastname": "Example",
            "episodetitle": "Aware",
            "episodepubdate": "2026-12-27T05:15:00-05:00",
        },
        "3": {
            "episodeid": 3,
            "podcastid": 3,
            "podcastname": "Example",
            "episodetitle": "Invalid",
            "episodepubdate": "not-a-date",
        },
    }

    async def api(request: web.Request) -> web.Response:
        route = request.match_info["route"]
        if route == "get_user":
            return web.json_response({"retrieved_id": 7})
        if route == "get_episode_metadata":
            ep_id = str((await request.json())["episode_id"])
            return web.json_response({"episode": episodes[ep_id]})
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

        expected = datetime(2026, 12, 27, 10, 15, tzinfo=UTC)
        assert (await provider.get_podcast_episode("1")).metadata.release_date == expected
        assert (await provider.get_podcast_episode("2")).metadata.release_date == expected
        assert (await provider.get_podcast_episode("3")).metadata.release_date is None


async def test_progress_sync_feeds_in_progress_row(mass: MusicAssistant) -> None:
    """Podcast sync mirrors PinePods history into MA's playlog without echoing writes."""
    if not await mass.webserver.auth.list_users():
        await mass.webserver.auth.create_user("tester")
    history: list[dict[str, Any]] = []
    metadata_calls = 0
    progress_posts = 0

    async def api(request: web.Request) -> web.Response:
        nonlocal metadata_calls, progress_posts
        route = request.match_info["route"]
        if route == "get_user":
            return web.json_response({"retrieved_id": 7})
        if route == "return_pods_extra/7":
            return web.json_response(
                {"pods": [{"podcastid": 3, "podcastname": "Example", "episodecount": 2}]}
            )
        if route == "podcast_episodes":
            return web.json_response({"episodes": [], "total": 0})
        if route == "user_history/7":
            return web.json_response({"data": history, "total": len(history)})
        if route == "get_episode_metadata":
            metadata_calls += 1
        if route == "progress":
            progress_posts += 1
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

        def _row(ep_id: int, duration: int, *, completed: bool, date: str) -> dict[str, Any]:
            return {
                "episodeid": ep_id,
                "podcastname": "Example",
                "episodetitle": f"Episode {ep_id}",
                "episodeduration": 900,
                "listenduration": duration,
                "completed": completed,
                "listendate": date,
            }

        history[:] = [_row(9, 240, completed=False, date="2026-12-27T10:00:00")]
        await provider.sync_library(MediaType.PODCAST)
        assert [item.item_id for item in await mass.music.in_progress_items()] == ["9"]

        history[:] = [
            _row(9, 900, completed=True, date="2026-12-27T11:00:00"),
            _row(10, 120, completed=False, date="2026-12-27T12:00:00"),
        ]
        await provider.sync_library(MediaType.PODCAST)
        assert [item.item_id for item in await mass.music.in_progress_items()] == ["10"]

        history[:] = [_row(10, 0, completed=False, date="2026-12-27T13:00:00")]
        await provider.sync_library(MediaType.PODCAST)
        assert await mass.music.in_progress_items() == []
        assert metadata_calls == 0
        assert progress_posts == 0


async def test_recommendations(mass: MusicAssistant) -> None:
    """Home/Discover rows expose live in-progress, recent and optional queue episodes."""
    requests: list[str] = []

    def _ep(ep_id: int, *, completed: bool = False, youtube: bool = False) -> dict[str, Any]:
        return {
            "episodeid": ep_id,
            "podcastid": 3,
            "podcastname": "Example",
            "episodetitle": f"Episode {ep_id}",
            "episodeduration": 600,
            "completed": completed,
            "listenduration": 180 if not completed else 600,
            "is_youtube": youtube,
        }

    payloads: dict[str, dict[str, Any]] = {
        "user_history/7": {"data": [_ep(1), _ep(2, youtube=True)], "total": 2},
        "return_episodes/7": {
            "episodes": [_ep(3, completed=False), _ep(4, completed=True), _ep(5, youtube=True)],
            "total": 3,
        },
        "get_queued_episodes": {"data": [_ep(6), _ep(7, youtube=True)]},
    }

    async def api(request: web.Request) -> web.Response:
        route = request.match_info["route"]
        requests.append(route)
        if route == "get_user":
            return web.json_response({"retrieved_id": 7})
        if route in payloads:
            return web.json_response(payloads[route])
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

        requests.clear()
        rows = await provider.get_recommendations()
        assert requests == []
        assert [(r.item_id, r.enabled_by_default, r.supports_hide_played) for r in rows] == [
            ("in_progress", True, False),
            ("recent", True, True),
            ("queue", False, False),
        ]

        recs = mass.music.recommendations
        assert [
            i.item_id for i in await recs.get_recommendation_items(instance_id, "in_progress")
        ] == ["1"]
        assert [i.item_id for i in await recs.get_recommendation_items(instance_id, "recent")] == [
            "3",
            "4",
        ]
        assert [
            i.item_id
            for i in await recs.get_recommendation_items(instance_id, "recent", hide_played=True)
        ] == ["3"]
        assert [i.item_id for i in await recs.get_recommendation_items(instance_id, "queue")] == [
            "6"
        ]
        assert list(await recs.get_recommendation_items(instance_id, "unknown")) == []


async def test_podcast_metadata_and_favorites(mass: MusicAssistant) -> None:
    """Podcast metadata populates cleanly and favorites stay two-way without dislikes."""
    if not await mass.webserver.auth.list_users():
        await mass.webserver.auth.create_user("tester")
    toggles: list[dict[str, Any]] = []
    pods = [
        {
            "podcastid": 3,
            "podcastname": "Fav Show",
            "categories": {"102": "Technology", "103": " "},
            "explicit": True,
            "websiteurl": "https://example.org/show",
            "isfavorite": True,
        },
        {
            "podcastid": 4,
            "podcastname": "Plain Show",
            "categories": {},
            "explicit": False,
            "websiteurl": "https://user:pass@example.org/bad",
            "isfavorite": False,
        },
    ]

    async def api(request: web.Request) -> web.Response:
        route = request.match_info["route"]
        if route == "get_user":
            return web.json_response({"retrieved_id": 7})
        if route == "return_pods_extra/7":
            return web.json_response({"pods": pods})
        if route == "get_podcast_details":
            return web.json_response({"details": {"podcastid": 5, "podcastname": "NoFav"}})
        if route == "podcast_episodes":
            return web.json_response({"episodes": [], "total": 0})
        if route == "user_history/7":
            return web.json_response({"data": [], "total": 0})
        if route == "podcast/toggle_favorite":
            assert request.method == "PUT"
            toggles.append(await request.json())
            return web.json_response({"detail": "ok"})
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

        listed = [pod async for pod in provider.get_library_podcasts()]
        fav_pod, plain_pod = listed
        assert fav_pod.metadata.genres == {"Technology"}
        assert fav_pod.metadata.explicit is True
        assert fav_pod.metadata.links is not None
        assert [(link.type, link.url) for link in fav_pod.metadata.links] == [
            (LinkType.WEBSITE, "https://example.org/show")
        ]
        assert fav_pod.favorite is True
        assert plain_pod.metadata.explicit is False
        assert not plain_pod.metadata.links
        assert plain_pod.favorite is None
        assert (await provider.get_podcast("5")).favorite is None

        await provider.set_favorite("3", MediaType.PODCAST, favorite=True)
        await provider.set_favorite("3", MediaType.PODCAST, favorite=False)
        await provider.set_favorite("3", MediaType.PODCAST, favorite=None)
        await provider.set_favorite("3", MediaType.PLAYLIST, favorite=True)
        assert toggles == [
            {"user_id": 7, "podcast_id": 3, "is_favorite": True},
            {"user_id": 7, "podcast_id": 3, "is_favorite": False},
            {"user_id": 7, "podcast_id": 3, "is_favorite": False},
        ]

        await provider.sync_library(MediaType.PODCAST)
        stored = await mass.music.podcasts.get_library_item_by_prov_id("4", instance_id)
        assert stored is not None
        assert stored.uri is not None
        await mass.music.set_item_favorite(stored.uri, favorite=True)
        assert toggles[-1] == {"user_id": 7, "podcast_id": 4, "is_favorite": True}


async def test_episode_chapters_people_and_feed_transcript(mass: MusicAssistant) -> None:
    """Episode details attach chapters, people and cached Podcasting 2.0 transcripts."""
    fetched_urls: list[str] = []
    p2_data = {
        "chapters": [
            {"startTime": 0, "title": "Intro"},
            {"startTime": 30, "title": "Hidden", "toc": False},
            {"startTime": 60, "title": "Main", "endTime": 120},
        ],
        "people": [{"name": "Alice"}, {"name": "alice"}, {"name": "Bob"}],
        "transcripts": [
            {"url": "https://example.org/t.txt", "mime_type": "text/plain"},
            {"url": "https://example.org/t.vtt", "mime_type": "text/vtt; charset=utf-8"},
        ],
    }
    responses: dict[str, dict[str, Any]] = {
        "get_user": {"retrieved_id": 7},
        "get_episode_metadata": {
            "episode": {"episodeid": 9, "podcastid": 3, "podcastname": "Ex", "episodetitle": "Feed"}
        },
        "fetch_podcasting_2_data": p2_data,
    }

    async def api(request: web.Request) -> web.Response:
        route = request.match_info["route"]
        if route == "fetch_transcript":
            fetched_urls.append(str((await request.json())["url"]))
            return web.json_response(
                {
                    "success": True,
                    "content": "WEBVTT\n\n00:00:00.000 --> 00:00:02.000\nHello world\n",
                }
            )
        if route in responses:
            return web.json_response(responses[route])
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

        ep = await provider.get_podcast_episode("9")
        assert ep.metadata.chapters is not None
        assert [(c.position, c.name, c.start, c.end) for c in ep.metadata.chapters] == [
            (1, "Intro", 0.0, None),
            (2, "Main", 60.0, 120.0),
        ]
        assert ep.metadata.performers == {"Alice", "Bob"}
        assert ep.metadata.has_transcript is True

        text, cues = await provider.get_podcast_episode_transcript("9")
        assert text == "Hello world"
        assert cues is not None
        assert len(cues) == 1
        assert fetched_urls == ["https://example.org/t.vtt"]
        # Second fetch serves from cache without calling fetch_transcript again.
        assert await provider.get_podcast_episode_transcript("9") == (text, cues)
        assert fetched_urls == ["https://example.org/t.vtt"]


async def test_episode_stored_and_missing_transcripts(mass: MusicAssistant) -> None:
    """AI-generated and uploaded transcripts resolve via internal URLs; errors yield None."""
    fetched_urls: list[str] = []
    stored_map = {
        "10": {"transcript": "AI body", "uploaded": None},
        "11": {"transcript": None, "uploaded": {"filename": "notes.txt"}},
    }
    bodies = {
        "pinepods-internal://transcript/10": ("1\n00:00:00,000 --> 00:00:02,000\nGenerated line\n"),
        "pinepods-internal://transcript/upload/11": "Plain uploaded transcript",
    }

    async def api(request: web.Request) -> web.Response:
        route = request.match_info["route"]
        if route == "get_user":
            return web.json_response({"retrieved_id": 7})
        if route == "get_episode_metadata":
            ep_id = str((await request.json())["episode_id"])
            return web.json_response(
                {
                    "episode": {
                        "episodeid": int(ep_id),
                        "podcastid": 3,
                        "podcastname": "Ex",
                        "episodetitle": ep_id,
                    }
                }
            )
        if route == "fetch_podcasting_2_data":
            return (
                web.Response(status=500)
                if request.query["episode_id"] == "12"
                else web.json_response({"chapters": [], "people": [], "transcripts": []})
            )
        if route == "episode_transcript":
            ep_id = request.query["episode_id"]
            return (
                web.Response(status=404) if ep_id == "12" else web.json_response(stored_map[ep_id])
            )
        if route == "fetch_transcript":
            url = str((await request.json())["url"])
            fetched_urls.append(url)
            return web.json_response({"success": True, "content": bodies[url]})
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

        assert (await provider.get_podcast_episode("10")).metadata.has_transcript is True
        ai_text, ai_cues = await provider.get_podcast_episode_transcript("10")
        assert ai_text == "Generated line"
        assert ai_cues is not None
        assert fetched_urls[-1] == "pinepods-internal://transcript/10"

        assert (await provider.get_podcast_episode("11")).metadata.has_transcript is True
        assert await provider.get_podcast_episode_transcript("11") == (
            "Plain uploaded transcript",
            None,
        )
        assert fetched_urls[-1] == "pinepods-internal://transcript/upload/11"

        assert (await provider.get_podcast_episode("12")).metadata.has_transcript is False
        assert await provider.get_podcast_episode_transcript("12") == (None, None)


async def test_unplay_and_zero_duration_completion(mass: MusicAssistant) -> None:
    """Zero-position stops clear completion and zero-duration completions mark finished."""
    unplayed: list[dict[str, Any]] = []
    progress: list[dict[str, Any]] = []

    async def api(request: web.Request) -> web.Response:
        route = request.match_info["route"]
        if route == "get_user":
            return web.json_response({"retrieved_id": 7})
        if route == "mark_episode_uncompleted":
            unplayed.append(await request.json())
            return web.json_response({"ok": True})
        if route == "progress":
            progress.append(await request.json())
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
        instance_id = step.result["instance_id"]
        provider = mass.get_provider(instance_id)
        assert isinstance(provider, MusicProvider)

        episode = PodcastEpisode(
            item_id="9",
            provider=instance_id,
            name="Zero",
            position=1,
            duration=0,
            podcast=ItemMapping(
                media_type=MediaType.PODCAST,
                item_id="3",
                provider=instance_id,
                name="Ex",
            ),
            provider_mappings={
                ProviderMapping(item_id="9", provider_domain=DOMAIN, provider_instance=instance_id)
            },
        )
        kind = MediaType.PODCAST_EPISODE
        await provider.on_played(
            kind, "9", fully_played=False, position=0, media_item=episode, is_playing=False
        )
        assert unplayed == [{"episode_id": 9, "user_id": 7, "is_youtube": False}]
        assert progress == []

        await provider.on_played(
            kind, "9", fully_played=True, position=0, media_item=episode, is_playing=False
        )
        assert len(progress) == 1
        assert progress[0]["updates"][0]["finished"] is True


async def test_search_podcasts_and_playlists(mass: MusicAssistant) -> None:
    """Playlist search matches name and description without querying episode search."""
    search_hits = 0

    async def api(request: web.Request) -> web.Response:
        nonlocal search_hits
        route = request.match_info["route"]
        if route == "get_user":
            return web.json_response({"retrieved_id": 7})
        if route == "search_data":
            search_hits += 1
            return web.json_response({"data": [{"podcastid": 3, "is_youtube": False}]})
        if route == "return_pods_extra/7":
            return web.json_response(
                {
                    "pods": [
                        {"podcastid": 3, "podcastname": "Example Show"},
                        {"podcastid": 4, "podcastname": "Other"},
                    ]
                }
            )
        if route == "get_playlists":
            return web.json_response(
                {
                    "playlists": [
                        {"playlist_id": 1, "name": "Example Mix", "description": "Daily picks"},
                        {"playlist_id": 2, "name": "Commute", "description": "Short episodes"},
                        {"playlist_id": 3, "name": "Short Walks", "description": "Morning"},
                    ]
                }
            )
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

        playlist_only = await provider.search("short", [MediaType.PLAYLIST], limit=1)
        assert search_hits == 0
        assert playlist_only.podcasts == []
        assert [p.item_id for p in playlist_only.playlists] == ["2"]

        both = await provider.search("example", [MediaType.PODCAST, MediaType.PLAYLIST], limit=5)
        assert search_hits == 1
        assert [p.item_id for p in both.podcasts] == ["3"]
        assert [p.item_id for p in both.playlists] == ["1"]
