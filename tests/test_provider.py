"""Load PinePods in a real Music Assistant server against a test HTTP service."""

from typing import Any

from aiohttp import web
from aiohttp.test_utils import TestServer
from music_assistant_models.enums import MediaType, ProviderTier

from music_assistant.mass import MusicAssistant
from music_assistant.models.music_provider import MusicProvider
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
