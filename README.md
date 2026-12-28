# PinePods for Music Assistant

Browse your PinePods subscriptions, queue, playlists, saved episodes, downloads, listening history in progress and recent episodes in Music Assistant. PinePods also surfaces **In progress**, **Recent episodes** and optional **Queue** rows on Music Assistant's Home/Discover page, sets episode release dates for **Latest podcast episodes**, and syncs listening progress started on PinePods clients into Music Assistant's **In progress** row during podcast syncs. Episodes use Music Assistant's podcast player, including its playback speed and resume controls. Stops, position updates and completions sync back to the same PinePods account. PinePods playlists also appear on Music Assistant's Playlists page, where each one plays as a whole. PinePods fills them by its own rules, so they are read-only here, and Music Assistant refreshes their contents about every 15 minutes.

## Setup

For development, use Music Assistant's community-provider loader. With Python 3.14, uv and the Music Assistant system dependencies installed, run `uv sync --locked` and `scripts/run.sh` from this checkout. Open Music Assistant, choose **Settings → Music sources → Add → PinePods**, then enter your server's HTTP or HTTPS origin and a personal PinePods API key. Use one provider instance per account. Music Assistant must be able to reach PinePods and the episode enclosures.

The provider targets the Music Assistant 2.11 community-provider API and is tested against Music Assistant 2.11.1 and the 2.12 nightlies. It needs PinePods 0.9.3 or later, the first release with the progress endpoint; earlier servers reject every progress report. Newer PinePods builds (after 0.9.3, with PR #1241) also attribute listening stats to `music_assistant` and return `progress_updated_at` timestamps for cross-device resume arbitration. Server downloads and local-media episodes stream through PinePods. Private feeds requiring enclosure credentials should be downloaded on the server first. Single episodes added from a link in PinePods can be played from queues, saved lists, downloads and playlists, while staying outside library podcast subscriptions. YouTube channels are outside this provider's library.

## Using a PinePods client

Upstream PinePods moved speaker bridges out of core into its plugin system rather than a built-in web setting. When using a compatible bridge (such as a PinePods plugin or fork with the Music Assistant bridge) configured with the same external PinePods origin URL as this provider's server URL, the bridge recognizes the matching account (via `pinepods_account`) and sends native podcast episodes. Direct URL playback remains available with the bridge alone or for an explicitly selected alternate enclosure.

## Development

Run `uv run pytest` for file validation and Music Assistant setup, library, stream and progress tests. Use an isolated PinePods account for listening tests. In Music Assistant, play a podcast, seek and pause. Check that PinePods displays the saved position. Seek on a PinePods client, then check that Music Assistant resumes there.

Apache-2.0.
