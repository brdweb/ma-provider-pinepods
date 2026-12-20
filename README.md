# PinePods for Music Assistant

Browse your PinePods subscriptions, queue, playlists, saved episodes, downloads, listening history in progress and recent episodes in Music Assistant. Episodes use Music Assistant's podcast player, including its playback speed and resume controls. Stops, position updates and completions sync back to the same PinePods account. PinePods playlists also appear on Music Assistant's Playlists page, where each one plays as a whole. PinePods fills them by its own rules, so they are read-only here, and Music Assistant refreshes their contents about every 15 minutes.

## Setup

For development, use Music Assistant's community-provider loader. With Python 3.14, uv and the Music Assistant system dependencies installed, run `uv sync --locked` and `scripts/run.sh` from this checkout. Open Music Assistant, choose **Settings → Music sources → Add → PinePods**, then enter your server's HTTP or HTTPS origin and a personal PinePods API key. Use one provider instance per account. Music Assistant must be able to reach PinePods and the episode enclosures.

The provider targets the Music Assistant 2.11 community-provider API and is tested against Music Assistant 2.11.1 and the 2.12 nightlies. It needs PinePods 0.9.3 or later, the first release with the progress endpoint; earlier servers reject every progress report. Server downloads and local-media episodes stream through PinePods. Private feeds requiring enclosure credentials should be downloaded on the server first. YouTube channels are outside this provider's library.

## Using a PinePods client

Enable the Music Assistant bridge in PinePods web settings. Use the same origin for the bridge's external PinePods URL and for this provider's server URL. A compatible bridge recognizes the matching account and sends native podcast episodes. Direct URL playback remains available with the bridge alone or for an explicitly selected alternate enclosure.

## Development

Run `uv run pytest` for file validation and Music Assistant setup, library, stream and progress tests. Use an isolated PinePods account for listening tests. In Music Assistant, play a podcast, seek and pause. Check that PinePods displays the saved position. Seek on a PinePods client, then check that Music Assistant resumes there.

Apache-2.0.
