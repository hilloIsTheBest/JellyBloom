# JellyBloom

An add-on for an existing **Jellyfin + Seerr + Prowlarr** setup. When someone requests a movie or
season in Seerr, it finds torrents, checks that they really stream, saves the first part of each
file for a quick start, and adds small `.strm` files to your Jellyfin library. The rest streams
through your own server, so no paid debrid service is needed.

> Early version. Expect rough edges, and try it on a separate Jellyfin library first.

Torrent streaming is the default. HLS sources, audio upgrades and the Jellyfin
metadata plugin are optional and experimental. The custom integration needed
for native Jellyfin HLS downloads is not included; do not assume offline HLS
downloads work in a standard installation.

## What runs

| Part | Job |
| --- | --- |
| `bridge` | Reads Seerr requests, picks and tests torrents, writes the library |
| `gateway` | Serves video to Jellyfin and keeps the saved parts within your storage limit |
| `torrserver` | [TorrServer](https://github.com/YouROK/TorrServer), the torrent streaming engine, built here with one fix for a freeze after a failed read |
| `vpn` | [Gluetun](https://github.com/qdm12/gluetun). TorrServer has no other way out |

## Before you start

- Docker with Compose, on Linux
- Working Jellyfin, Seerr and Prowlarr (with at least one indexer), and a TMDB API key
- A VPN provider supported by Gluetun that allows torrents
- Free space beyond your cache limit: preparation pauses when the disk has less than 64 GB free
  (`MIN_FREE_GB`)
- `DATA_DIR` on a local disk, not a network share

## Set up with an AI agent

Clone or download this repository, then open its directory in your coding agent.
[AGENTS.md](AGENTS.md) contains the setup workflow, credential-handling rules,
validation steps and limits. Give the agent this prompt:

```text
Read README.md and AGENTS.md, then help me install JellyBloom.
Check my environment and explain the required changes first. Use protected local
configuration for credentials, preserve my existing library, and start with a
separate test library. Verify configuration and real playback before calling
the setup complete. Keep optional HLS and plugin features off unless I choose them.
```

An agent still needs your service details, VPN configuration and permission to
change Jellyfin or Seerr. Do not paste API keys into a public issue or chat.

## Install manually

1. Run the setup helper (Python 3, no additional Python packages):

   ```sh
   python3 configure.py
   ```

   It asks for service addresses/keys and storage paths, generates the operator
   token, creates directories as your current account, and writes credential
   files with mode `600`. It never overwrites an existing `.env` or `vpn.env`,
   starts services, or changes your existing Jellyfin server. Use addresses
   reachable from Docker, not `localhost`; set `PUID`/`PGID` in `.env` to the
   account that owns the directories. Fill `vpn.env` using the provider examples.
   The helper supports literal unquoted/single-quoted settings, not shell scripts.

   Alternatively, copy and edit the examples manually:

   ```sh
   cp .env.example .env
   cp vpn.env.example vpn.env
   chmod 600 .env vpn.env
   mkdir -p data/bridge data/torrserver cache library/TV library/Movies library/_staging
   ```

2. Mount `LIBRARY_DIR` in your Jellyfin container **with write access**, at the path you set as
   `JELLYFIN_LIBRARY_PATH`. Deleting a title in Jellyfin only works when Jellyfin can write there.
3. In Jellyfin, add a Shows library for `TV` and a Movies library for `Movies` inside that path.
   Do not add `_staging`.
4. Start it:

   ```sh
   docker compose up -d --build
   docker compose ps
   ```

   `vpn` and `bridge` should say `healthy`.
   Check settings before starting with `python3 configure.py --check`.
   Once the bridge is running, `python3 configure.py --check --online` checks
   service credentials and Jellyfin user access **from inside its container**.
   It does not print API keys or prove playback: finish by requesting and playing
   a real movie/episode. These checks do not install or enable the optional plugin.
5. In Seerr, open **Settings > Services** and add this add-on twice, as a Radarr and as a Sonarr
   server. It answers like both, so no real Radarr or Sonarr is needed:

   | Setting | Radarr entry | Sonarr entry |
   | --- | --- | --- |
   | Default server | on | on |
   | Hostname and port | this machine's address, `5002` | the same |
   | API key | your `SECRET_TOKEN` | the same |
   | URL base | `/radarr` | `/sonarr` |
   | Quality and language profile | Any | Any |
   | Root folder | `/strm/Movies` | `/strm/TV` |
   | Season folders | - | on |

   Press **Test** to load the choices. Leave **Enable scan** off. If you already have a real Radarr
   or Sonarr, only one server can be the default; the person approving a request can pick the other.
6. Request something in Seerr. Work starts at once. Follow progress with
   `docker compose logs -f bridge`. Requests made before step 5 must be made again.

A season can take hours, because every episode is checked.

## Storage

You set the limits in `.env`:

| Setting | Meaning |
| --- | --- |
| `CACHE_TOTAL_GB` | Limit for everything saved |
| `CACHE_STARTS_GB` | Share for the first part of library files |
| `CACHE_WATCHED_GB` | Share for recently watched video |
| `MIN_FREE_GB` | Free space to keep on the disk. Preparation pauses below it |

Clean-up runs about every 15 minutes, so use can go slightly over for a short time. Finished video
is removed after 3 days and unfinished video after 14. Files that are playing or being tested stay.

## Missing episodes

Requested regular seasons are prepared and published earliest first. A blocked
season holds later requested seasons, not already visible episodes; unrequested
earlier seasons and optional specials do not block a season-only request.
`STRICT_SEASON_ORDER=rotating` restores the previous round-robin policy.

- Only the newest episode missing: the season appears after 1 to 24 hours.
- One or two episodes missing, at most a third of the season: it appears after 7 days.
- More missing: the season stays hidden while the search continues.

Seerr's overall title status stays partial until all requested, aired seasons
are ready. Verified complete seasons receive their own available flags even
while the remaining seasons are deferred. Seerr currently requires two API
updates for that operation: update the complete seasons, then restore partial
title status. A failed operation is logged and retried by reconciliation.

## Existing-library repairs

The health worker requires repeated source failures and a working-origin control
before it queues a repair. Busy sources and a VPN outage are not dead media.
Repairs qualify replacements before changing existing pointers; they do not wipe
the library, remove physical videos, or create another paid Seerr request.
Replaced TV pointers are archived, without automatic expiry, as JSON under
`LIBRARY_DIR/.retired-sources/<job-id>/`. Include that hidden directory in your
backups; it is separate from worker-state snapshots. Never add it as a Jellyfin
library. Each JSON object's `replaced` map holds library-relative paths and their
original pointer contents. It does not contain downloaded video.

For an existing, idle **strict-TV repair job**, an operator can POST
`{"requalify":true}` to `/jobs/<job-id>/retry` with the `X-Secret` header set to
`SECRET_TOKEN`. This forces fresh admission instead of closing the repair merely
because a byte-range probe now succeeds. It stays behind viewer requests and
never deletes existing episodes while alternatives are being tested. Ordinary
retries keep their existing behavior. Do not retry every legacy title blindly;
inspect the admitted/indexed source and actual audio first.

## Sustained speed and slow-source repair

New torrent speed proofs expire after **24 hours** unless the whole file is
cached. Existing valid proofs keep their original expiry, so an update does not
instantly requalify the entire library. Fully cached files keep the normal
coverage checks and longer proof lifetime.

Idle health checks can also detect torrents that still respond but stream too
slowly. By default, at most two larger checks run per tick, using distinct ranges
beyond the gateway's cached prefix and previously sampled bytes. Each is capped at 8 MiB
and scaled down for lower-bitrate media. Cold-start delay is excluded from
transfer speed. A slow strike requires at least five seconds below 1.2 times
the episode's average bitrate and another speed-qualified origin in the same
tick. Three corroborated strikes, at most two hours apart, queue the existing repair
pipeline; a single dip or an uncorroborated slowdown does not.

Checks yield to viewers and foreground requests. Unknown runtime, busy origins
and short or partial speed samples do not condemn a source. Recovered speed,
full cache or a changed source clears strikes. Slow-source repairs require fresh
admission rather than closing just because a small byte-range read works.
Working files stay in place until replacements qualify; there is no automatic
mid-playback source swap. HLS keeps its existing health path.

Optional `.env` controls:

| Setting | Default | Purpose |
| --- | ---: | --- |
| `STRICT_SPEED_EVIDENCE_TTL_SECONDS` | 86400 | New uncached speed-proof lifetime |
| `STRM_HEALTH_SPEED_PROBE_BYTES` | 8388608 | Maximum bytes per larger check; at least 1048576 |
| `STRM_HEALTH_SPEED_PROBES_PER_TICK` | 2 | Larger checks per tick; `0` disables them |
| `STRM_HEALTH_SPEED_FACTOR` | 1.2 | Required throughput relative to average bitrate |
| `STRM_HEALTH_SPEED_MIN_SECONDS` | 5 | Minimum flow duration for a slow strike |
| `STRM_HEALTH_SLOW_CONFIRM_SECONDS` | 7200 | Maximum gap between slow strikes |

These are bounded samples, not a guarantee against future peer slowdowns or
bitrate spikes. Fully local downloads provide a stronger playback guarantee.

## Updating an existing installation

Update when nobody is watching. Back up your configuration, bridge state and
library, including `.retired-sources`, then run:

```sh
git pull --ff-only
python3 configure.py --check
docker compose up -d --build --no-deps bridge
docker compose ps bridge
```

Older `.env` files do not need the new controls: Compose supplies their defaults.
Do not rerun setup or replace existing `.env`/`vpn.env` files. This update does
not require restarting Jellyfin, the gateway or VPN, or deleting/re-requesting
your library. Check bridge health and an operator-approved request/playback
afterward; a healthy container alone does not prove every source works.

## Optional: another torrent finder

`STREAM_FINDER_URLS` accepts Stremio-style add-ons that list torrents per episode. It is off by
default, because the add-on's operator can see which episodes you look up.

## Optional: HLS web sources

Experimental, off by default. The bridge can also select a validated stream
from third-party web players through a headless browser
(`hls-browser`). Those sites see your own address (not the VPN), may stop working
at any time, and you are responsible for what you may access.

With HLS enabled, eligible sources compete instead of automatically preferring
HLS. A ready HLS source leaves up to 45 seconds for torrent discovery and
qualification; if that window expires it remains usable, but cancellation and
active-viewer guards still stop the attempt. Unqualified or still-warming
torrents cannot win. Torrent prefix sizes and admission checks are unchanged.

Among qualified sources the order is actual audio preference, admitted quality
tier, recent failures, estimated cold startup, then throughput headroom for
sub-second startup ties. Headroom is media-seconds delivered per elapsed second,
not a comparison of the transports' different admission thresholds. HLS cold
startup includes browser/manifest overhead and the latest matching proxy reopen;
reused browser context does not erase the original capture cost. Movie torrent
contenders require matching TMDB title/year, cache readiness and two independent
uncached-origin checks (or a full cache), not a fast cached range alone. This is
an estimate from bounded evidence, not a click-to-frame or uptime guarantee.

Background HLS qualification compares every enabled, non-resting provider that
passes admission, including sites serving the same media fingerprint. Ordinary
playback still reopens only the exact admitted stream; it never runs a provider
tournament mid-playback. Generic engine decoding/admission is checked here;
Jellyfin still negotiates device-specific playback at request time, not at
library selection time. No persistent HLS video prefix is enabled.

Add to `.env`, then run `mkdir -p data/hls && docker compose --profile hls up -d --build`:

```sh
HLS_SOURCES_ENABLED=true
HLS_PUBLIC_URL=http://YOUR-SERVER-IP:5002
HLS_RESOLVER_TOKEN=any-long-random-text
# Background discovery of your library and the whole TMDB catalogue.
HLS_CRAWL_LIBRARY=true
HLS_CRAWL_CATALOGUE=false
```

Priority is requested titles, upcoming episodes/seasons, your Jellyfin library,
then catalogue discovery. The last two read manifests, not full videos or hot
prefixes. Availability/failure history survives restarts; temporary stream
addresses are refreshed. A catalogue listing alone never admits a title.
Fresh observed URL/header contexts are reused before opening another browser;
this bounded in-memory cache is not video storage or durable URL archival.

For durable history backups, provision a writable directory on separate storage,
mount it using `BACKUP_DIR`, and set `HLS_BACKUP_DIR=/backups/hls`. Daily verified
SQLite copies are retained, independently of worker-state JSON backups.

Operator-token routes `/hls/status` and `/hls/comparisons?identity=movie-771`
show discovery progress and archived speed results. For a direct comparison:

```sh
docker compose exec bridge python3 hls_benchmark.py --resolver http://hls-browser:5003 \
  --tmdb-id 771 --title 'Home Alone' --runtime 6180 --decode --play-seconds 10
```

This uses bounded admission samples and decodes a frame at beginning/middle/end
through the real proxy; no video files are saved. Use the actual runtime in
seconds. The extra sample checks both video and audio. Discovery time,
transfer speed (MiB/s), and first decoded-frame time
are separate measurements. Existing torrent startup-cache defaults are unchanged.
Run the playback checks before enabling a provider: successful discovery and
fast transfers alone do not establish player or seek compatibility.

## Experimental audio and STRM metadata refresh

Both settings are off by default. `PREFER_ENGLISH_AUDIO=true` inspects actual
audio streams for new movie/episode selections: English first, then the original
language (or Japanese for anime), then unknown audio. Commentary and English
subtitles do not count as an English dub. Existing strict-TV monitors can try
bounded, per-episode English upgrades without withdrawing working episodes.
Attempts rotate through episodes independently, so a missing alternative for one
episode cannot block a verified English improvement for another.
Only verified English improvements replace sources; other episodes retain their
current sources. Unavailable dubs are revisited later, and quality upgrades may
not downgrade verified audio. This does not yet enroll the legacy library or
replace physical downloads. Torrent audio checks read cached data only; speed
qualification reads independent uncached origin ranges. New HLS admission also decodes bounded audio
samples and binds the selected rendition to its stream fingerprint.

With HLS enabled, metadata discovery also schedules separate, idempotent
library-priority audio checks for fulfilled, engine-owned STRM movies. They
use a bounded movie-only scan when the metadata queue is full, without growing
that queue or advancing its normal discovery cursor. These checks
inspect current audio, share the qualified transport tournament, and atomically
publish only a verified English improvement. Active viewers, new requests,
cancellation, changed ownership/source pointers and stale HLS evidence defer
publication. Missing dubs leave the original intact and are revisited after
three days. Physical media and unowned legacy files are not enrolled; internal
upgrade jobs do not appear as duplicate movie requests. Source changes queue
metadata reanalysis, without changing user profiles or remembered choices.

Existing-TV audio-upgrade requests explicitly qualify HLS at library priority;
ordinary library/catalogue discovery remains metadata-only. A still-valid legacy
proof without bound audio can be rechecked without first withdrawing it. Bound
non-English proofs become eligible for explicit audio rechecks after three days,
even when the general admission proof lasts longer. Active
playback defers that replacement, and failed checks retain both the old source
and retry backoff. Requested titles and upcoming episodes still take priority.
Already issued versioned HLS URLs keep a bounded in-memory retired plan (up to
12 hours and 256 revisions), including same-stream signed-address reopening;
their failures or successes cannot change the replacement source's health.
These are playlist/context caches, not persistent video prefixes. They do not
survive process restart or guarantee that an upstream host retains an old cut.

`JF_STRM_REPROBE=true` requires the included **STRM MediaInfo** plugin, tested only
with Jellyfin **12.4.0** and .NET 10. Normal item refresh may retain stale remote
audio tags. This plugin reprobes existing STRM items without replacing their IDs.
It refuses work during active or paused playback and cancels in-progress work
when a viewer appears. New-source and stale-audio discovery share the existing
bounded metadata queue; successful original-language sources are checkpointed,
not reprobed forever. Physical downloaded files are not changed.

Build using a .NET 10 SDK and the API assemblies from the **exact Jellyfin
installation**: `MediaBrowser.Common.dll`, `MediaBrowser.Controller.dll`,
`MediaBrowser.Model.dll`, `Jellyfin.Data.dll`,
`Jellyfin.Database.Implementations.dll`, and `Jellyfin.Api.dll`:

```sh
dotnet build jellyfin/StrmMediaInfo/StrmMediaInfo.csproj -c Release \
  -p:JellyfinReferencePath=/absolute/path/to/exact-jellyfin-assemblies
```

Back up Jellyfin configuration and put the service into maintenance before
installation. Copy only `StrmMediaInfo.dll` and `meta.json` from the build output
into `plugins/StrmMediaInfo_1.2.0.0` under Jellyfin configuration, then restart.
Do not install copied Jellyfin API assemblies. Configure the plugin through
Jellyfin's administrator plugin-configuration API with `AllowedLibraryRoots`
(absolute engine-owned library paths in Jellyfin) and `AllowedSourceOrigins`
(exact scheme/host/port origins from your actual STRM sources). Empty allowlists
fail closed. The plugin ID is `7a146e2b-79d4-4a2d-bfb1-c416dc33c7bc`.

The optional plugin setting `PreferEnglishWithOriginalFallback` changes only
automatic PlaybackInfo audio selection for allowed engine STRM sources and
English-preferring profiles. It prefers ordinary English audio, then the item's
known original language. Explicit and valid remembered selections, default-track
preferences, other language preferences, physical files and out-of-scope sources
are left unchanged. This setting defaults to false and does not change profiles
or fetch original-language metadata during playback.
Playback responses with a supplied or registered device profile are replanned
through the exact server's native compatibility helper after changing the default track;
the transcoding URL must select the same audio. Unknown-profile responses that
already contain a transcoding plan are left unchanged rather than guessed.

Missing original-language metadata is repaired separately, never on the playback
request. With both bridge reprobes and the plugin's fallback enabled, idle
metadata maintenance attempts at most two authoritative language lookups every
five minutes. A viewer or a busy plugin defers the work. Known languages and
physical videos are preserved. Each update verifies TMDB identity, a matching
engine STRM movie/series episode, and its current source revision. Only the
missing original-language field is written through Jellyfin's library API.

Source revisions come from the current bounded STRM file, not Jellyfin's cached
MediaSources URL, which can retain an earlier source. The bridge maps
`JF_STRM_ROOT` to its `STRM_ROOT` mount and refuses missing, oversized or escaping
files. A stale cached URL is never used as a fallback for a failed file read.

To inspect an existing library faster, run a bounded dry run, then explicitly
apply it after reviewing the counts:

```sh
docker compose exec bridge python original_language.py --limit 10
docker compose exec bridge python original_language.py --limit 10 --apply
```

Outside the bridge container, mount the engine STRM files read-only and pass
`--source-root /your/mount --jellyfin-root /media/stream-files` as appropriate.

The command uses the bridge's `JF_URL`, `JF_API_KEY` and `TMDB_API_KEY`
environment settings and requires plugin 1.2. It reports counts, not signed
source URLs or credentials. Missing identities, unusable sources and unknown
language evidence are not guessed; working video remains available.

Check authenticated `GET /StrmMediaInfo/Status`, enable the bridge setting, and
verify an existing stale item preserves its ID and receives correct audio tracks
before reopening access. An unavailable or unconfigured plugin defers work;
the bridge will not claim a cached PlaybackInfo result repaired it.

These settings do not materialize HLS offline downloads or establish full client
compatibility. Test actual Jellyfin startup, seeking and audio selection separately.

## Problems

| What you see | What to check |
| --- | --- |
| Every copy is `rejected slow source` | The VPN exit may be far away. Set `SERVER_COUNTRIES` in `vpn.env` to a country near you, then `docker compose up -d` |
| `vpn` is not healthy | The values in `vpn.env`, then `docker compose logs vpn` |
| Nothing happens after a request | The two entries in Seerr under **Settings > Services**, then the `bridge` log |
| Titles appear but do not play | `STREAM_URL` must be reachable from Jellyfin |
| A season stays hidden | It has too many missing episodes, or no good torrent exists |
| `permission denied` | The folders must belong to `PUID:PGID` |

Keep ports 8090 and 5002 on your home network. The stream port has no login, and the bridge shows
its status without one.

## Legal

This software does not include or host any media. Only use it for content you have the right to
access where you live. You are responsible for the indexers and add-ons you connect.

## Development

```sh
cd bridge && python3 -m unittest
cd gateway && go test ./...
```

The bridge tests need a normal local disk (not a RAM disk) and take several minutes.

MIT licence. TorrServer and Gluetun are separate programs with their own licences.
