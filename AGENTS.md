# Agent guide for JellyBloom

Use this guide when helping someone install JellyBloom or contributing changes.
Read `README.md`, `compose.yaml`, `configure.py`, `.env.example` and
`vpn.env.example` before changing configuration. Follow the operator's scope;
do not assume access to the maintainer's infrastructure or credentials.

## Installation workflow

1. Inspect the host without changing it: operating system, Python 3, Docker with
   Compose, available disk space, port conflicts and existing configuration.
   JellyBloom expects Linux and an existing Jellyfin, Seerr and Prowlarr setup.
2. Ask the operator for service addresses, the Jellyfin user ID, storage paths,
   ownership IDs, cache limits and a torrent-capable Gluetun VPN provider.
   Addresses must be reachable from containers; `localhost` is not the host.
   Explain proposed mounts, service changes and storage use before applying them.
3. Use `python3 configure.py` with the operator at the terminal, or their approved
   protected local configuration. The helper uses hidden credential prompts,
   generates the operator token and refuses to overwrite an existing `.env`.
   It does not configure the VPN provider or start services. Do not run example
   credentials as if they were real, or replace existing credentials silently.
4. Finish `vpn.env` using the provider's instructions. Confirm `PUID`/`PGID`,
   dedicated data/cache/library/backup directories and enough free local disk.
   Do not recursively change ownership on an existing media collection.
5. Run `python3 configure.py --check`. It validates local configuration and
   Compose without starting services. Fix errors before continuing.
6. With permission, mount the new library into Jellyfin as documented and create
   separate test Shows and Movies libraries. Exclude `_staging`, backups and
   `.retired-sources`. Preserve existing library roots, accounts and profiles.
7. With permission, run `docker compose up -d --build`, then
   `docker compose ps`. Confirm VPN and bridge health before configuring Seerr's
   Radarr/Sonarr entries from the README. Changing the default server affects
   future requests; do not replace an existing default without approval.
8. Run `python3 configure.py --check --online` from this repository. It checks
   credentials and service access from inside the running bridge. It does not
   prove source availability, playback or offline downloads.
9. Request one operator-approved movie or episode in the test library. Verify
   admission/indexing, actual Jellyfin playback, seeking and audio selection.
   Report cold-start and repeat results separately. Do not promise instant
   startup or whole-library readiness from one successful test.

## Credentials and safe changes

- Keep `.env`, `vpn.env`, tokens, signed source URLs, logs with credentials and
  runtime data out of Git, issue reports and chat. Use hidden local prompts or
  existing protected files; never put secrets in command-line arguments.
- Keep credential files at mode `600`. Do not print full environment dumps or
  interpolated Compose configuration. The configuration helper's checks report
  errors without printing credential values.
- Keep stream and bridge ports on trusted networks. They are not a public
  authentication boundary; do not expose them directly to the Internet.
- Do not delete/re-request a library, edit worker-state JSON beside a running
  writer, disable the VPN, or change user/watch-history data to make setup pass.
  Inspect before retrying and use supported authenticated job operations.
- Preserve original pointers and `.retired-sources` backups. Repairs do not
  automatically enroll every legacy title or fix every slow/wrong-audio source.

## Optional features

The README's sustained-speed section documents bounded idle-time slow-source
checks and the 24-hour lifetime for new uncached speed proofs. Preserve valid
existing receipts and working media during upgrades. A healthy source is not
proof of uninterrupted future playback; do not promise seamless mid-playback
swapping. If the operator wants to disable the larger checks, set
`STRM_HEALTH_SPEED_PROBES_PER_TICK=0`, not a library deletion or VPN bypass.
For existing installs follow the README upgrade steps, wait for idle playback,
and retain `.env`, `vpn.env`, worker state and `.retired-sources` backups.

HLS, audio upgrades and the STRM MediaInfo plugin are opt-in. Read their README
sections and explain the limitations before enabling them. Web-source discovery
does not use the torrent VPN. Do not claim native HLS offline downloads are
included. Never enable catalogue crawling just to validate an installation.

The plugin requires the exact target Jellyfin API assemblies and compatible
.NET SDK. Back up Jellyfin configuration, use the operator's maintenance process,
configure narrow library/source allowlists, and verify one existing item after
installation. Do not deploy plugin binaries built for a different server version.

## Contributions and Git identity

- Inspect `git status --short` and preserve unrelated work. Keep changes scoped
  and use the smallest relevant existing tests. Setup helper tests run with
  `python3 -m unittest test_configure`; gateway tests use `(cd gateway && go test ./...)`.
  Bridge tests are documented in the README and can take several minutes.
- Verify the GitHub account explicitly designated for this repository before
  any push. Check the authenticated actor and both Git author and committer
  identities; use that account's GitHub noreply address. Never fall back to a
  different account, import personal commit history, or change a shared login.
- Never commit deployment-specific hostnames, personal contact details, real
  network addresses, credentials or runtime evidence. Keep examples generic.
- Do not publish a private repository or change its visibility without the
  owner's explicit permission. Report what was changed, what was tested and
  any manual steps that remain; do not equate container health with playback.
