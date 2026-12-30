#!/usr/bin/env python3
"""Opt-in native HLS sources (stdlib only). Disabled unless HLS_SOURCES_ENABLED=true.

A durable priority queue resolves one title at a time through a browser resolver,
validates the playlist, and keeps a discovery archive. Players use stable signed
/hls/play/ addresses; the short-lived upstream playlist stays in memory and is
refreshed at use. Only manifests and small bounded samples are ever fetched
outside of real playback, and no media is stored.
"""

import hashlib
import hmac
import ipaddress
import json
import math
import os
import re
import socket
import sqlite3
import subprocess
import tempfile
import threading
import time
import unicodedata
import audio_policy
import source_selection
from datetime import date, datetime, timezone
from http.client import HTTPException
from urllib.error import HTTPError
from urllib.parse import parse_qs, urljoin, urlparse
from urllib.request import HTTPRedirectHandler, Request, build_opener

REQUEST, UPCOMING, LIBRARY, CATALOGUE = 1, 2, 3, 4
PROOF_VERSION = "hls-1"
IDENTITY = re.compile(r"(movie)-([1-9]\d{0,9})|(tv)-([1-9]\d{0,9})-(\d{1,4})-([1-9]\d{0,4})")
PLAY_PATH = "/hls/play/"
MAX_PLAYLIST_BYTES = 4 * 1024 ** 2
MAX_INIT_BYTES = 2 * 1024 ** 2
MAX_SEGMENTS = 20000
MIN_WIDTH, MIN_HEIGHT = 1280, 720
PLAYER_AGENT = "Mozilla/5.0 (X11; Linux x86_64; rv:140.0) Gecko/20100101 Firefox/140.0"


class Rejected(Exception):
    """This stream does not qualify; try another source."""


class ResolverUnavailable(Exception):
    """The browser resolver could not run; no source is at fault."""


class Yield(Exception):
    """Higher-priority work or a viewer needs the lane."""


def is_hls_url(url):
    try:
        return urlparse(url).path.startswith(PLAY_PATH)
    except ValueError:
        return False


def identity_of(kind, tmdb_id, season=None, episode=None):
    if kind == "movie":
        value = f"movie-{int(tmdb_id)}"
    else:
        value = f"tv-{int(tmdb_id)}-{int(season)}-{int(episode)}"
    if not IDENTITY.fullmatch(value):
        raise ValueError("unsupported media identity")
    return value


def parse_identity(value):
    match = IDENTITY.fullmatch(value or "")
    if not match:
        raise ValueError("unsupported media identity")
    if match[1]:
        return {"kind": "movie", "tmdbId": int(match[2])}
    return {"kind": "tv", "tmdbId": int(match[4]), "season": int(match[5]), "episode": int(match[6])}


def slug(title):
    text = unicodedata.normalize("NFKD", title or "").encode("ascii", "ignore").decode()
    return re.sub(r"[^a-z0-9]+", "-", text.lower()).strip("-") or "title"


# ----- Site adapters --------------------------------------------------------

def _player(spec, host, prefix=""):
    if spec["kind"] == "movie":
        return f"{host}{prefix}/movie/{spec['tmdbId']}"
    return f"{host}{prefix}/tv/{spec['tmdbId']}/{spec['season']}/{spec['episode']}"


def _sweetfox_page(spec, meta):
    if spec["kind"] == "movie":
        return f"https://sweetfox.st/#watch/movie/{spec['tmdbId']}"
    return f"https://sweetfox.st/#watch/tv/{spec['tmdbId']}?s={spec['season']}&e={spec['episode']}"


def _waves_page(spec, meta):
    name = f"{spec['tmdbId']}-{slug(meta.get('title'))}"
    if spec["kind"] == "movie":
        return f"https://www.1waves.gd/movies/{name}?streaming=true"
    return (f"https://www.1waves.gd/tv/{name}?streaming=true"
            f"&season={spec['season']}&episode={spec['episode']}")


def _reels_page(spec, meta):
    if spec["kind"] == "movie":
        return f"https://7reels.cc/movie/{spec['tmdbId']}/watch"
    return f"https://7reels.cc/tv/{spec['tmdbId']}/watch?s={spec['season']}&e={spec['episode']}"


def _aether_page(spec, meta):
    name = f"tmdb-{spec['kind']}-{spec['tmdbId']}-{slug(meta.get('title'))}"
    if spec["kind"] == "movie":
        return f"https://aether.st/media/{name}"
    if not meta.get("seasonId") or not meta.get("episodeId"):
        raise Rejected("aether needs TMDB season and episode ids")
    return f"https://aether.st/media/{name}/{meta['seasonId']}/{meta['episodeId']}"


SITES = {
    "sweetfox": {"page": _sweetfox_page, "player": lambda s: _player(s, "player.vidqueen.st", "/embed")},
    "1waves": {"page": _waves_page, "player": lambda s: _player(s, "www.vidy.st")},
    "7reels": {"page": _reels_page, "player": lambda s: _player(s, "www.vidy.st")},
    "aether": {"page": _aether_page, "player": None},
}


def verify_identity(site, spec, meta, capture):
    """The player actually loaded must be for exactly this title and episode.

    Returns (provider key, playlists requested by that player).
    """
    adapter = SITES[site]
    playlists = capture.get("playlists") or []
    if not playlists:
        raise Rejected("no playlist observed")
    if adapter["player"]:
        wanted = adapter["player"](spec)
        frames = {(u.netloc + u.path.rstrip("/")) for u in map(urlparse, capture.get("frames") or [])}
        if wanted not in frames:
            raise Rejected("player loaded a different title or episode")
        host = wanted.split("/", 1)[0]
        playlists = [p for p in playlists
                     if urlparse((p.get("headers") or {}).get("referer", "")).netloc == host]
        if not playlists:
            raise Rejected("playlist was not requested by the expected player")
        return wanted, playlists
    final = urlparse(capture.get("page") or "")
    tail = f"/{meta.get('seasonId')}/{meta.get('episodeId')}" if spec["kind"] == "tv" else ""
    prefix = f"/media/tmdb-{spec['kind']}-{spec['tmdbId']}-"
    path = final.path.rstrip("/")
    if final.netloc != "aether.st" or not path.startswith(prefix) or not path.endswith(tail):
        raise Rejected("page resolved to a different title or episode")
    return f"aether.st{path}", playlists


# ----- Upstream access ------------------------------------------------------

def public_address(url):
    parsed = urlparse(url)
    if parsed.scheme != "https" or not parsed.hostname or parsed.username:
        raise Rejected("upstream address is not plain https")
    try:
        found = socket.getaddrinfo(parsed.hostname, parsed.port or 443, proto=socket.IPPROTO_TCP)
    except OSError as error:
        raise Rejected("upstream host does not resolve") from error
    if not found or any(not ipaddress.ip_address(item[4][0]).is_global for item in found):
        raise Rejected("upstream host is not a public address")


class _CheckedRedirects(HTTPRedirectHandler):
    def redirect_request(self, request, fp, code, msg, headers, newurl):
        public_address(newurl)
        return super().redirect_request(request, fp, code, msg, headers, newurl)


def open_upstream(url, headers, timeout):
    public_address(url)
    return build_opener(_CheckedRedirects).open(Request(url, headers=headers), timeout=timeout)


def upstream_headers(observed):
    """Only replay what the player itself sent."""
    sent = {"User-Agent": (observed or {}).get("user-agent") or PLAYER_AGENT}
    for name in ("origin", "referer"):
        value = (observed or {}).get(name)
        if value and not re.search(r"[\r\n]", value):
            sent[name.title()] = value
    return sent


# ----- Playlists ------------------------------------------------------------

def attributes(line):
    return {key: value.strip('"') for key, value in
            re.findall(r'([A-Z0-9-]+)=("[^"]*"|[^,]*)', line.split(":", 1)[1])}


def parse_playlist(text, base):
    lines = [line.strip() for line in text.splitlines() if line.strip()]
    if not lines or lines[0].lstrip("\ufeff") != "#EXTM3U":
        raise Rejected("not an HLS playlist")
    variants, audio, segments = [], [], []
    init, duration, pending, endlist = None, None, None, False
    for line in lines[1:]:
        if line.startswith(("#EXT-X-KEY", "#EXT-X-SESSION-KEY")):
            if attributes(line).get("METHOD") != "NONE":
                raise Rejected("encrypted stream is not supported")
        elif line.startswith(("#EXT-X-BYTERANGE", "#EXT-X-DISCONTINUITY")):
            raise Rejected("unsupported playlist layout")
        elif line.startswith("#EXT-X-MEDIA:"):
            media = attributes(line)
            if media.get("TYPE") == "AUDIO" and media.get("URI"):
                audio.append({"group": media.get("GROUP-ID"), "url": urljoin(base, media["URI"]),
                              "language": media.get("LANGUAGE", "").lower(),
                              "name": re.sub(r'["\r\n]', "", media.get("NAME", "Audio")),
                              "default": media.get("DEFAULT") == "YES"})
        elif line.startswith("#EXT-X-STREAM-INF:"):
            pending = attributes(line)
        elif line.startswith("#EXT-X-MAP:"):
            mapped = attributes(line)
            if mapped.get("BYTERANGE") or not mapped.get("URI"):
                raise Rejected("unsupported initialization map")
            url = urljoin(base, mapped["URI"])
            if init and init != url:
                raise Rejected("unsupported playlist layout")
            init = url
        elif line.startswith("#EXTINF:"):
            try:
                duration = float(line[8:].split(",")[0])
            except ValueError as error:
                raise Rejected("invalid segment duration") from error
            if not 0 < duration < 600:
                raise Rejected("invalid segment duration")
        elif line == "#EXT-X-ENDLIST":
            endlist = True
        elif not line.startswith("#"):
            if pending is not None:
                size = re.fullmatch(r"(\d+)x(\d+)", pending.get("RESOLUTION", ""))
                variants.append({
                    "url": urljoin(base, line), "audio": pending.get("AUDIO"),
                    "width": int(size[1]) if size else 0, "height": int(size[2]) if size else 0,
                    "bandwidth": int(pending.get("BANDWIDTH") or 0),
                    "codecs": re.sub(r'["\r\n]', "", pending.get("CODECS", "")),
                })
                pending = None
            elif duration is not None:
                segments.append({"url": urljoin(base, line), "duration": duration})
                duration = None
                if len(segments) > MAX_SEGMENTS:
                    raise Rejected("playlist too long")
    if variants:
        return {"variants": variants, "audio": audio}
    if not segments or not endlist:
        raise Rejected("not a complete on-demand playlist")
    return {"segments": segments, "map": init}


def acceptable_size(width, height):
    return width >= MIN_WIDTH or height >= MIN_HEIGHT


def choose_variant(variants):
    usable = [v for v in variants if acceptable_size(v["width"], v["height"])]
    if not usable:
        raise Rejected("no 720p or better variant")
    standard = [v for v in usable if v["width"] <= 1920 and v["height"] <= 1080]
    if standard:
        # Prefer the widely decodable rendition when two share a size.
        return max(standard, key=lambda v: (v["height"], "avc1" in v["codecs"], v["bandwidth"]))
    return min(usable, key=lambda v: v["bandwidth"])


def choose_audio(renditions, group, original=None, fallbacks=(), strict=None):
    options = [a for a in renditions if a["group"] == group]
    if not options:
        return None
    if strict is None:
        strict = bool(original or fallbacks)
    if strict:
        options = [a for a in options if not audio_policy.evidence([
            {"codec_type": "audio", "tags": {"language": a["language"], "title": a["name"]}}
        ])["tracks"][0]["commentary"]]
    if not options:
        raise Rejected("only commentary audio renditions were found")
    english = [a for a in options if audio_policy.language(a["language"]) == "eng"
               or (audio_policy.language(a["language"]) == "und" and re.search(r"\benglish\b", a["name"], re.I)
                   if strict else "english" in a["name"].lower())]
    unknown = [a for a in options if a["language"].split("-")[0] in ("", "und")]
    original = {audio_policy.language(value) for value in (original, *fallbacks)} - {"und"}
    native = [a for a in options if audio_policy.language(a["language"]) in original]
    if not english and not native and not unknown:
        raise Rejected("no English audio")
    return max(english or native or unknown, key=lambda a: a["default"])


def init_size(data):
    """Picture size from the first visual sample entry of an fMP4 header."""
    for kind in (b"avc1", b"avc3", b"hvc1", b"hev1", b"av01", b"vp09"):
        start = data.find(b"stsd")
        while start >= 0:
            at = data.find(kind, start, start + 64)
            if at >= 0 and len(data) >= at + 32:
                return (int.from_bytes(data[at + 28:at + 30], "big"),
                        int.from_bytes(data[at + 30:at + 32], "big"))
            start = data.find(b"stsd", start + 4)
    return 0, 0


def transport_offset(data):
    """Find MPEG-TS packet synchronization after a small non-media preamble."""
    return next((offset for offset in range(min(2048, max(0, len(data) - 376)))
                 if data[offset] == data[offset + 188] == data[offset + 376] == 0x47), None)


def recognised_container(data, fragmented):
    if fragmented:
        return data[4:8] in (b"styp", b"moof", b"sidx", b"ftyp", b"emsg", b"prft")
    return (transport_offset(data) is not None
            or data[:3] == b"ID3" or data[:2] in (b"\xff\xf1", b"\xff\xf9"))


def fingerprint(plan):
    value = [[round(s["duration"], 2) for s in plan["video"]["segments"]],
             hashlib.sha256(plan["initBytes"]).hexdigest(), plan.get("prefixFingerprint")]
    if plan.get("bindAudio"):
        value.append(plan["audioBinding"])
    return hashlib.sha256(json.dumps(value).encode()).hexdigest()


# ----- Durable store --------------------------------------------------------

class Store:
    """Queue, discovery archive and validation results. No signed addresses."""

    SCHEMA = """
    CREATE TABLE IF NOT EXISTS queue(identity TEXT PRIMARY KEY, lane INTEGER NOT NULL,
        state TEXT NOT NULL, meta TEXT NOT NULL, not_before REAL NOT NULL,
        attempts INTEGER NOT NULL, enqueued REAL NOT NULL, updated REAL NOT NULL);
    CREATE INDEX IF NOT EXISTS queue_due ON queue(state, lane, not_before, enqueued);
    CREATE TABLE IF NOT EXISTS archive(identity TEXT, site TEXT, page TEXT, provider TEXT,
        fingerprint TEXT, first_seen REAL, last_seen REAL, last_success REAL,
        failures INTEGER NOT NULL DEFAULT 0, last_outcome TEXT, PRIMARY KEY(identity, site));
    CREATE TABLE IF NOT EXISTS history(id INTEGER PRIMARY KEY, identity TEXT, site TEXT,
        outcome TEXT, detail TEXT, at REAL);
    CREATE TABLE IF NOT EXISTS candidates(identity TEXT PRIMARY KEY, site TEXT,
        fingerprint TEXT, proof TEXT, failures INTEGER NOT NULL DEFAULT 0,
        revoked INTEGER NOT NULL DEFAULT 0);
    CREATE TABLE IF NOT EXISTS sites(site TEXT PRIMARY KEY, failures INTEGER, not_before REAL);
    CREATE TABLE IF NOT EXISTS checkpoints(name TEXT PRIMARY KEY, value TEXT);
    """

    def __init__(self, directory):
        os.makedirs(directory, exist_ok=True)
        self.lock = threading.RLock()
        self.db = sqlite3.connect(os.path.join(directory, "hls.sqlite3"), check_same_thread=False,
                                  isolation_level=None, timeout=30)
        self.db.row_factory = sqlite3.Row
        self.db.execute("PRAGMA journal_mode=WAL")
        # Every step is a commit; losing the last one on power loss only repeats work.
        self.db.execute("PRAGMA synchronous=NORMAL")
        self.db.executescript(self.SCHEMA)
        # A task that was running when the process stopped is simply due again.
        self.run("UPDATE queue SET state='queued' WHERE state='running'")

    def run(self, sql, *values):
        with self.lock:
            return self.db.execute(sql, values).fetchall()

    def enqueue(self, identity, lane, meta=None, not_before=0, now=None, revalidate=False):
        """Add or promote; a higher-priority ask makes a waiting task due again."""
        now = now or time.time()
        with self.lock:
            rows = self.run("SELECT * FROM queue WHERE identity=?", identity)
            if not rows:
                self.run("INSERT INTO queue VALUES(?,?,?,?,?,?,?,?)", identity, lane, "queued",
                         json.dumps(meta or {}), not_before, 0, now, now)
                return True
            row = rows[0]
            promoted = lane < row["lane"]
            merged = {**json.loads(row["meta"]), **(meta or {})}
            state, due = row["state"], row["not_before"]
            proof = self.proof(identity)
            if state != "running" and (state == "done" and revalidate or promoted and not proof
                                       or state == "done" and not proof
                                       and (lane <= UPCOMING or due <= now)):
                state, due = "queued", not_before
            self.run("UPDATE queue SET lane=?, meta=?, state=?, not_before=?, updated=? WHERE identity=?",
                     lane if row["state"] == "done" and state == "queued" else min(lane, row["lane"]),
                     json.dumps(merged), state, due, now, identity)
            return promoted or state == "queued" and row["state"] == "done"

    def claim(self, max_lane, now=None):
        now = now or time.time()
        with self.lock:
            rows = self.run("SELECT * FROM queue WHERE state='queued' AND lane<=? AND not_before<=? "
                            "ORDER BY lane, enqueued LIMIT 1", max_lane, now)
            if not rows:
                return None
            self.run("UPDATE queue SET state='running', updated=? WHERE identity=?", now, rows[0]["identity"])
            return {**dict(rows[0]), "meta": json.loads(rows[0]["meta"])}

    def waiting_above(self, lane, now=None):
        return bool(self.run("SELECT 1 FROM queue WHERE state='queued' AND lane<? AND not_before<=? "
                             "LIMIT 1", lane, now or time.time()))

    def finish(self, identity, state, delay=0, attempt=True, lane=None):
        now = time.time()
        with self.lock:
            rows = self.run("SELECT lane FROM queue WHERE identity=?", identity)
            if lane is not None and rows and rows[0]["lane"] < lane:
                state, delay, attempt = "queued", 0, False
            self.run("UPDATE queue SET state=?, not_before=?, attempts=attempts+?, updated=? WHERE identity=?",
                     state, now + delay, int(attempt), now, identity)

    def record(self, identity, site, outcome, detail="", page=None, provider=None, stream=None):
        """History is append-only; the archive row keeps the stable identities."""
        now = time.time()
        good = outcome in ("validated", "refreshed", "discovered")
        detail = re.sub(r"https?://\S+", "<address>", str(detail))[:300]
        with self.lock:
            self.run("INSERT INTO history(identity,site,outcome,detail,at) VALUES(?,?,?,?,?)",
                     identity, site, outcome, detail, now)
            self.run("INSERT OR IGNORE INTO archive(identity,site,first_seen) VALUES(?,?,?)",
                     identity, site, now)
            self.run("UPDATE archive SET page=COALESCE(?,page), provider=COALESCE(?,provider), "
                     "fingerprint=COALESCE(?,fingerprint), last_seen=?, last_success=COALESCE(?,last_success), "
                     "failures=failures+?, last_outcome=? WHERE identity=? AND site=?",
                     page, provider, stream, now, now if good else None, int(outcome == "rejected"),
                     outcome, identity, site)

    def proof(self, identity, now=None):
        rows = self.run("SELECT * FROM candidates WHERE identity=? AND revoked=0 AND failures<2", identity)
        if not rows:
            return None
        proof = json.loads(rows[0]["proof"])
        return proof if proof["expires"] > (now or time.time()) else None

    def candidate(self, identity):
        rows = self.run("SELECT * FROM candidates WHERE identity=?", identity)
        return dict(rows[0]) if rows else None

    def admit(self, identity, site, proof):
        with self.lock:
            self.run("INSERT OR REPLACE INTO candidates VALUES(?,?,?,?,0,0)",
                     identity, site, proof["fingerprint"], json.dumps(proof))
            self.record(identity, site, "measurement", json.dumps({key: proof[key] for key in (
                "speed", "startup", "headroom", "resolution", "resolveSeconds", "manifestSeconds")
                if key in proof}))

    def comparisons(self, identity):
        parse_identity(identity)
        return {"identity": identity,
                "sites": [dict(row) for row in self.run(
                    "SELECT site, provider, last_seen, last_success, last_outcome, failures "
                    "FROM archive WHERE identity=? ORDER BY site", identity)],
                "measurements": [{"site": row["site"], "at": row["at"],
                                  **json.loads(row["detail"])} for row in self.run(
                    "SELECT site, at, detail FROM history WHERE identity=? AND outcome='measurement' "
                    "ORDER BY id DESC LIMIT 20", identity)]}

    def backup(self, directory):
        """Publish a verified SQLite snapshot; leave older copies untouched."""
        if not os.path.isdir(directory):
            raise RuntimeError("HLS backup directory must already exist")
        descriptor, draft = tempfile.mkstemp(prefix=".hls-", suffix=".sqlite3", dir=directory)
        os.close(descriptor)
        try:
            target = sqlite3.connect(draft)
            try:
                with self.lock:
                    self.db.backup(target)
                if target.execute("PRAGMA quick_check").fetchone()[0] != "ok":
                    raise RuntimeError("HLS backup verification failed")
            finally:
                target.close()
            with open(draft, "rb") as handle:
                os.fsync(handle.fileno())
            destination = os.path.join(directory, "hls-" + os.path.basename(draft)[5:])
            os.rename(draft, destination)
            parent = os.open(directory, os.O_RDONLY | os.O_DIRECTORY)
            try:
                os.fsync(parent)
            finally:
                os.close(parent)
            self.set_checkpoint("lastBackup", {"at": time.time(), "file": os.path.basename(destination)})
            return destination
        finally:
            if os.path.exists(draft):
                os.unlink(draft)

    def playback_result(self, identity, ok, stream=None):
        self.run("UPDATE candidates SET failures=CASE WHEN ? THEN 0 ELSE failures+1 END "
                 "WHERE identity=? AND (? IS NULL OR fingerprint=?)", int(ok), identity, stream, stream)

    def revoke(self, identity):
        self.run("UPDATE candidates SET revoked=1 WHERE identity=?", identity)

    def site_blocked(self, site):
        rows = self.run("SELECT not_before FROM sites WHERE site=?", site)
        return bool(rows) and rows[0]["not_before"] > time.time()

    def site_result(self, site, ok):
        with self.lock:
            rows = self.run("SELECT failures FROM sites WHERE site=?", site)
            failures = 0 if ok else (rows[0]["failures"] if rows else 0) + 1
            # Single missing titles are normal; only a run of them rests a site.
            delay = min(900 * 2 ** (failures - 5), 6 * 3600) if failures >= 5 else 0
            self.run("INSERT OR REPLACE INTO sites VALUES(?,?,?)", site, failures, time.time() + delay)

    def checkpoint(self, name, default=None):
        rows = self.run("SELECT value FROM checkpoints WHERE name=?", name)
        return json.loads(rows[0]["value"]) if rows else default

    def set_checkpoint(self, name, value):
        self.run("INSERT OR REPLACE INTO checkpoints VALUES(?,?)", name, json.dumps(value))

    def summary(self):
        queue = {}
        for row in self.run("SELECT lane, state, COUNT(*) AS n FROM queue GROUP BY lane, state"):
            queue.setdefault(str(row["lane"]), {})[row["state"]] = row["n"]
        return {
            "queueByLane": queue,
            "validated": self.run("SELECT COUNT(*) AS n FROM candidates WHERE revoked=0")[0]["n"],
            "archived": self.run("SELECT COUNT(*) AS n FROM archive")[0]["n"],
            # Time the browser was automating pages, not video watched or stored.
            "browserAutomationSeconds": round(self.checkpoint("browserSeconds", 0), 1),
            "catalogue": self.checkpoint("catalogue"),
            "lastBackup": self.checkpoint("lastBackup"),
        }


# ----- Browser resolver -----------------------------------------------------

def remote_resolver(address, token):
    def resolve(page, timeout):
        request = Request(address.rstrip("/") + "/capture", method="POST",
                          data=json.dumps({"url": page, "timeout": timeout}).encode(),
                          headers={"Content-Type": "application/json", "Authorization": f"Bearer {token}"})
        try:
            with build_opener().open(request, timeout=2 * timeout + 55) as response:
                return json.loads(response.read(16 * MAX_PLAYLIST_BYTES))
        except (OSError, HTTPException, ValueError) as error:
            raise ResolverUnavailable(f"resolver service: {type(error).__name__}") from error
    return resolve


def local_resolver(page, timeout):
    try:
        import hls_browser
        return hls_browser.capture(page, timeout)
    except Exception as error:
        raise ResolverUnavailable(f"browser capture: {type(error).__name__}") from error


# ----- Sources --------------------------------------------------------------

class HlsSources:
    def __init__(self, bridge, store, resolver, public_base, *, sites=tuple(SITES), fetch=open_upstream,
                 settings=None):
        self.b, self.store, self.resolver, self.fetch = bridge, store, resolver, fetch
        self.public = public_base.rstrip("/")
        self.sites = [site for site in sites if site in SITES]
        self.settings = {"resolveSeconds": 45, "liveTTL": 1800, "sampleBytes": 24 * 1024 ** 2,
                         "sampleSegments": 3, "repeatPause": 2, "catalogue": True, "library": True,
                         "observedTTL": 12 * 3600, "observedLimit": 256,
                         "retiredTTL": 12 * 3600, "retiredLimit": 256,
                         "audioRetrySeconds": 3 * 86400,
                         **(settings or {})}
        self.key = hmac.new((bridge.SECRET or "").encode(), b"hls-playback", hashlib.sha256).digest()
        self.live, self.locks = {}, {}
        self.retired = {}
        self.observed = {}
        self.guard = threading.Lock()
        self.browser_lock = threading.Lock()
        self.last_served = 0.0
        self.wake = threading.Event()

    # ----- addresses -----
    def signature(self, identity):
        return hmac.new(self.key, identity.encode(), hashlib.sha256).hexdigest()[:32]

    def url(self, identity):
        return f"{self.public}{PLAY_PATH}{identity}/index.m3u8?sig={self.signature(identity)}"

    # ----- metadata -----
    def metadata(self, identity, known, audio_required=None):
        """Authoritative title and runtime; TMDB IDs are the matching identity."""
        spec = parse_identity(identity)
        if audio_required is None:
            audio_required = bool(getattr(self.b, "PREFER_ENGLISH_AUDIO", False))
        if known.get("title") and known.get("runtime") and (
                not audio_required or "originalLanguage" in known):
            return known
        if spec["kind"] == "movie":
            details = self.b.tmdb_get(f"/movie/{spec['tmdbId']}", require_available=True) or {}
            if details.get("id") != spec["tmdbId"] or not details.get("title"):
                raise Rejected("TMDB movie identity unavailable")
            return {**known, "title": details["title"], "runtime": int(details.get("runtime") or 0) * 60,
                    "originalLanguage": details.get("original_language"),
                    "animated": any(g.get("id") == 16 for g in details.get("genres", []))}
        show = self.b.tmdb_get(f"/tv/{spec['tmdbId']}", require_available=True) or {}
        season = self.b.tmdb_get(f"/tv/{spec['tmdbId']}/season/{spec['season']}",
                                 require_available=True) or {}
        episode = next((e for e in season.get("episodes") or []
                        if e.get("episode_number") == spec["episode"]), None)
        if show.get("id") != spec["tmdbId"] or not episode:
            raise Rejected("TMDB episode identity unavailable")
        return {**known, "title": show.get("name"), "runtime": int(episode.get("runtime") or 0) * 60,
                "originalLanguage": show.get("original_language"),
                "animated": any(g.get("id") == 16 for g in show.get("genres", [])),
                "seasonId": season.get("id"), "episodeId": episode.get("id"),
                "airDate": episode.get("air_date")}

    # ----- analysis and validation -----
    def read(self, url, headers, limit, timeout=15):
        with self.fetch(url, headers, timeout) as response:
            data = response.read(limit + 1)
        if len(data) > limit:
            raise Rejected("upstream response too large")
        return data

    def playlist(self, url, headers, body=None):
        if body is None:
            body = self.read(url, headers, MAX_PLAYLIST_BYTES).decode("utf-8", "replace")
        return parse_playlist(body, url)

    def analyse(self, observed, probe=True, audio_metadata=None, bind_audio=False):
        """Turn captured playlists into the one video (and audio) we would serve."""
        parsed = []
        for item in observed:
            try:
                parsed.append((item, parse_playlist(item.get("body") or "", item["url"])
                               if item.get("body") else
                               self.playlist(item["url"], upstream_headers(item.get("headers")))))
            except Rejected as error:
                parsed.append((item, error))
        masters = [(i, p) for i, p in parsed if isinstance(p, dict) and "variants" in p]
        usable = [(i, p) for i, p in parsed if isinstance(p, dict)]
        item, top = (masters or usable or parsed)[0]
        if isinstance(top, Rejected):
            raise top
        headers = upstream_headers(item.get("headers"))
        audio, meta = None, {"width": 0, "height": 0, "bandwidth": 0, "codecs": ""}
        if "variants" in top:
            meta = choose_variant(top["variants"])
            audio_metadata = audio_metadata or {}
            rendition = choose_audio(top["audio"], meta["audio"],
                                     audio_metadata.get("originalLanguage") if bind_audio else None,
                                     ("jpn",) if bind_audio and audio_metadata.get("animated") else (),
                                     strict=bind_audio)
            video = self.playlist(meta["url"], headers)
            if rendition:
                audio = {**self.playlist(rendition["url"], headers), "name": rendition["name"],
                         "language": rendition["language"]}
        else:
            video = top
        for part in (video, audio):
            if part is not None and "segments" not in part:
                raise Rejected("nested master playlist")
        init = self.read(video["map"], headers, MAX_INIT_BYTES) if probe and video["map"] else b""
        audio_init = self.read(audio["map"], headers, MAX_INIT_BYTES) if probe and bind_audio and audio and audio["map"] else b""
        audio_prefix = b""
        if probe and bind_audio and audio:
            with self.fetch(audio["segments"][0]["url"], headers, 15) as response:
                audio_prefix = response.read(65536)
        if any(marker in init or marker in audio_init for marker in (b"encv", b"enca", b"pssh", b"tenc")):
            raise Rejected("protected media initialization is not supported")
        width, height = meta["width"], meta["height"]
        prefix = b""
        if probe:
            width, height = init_size(init)
            with self.fetch(video["segments"][0]["url"], headers, 15) as response:
                prefix = response.read(65536 if width else MAX_INIT_BYTES)
        if probe and not width:
            # Only offline media containers may be probed; no nested URL/file access.
            try:
                offset = transport_offset(prefix) if not video["map"] else None
                result = subprocess.run(
                    ["ffprobe", "-v", "error", "-protocol_whitelist", "pipe",
                     "-format_whitelist", "mov,mpegts,aac,mp3,matroska,ogg",
                     "-select_streams", "v:0",
                     "-show_entries", "stream=width,height", "-of", "json", "pipe:0"],
                    input=init + prefix[offset or 0:], capture_output=True, timeout=15, check=False)
                streams = json.loads(result.stdout).get("streams") or []
                width, height = int(streams[0]["width"]), int(streams[0]["height"])
            except (OSError, subprocess.TimeoutExpired, ValueError, KeyError, IndexError) as error:
                raise Rejected("video resolution could not be verified") from error
        if probe and not acceptable_size(width, height):
            raise Rejected("resolution below 720p or unverifiable")
        binding = ({"language": audio["language"], "name": audio["name"],
                    "durations": [round(s["duration"], 2) for s in audio["segments"]],
                    "init": hashlib.sha256(audio_init).hexdigest(),
                    "prefix": hashlib.sha256(audio_prefix).hexdigest()} if audio else "muxed")
        return {"video": video, "audio": audio, "headers": headers, "initBytes": init,
                "audioInitBytes": audio_init, "audioBinding": binding, "bindAudio": bind_audio,
                "prefixFingerprint": hashlib.sha256(prefix[:65536]).hexdigest() if probe else None,
                "width": width, "height": height, "bandwidth": meta["bandwidth"],
                "codecs": meta["codecs"]}

    def sample(self, plan, start):
        """Fetch a few segments and measure media seconds delivered per wall second."""
        segments = plan["video"]["segments"]
        began = time.monotonic()
        startup, received, media = None, 0, 0.0
        encoded = bytearray()
        audio_encoded = bytearray()
        window = min(self.settings["sampleSegments"], len(segments) // 2)
        chosen = [(segment, plan["video"], segment["duration"])
                  for segment in segments[start:start + window]]
        if plan["audio"]:
            sound = plan["audio"]["segments"]
            span = sum(item[2] for item in chosen)
            index = min(len(sound) - 1, start * len(sound) // len(segments))
            covered = 0.0
            while index < len(sound) and covered < span:
                chosen.append((sound[index], plan["audio"], 0))
                covered += sound[index]["duration"]
                index += 1
        for segment, playlist, seconds in chosen:
            head, size = b"", 0
            encoded_start = len(encoded)
            with self.fetch(segment["url"], plan["headers"], 15) as response:
                length = int(response.headers.get("Content-Length") or 0)
                while True:
                    chunk = getattr(response, "read1", response.read)(65536)
                    if not chunk:
                        break
                    if startup is None:
                        startup = time.monotonic() - began
                    head += chunk[:512 - len(head)] if len(head) < 512 else b""
                    size += len(chunk)
                    if playlist is plan["video"] and len(encoded) < self.settings["sampleBytes"]:
                        encoded.extend(chunk[:self.settings["sampleBytes"] - len(encoded)])
                    if playlist is plan["audio"] and len(audio_encoded) < self.settings["sampleBytes"]:
                        audio_encoded.extend(chunk[:self.settings["sampleBytes"] - len(audio_encoded)])
                    if received + size > self.settings["sampleBytes"]:
                        break
                    if time.monotonic() - began > 60:
                        raise Rejected("origin too slow")
            if playlist is plan["video"] and not playlist["map"]:
                # The preamble can span several short socket reads.
                offset = transport_offset(head)
                if offset:
                    del encoded[encoded_start:encoded_start + offset]
            if not size or not recognised_container(head, bool(playlist["map"])):
                raise Rejected("segment is missing or not a media container")
            received += size
            if received > self.settings["sampleBytes"]:
                if length > size:
                    media += seconds * size / length
                break
            if length and size != length:
                raise Rejected("truncated segment")
            media += seconds
        elapsed = max(time.monotonic() - began, 0.001)
        if not media or startup is None:
            raise Rejected("sample did not cover any media")
        headroom = media / elapsed
        if headroom < self.b.TORR_STREAM_SPEED_FACTOR:
            raise Rejected(f"insufficient headroom {headroom:.2f}x")
        if startup > self.b.TORR_STREAM_MAX_START_SECONDS:
            raise Rejected(f"slow startup {startup:.1f}s")
        decode_started = time.monotonic()
        self.decode(plan, encoded)
        result = {"headroom": headroom, "startup": startup, "bytes": received,
                "seconds": elapsed, "speed": received / 1048576 / elapsed, "start": start,
                "decodeSeconds": time.monotonic() - decode_started}
        if plan.get("bindAudio"):
            try:
                observed = audio_policy.inspect_bytes(
                    plan["audioInitBytes"] + audio_encoded if plan["audio"] else plan["initBytes"] + encoded)
            except audio_policy.AudioUnavailable as error:
                raise Rejected(str(error)) from error
            if plan["audio"]:
                advertised = audio_policy.evidence([{"codec_type": "audio", "tags": {
                    "language": plan["audio"]["language"], "title": plan["audio"]["name"]}}])
                if observed["languages"] == ["und"]:
                    observed = {**advertised, "decoded": True, "kind": "hls-rendition"}
            result["audio"] = observed
        return result

    @staticmethod
    def decode(plan, encoded):
        """Require a real decoded frame from each bounded offline sample."""
        try:
            completed = subprocess.run(
                ["ffmpeg", "-nostdin", "-v", "error", "-xerror", "-threads", "2",
                 "-protocol_whitelist", "pipe", "-format_whitelist", "mov,mpegts,aac,mp3,matroska,ogg",
                 "-i", "pipe:0", "-map", "0:v:0", "-frames:v", "1", "-an", "-sn",
                 "-progress", "pipe:1", "-f", "null", "-"],
                input=plan["initBytes"] + encoded, capture_output=True, timeout=30, check=False)
            if completed.returncode or not any(int(count) > 0 for count in
                                               re.findall(rb"^frame=(\d+)$", completed.stdout, re.M)):
                detail = re.sub(r"https?://\S+", "<address>",
                                completed.stderr.decode(errors="replace").strip())
                raise Rejected("bounded video sample could not be decoded: " + detail[:180])
        except (OSError, subprocess.TimeoutExpired) as error:
            raise Rejected("video decoder unavailable or timed out") from error

    def validate(self, identity, plan, runtime, check):
        duration = sum(s["duration"] for s in plan["video"]["segments"])
        if runtime <= 0:
            raise Rejected("TMDB runtime unknown")
        if abs(duration - runtime) > max(240, runtime * 0.12):
            raise Rejected(f"duration {duration:.0f}s does not match runtime {runtime:.0f}s")
        count = len(plan["video"]["segments"])
        if count < 2:
            raise Rejected("insufficient distinct segments for repeated checks")
        passes = []
        for start in (0, count // 2):
            check()
            if passes:
                time.sleep(self.settings["repeatPause"])
            passes.append(self.sample(plan, start))
        stream = fingerprint(plan)
        now = time.time()
        result = {
            "version": PROOF_VERSION, "identity": identity, "fingerprint": stream,
            "checks": len(passes), "checked": now, "fullCache": False,
            "decoded": True,
            "expires": now + self.b.STRICT_SETTINGS["evidenceTTL"],
            "headroom": min(p["headroom"] for p in passes),
            "speed": min(p["speed"] for p in passes),
            "startup": max(p["startup"] for p in passes),
            "resolution": [plan["width"], plan["height"]], "duration": duration, "passes": passes,
        }
        if plan.get("bindAudio"):
            languages = set(passes[0]["audio"]["languages"]).intersection(passes[1]["audio"]["languages"])
            result.update(boundAudio=True, audio={**passes[0]["audio"], "languages": sorted(languages)})
        return result

    def capture(self, page):
        with self.browser_lock:
            began = time.monotonic()
            try:
                return self.resolver(page, self.settings["resolveSeconds"]), time.monotonic() - began
            finally:
                self.store.set_checkpoint(
                    "browserSeconds",
                    self.store.checkpoint("browserSeconds", 0) + time.monotonic() - began)

    def resolve(self, identity, meta, check=lambda: None, prefer=None, expect=None, known=None,
                sample=True, bind_audio=None):
        """Try each site once; returns (proof, plan) or raises Rejected.

        A stream whose fingerprint is `known` is already proven, so it is
        returned without a new proof. Without `sample` only manifests are read.
        """
        spec = parse_identity(identity)
        if bind_audio is None:
            bind_audio = bool(getattr(self.b, "PREFER_ENGLISH_AUDIO", False))
        reasons, choices = [], []
        sites = sorted(self.sites, key=lambda site: site != prefer)
        for site in sites:
            if site != prefer and self.store.site_blocked(site):
                reasons.append(f"{site}: resting")
                continue
            check()
            adapter = SITES[site]
            page = provider = None
            try:
                page = adapter["page"](spec, meta)
                provider, plan, resolve_seconds, manifest_seconds = self.discover_plan(
                    identity, site, spec, meta, page,
                    probe=sample or known is not None or expect is not None, bind_audio=bind_audio)
                stream = fingerprint(plan)
                if expect and stream != expect:
                    raise Rejected("stream differs from the one being played")
                if stream == known:
                    self.store.record(identity, site, "refreshed", page=page, provider=provider)
                    return None, plan
                if not sample:
                    self.store.record(identity, site, "discovered", page=page, provider=provider,
                                      stream=stream)
                    self.store.site_result(site, True)
                    return None, plan
                proof = self.validate(identity, plan, meta["runtime"], check)
                if bind_audio and audio_policy.preference(proof.get("audio"), meta.get("originalLanguage"),
                                                         ("jpn",) if meta.get("animated") else ()) < 0:
                    raise Rejected("audio has neither English nor an acceptable original-language track")
                proof.update(site=site, resolveSeconds=resolve_seconds, manifestSeconds=manifest_seconds,
                             originalLanguage=meta.get("originalLanguage"), animated=bool(meta.get("animated")))
                with self.guard:
                    proof["coldResolveSeconds"] = self.observed.get((identity, site), {}).get(
                        "captureSeconds", resolve_seconds if resolve_seconds > 0 else self.settings["resolveSeconds"])
                self.store.record(identity, site, "validated", page=page, provider=provider, stream=stream)
                self.store.record(identity, site, "measurement", json.dumps({key: proof[key] for key in (
                    "speed", "startup", "headroom", "resolution", "resolveSeconds", "manifestSeconds",
                    "coldResolveSeconds")}))
                self.store.site_result(site, True)
                if expect:
                    return proof, plan
                measurement = source_selection.measure(
                    {"kind": "hls", "identity": identity, "fingerprint": stream}, proof,
                    admitted=True, compatible=True, original=meta.get("originalLanguage"),
                    alternatives=("jpn",) if meta.get("animated") else (), prefer_english=bind_audio)
                if measurement is not None:
                    choices.append((measurement, proof, plan))
            except Yield:
                raise
            except ResolverUnavailable:
                if not choices:
                    raise
                break
            except (Rejected, OSError, HTTPException, ValueError, KeyError) as error:
                with self.guard:
                    self.observed.pop((identity, site), None)
                reason = str(error) if isinstance(error, Rejected) else type(error).__name__
                reasons.append(f"{site}: {reason}")
                self.store.record(identity, site, "rejected", reason, page=page, provider=provider)
                self.store.site_result(site, False)
        if choices:
            _, proof, plan = max(choices, key=lambda choice: source_selection.rank(choice[0]))
            return proof, plan
        raise Rejected("; ".join(reasons) or "no HLS sites enabled")

    def discover_plan(self, identity, site, spec, meta, page, probe, bind_audio=False):
        key, now = (identity, site), time.monotonic()
        with self.guard:
            held = self.observed.get(key)
        if held and held["until"] > now:
            began = time.monotonic()
            try:
                plan = self.analyse(held["playlists"], probe=probe, audio_metadata=meta, bind_audio=bind_audio)
                return held["provider"], plan, 0, time.monotonic() - began
            except (Rejected, OSError, HTTPException, ValueError, KeyError):
                with self.guard:
                    if self.observed.get(key) is held:
                        self.observed.pop(key)
        capture, seconds = self.capture(page)
        provider, playlists = verify_identity(site, spec, meta, capture)
        began = time.monotonic()
        plan = self.analyse(playlists, probe=probe, audio_metadata=meta, bind_audio=bind_audio)
        manifest_seconds = time.monotonic() - began
        # Cache only the observed addresses/context, never bodies or video. A
        # foreground promotion must still measure, decode and admit the source.
        with self.guard:
            self.observed[key] = {
                "until": time.monotonic() + self.settings["observedTTL"], "provider": provider,
                "captureSeconds": seconds,
                "playlists": [{"url": p["url"], "headers": dict(p.get("headers") or {})}
                              for p in playlists],
            }
            while len(self.observed) > self.settings["observedLimit"]:
                oldest = min(self.observed, key=lambda item: self.observed[item]["until"])
                self.observed.pop(oldest)
        return provider, plan, seconds, manifest_seconds

    # ----- queue worker -----
    def audio_refresh_due(self, proof):
        return bool(proof and (not proof.get("boundAudio") or
                    audio_policy.preference(proof.get("audio")) < 2 and
                    time.time() - proof["checked"] >= self.settings["audioRetrySeconds"]))

    def request(self, identity, lane=REQUEST, meta=None, not_before=0):
        proof = self.store.proof(identity)
        revalidate = bool(getattr(self.b, "PREFER_ENGLISH_AUDIO", False)
                          and (meta or {}).get("qualifyAudio") and self.audio_refresh_due(proof))
        if self.store.enqueue(identity, lane, meta, not_before, revalidate=revalidate):
            self.wake.set()

    def max_lane(self):
        if self.b.viewer_needs_data():
            return 0
        return UPCOMING if self.b.maintenance_deferred() else CATALOGUE

    def tick(self):
        task = self.store.claim(self.max_lane())
        if not task:
            return False
        identity, lane = task["identity"], task["lane"]
        qualify_audio = bool(getattr(self.b, "PREFER_ENGLISH_AUDIO", False)
                             and task["meta"].get("qualifyAudio"))
        refreshing_audio = qualify_audio and bool(self.store.candidate(identity))

        def check():
            if lane > self.max_lane() or self.store.waiting_above(lane):
                raise Yield()
            if refreshing_audio and (self.b.playback_active() or self.viewer_active(90)):
                raise Yield()

        try:
            if identity.startswith("show-"):
                done = self.expand_show(int(identity[5:]), lane, check)
                self.store.finish(identity, "done" if done else "queued", 7 * 86400 if done else 0)
                return True
            current = self.store.proof(identity)
            if current and (not qualify_audio or not self.audio_refresh_due(current)):
                self.store.finish(identity, "done", attempt=False)
                return True
            meta = self.metadata(identity, task["meta"])
            self.store.enqueue(identity, lane, meta)
            aired = meta.get("airDate")
            if aired and aired > date.today().isoformat():
                wait = datetime.fromisoformat(aired).replace(tzinfo=timezone.utc).timestamp() - time.time()
                self.store.finish(identity, "queued", max(3600, wait), attempt=False)
                return True
            # Catalogue discovery stays metadata-only. Explicit audio upgrades
            # qualify media at library priority without a persistent video prefix.
            check()
            proof, plan = self.resolve(identity, meta, check, sample=lane <= UPCOMING or qualify_audio)
            if not proof:
                if self.store.run("SELECT lane FROM queue WHERE identity=?", identity)[0]["lane"] <= UPCOMING:
                    self.store.finish(identity, "queued", attempt=False)  # promoted while running
                else:
                    self.store.finish(identity, "done", 30 * 86400)
                return True
            check()
            self.remember(identity, plan, proof=proof, idle=refreshing_audio)
            self.store.finish(identity, "done", self.b.STRICT_SETTINGS["evidenceTTL"])
            self.b.log("HLS source validated:", identity, proof["site"],
                       "x".join(map(str, proof["resolution"])), f"headroom {proof['headroom']:.1f}x")
        except Yield:
            self.store.finish(identity, "queued", 30, attempt=False, lane=lane)
            return False
        except ResolverUnavailable as error:
            self.store.finish(identity, "queued", 600, attempt=False, lane=lane)
            self.b.log("HLS resolver unavailable:", error)
            return False
        except Exception as error:
            base = 900 if lane <= UPCOMING else 86400
            delay = min(base * 2 ** min(task["attempts"], 6), 30 * 86400 if lane > UPCOMING else 86400)
            self.store.finish(identity, "queued", delay, lane=lane)
            self.b.log("HLS source unavailable:", identity,
                       str(error)[:300] if isinstance(error, Rejected) else type(error).__name__)
        return True

    # ----- feeding the queue -----
    def expand_show(self, tmdb_id, lane, check=lambda: None):
        """Expand one season per turn, so a large show cannot occupy the lane."""
        show = self.b.tmdb_get(f"/tv/{tmdb_id}", require_available=True) or {}
        seasons = sorted(s["season_number"] for s in show.get("seasons") or []
                         if (s.get("season_number") or 0) > 0)
        cursor = self.store.checkpoint(f"show:{tmdb_id}", 0)
        remaining = [number for number in seasons if number > cursor]
        if remaining:
            check()
            number = remaining[0]
            details = self.b.tmdb_get(f"/tv/{tmdb_id}/season/{number}", require_available=True) or {}
            for episode in details.get("episodes") or []:
                check()
                if not episode.get("air_date") or episode["air_date"] > date.today().isoformat():
                    continue
                self.request(identity_of("tv", tmdb_id, number, episode["episode_number"]), lane, {
                    "title": show.get("name"), "runtime": int(episode.get("runtime") or 0) * 60,
                    "seasonId": details.get("id"), "episodeId": episode.get("id"),
                    "airDate": episode.get("air_date")})
            self.store.set_checkpoint(f"show:{tmdb_id}", number if len(remaining) > 1 else 0)
        return len(remaining) <= 1

    def feed_upcoming(self):
        """The next episode of every requested series, due on its air date."""
        jobs = sorted(self.b.list_jobs("tv"), key=lambda job: job.get("id", ""))
        start = self.store.checkpoint("upcoming", 0)
        for offset in range(min(3, len(jobs))):
            if self.store.waiting_above(UPCOMING) or self.max_lane() < UPCOMING:
                return
            index = (start + offset) % len(jobs)
            job = jobs[index]
            self.store.set_checkpoint("upcoming", (index + 1) % len(jobs))
            tmdb_id = job.get("tmdbId")
            if job.get("status") == "cancelled" or not tmdb_id:
                continue
            show = self.b.tmdb_get(f"/tv/{tmdb_id}") or {}
            upcoming = show.get("next_episode_to_air") or {}
            if (upcoming.get("season_number")
                    and upcoming.get("episode_number") and upcoming.get("air_date")):
                due = datetime.fromisoformat(upcoming["air_date"]).replace(tzinfo=timezone.utc)
                self.request(identity_of("tv", tmdb_id, upcoming["season_number"],
                                         upcoming["episode_number"]),
                             UPCOMING, not_before=due.timestamp())

    def feed_library(self, size=20):
        """One page of the Jellyfin library per turn."""
        start = self.store.checkpoint("library", 0)
        page = self.b._jf_media_page(start, size, fields="ProviderIds,SeriesId,ParentIndexNumber")
        items = page.get("Items") or []
        series = {}
        for offset, item in enumerate(items):
            if self.store.waiting_above(LIBRARY) or self.max_lane() < LIBRARY:
                self.store.set_checkpoint("library", start + offset)
                return
            tmdb_id = (item.get("ProviderIds") or {}).get("Tmdb")
            if item.get("Type") == "Movie" and str(tmdb_id or "").isdigit():
                self.request(identity_of("movie", tmdb_id), LIBRARY)
            elif item.get("Type") == "Episode" and item.get("SeriesId"):
                parent = item["SeriesId"]
                if parent not in series:
                    details = self.b._jellyfin_series_details(parent)
                    series[parent] = (details.get("ProviderIds") or {}).get("Tmdb")
                season, number = item.get("ParentIndexNumber"), item.get("IndexNumber")
                if str(series[parent] or "").isdigit() and season and number:
                    self.request(identity_of("tv", series[parent], season, number), LIBRARY)
        start += len(items)
        done = not items or start >= page.get("TotalRecordCount", 0)
        self.store.set_checkpoint("library", 0 if done else start)

    def feed_catalogue(self, backlog=40):
        """One TMDB listing page at a time. A listing is not proof of availability."""
        if self.store.run("SELECT COUNT(*) AS n FROM queue WHERE lane=? AND state='queued' "
                          "AND not_before<=?", CATALOGUE, time.time())[0]["n"] >= backlog:
            return
        current = date.today().year
        position = self.store.checkpoint("catalogue", {"media": "movie", "year": current, "page": 1,
                                                       "passes": 0})
        media, year, page = position["media"], position["year"], position["page"]
        params = {"sort_by": "popularity.desc", "page": page, "include_adult": "false",
                  "primary_release_year" if media == "movie" else "first_air_date_year": year}
        listing = self.b.tmdb_get(f"/discover/{media}", require_available=True, **params) or {}
        for item in listing.get("results") or []:
            if item.get("id"):
                self.request(identity_of("movie", item["id"]) if media == "movie"
                             else f"show-{int(item['id'])}", CATALOGUE)
        if page < min(listing.get("total_pages") or 0, 500):
            position["page"] = page + 1
        elif media == "movie":
            position.update(media="tv", page=1)
        else:
            position.update(media="movie", page=1, year=year - 1)
            if year <= 1900:
                position.update(year=current, passes=position.get("passes", 0) + 1)
        self.store.set_checkpoint("catalogue", position)

    def feed(self):
        if self.max_lane() == 0 or self.store.waiting_above(UPCOMING):
            return
        feeders = [self.feed_upcoming]
        if not self.b.maintenance_deferred():
            if self.settings["library"]:
                feeders.append(self.feed_library)
            if self.settings["catalogue"]:
                feeders.append(self.feed_catalogue)
        turn = self.store.checkpoint("feeder", 0) % len(feeders)
        feeders[turn]()
        self.store.set_checkpoint("feeder", turn + 1)

    def backup_worker(self):
        while True:
            try:
                previous = self.store.checkpoint("lastBackup", {}).get("at", 0)
                if time.time() - previous >= 86400:
                    self.store.backup(self.settings["backupDirectory"])
            except Exception as error:
                self.b.log("HLS backup deferred:", type(error).__name__)
            time.sleep(300)

    def worker(self):
        fed = 0.0
        while True:
            worked = False
            try:
                worked = self.tick()
                if time.monotonic() - fed >= 30:
                    fed = time.monotonic()
                    self.feed()
            except Exception as error:
                self.b.log("HLS worker deferred:", type(error).__name__)
            self.wake.wait(5 if worked else 30)
            self.wake.clear()

    # ----- strict TV and movie integration -----
    def measurement(self, source, proof, *, admitted=False):
        if not isinstance(proof, dict) or not source_selection.finite(proof.get("checked")):
            return None
        recent = self.store.checkpoint("reopen:" + source["identity"], {})
        cold = None
        if (recent.get("fingerprint") == source["fingerprint"]
                and source_selection.finite(recent.get("seconds"))
                and recent.get("at", 0) >= proof["checked"]):
            resolve = proof.get("coldResolveSeconds", proof.get("resolveSeconds"))
            manifest = proof.get("manifestSeconds")
            if source_selection.finite(resolve) and source_selection.finite(manifest):
                cold = max(resolve + manifest, recent["seconds"]) + proof["startup"]
        current = self.store.candidate(source["identity"])
        return source_selection.measure(
            source, proof, admitted=bool(admitted and current and not current["revoked"]
                                        and current["fingerprint"] == source["fingerprint"]
                                        and current["failures"] < 2),
            compatible=True, cold_start=cold, failures=current["failures"] if current else 0,
            original=proof.get("originalLanguage"),
            alternatives=("jpn",) if proof.get("animated") else (),
            prefer_english=bool(getattr(self.b, "PREFER_ENGLISH_AUDIO", False)))

    def movie_choice(self, tmdb_id):
        identity = identity_of("movie", tmdb_id)
        proof = self.store.proof(identity)
        if not proof:
            self.request(identity, REQUEST)
            return None
        if (getattr(self.b, "PREFER_ENGLISH_AUDIO", False) and
                audio_policy.preference(proof.get("audio"), proof.get("originalLanguage"),
                                        ("jpn",) if proof.get("animated") else ()) < 0):
            return None
        source = {"kind": "hls", "identity": identity, "fingerprint": proof["fingerprint"],
                  "url": self.url(identity), "qualityTier": 0}
        measurement = self.measurement(source, proof, admitted=True)
        return {"source": source, "proof": proof, "measurement": measurement} if measurement else None

    def movie_url(self, tmdb_id):
        identity = identity_of("movie", tmdb_id)
        return self.url(identity) if self.store.proof(identity) else None

    def season_sources(self, tmdb_id, expected):
        """Sources and receipts for every wanted episode, or None: no partial adds."""
        found = {}
        for key, episode in expected.items():
            identity = identity_of("tv", tmdb_id, episode["season"], episode["number"])
            proof = self.store.proof(identity)
            if not proof or abs(proof["duration"] - episode["runtime"]) > max(240, episode["runtime"] * 0.12):
                return None
            revision = self.revision(identity, proof["fingerprint"], episode)
            source = {"kind": "hls", "identity": identity, "url": self.url(identity), "revision": revision,
                      "fingerprint": proof["fingerprint"], "filePath": f"hls:{identity}",
                      "episode": episode, "length": 0, "qualityTier": 0}
            found[key] = (source, {**proof, "revision": revision})
        return found

    def request_episodes(self, tmdb_id, episodes, lane=REQUEST, *, audio_upgrade=False):
        for episode in episodes:
            self.request(identity_of("tv", tmdb_id, episode["season"], episode["number"]), lane,
                         {"qualifyAudio": True} if audio_upgrade else None)

    @staticmethod
    def revision(identity, stream, episode):
        return hashlib.sha256(json.dumps([identity, stream, episode], sort_keys=True).encode()).hexdigest()

    def valid_receipt(self, source, receipt, checks=1):
        try:
            candidate = self.store.candidate(source["identity"])
            spec = parse_identity(source["identity"])
            episode = source["episode"]
            passes = receipt["passes"]
            now = time.time()
            return bool(
                candidate and not candidate["revoked"] and receipt["version"] == PROOF_VERSION
                and candidate["failures"] < 2
                and candidate["fingerprint"] == source["fingerprint"] == receipt["fingerprint"]
                and spec["kind"] == "tv" and spec["season"] == episode["season"]
                and spec["episode"] == episode["number"]
                and source["url"] == self.url(source["identity"])
                and source["revision"] == receipt["revision"]
                == self.revision(source["identity"], source["fingerprint"], source["episode"])
                and receipt["identity"] == source["identity"]
                and checks <= receipt["checks"] <= 2 and receipt["fullCache"] is False
                and receipt["decoded"] is True
                and all(isinstance(receipt[field], (int, float)) and not isinstance(receipt[field], bool)
                        and math.isfinite(receipt[field])
                        for field in ("checked", "expires", "headroom", "startup", "speed"))
                and 0 <= receipt["checked"] <= now + 5 < receipt["expires"] + 5
                and now < receipt["expires"]
                and receipt["expires"] - receipt["checked"] <= self.b.STRICT_SETTINGS["evidenceTTL"] + 5
                and len(passes) == 2 and passes[0]["start"] < passes[1]["start"]
                and receipt["speed"] > 0 and receipt["startup"] >= 0
                and receipt["headroom"] >= self.b.TORR_STREAM_SPEED_FACTOR
                and receipt["startup"] <= self.b.TORR_STREAM_MAX_START_SECONDS)
        except (KeyError, TypeError, ValueError):
            return False

    def ready(self, source):
        proof = self.store.proof(source["identity"])
        return bool(proof and proof["fingerprint"] == source["fingerprint"])

    def revoke(self, identity):
        self.store.revoke(identity)
        self.store.run("UPDATE queue SET state='queued', not_before=0 WHERE identity=?", identity)
        with self.guard:
            self.live.pop(identity, None)
        self.request(identity, REQUEST)

    def health(self, url):
        """True/False like the torrent probe; None when nothing is known."""
        identity = urlparse(url).path[len(PLAY_PATH):].split("/")[0]
        candidate = self.store.candidate(identity)
        if candidate and (candidate["revoked"] or candidate["failures"] >= 2):
            return False
        # Never True: an HLS host says nothing about whether torrents are reachable.
        return "cached" if self.store.proof(identity) else None

    def viewer_active(self, window):
        return bool(self.last_served) and time.monotonic() - self.last_served < window

    # ----- playback -----
    def remember(self, identity, plan, *, proof=None, idle=False):
        with self.guard:
            now = time.monotonic()
            if idle and self.viewer_active(90):
                raise Yield()
            if proof:
                self.store.admit(identity, proof["site"], proof)
            held = self.live.get(identity)
            if held and fingerprint(held[1]) != fingerprint(plan):
                self.retired[(identity, fingerprint(held[1]))] = (now + self.settings["retiredTTL"], held[1])
            self.live[identity] = (now + self.settings["liveTTL"], plan)
            for key in [key for key, (until, _) in self.retired.items() if until < now]:
                self.retired.pop(key)
            while len(self.retired) > self.settings["retiredLimit"]:
                self.retired.pop(min(self.retired, key=lambda key: self.retired[key][0]))
            # A paused viewer may come back hours later for the next segment.
            oldest = time.monotonic() - 12 * 3600
            for key in [k for k, (until, _) in self.live.items() if until < oldest]:
                self.live.pop(key)

    def plan(self, identity, stale=None, playing=False, version=None):
        """Upstream playlist in use, re-resolved when expired or refused.

        Mid-playback the addresses are kept until the host refuses them, and a
        replacement must be the same stream. Issued versioned URLs can use a
        bounded retired plan without replacing the newly admitted source.
        """
        with self.guard:
            lock = self.locks.setdefault(identity, threading.Lock())
        with lock:
            held = self.live.get(identity)
            retired = bool(version and (not held or fingerprint(held[1]) != version))
            if retired:
                held = self.retired.get((identity, version))
                if held and held[0] <= time.monotonic():
                    held = None
                if held is None:
                    candidate = self.store.candidate(identity)
                    if not candidate or candidate["fingerprint"] != version:
                        raise Rejected("playback stream revision changed")
                    retired = False
            if held and held[1] is not stale and (playing or held[0] > time.monotonic()):
                return held[1]
            candidate = self.store.candidate(identity)
            if not candidate or candidate["revoked"]:
                raise Rejected("no validated source for this title")
            meta = self.store.run("SELECT meta FROM queue WHERE identity=?", identity)
            bound_audio = bool(held[1].get("bindAudio") if retired
                               else json.loads(candidate["proof"]).get("boundAudio"))
            meta = self.metadata(identity, json.loads(meta[0]["meta"]) if meta else {}, audio_required=bound_audio)
            stream = version if retired else candidate["fingerprint"]
            began = time.monotonic()
            try:
                # Segment numbers must keep meaning the same pictures mid-playback.
                proof, plan = self.resolve(
                    identity, meta, prefer=None if retired else candidate["site"],
                    expect=stream, known=stream if retired or self.store.proof(identity) else None,
                    bind_audio=bound_audio)
            except (Rejected, ResolverUnavailable):
                if not retired:
                    self.store.set_checkpoint("reopen:" + identity, {
                        "fingerprint": stream, "seconds": time.monotonic() - began,
                        "at": time.time(), "ok": False})
                    self.store.playback_result(identity, False, stream)
                    self.request(identity, REQUEST)
                raise
            if retired:
                with self.guard:
                    self.retired[(identity, version)] = (time.monotonic() + self.settings["retiredTTL"], plan)
                return plan
            if proof:
                self.store.admit(identity, proof["site"], proof)
            self.remember(identity, plan)
            self.store.set_checkpoint("reopen:" + identity, {
                "fingerprint": stream, "seconds": time.monotonic() - began,
                "at": time.time(), "ok": True})
            return plan

    def master_text(self, plan, query):
        audio = plan["audio"]
        lines = ["#EXTM3U", "#EXT-X-VERSION:6"]
        stream = (f"#EXT-X-STREAM-INF:BANDWIDTH={plan['bandwidth'] or 8000000},"
                  f"RESOLUTION={plan['width']}x{plan['height']}")
        if plan["codecs"]:
            stream += f',CODECS="{plan["codecs"]}"'
        if audio:
            language = re.sub(r"[^A-Za-z-]", "", audio["language"]) or "und"
            lines.append(f'#EXT-X-MEDIA:TYPE=AUDIO,GROUP-ID="audio",NAME="{audio["name"]}",'
                         f'LANGUAGE="{language}",DEFAULT=YES,AUTOSELECT=YES,URI="audio.m3u8?{query}"')
            stream += ',AUDIO="audio"'
        return "\n".join(lines + [stream, f"video.m3u8?{query}"]) + "\n"

    @staticmethod
    def media_text(playlist, track, query):
        suffix = "m4s" if playlist["map"] else "ts"
        longest = math.ceil(max(s["duration"] for s in playlist["segments"]))
        lines = ["#EXTM3U", "#EXT-X-VERSION:7", f"#EXT-X-TARGETDURATION:{longest}",
                 "#EXT-X-MEDIA-SEQUENCE:0", "#EXT-X-PLAYLIST-TYPE:VOD"]
        if playlist["map"]:
            lines.append(f'#EXT-X-MAP:URI="{track}-init.mp4?{query}"')
        for index, segment in enumerate(playlist["segments"]):
            lines += [f"#EXTINF:{segment['duration']:.5f},", f"{track}-{index}.{suffix}?{query}"]
        return "\n".join(lines + ["#EXT-X-ENDLIST"]) + "\n"

    def handle(self, handler, head=False):
        parsed = urlparse(handler.path)
        match = re.fullmatch(PLAY_PATH + r"([a-z0-9-]+)/([a-z0-9.-]+)", parsed.path)
        signature = (parse_qs(parsed.query).get("sig") or [""])[0]
        if (not match or not IDENTITY.fullmatch(match[1])
                or not hmac.compare_digest(signature.encode(), self.signature(match[1]).encode())):
            return reply(handler, 404, b"", "text/plain", head)
        identity, name = match[1], match[2]
        version = (parse_qs(parsed.query).get("v") or [None])[0]
        segment = re.fullmatch(r"(video|audio)-(init|\d{1,5})\.(mp4|m4s|ts)", name)
        try:
            if name in ("index.m3u8", "video.m3u8", "audio.m3u8"):
                with self.guard:
                    self.last_served = time.monotonic()
                plan = self.plan(identity, version=version)
                stream = fingerprint(plan)
                if version is not None and version != stream:
                    raise Rejected("playback stream revision changed")
                query = f"sig={signature}&v={stream}"
                if name == "index.m3u8":
                    text = self.master_text(plan, query)
                else:
                    track = name.split(".")[0]
                    if not plan[track]:
                        return reply(handler, 404, b"", "text/plain", head)
                    text = self.media_text(plan[track], track, query)
                self.last_served = time.monotonic()
                return reply(handler, 200, text.encode(), "application/vnd.apple.mpegurl", head)
            if segment:
                return self.relay(handler, identity, segment[1], segment[2], head, version)
            return reply(handler, 404, b"", "text/plain", head)
        except (BrokenPipeError, ConnectionResetError):
            return None
        except (Rejected, ResolverUnavailable, OSError, HTTPException, ValueError) as error:
            self.b.log("HLS playback unavailable:", identity, type(error).__name__)
            return reply(handler, 502, b"", "text/plain", head)

    def relay(self, handler, identity, track, number, head, version=None):
        with self.guard:
            self.last_served = time.monotonic()
        plan = self.plan(identity, playing=True, version=version)
        if version is not None and version != fingerprint(plan):
            raise Rejected("playback stream revision changed")
        for attempt in (0, 1):
            playlist = plan[track]
            if not playlist or number != "init" and int(number) >= len(playlist["segments"]):
                return reply(handler, 404, b"", "text/plain", head)
            url = playlist["map"] if number == "init" else playlist["segments"][int(number)]["url"]
            kind = "video/mp4" if playlist["map"] else "video/mp2t"
            if not url:
                return reply(handler, 404, b"", "text/plain", head)
            try:
                upstream = self.fetch(url, plan["headers"], 30)
                break
            except (HTTPError, OSError, HTTPException) as error:
                refused = getattr(error, "code", None) in (401, 403, 404, 410)
                if attempt or not refused:
                    self.store.playback_result(identity, False, version)
                    raise
                plan = self.plan(identity, stale=plan, playing=True, version=version)
        with upstream:
            self.last_served = time.monotonic()
            length = upstream.headers.get("Content-Length")
            try:
                prefix = upstream.read(2048)
            except (OSError, HTTPException):
                self.store.playback_result(identity, False, version)
                raise
            if not prefix:
                self.store.playback_result(identity, False, version)
                raise Rejected("empty media response")
            offset = transport_offset(prefix) if not playlist["map"] else None
            offset = offset or 0
            total = max(0, int(length) - offset) if length and length.isdigit() else None
            start, end, partial = 0, total - 1 if total is not None else None, False
            requested = handler.headers.get("Range")
            if requested and total is not None:
                bounds = re.fullmatch(r"bytes=(\d{0,18})-(\d{0,18})", requested)
                valid = bool(bounds and any(bounds.groups()))
                if valid:
                    left, right = bounds.groups()
                    if left:
                        start = int(left)
                        end = min(int(right), total - 1) if right else total - 1
                    else:
                        start, end = max(0, total - int(right)), total - 1
                        valid = int(right) > 0
                    valid = valid and 0 <= start <= end < total
                if not valid:
                    handler.send_response(416)
                    handler.send_header("Content-Range", f"bytes */{total}")
                    handler.send_header("Content-Length", "0")
                    handler.end_headers()
                    return
                partial = True
            chunked = total is None and getattr(handler, "request_version", "HTTP/1.0") == "HTTP/1.1"
            if chunked:
                handler.protocol_version = "HTTP/1.1"
            handler.send_response(206 if partial else 200)
            handler.send_header("Content-Type", kind)
            if total is not None:
                handler.send_header("Accept-Ranges", "bytes")
                handler.send_header("Content-Length", str(end - start + 1))
                if partial:
                    handler.send_header("Content-Range", f"bytes {start}-{end}/{total}")
            else:
                handler.close_connection = True
                handler.send_header("Connection", "close")
                if chunked:
                    handler.send_header("Transfer-Encoding", "chunked")
            handler.end_headers()
            if head:
                return
            remaining = end - start + 1 if end is not None else None
            skip, chunk = start, prefix[offset:]
            while chunk:
                if skip >= len(chunk):
                    skip -= len(chunk)
                else:
                    body, skip = chunk[skip:], 0
                    if remaining is not None:
                        body = body[:remaining]
                        remaining -= len(body)
                    self.last_served = time.monotonic()
                    if chunked and body:
                        handler.wfile.write(f"{len(body):x}\r\n".encode() + body + b"\r\n")
                    elif body:
                        handler.wfile.write(body)
                if remaining == 0:
                    break
                try:
                    chunk = upstream.read(65536)
                except (OSError, HTTPException):
                    handler.close_connection = True
                    self.store.playback_result(identity, False, version)
                    return
            if skip or remaining not in (0, None):
                handler.close_connection = True
                self.store.playback_result(identity, False, version)
                return
            if chunked:
                handler.wfile.write(b"0\r\n\r\n")
        self.store.playback_result(identity, True, version)


def reply(handler, code, body, kind, head=False):
    handler.send_response(code)
    handler.send_header("Content-Type", kind)
    handler.send_header("Content-Length", str(len(body)))
    handler.send_header("Cache-Control", "no-store")
    handler.end_headers()
    if not head:
        handler.wfile.write(body)


def configure(bridge, environ=os.environ):
    """Return the running feature, or None while it is not opted into."""
    if environ.get("HLS_SOURCES_ENABLED", "false").lower() != "true":
        return None
    public = environ.get("HLS_PUBLIC_BASE", "").strip()
    directory = environ.get("HLS_DATA_DIR", "").strip()
    if not public.startswith(("http://", "https://")) or not os.path.isabs(directory):
        raise RuntimeError("HLS sources need HLS_PUBLIC_BASE and an absolute HLS_DATA_DIR")
    if not bridge.SECRET:
        raise RuntimeError("HLS sources need SECRET_TOKEN to sign playback addresses")
    state = os.path.join(os.path.realpath(bridge.STRMROOT), ".strmbridge")
    if os.path.commonpath([state, os.path.realpath(directory)]) == state:
        raise RuntimeError("HLS_DATA_DIR must be outside the .strmbridge state directory")
    address = environ.get("HLS_RESOLVER_URL", "").strip()
    resolver = (remote_resolver(address, environ.get("HLS_RESOLVER_TOKEN", ""))
                if address else local_resolver)
    return HlsSources(
        bridge, Store(directory), resolver, public,
        sites=[s.strip() for s in environ.get("HLS_SITES", ",".join(SITES)).split(",") if s.strip()],
        settings={"library": environ.get("HLS_CRAWL_LIBRARY", "true").lower() == "true",
                  "catalogue": environ.get("HLS_CRAWL_CATALOGUE", "true").lower() == "true",
                  "backupDirectory": environ.get("HLS_BACKUP_DIR", "").strip()},
    )
