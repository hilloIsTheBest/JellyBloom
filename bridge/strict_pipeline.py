"""Durable TV admission. No dependency on the worker at import time.

The bridge argument supplies authenticated integrations; all attempt I/O shares
one deadline. Receipts attest sampled availability, never future peer lifetime.
"""
import functools
import hashlib
import json
import math
import os
import random
import re
import threading
import time
import unicodedata
import audio_policy
import source_selection
from datetime import date, datetime, timezone
from http.client import HTTPException
from urllib.error import HTTPError
from urllib.parse import parse_qs, quote_plus, urlencode, urlparse
from urllib.request import Request


class Deferred(RuntimeError):
    pass


class BudgetStopped(Deferred):
    pass


class CachePending(Deferred):
    def __init__(self, message, observation=None):
        super().__init__(message)
        self.observation = observation


class DependencyUnavailable(Deferred):
    pass


class IndexPending(Deferred):
    pass


class DiscoveryPending(Deferred):
    pass


class SeasonGap(DiscoveryPending):
    """The season is visible; only a few episodes are still being looked for."""


LOCAL = threading.local()
STATE_LOCK = threading.RLock()
WARM_RETRY_UNTIL = {}
EPISODE = re.compile(
    r"(?i)(?<![a-z0-9])(?:"
    r"S(?:eason[ ._-]+(?=\d+[ ._,-]+Ep))?(\d{1,3})(?:[ ._-]*E|[ ._,-]+Ep(?:isode)?[ ._-]*)(\d{1,4})|"
    r"(\d{1,3})x(\d{1,4})|"
    r"(?:season[ ._-]+|S(?=\d{1,3}[ ._]+-[ ._]+\d{2,3}(?:v\d)?(?![a-z0-9])(?![ ._]*(?:~|bit))))"
    r"(\d{1,3})[ ._-]+-[ ._-]+(\d{1,4}))(?!\d)")
# "S2 - 06" numbers the season, but long-running shows also write "S2 - 32".
SEASON_DASH = re.compile(r"(?i)(?<![a-z0-9])S\d{1,3}[ ._]+-[ ._]+\d")
SEASON_MOVIE = re.compile(r"(?i)(?<![a-z0-9])S\d{1,3}M\d{1,3}(?!\d)")
SEASON_SCOPE = re.compile(r"(?i)(?<![a-z])(?:S|season[ ._-]*)(\d{1,3})(?!\d)")
EXTRA_DIRS = frozenset({"extras", "xtras", "featurettes"})
COMBINED = re.compile(
    r"(?i)^(?:[ ._-]*(?:E\d|S\d|x(?!26[45](?!\d))\d|season[ ._-]*\d)|[ ._+&-]+\d{1,4}(?![a-z0-9]))")
# "S01E01E02", "S01E01-E02" or "S01E01-02" directly after the first number.
JOINED_EPISODE = re.compile(
    r"(?i)(?:[ ._]?[-+&]?[ ._]?E(\d{1,4})|[-+&](\d{2,4}))(?=E\d|(?![a-z0-9]))")
JOINED_EPISODES = 3
# Raised when map_files learns more names: torrents read before are read again.
MAPPING_VERSION = 2
RETAINED_RESUME_SECONDS = 6 * 3600
ABSOLUTE_EPISODE = re.compile(r"(?i)(?:[ ._-]+-[ ._-]+|[ ._-]+(?:ep(?:isode)?)[ ._-]*)(\d{1,4})(?:v[1-9]\d?)?(?![a-z0-9])")
TERMINAL = {"fulfilled", "cancelled"}
ATTEMPT_ERRORS = (Deferred, OSError, ValueError, HTTPException)
PROGRESS_HISTORY_LIMIT = 4096
EXACT_INDEX_CACHE_BYTES = 24 * 1024 ** 2  # the whole catalogue weighs about 10 MiB
SHARED_INDEX_SECONDS = 180
# (bridge, scan start, cache): the last full catalog scan, shared by all jobs.
SHARED_INDEX = (None, 0.0, {})
SHARED_INDEX_LOCK = threading.Lock()
PROOF_VERSION = 3
MIN_RELEASE_HEIGHT = 720
# Quality tiers are cumulative: 0 = labelled 720p+, 1 = also unlabelled,
# 2 = also SD (labelled 480-719p or DVD/SDTV sources). Nothing below 480p.
QUALITY_TIERS = 3
SEARCHES_PER_ATTEMPT = 3
SEARCH_RESERVE_SECONDS = 240
MIN_FALLBACK_HEIGHT = 480
# A season steps down a tier after a complete query rotation finds no release
# at its tier, or after this long at a tier without a publishable source.
QUALITY_FALLBACK_SECONDS = 24 * 3600
# Seasons published below tier 0 re-check for a 720p+ release this often and
# try one for at most this long before keeping the fallback.
QUALITY_UPGRADE_INTERVAL_SECONDS = 7 * 86400
QUALITY_UPGRADE_WINDOW_SECONDS = 48 * 3600
AUDIO_UPGRADE_INTERVAL_SECONDS = 3 * 86400
AUDIO_UPGRADE_WINDOW_SECONDS = 6 * 3600
TRANSPORT_COMPARISON_SECONDS = 45
# One or two missing episodes hold a season back at most this long. A missing
# last episode does not break the viewing order: it only gets an hour of
# searching, or a day when a copy was found and is still being checked.
GAP_EPISODES = 2
# Hidden seasons with more episodes than this still to prepare wait behind others.
FINISH_SOON_EPISODES = 15
GAP_WAIT_SECONDS = 7 * 86400
GAP_LAST_SEARCH_SECONDS = 3600
GAP_LAST_CHECK_SECONDS = 86400
FINDER_EPISODES_PER_ATTEMPT = 6
# A shortlist is searched again after this long, however long its checks count.
SHORTLIST_SECONDS = 172800
FINDER_RECHECK_SECONDS = 12 * 3600
FINDER_RETRY_SECONDS = 86400
PREPARATION_FAILURE_LIMIT = 3
NEARLY_COMPLETE_EPISODES = 2
# A lost copy only forces a new search when its episode has fewer than this left.
SPARE_COPIES = 2
PREPARATION_COOLDOWN_SECONDS = 3600
PREPARATION_STRIKE_SECONDS = 172800
# Specials are tried only after every regular season is admitted, for this long
# (wall clock, so playback yields and cache waits cannot exhaust it), and never
# hold a request that also asks for regular seasons.
OPTIONAL_SEASON_GRACE_SECONDS = 12 * 3600
# Lower bound: required origin speed is length/runtime, so a short assumed
# runtime can only make the playback-headroom check stricter.
DEFAULT_EPISODE_RUNTIME_MINUTES = 10
RELEASE_HEIGHT = re.compile(r"(?i)(?<![a-z0-9])(\d{3,4})[pi](?![a-z0-9])")
SD_SOURCE = re.compile(
    r"(?i)(?<![a-z0-9])(?:dvd(?:rip|r|[59])?|sdtv|pdtv|dsr(?:ip)?|tvrip)(?![a-z0-9])")
BELOW_FLOOR_SOURCE = re.compile(
    r"(?i)(?<![a-z0-9])(?:vhs(?:rip)?|cam(?:rip)?|hdcam|telesync|telecine|hdts|workprint|"
    r"screener|dvdscr|bdscr|scr)(?![a-z0-9])")
SERIES_SCOPE = re.compile(r"(?i)(?<![a-z0-9])(?:S\d{1,3}(?!\d)|season[ ._-]*\d+)")
LEADING_GROUPS = re.compile(
    r"(?i)^(?:\s*(?:\[[^\]]+\]|www\.[a-z0-9-]+(?:\.[a-z0-9-]+)*\.[a-z]{2,}\s+-\s)[ ._-]*)+")
TRAILING_RELEASE_TAGS = re.compile(
    r"(?i)(?:[ ._-]*[\[(](?:\d{3,4}p|[xh][ .]?26[45]|hevc|avc|"
    r"blu-?ray|b[dr]rip|web[ ._-]?dl|webrip|usbd|batch)\b[^\])]*[\])])+$")


def digest(value):
    return hashlib.sha256(json.dumps(value, sort_keys=True).encode()).hexdigest()


def atomic_json(path, value):
    def write(handle):
        encoder = json.JSONEncoder(sort_keys=True, separators=(",", ":"), allow_nan=False)
        # Incremental pipeline checkpoints change little between saves. Use the
        # prior size as a hint; stream first writes and large or unrelated state.
        if os.path.basename(os.path.dirname(path)) == "pipeline":
            try:
                previous_size = os.stat(path).st_size
            except FileNotFoundError:
                previous_size = None
            if previous_size is not None and previous_size <= 8 * 1024 ** 2:
                handle.write(encoder.encode(value).encode("utf-8"))
                return
        for chunk in encoder.iterencode(value):
            handle.write(chunk.encode("utf-8"))
    with STATE_LOCK:
        atomic_file(path, write)


def durable_makedirs(path):
    path = os.path.abspath(path)
    if os.path.isdir(path):
        return
    parent = os.path.dirname(path)
    durable_makedirs(parent)
    try:
        os.mkdir(path)
    except FileExistsError:
        if not os.path.isdir(path):
            raise
    sync_directory(parent)


def atomic_file(path, write):
    """State files are immutable after rename; snapshots pin their old inodes."""
    path = os.fspath(path)
    parent, draft = os.path.dirname(os.path.abspath(path)), path + ".new"
    durable_makedirs(parent)
    try:
        with open(draft, "wb") as handle:
            write(handle)
            handle.flush()
            os.fsync(handle.fileno())
        os.replace(draft, path)
        sync_directory(parent)
    finally:
        if os.path.exists(draft):
            os.unlink(draft)


def sync_directory(path):
    fd = os.open(path, os.O_RDONLY | os.O_DIRECTORY)
    try:
        os.fsync(fd)
    finally:
        os.close(fd)


def read_json(path, default=None):
    try:
        with open(path, encoding="utf-8") as handle:
            value = json.load(handle)
        if not isinstance(value, dict):
            raise ValueError(f"invalid state object: {path}")
        return value
    except FileNotFoundError:
        return {} if default is None else default


UNCHANGED = {}


def read_unchanged(path, pick):
    """pick(document), decoded again only after the file was replaced or edited."""
    try:
        stat = os.stat(path)
    except FileNotFoundError:
        UNCHANGED.pop(path, None)
        return pick({})
    signature = (stat.st_ino, stat.st_mtime_ns, stat.st_size)
    known = UNCHANGED.get(path)
    if known is None or known[0] != signature:
        known = UNCHANGED[path] = (signature, pick(read_json(path)))
    return known[1]


# Swarm speed and reachability change within hours, so these are worth
# repeating long before the daily backoff used for sources that do not exist.
VARIABLE_SOURCE_ERRORS = ("origin lacks sustained headroom", "origin cold startup too slow",
                          "torrent add unavailable", "timed out")


def variable_source_failure(error):
    return any(marker in str(error or "") for marker in VARIABLE_SOURCE_ERRORS)


def retry_delay(attempts):
    return (300, 900, 3600, 21600, 86400)[min(max(attempts - 1, 0), 4)] * random.uniform(.9, 1.1)


def pending_metadata_hashes(season):
    return list(dict.fromkeys(
        diagnostic["hash"] for diagnostic in season.get("discoveryAttempts", [])[:8]
        if diagnostic.get("phase") == "metadata-deferred"
        and not diagnostic.get("metadataResumed")
        and re.fullmatch(r"[0-9a-f]{40}|[0-9a-f]{64}", diagnostic.get("hash", ""))
    ))


def retained_metadata_hashes(season, expected):
    """Held torrents worth reading again before relying on a new search.

    A source leaves its candidate when it is slow or silent, which can change
    within hours, so a torrent may offer it again once per resume window.
    """
    resumed = set(season.get("retainedMetadataResumed", []))
    held = {key for candidate in season.get("candidates", []) for key in candidate.get("sources", {})}
    missing = set(expected) - held
    hashes, reread = [], []
    for candidate in season.get("candidates", []):
        sources = candidate.get("sources", {})
        if not sources or set(expected) <= set(sources):
            continue
        hash_ = candidate.get("hash", "")
        if (not isinstance(hash_, str) or not re.fullmatch(r"[0-9a-f]{40}|[0-9a-f]{64}", hash_)
                or hash_ in hashes or hash_ in reread):
            continue
        mapped = candidate.get("mappedEpisodeIds")
        lost = set(mapped or []).difference(sources)
        if missing:
            lost &= missing
        if hash_ in resumed:
            continue
        if len(sources) >= 2 if mapped is None else lost:
            hashes.append(hash_)
        elif missing and candidate.get("mappingVersion") != MAPPING_VERSION:
            reread.append(hash_)
    # Rereads after a mapping change leave places for new search results.
    return (hashes + reread[:4])[:8]


class Budget:
    def __init__(self, seconds=480, byte_limit=256 * 1024 ** 2, check=None,
                 clock=None):
        self.clock = clock or time.monotonic
        self.deadline = self.clock() + seconds
        self.limit = byte_limit
        self.used = 0
        self.guard = check
        self.guarding = False

    def remaining(self):
        return self.deadline - self.clock()

    def check(self, *, run_guard=True):
        if self.clock() >= self.deadline:
            raise BudgetStopped("attempt deadline exhausted")
        if run_guard and self.guard and not self.guarding:
            self.guarding = True
            try:
                self.guard()
            finally:
                self.guarding = False
            if self.clock() >= self.deadline:
                raise BudgetStopped("attempt deadline exhausted")

    def timeout(self, maximum=15, *, run_guard=True):
        self.check(run_guard=run_guard)
        return max(.001, min(maximum, self.deadline - self.clock()))

    def reserve(self, size):
        self.check()
        if size > self.limit - self.used:
            raise BudgetStopped("aggregate probe byte budget exhausted")
        # Reserve before opening the socket, including failed/short responses.
        self.used += size


def current_budget():
    return getattr(LOCAL, "budget", None)


def checked_sleep(seconds):
    budget = current_budget()
    if budget:
        seconds = min(seconds, budget.timeout(seconds))
    time.sleep(seconds)
    if budget:
        budget.check()


def combined_episodes(rest, number):
    """A year or four-digit title after a low episode number is not a range."""
    if number < 900 and re.match(r"[ ._+&-]+\d{4}(?![a-z0-9])", rest, re.IGNORECASE):
        return False
    return COMBINED.match(rest) is not None


def identity(name):
    basename = os.path.basename(name)
    matches = list(EPISODE.finditer(basename))
    if len(matches) == 1:
        match = matches[0]
        number = int(match[2] or match[4] or match[6])
        if not combined_episodes(basename[match.end():], number):
            return int(match[1] or match[3] or match[5]), number
    raise Deferred(f"ambiguous/combined or absent episode numbering: {name}")


def joined_episodes(name):
    """The consecutive same-season episodes one file states it holds, else none."""
    basename = os.path.basename(name)
    matches = list(EPISODE.finditer(basename))
    if len(matches) != 1 or not re.match(r"(?i)S\d{1,3}[ ._-]*E\d", matches[0][0]):
        return None
    numbers, end = [int(matches[0][2])], matches[0].end()
    while part := JOINED_EPISODE.match(basename, end):
        numbers.append(int(part[1] or part[2]))
        end = part.end()
    if (not 2 <= len(numbers) <= JOINED_EPISODES
            or numbers != list(range(numbers[0], numbers[0] + len(numbers)))
            or combined_episodes(basename[end:], numbers[-1])
            or {int(scope[1]) for scope in SEASON_SCOPE.finditer(basename)} != {int(matches[0][1])}):
        return None
    return int(matches[0][1]), numbers


def absolute_match(name):
    basename = os.path.basename(name)
    matches = list(ABSOLUTE_EPISODE.finditer(basename))
    if len(matches) != 1 or combined_episodes(basename[matches[0].end():], int(matches[0][1])):
        raise Deferred(f"ambiguous/combined or absent absolute episode numbering: {name}")
    return matches[0]


def source_identity(path, episode):
    joined = joined_episodes(path)
    if joined and joined[0] == episode["season"] and episode["number"] in joined[1]:
        return episode["season"], episode["number"]
    if EPISODE.search(os.path.basename(path)):
        found = identity(path)
        if (found == (episode["season"], episode["number"]) or "absoluteNumber" not in episode
                or not SEASON_DASH.search(os.path.basename(path))):
            return found
    match = absolute_match(path)
    if type(episode.get("absoluteNumber")) is not int or int(match[1]) != episode["absoluteNumber"]:
        raise Deferred("absolute numbering lacks matching authoritative episode metadata")
    scopes = {int(m[1]) for m in re.finditer(r"(?i)(?<![a-z])(?:S|season[ ._-]*)(\d{1,3})(?!\d)", path)}
    if scopes and scopes != {episode["season"]}:
        raise Deferred("absolute episode has conflicting explicit season scope")
    return episode["season"], episode["number"]


def episode_key(tmdb_id, season, number, episode_id):
    return f"{tmdb_id}:{season}:{number}:{episode_id}"


def series_identity(details):
    name = details.get("name")
    if not isinstance(name, str) or not name.strip() or len(name) > 256:
        raise Deferred("TMDB series name unavailable")
    names = [name.strip()]
    original = details.get("original_name")
    if isinstance(original, str) and original.strip() and original.strip() not in names:
        if len(original) > 256:
            raise Deferred("TMDB original series name oversized")
        names.append(original.strip())
    for item in (details.get("alternative_titles") or {}).get("results", []):
        title = item.get("title")
        if isinstance(title, str) and 0 < len(title.strip()) <= 256 and title.strip() not in names:
            names.append(title.strip())
        if len(names) >= 16:
            break
    try:
        year = date.fromisoformat(details.get("first_air_date") or "").year
    except (TypeError, ValueError) as error:
        raise Deferred("TMDB series first air date unknown; cannot disambiguate remakes") from error
    return {"tmdbId": str(details["id"]), "names": names, "year": year}


def ascii_fold(value):
    """Drop Latin diacritics so "Pokémon" and "Pokemon" releases compare equal."""
    if value.isascii():
        return value
    folded = []
    for char in value:
        parts = unicodedata.normalize("NFD", char)
        folded.append(parts[0] if len(parts) > 1 and parts[0].isascii()
                      and all(unicodedata.combining(mark) for mark in parts[1:]) else char)
    return "".join(folded)


@functools.lru_cache(maxsize=32768)
def normalized_title(value):
    value = unicodedata.normalize("NFKC", ascii_fold(value).casefold().replace("&", " and "))
    return "".join(char for char in value if char.isalnum())


def release_quality_class(path):
    """0 labelled 720p+, 1 unlabelled, 2 SD (480-719p or DVD/SDTV), None below floor."""
    if BELOW_FLOOR_SOURCE.search(path):
        return None
    heights = [int(value) for value in RELEASE_HEIGHT.findall(path)]
    if heights:
        lowest = min(heights)
        return 0 if lowest >= MIN_RELEASE_HEIGHT else 2 if lowest >= MIN_FALLBACK_HEIGHT else None
    return 2 if SD_SOURCE.search(path) else 1


def valid_quality_tier(tier):
    return type(tier) is int and 0 <= tier < QUALITY_TIERS


def require_release_quality(path, tier=0):
    if not valid_quality_tier(tier):
        raise Deferred("invalid source quality tier")
    quality = release_quality_class(path)
    if quality is not None and quality <= tier:
        return quality
    heights = [int(value) for value in RELEASE_HEIGHT.findall(path)]
    if BELOW_FLOOR_SOURCE.search(path):
        raise Deferred("source is a below-floor capture (VHS/cam/screener)")
    if heights:
        floor = MIN_RELEASE_HEIGHT if tier < 2 else MIN_FALLBACK_HEIGHT
        raise Deferred(f"source resolution {min(heights)} below required {floor}p")
    raise Deferred("source resolution unlabelled; requires an explicit 720p-or-higher release"
                   if quality == 1 else "source is standard definition; requires 720p or higher")


class SearchFocus:
    """Releases that cannot supply the missing episodes, so they take no shortlist place."""

    def __init__(self, season, expected, candidates, missing):
        self.season = int(season)
        self.numbers = {expected[key]["number"] for key in missing}
        # Judge by every episode in the torrent, including ones not used so far.
        self.held = {candidate["hash"] for candidate in candidates
                     if candidate.get("torrentEpisodeIds")
                     and not set(candidate["torrentEpisodeIds"]) & set(missing)}
        self.absolute = bool(next(iter(expected.values()))["series"].get("absoluteNumbering"))
        self.key = digest([self.season, sorted(self.numbers), sorted(self.held), self.absolute])
        self.held -= {str(candidate["hash"]).lower() for candidate in candidates
                      if candidate.get("mappingVersion") != MAPPING_VERSION}
        self.skipped = 0

    def skips(self, item):
        hashes = {str(item.get("infoHash") or "").lower()}
        for field in ("magnetUrl", "guid", "downloadUrl"):
            hashes.update(value.lower() for value in re.findall(
                r"urn:btih:([0-9a-fA-F]{40,64})", str(item.get(field) or "")))
        if hashes & self.held:
            return True
        title = str(item.get("title") or "")
        if self.absolute or not EPISODE.search(title):
            return False
        try:
            season, number = identity(title)
        except Deferred:
            return False
        return season == self.season and number not in self.numbers


def rotation_exhausted(season_state, tier, expected, candidates):
    rotation = season_state.get("tierSearch")
    covered = {key for candidate in candidates for key in candidate["sources"]}
    return (isinstance(rotation, dict) and rotation.get("tier") == tier
            and len(rotation.get("done", [])) >= rotation.get("total", float("inf"))
            and not set(expected) <= covered)


def source_quality_tier(source):
    """Quality class recorded at admission; legacy sources are labelled HD."""
    return source.get("qualityTier", 0) if isinstance(source, dict) else 0


def matches_series_title(text, series):
    if (not isinstance(series, dict)
            or not re.fullmatch(r"[1-9]\d*", str(series.get("tmdbId", "")))
            or not isinstance(series.get("names"), list) or not 1 <= len(series["names"]) <= 16
            or any(not isinstance(name, str) or not normalized_title(name) or len(name) > 256
                   for name in series["names"])
            or type(series.get("year")) is not int or not 1800 <= series["year"] <= 9999):
        raise Deferred("source lacks authoritative series identity; rediscovery required")
    names = {normalized_title(name) for name in series["names"]}
    # Accept conventional release annotations, not arbitrary extra title words.
    for value in (text, LEADING_GROUPS.sub("", text)):
        value = TRAILING_RELEASE_TAGS.sub("", value.strip(" ._-([{"))
        if normalized_title(value) in names:
            return True
        aliases = re.fullmatch(r"(.+?)\s+\(([^()]+)\)", value)
        if aliases and all(normalized_title(part) in names for part in aliases.groups()):
            return True
        year = re.search(r"(?<!\d)((?:18|19|20)\d{2})[ ._)\]}-]*$", value)
        if year and normalized_title(value[:year.start()]) in names:
            if int(year[1]) != series["year"]:
                raise Deferred(f"source series year conflicts with TMDB: {year[1]} != {series['year']}")
            return True
    return False


def matches_series_release(title, series):
    scope = EPISODE.search(title) or SERIES_SCOPE.search(title)
    if not scope and series.get("absoluteNumbering"):
        try:
            scope = absolute_match(title)
        except Deferred:
            pass
    return matches_series_title(title[:scope.start()] if scope else title, series)


def require_series_match(path, series):
    """Numbering alone cannot associate a torrent with a requested series."""
    if not isinstance(series, dict):
        raise Deferred("source lacks authoritative series identity; rediscovery required")
    parts = path.split("/")
    episode = EPISODE.search(parts[-1])
    if not episode and series.get("absoluteNumbering"):
        episode = absolute_match(parts[-1])
    prefix = parts[-1][:episode.start()] if episode else parts[-1]
    matched = matches_series_title(prefix, series)
    bare_prefix = normalized_title(LEADING_GROUPS.sub("", prefix))
    generic = not bare_prefix or bare_prefix.isdigit() or bare_prefix in ("episode", "ep")
    canonical = series["names"][0]
    shortened = (not matched and not generic and episode is not None and ":" in canonical
                 and bare_prefix == normalized_title(canonical.split(":", 1)[0]))
    scoped_parent = False
    if not matched and not generic and not shortened:
        raise Deferred(f"source series identity mismatch; expected {series['names'][0]!r}"
                       f" ({series['year']}): {path}")
    for part in parts[:-1]:
        scope = SERIES_SCOPE.search(part)
        parent = part[:scope.start()] if scope else part
        if matches_series_title(parent, series):
            if shortened and scope:
                seasons = {int(re.search(r"\d+", token[0])[0])
                           for token in SERIES_SCOPE.finditer(part)}
                if seasons != {identity(parts[-1])[0]}:
                    raise Deferred(f"shortened source title has conflicting directory season: {path}")
                scoped_parent = True
            matched = True
        elif scope and normalized_title(LEADING_GROUPS.sub("", parent)):
            raise Deferred(f"conflicting torrent series directory for {series['names'][0]!r}: {path}")
    if shortened and not scoped_parent:
        raise Deferred(f"shortened source title lacks a matching season-scoped authoritative directory: {path}")
    if not matched:
        raise Deferred(f"source series identity unproven for {series['names'][0]!r}: {path}")


def season_metadata(bridge, tmdb_id, season, summaries, details, today):
    if season not in summaries:
        raise Deferred(f"requested season {season} absent from TMDB")
    metadata = bridge.tmdb_get(f"/tv/{tmdb_id}/season/{season}", require_available=True)
    if not metadata or metadata.get("season_number") != season:
        raise Deferred(f"season {season} metadata unavailable/mismatched")
    episodes = metadata.get("episodes")
    count = summaries[season].get("episode_count")
    if not isinstance(episodes, list) or count is None or len(episodes) != int(count):
        raise Deferred(f"season {season} episode metadata incomplete")
    seen, ids, aired = set(), set(), {}
    future, undated = False, 0
    closed = details.get("status") in ("Ended", "Canceled")
    # TMDB often omits one episode's runtime; the season median (or the series
    # runtime) is a sound bitrate basis and must not block the whole season.
    # Runtime only sizes the bitrate headroom check, never series identity, so
    # a missing value falls back to a floor runtime that only makes the check
    # stricter.
    known = sorted(ep.get("runtime") for ep in episodes if isinstance(ep, dict)
                   and isinstance(ep.get("runtime"), (float, int)) and ep.get("runtime") > 0)
    series_runtimes = list(details.get("episode_run_time") or []) + [
        (details.get(field) or {}).get("runtime")
        for field in ("last_episode_to_air", "next_episode_to_air")
        if isinstance(details.get(field), dict)]
    fallback_runtime = known[len(known) // 2] if known else next(
        (value for value in series_runtimes
         if isinstance(value, (float, int)) and value > 0), DEFAULT_EPISODE_RUNTIME_MINUTES)
    for ep in episodes:
        number, eid = ep.get("episode_number"), ep.get("id")
        if (ep.get("season_number") != season or not isinstance(number, int)
                or number < 1 or not eid or number in seen or eid in ids):
            raise Deferred(f"season {season} duplicate/ambiguous episode identities")
        seen.add(number)
        ids.add(eid)
        try:
            airdate = date.fromisoformat(ep.get("air_date") or "")
        except ValueError:
            # An undated episode of a finished show never aired as listed; of
            # a running show it is unscheduled. Neither may block aired ones.
            undated += 1
            if not closed:
                future = True
            continue
        key = episode_key(tmdb_id, season, number, eid)
        if airdate > today:
            future = True
            continue
        runtime = ep.get("runtime")
        if not isinstance(runtime, (float, int)) or runtime <= 0:
            runtime = fallback_runtime
        aired[key] = {"id": eid, "season": season, "number": number,
                      "runtime": runtime * 60, "airDate": str(airdate)}
        title = ep.get("name")
        if isinstance(title, str) and title.strip():
            aired[key]["title"] = title.strip()
    if episodes and undated == len(episodes) and closed:
        # Never let a whole listed season vanish from "expected" (and thereby
        # count as complete) merely because TMDB dates are missing.
        raise Deferred(f"season {season} air dates unknown for every listed episode")
    if not episodes:
        try:
            future = date.fromisoformat(summaries[season].get("air_date") or "") > today
        except ValueError as error:
            raise Deferred(f"empty season {season}, release metadata unknown") from error
        if not future:
            raise Deferred(f"empty aired season {season}")
    # TMDB may not yet list the next episode of a returning series.
    latest = max((s for s in summaries if s > 0), default=season)
    return aired, future or (not closed and season >= latest)


def optional_seasons(wanted):
    """Season 0 (specials) is best-effort when regular seasons are requested too."""
    numbers = {int(season) for season in wanted or []}
    return {"0"} if 0 in numbers and numbers - {0} else set()


def absolute_order(bridge, tmdb_id, details):
    """Only accept a unique TMDB absolute order containing all regular episodes."""
    summary = bridge.tmdb_get(f"/tv/{tmdb_id}/episode_groups", require_available=True) or {}
    groups = [g for g in summary.get("results", []) if g.get("type") == 2]
    if len(groups) > 8:
        bridge.log("absolute episode order ambiguous:", tmdb_id, "too many groups")
        return {}
    count = sum(s.get("episode_count", 0) for s in details.get("seasons", [])
                if s.get("season_number", 0) > 0)
    orders = []
    for group in groups:
        data = bridge.tmdb_get(f"/tv/episode_group/{group['id']}", require_available=True) or {}
        sections = data.get("groups") or []
        if data.get("id") != group["id"] or data.get("type") != 2 or len(sections) != 1:
            continue
        episodes = sections[0].get("episodes") or []
        if (len(episodes) != count or not count
                or any(e.get("show_id") != int(tmdb_id) or type(e.get("order")) is not int
                       or e.get("season_number", 0) <= 0 or not e.get("id") for e in episodes)
                or {e["order"] for e in episodes} != set(range(count))
                or len({e["id"] for e in episodes}) != count):
            continue
        mapping = {e["id"]: (e["season_number"], e["episode_number"], e["order"] + 1)
                   for e in episodes}
        if mapping not in orders:
            orders.append(mapping)
    if len(orders) != 1:
        bridge.log("absolute episode order unavailable/ambiguous:", tmdb_id, len(orders))
        return {}
    return orders[0]


def expected_metadata(bridge, job, errors=None, dependency_errors=None, ignored=None, audio_metadata=None):
    tmdb_id = job.get("tmdbId")
    if not tmdb_id:
        if job.get("externalId"):
            result = bridge.tmdb_get(f"/find/{job['externalId']}", external_source="tvdb_id",
                                     require_available=True)
            matches = (result or {}).get("tv_results") or []
        else:
            params = {"query": job["title"]}
            if job.get("year"):
                params["first_air_date_year"] = job["year"]
            result = bridge.tmdb_get("/search/tv", require_available=True, **params)
            matches = [item for item in (result or {}).get("results", [])
                       if item.get("name", "").casefold() == job["title"].casefold()
                       and (not job.get("year") or
                            str(item.get("first_air_date", "")).startswith(str(job["year"])))]
        if len(matches) != 1 or not matches[0].get("id"):
            raise Deferred("missing or ambiguous TMDB series identity")
        tmdb_id = matches[0]["id"]
    details = bridge.tmdb_get(f"/tv/{tmdb_id}", append_to_response="alternative_titles",
                             require_available=True)
    if not details or str(details.get("id")) != str(tmdb_id):
        raise Deferred("TMDB series details unavailable or mismatched")
    series = series_identity(details)
    animated = any(g.get("id") == 16 for g in details.get("genres", []))
    if audio_metadata is not None:
        audio_metadata.update(originalLanguage=details.get("original_language"), animated=animated)
    regular = [s for s in details.get("seasons", []) if s.get("season_number", 0) > 0]
    absolute = absolute_order(bridge, tmdb_id, details) if animated and len(regular) > 1 else {}
    if animated and (len(regular) == 1 or absolute):
        series["absoluteNumbering"] = True
    wanted = job.get("seasons") or []
    if not wanted:
        raise Deferred("requested seasons unknown; refusing implicit all-season/specials mapping")
    summaries = {}
    for item in details.get("seasons") or []:
        number = item.get("season_number")
        if number is None or int(number) in summaries:
            raise Deferred("ambiguous TMDB season metadata")
        summaries[int(number)] = item
    absent = [season for season in wanted if int(season) not in summaries]
    if absent and len(absent) < len(wanted):
        # Seerr may request TVDB-numbered or never-produced seasons. TMDB is
        # the episode authority here, so those numbers have nothing to fulfil.
        wanted = [season for season in wanted if int(season) in summaries]
        if ignored is not None:
            ignored.extend(int(season) for season in absent)
    today = datetime.now(timezone.utc).date()
    expected, awaiting = {}, []
    for season in wanted:
        season = int(season)
        try:
            aired, pending = season_metadata(bridge, tmdb_id, season, summaries, details, today)
        except BudgetStopped:
            raise
        except ATTEMPT_ERRORS as error:
            if errors is None:
                raise
            errors[str(season)] = str(error)
            if dependency_errors is not None and isinstance(error, DependencyUnavailable):
                dependency_errors.add(str(season))
            continue
        if pending:
            awaiting.append(season)
        for episode in aired.values():
            episode["series"] = series
            if animated and len(regular) == 1 and season > 0:
                episode["absoluteNumber"] = episode["number"]
            elif episode["id"] in absolute:
                mapped_season, number, absolute_number = absolute[episode["id"]]
                if (season, episode["number"]) == (mapped_season, number):
                    episode["absoluteNumber"] = absolute_number
        expected[str(season)] = aired
    return str(tmdb_id), expected, awaiting


def preserve_alias_order(expected, previous):
    """Keep equivalent alias ordering, never substitute authoritative metadata."""
    if not isinstance(previous, dict):
        return expected
    for season, episodes in expected.items():
        old_episodes = previous.get(season, {})
        if not isinstance(old_episodes, dict):
            continue
        for key, episode in episodes.items():
            old_episode = old_episodes.get(key, {})
            if not isinstance(old_episode, dict):
                continue
            series, old_series = episode.get("series"), old_episode.get("series")
            if not isinstance(series, dict) or not isinstance(old_series, dict):
                continue
            names, old_names = series.get("names"), old_series.get("names")
            if (not isinstance(names, list) or not isinstance(old_names, list)
                    or not names or not old_names
                    or not all(isinstance(name, str) for name in names + old_names)):
                continue
            if (names[0] == old_names[0] and len(names) == len(old_names)
                    and set(names) == set(old_names)
                    and {k: v for k, v in series.items() if k != "names"}
                    == {k: v for k, v in old_series.items() if k != "names"}):
                episode["series"] = {**series, "names": list(old_names)}
    return expected


def map_file(path, expected, wanted_seasons):
    """Return the episode a video file holds, or None when it is not requested."""
    basename = os.path.basename(path)
    named_seasons = {int(match[1]) for match in SEASON_SCOPE.finditer(basename)}
    named_seasons.update(int(match[1] or match[3] or match[5]) for match in EPISODE.finditer(basename))
    movie = SEASON_MOVIE.search(basename)
    if (not EPISODE.search(basename) and not movie
            and any(part.casefold() in EXTRA_DIRS for part in path.split("/")[:-1])):
        return None
    # Include adjacent season tokens so mixed-season ambiguity still fails closed.
    if (EPISODE.search(basename) or movie) and named_seasons.isdisjoint(wanted_seasons):
        return None
    if movie:
        raise Deferred(f"ambiguous movie/episode numbering in requested season: {path}")
    absolute = any("absoluteNumber" in ep for ep in expected.values())
    if absolute and SEASON_DASH.search(basename):
        absolute = identity(path)[1] not in {ep["number"] for ep in expected.values()}
    elif EPISODE.search(basename):
        absolute = False
    if absolute:
        number = int(absolute_match(path)[1])
        matches = [ep for ep in expected.values() if ep.get("absoluteNumber") == number]
        if not matches:
            return None
        if len(matches) != 1:
            raise Deferred("ambiguous authoritative absolute numbering")
        return source_identity(path, matches[0])
    return identity(path)


def map_files(files, expected, media_ext, *, partial=False):
    """Map files to episodes.

    A partial mapping leaves out files it cannot identify: a bonus clip or
    sample says nothing about the clearly numbered episodes next to it.
    It also lets one file stand for the few consecutive episodes it states,
    but only for episodes without a file of their own.
    """
    if not isinstance(files, list) or not files:
        raise Deferred("torrent metadata unavailable (empty file_stats); no completeness decision made")
    wanted = {(ep["season"], ep["number"]): key for key, ep in expected.items()}
    wanted_seasons = {season for season, _ in wanted}
    mapped, indices, repeated, unclear = {}, set(), set(), None
    joined = []
    for file in files:
        path = str(file.get("path", ""))
        if not path.lower().endswith(media_ext):
            continue
        try:
            pair = map_file(path, expected, wanted_seasons)
        except Deferred as error:
            if not partial:
                raise
            unclear = unclear or error
            span = joined_episodes(path)
            if span and span[0] in wanted_seasons:
                joined.append((file, [(span[0], number) for number in span[1]]))
            continue
        if pair not in wanted:
            continue
        index, length = file.get("id"), file.get("length")
        if index is None or not isinstance(length, int) or length <= 0:
            raise Deferred(f"invalid source file metadata: {path}")
        if index in indices or (pair in mapped and not partial):
            raise Deferred(f"duplicate episode/file index: {path}")
        indices.add(index)
        if pair in mapped:
            # Segments or alternate cuts: neither file is certain to be the episode.
            repeated.add(pair)
            unclear = unclear or Deferred(f"duplicate episode/file index: {path}")
            continue
        mapped[pair] = file
    for pair in repeated:
        del mapped[pair]
    # Numbers beyond the season mean the release counts episodes differently.
    if all(pair in wanted for _, pairs in joined for pair in pairs):
        holders = {}
        for file, pairs in joined:
            for pair in pairs:
                holders.setdefault(pair, []).append(file)
        for pair, holding in holders.items():
            file = holding[0]
            if (len(holding) == 1 and pair not in mapped and pair not in repeated
                    and file.get("id") is not None and file["id"] not in indices
                    and isinstance(file.get("length"), int) and file["length"] > 0):
                mapped[pair] = file
    missing = [key for pair, key in wanted.items() if pair not in mapped]
    if not mapped and unclear:
        raise unclear
    if not mapped or (missing and not partial):
        raise Deferred("incomplete pack; missing " + ",".join(missing))
    return {key: mapped[pair] for pair, key in wanted.items() if pair in mapped}


def torrent_file_metadata(torrent, expected_hash):
    """144.1 dbwrapper.go persists Status().FileStats as data.TorrServer.Files.

    Saved records are mapping metadata only, never evidence of current peers.
    Prefer current file_stats; never conceal malformed live data with a fallback.
    """
    if (not isinstance(torrent, dict)
            or not re.fullmatch(r"[0-9a-fA-F]{40}|[0-9a-fA-F]{64}", str(expected_hash))
            or str(torrent.get("hash") or "").lower() != expected_hash.lower()):
        raise Deferred("TorrServer file metadata hash mismatch")
    files = torrent.get("file_stats")
    stored = files is None or files == []
    if stored:
        data = torrent.get("data")
        if data in (None, ""):
            return [], "unavailable"
        if not isinstance(data, str) or len(data.encode("utf-8")) > 1024 ** 2:
            raise Deferred("stored TorrServer metadata must be bounded JSON text")
        try:
            decoded = json.loads(data)
        except (ValueError, RecursionError) as error:
            raise Deferred("stored TorrServer metadata JSON is malformed") from error
        if (not isinstance(decoded, dict) or not isinstance(decoded.get("TorrServer"), dict)
                or "Files" not in decoded["TorrServer"]):
            raise Deferred("stored TorrServer metadata schema is malformed")
        files = decoded["TorrServer"]["Files"]
        if files is None or files == []:
            return [], "unavailable"
    if not isinstance(files, list) or not 0 < len(files) <= 4096:
        raise Deferred("TorrServer file metadata list is malformed or oversized")
    result, ids, paths, total = [], set(), set(), 0
    for file in files:
        if not isinstance(file, dict):
            raise Deferred("TorrServer file metadata entry is malformed")
        index, path, length = file.get("id"), file.get("path"), file.get("length")
        if (type(index) is not int or index < 1 or index in ids
                or not isinstance(path, str) or not path or len(path) > 4096
                or path.startswith("/") or "\\" in path or "\x00" in path
                or any(part in ("", ".", "..") for part in path.split("/")) or path in paths
                or type(length) is not int or length < 0):
            raise Deferred("TorrServer file metadata has duplicate/invalid index, path or length")
        ids.add(index)
        paths.add(path)
        total += length
        result.append({"id": index, "path": path, "length": length})
    if ids != set(range(1, len(files) + 1)):
        raise Deferred("TorrServer file metadata indexes are not a complete 1-based list")
    size = torrent.get("torrent_size")
    if size is not None and (type(size) is not int or size < 0 or (size > 0 and size != total)):
        raise Deferred("TorrServer file metadata total length mismatch")
    return result, "stored" if stored else "live"


def source_record(bridge, hash_, file, episode):
    name = os.path.basename(file["path"])
    path = f"/stream/{quote_plus(name)}?{urlencode({'link': hash_, 'index': file['id']})}&play"
    revision = digest([hash_, file["id"], file["path"], file["length"], episode])
    record = {"hash": hash_, "index": file["id"], "length": file["length"],
              "filePath": file["path"], "episode": episode,
              "revision": revision, "url": bridge.PUB_TORR + path,
              "origin": bridge.TORR + path}
    quality = release_quality_class(file["path"])
    if quality:
        record["qualityTier"] = quality
    return record


def maintenance_observation(headers):
    epoch = headers.get("X-STRM-Maintenance-Epoch")
    if epoch is None:
        return None
    try:
        result = {"epoch": epoch, **{
            key: int(headers["X-STRM-Maintenance-" + header])
            for key, header in (("attempts", "Attempts"), ("noProgress", "No-Progress"),
                                ("at", "At"), ("bytes", "Bytes"))
        }}
        result["slowProgress"] = int(headers.get("X-STRM-Maintenance-Slow-Progress", "0"))
        if (not re.fullmatch(r"[a-zA-Z0-9_-]{1,64}", epoch)
                or not 0 <= result["noProgress"] <= result["attempts"]
                or not 0 <= result["slowProgress"] <= result["attempts"]
                or result["attempts"] < 1 or result["bytes"] < 0
                or not 0 < result["at"] <= time.time() + 60):
            raise ValueError("invalid maintenance counters")
    except (KeyError, TypeError, ValueError) as error:
        raise DependencyUnavailable("invalid gateway maintenance observation") from error
    return result if time.time() - result["at"] <= 7200 else None


def copies(key, candidates):
    return sum(key in candidate["sources"] for candidate in candidates)


def preparation_key(source):
    return f"{source['hash']}:{source['index']}"


def cache_status(bridge, source, budget):
    if source.get("kind") == "hls":
        # HLS is not range cached; readiness is its own unexpired stream check.
        hls = getattr(bridge, "HLS", None)
        return {"start": 0, "end": 0, "full": False, "maintenance": None,
                "ready": bool(hls and hls.ready(source))}
    request = Request(source["url"], headers={"X-STRM-Cache-Only": "true"}, method="HEAD")
    try:
        response = bridge.urlopen(request, timeout=budget.timeout(10))
    except (OSError, HTTPException) as error:
        raise DependencyUnavailable(f"cache control unavailable: {type(error).__name__}") from error
    with response:
        if response.getcode() == 202:
            raise CachePending("cache metadata unknown (202 is not an empty file)",
                               maintenance_observation(response.headers))
        if response.getcode() != 200:
            raise DependencyUnavailable(f"cache control unavailable: HTTP {response.getcode()}")
        headers = response.headers
        total = int(headers.get("Content-Length") or 0)
        prefix = int(headers.get("X-STRM-Prefix-Bytes") or 0)
        hot = int(headers.get("X-STRM-Hot-Bytes") or 0)
        tail = int(headers.get("X-STRM-Tail-Bytes") or 0)
        if (total != source["length"] or min(prefix, hot, tail) < 0
                or prefix + hot > total or tail > total):
            raise Deferred("cache/source length mismatch")
        full = prefix + hot >= total - tail
        return {"start": prefix + hot, "end": total - tail, "full": full,
                "maintenance": maintenance_observation(headers),
                "ready": full or (prefix > 0 and tail > 0
                                 and headers.get("X-STRM-Metadata-Ready") == "true")}


def socket_timeout(response, timeout):
    # urllib's connect timeout alone is not an overall/read-loop deadline.
    socket = getattr(getattr(getattr(response, "fp", None), "raw", None), "_sock", None)
    if socket is not None:
        socket.settimeout(timeout)


def origin_observation(bridge, source, offset, size, budget, settings, *, minimum=None):
    budget.reserve(size)
    request = Request(source["origin"], headers={
        "Range": f"bytes={offset}-{offset + size - 1}",
        "X-STRM-No-Read-Ahead": "true",
    })
    # A source that misses the start limit has failed; waiting longer, or reading
    # its whole range at a crawl, would only hold the worker.
    limit = bridge.TORR_STREAM_MAX_START_SECONDS
    request_timeout = budget.timeout(30 if minimum is None else min(30, limit + 1))
    started = time.monotonic()
    received, first, windows = 0, None, []
    window_started, window_bytes = None, 0
    with bridge.urlopen(request, timeout=request_timeout) as response:
        content_range = f"bytes {offset}-{offset + size - 1}/{source['length']}"
        if response.getcode() != 206 or response.headers.get("Content-Range") != content_range:
            raise Deferred("origin did not honor the exact bounded range")
        # Capture the first byte before a session-API guard can inflate startup.
        # The read is still deadline-bounded; guard immediately after <=64 KiB.
        socket_timeout(response, budget.timeout(5, run_guard=False))
        chunk = response.read1(min(65536, size))
        if not chunk:
            raise Deferred("origin short read")
        first = time.monotonic() - started
        received = len(chunk)
        budget.check()
        if minimum is not None and first > limit:
            raise Deferred(f"origin cold startup too slow: {first:.2f}s > {limit:.2f}s")
        window_started = time.monotonic()
        while received < size:
            budget.check()
            socket_timeout(response, budget.timeout(5))
            chunk = response.read1(min(65536, size - received))
            if not chunk:
                raise Deferred("origin short read")
            now = time.monotonic()
            window_bytes += len(chunk)
            received += len(chunk)
            if now - window_started >= settings["windowSeconds"]:
                windows.append(window_bytes / 1048576 / (now - window_started))
                if minimum is not None and windows[-1] < minimum:
                    # Later fast bytes cannot repair a failing completed window.
                    budget.check()
                    raise Deferred(f"origin lacks sustained headroom: {windows[-1]:.2f} < {minimum:.2f} MiB/s")
                window_started, window_bytes = now, 0
    elapsed = time.monotonic() - started
    budget.check()
    if elapsed <= 0:
        raise Deferred("zero-duration burst is not measurable origin evidence")
    speed = min(windows + [received / 1048576 / elapsed])
    return {"speed": speed, "startup": first, "range": [offset, offset + size],
            "bytes": received, "seconds": elapsed, "windows": windows, "startedAt": started}


def origin_sample(bridge, source, cache, episode, budget, settings, ordinal=0, previous=None):
    """Continuous flow, or distinct HTTP observations spanning the interval.

    Inter-observation quiet time is never counted as body flow or throughput.
    Fast sources need another independent range, not arbitrarily more bytes.
    """
    if ordinal and not previous:
        raise Deferred("stability requires the prior source-specific observation ranges")
    minimum = max(bridge.TORR_STREAM_MIN_MIBPS,
                  source["length"] / 1048576 / episode["runtime"] * bridge.TORR_STREAM_SPEED_FACTOR)
    used = [obs["range"] for batch in (previous or []) for obs in batch["observations"]]
    start = time.monotonic()
    observations = []
    while True:
        size = (min(settings["sampleBytes"], max(settings["minSampleBytes"],
                                                (cache["end"] - cache["start"]) // 4))
                if not observations else settings["minSampleBytes"])
        offset = cache["start"]
        for left, right in sorted(used):
            if offset + size <= left:
                break
            if offset < right:
                offset = right
        if offset + size > cache["end"]:
            size = min(size, cache["end"] - offset)
        if size < settings["minSampleBytes"]:
            raise Deferred("insufficient distinct uncached ranges; await full cache")
        if size > budget.limit - budget.used:
            raise BudgetStopped("aggregate probe byte budget exhausted")
        if observations:
            wait = max(0, settings["minSampleSeconds"] - (time.monotonic() - start))
            if wait:
                wait = budget.timeout(wait)
                checked_sleep(wait)
                budget.check()
        observation = origin_observation(
            bridge, source, offset, size, budget, settings, minimum=minimum)
        observation["at"] = observation.pop("startedAt") - start
        observations.append(observation)
        used.append(observation["range"])
        span = time.monotonic() - start
        continuous = observation["seconds"] >= settings["minSampleSeconds"] and len(observation["windows"]) >= 2
        if continuous or (len(observations) >= 2 and span >= settings["minSampleSeconds"]):
            break
        if len(observations) >= 3:
            raise Deferred("independent observation interval could not be established")
    speed = min(obs["speed"] for obs in observations)
    startup = max(obs["startup"] for obs in observations)
    if speed < minimum:
        raise Deferred(f"origin lacks sustained headroom: {speed:.2f} < {minimum:.2f} MiB/s")
    batch = {"observations": observations, "spanSeconds": span,
             "uncachedRange": [cache["start"], cache["end"]]}
    return {"speed": speed, "headroom": speed / minimum, "startup": startup,
            "batches": list(previous or []) + [batch], "fullCache": False}


def finite(value, minimum=0):
    return (isinstance(value, (int, float)) and not isinstance(value, bool)
            and math.isfinite(value) and value >= minimum)


def valid_receipt(source, receipt, bridge, checks=1):
    """One fail-closed proof schema for verification, publication and Seerr."""
    if isinstance(source, dict) and source.get("kind") == "hls":
        # A separate schema: HLS never carries torrent hash or byte-range proofs.
        hls = getattr(bridge, "HLS", None)
        return bool(hls and isinstance(receipt, dict) and hls.valid_receipt(source, receipt, checks))
    # Most candidates were never checked; saving a job asks about every one of them.
    if not isinstance(receipt, dict) or receipt.get("version") != PROOF_VERSION:
        return False
    try:
        now = time.time()
        if (not isinstance(source, dict) or not re.fullmatch(r"[0-9a-f]{40}|[0-9a-f]{64}", source["hash"])
                or type(source["index"]) is not int or source["index"] < 1
                or type(source["length"]) is not int or source["length"] <= 0
                or not isinstance(source["filePath"], str) or not source["filePath"]):
            return False
        if source_identity(source["filePath"], source["episode"]) != (source["episode"]["season"], source["episode"]["number"]):
            return False
        require_series_match(source["filePath"], source["episode"].get("series"))
        require_release_quality(source["filePath"], source_quality_tier(source))
        for field, base in (("url", bridge.PUB_TORR), ("origin", bridge.TORR)):
            parsed = urlparse(source[field])
            configured = urlparse(base)
            query = parse_qs(parsed.query)
            if (parsed.scheme != configured.scheme or parsed.netloc != configured.netloc
                    or query.get("link") != [source["hash"]]
                    or query.get("index") != [str(source["index"])]):
                return False
        if (receipt.get("revision") != source["revision"]
                or source["revision"] != digest([source["hash"], source["index"], source["filePath"],
                                                 source["length"], source["episode"]])
                or type(receipt.get("checks")) is not int or not checks <= receipt["checks"] <= 2
                or type(receipt.get("fullCache")) is not bool
                or not finite(receipt.get("checked")) or receipt["checked"] > now + 5
                or not finite(receipt.get("expires")) or receipt["expires"] <= max(now, receipt["checked"])
                or receipt["expires"] - receipt["checked"] > bridge.STRICT_SETTINGS["evidenceTTL"] + 5
                or not finite(receipt.get("speed"), .000001)
                or not finite(receipt.get("headroom"), 1)
                or not finite(receipt.get("startup"))
                or receipt["startup"] > bridge.TORR_STREAM_MAX_START_SECONDS):
            return False
        revoked = read_unchanged(
            os.path.join(os.path.dirname(bridge.JOBS_DIR), "source-revocations.json"), dict)
        if receipt["checked"] <= revoked.get(f"{source['hash']}:{source['index']}", 0):
            return False
        if receipt["fullCache"]:
            return receipt.get("coverage") == source["length"] and source["length"] > 0
        batches = receipt.get("batches")
        if not isinstance(batches, list) or len(batches) != receipt["checks"]:
            return False
        ranges, speeds, startups = [], [], []
        for batch in batches:
            observations = batch["observations"]
            uncached_start, uncached_end = batch["uncachedRange"]
            if (type(uncached_start) is not int or type(uncached_end) is not int
                    or not 0 <= uncached_start < uncached_end <= source["length"]):
                return False
            if not isinstance(observations, list) or not observations:
                return False
            if not finite(batch.get("spanSeconds"), bridge.STRICT_SETTINGS["minSampleSeconds"]):
                return False
            previous_end = 0
            for obs in observations:
                left, right = obs["range"]
                if (type(left) is not int or type(right) is not int
                        or not uncached_start <= left < right <= uncached_end
                        or obs["bytes"] != right - left
                        or obs["bytes"] < bridge.STRICT_SETTINGS["minSampleBytes"]
                        or not finite(obs.get("seconds"), .000001)
                        or not finite(obs.get("at")) or obs["at"] < previous_end - .000001
                        or not finite(obs.get("startup")) or obs["startup"] > obs["seconds"]
                        or not finite(obs.get("speed"), .000001)
                        or any(not finite(v, .000001) for v in obs["windows"])
                        or obs["speed"] > min(obs["windows"] + [obs["bytes"] / 1048576 / obs["seconds"]]) * 1.000001):
                    return False
                previous_end = obs["at"] + obs["seconds"]
                ranges.append((left, right))
                speeds.append(obs["speed"])
                startups.append(obs["startup"])
            if abs(batch["spanSeconds"] - previous_end) > .05:
                return False
            if len(observations) == 1 and (
                    observations[0]["seconds"] < bridge.STRICT_SETTINGS["minSampleSeconds"]
                    or len(observations[0]["windows"]) < 2):
                return False
        ordered = sorted(ranges)
        if any(right > next_left for (_, right), (next_left, _) in zip(ordered, ordered[1:])):
            return False
        minimum = max(bridge.TORR_STREAM_MIN_MIBPS, source["length"] / 1048576 /
                      source["episode"]["runtime"] * bridge.TORR_STREAM_SPEED_FACTOR)
        return (receipt["speed"] <= min(speeds) * 1.000001
                and receipt["headroom"] <= receipt["speed"] / minimum * 1.000001
                and receipt["startup"] >= max(startups))
    except (Deferred, KeyError, TypeError, ValueError, OverflowError, ZeroDivisionError, OSError):
        return False


def state_receipt(source, state, bridge, checks=1):
    evidence = state.get("evidence", {})
    if not isinstance(source, dict) or not isinstance(evidence, dict):
        return {}
    proof = evidence.get(source.get("revision"), {})
    if valid_receipt(source, proof, bridge):
        return proof if proof["checks"] >= checks else {}
    evidence.pop(source.get("revision"), None)
    return {}


def progress_milestones(state, bridge):
    milestones = {f"warm:{revision}" for revision in state.get("warmRevisions", [])}
    sources = [entry["source"] for entry in state.get("admitted", {}).values()]
    sources += [source for season in state.get("seasons", {}).values()
                for candidate in season.get("candidates", []) for source in candidate["sources"].values()]
    for source in sources:
        receipt = state.get("evidence", {}).get(source["revision"], {})
        if valid_receipt(source, receipt, bridge):
            for stage in range(1, receipt["checks"] + 1):
                milestones.add(f"proof:{source['revision']}:{stage}")
    return sorted(milestones)


def advance_progress(job, milestones):
    """Durable stage high-water, independent of receipt deletion and renewal.

    Per revision: bit 1 = first warm, bit 2 = initial proof, bit 4 = stability.
    Never evict identities: once full, unknown identities cannot reset backoff,
    but tracked identities can still advance to a genuinely new stage.
    """
    history = dict(job.get("progressHighWater") or {})
    if len(history) > PROGRESS_HISTORY_LIMIT:
        history = dict(sorted(history.items())[:PROGRESS_HISTORY_LIMIT])
        job["progressHistorySaturated"] = True

    def absorb(markers, credit):
        improved = False
        for marker in markers:
            parts = str(marker).split(":")
            if len(parts) < 2 or not re.fullmatch(r"[0-9a-f]{64}", parts[1]):
                continue
            if parts[0] == "warm" and len(parts) == 2:
                mask = 1
            elif parts[0] == "proof" and len(parts) in (3, 4) and parts[2] in ("1", "2"):
                # Accept the old timestamp-suffixed form only for migration.
                mask = 2 if parts[2] == "1" else 6
            else:
                continue
            revision = parts[1]
            if revision not in history and len(history) >= PROGRESS_HISTORY_LIMIT:
                job["progressHistorySaturated"] = True
                continue
            prior = int(history.get(revision, 0))
            if credit and mask & ~prior:
                improved = True
            history[revision] = prior | mask
        return improved

    absorb(job.get("progressMilestones", []), False)
    improved = absorb(milestones, True)
    job["progressHighWater"] = history
    return improved


def contained(path, root):
    return os.path.commonpath([os.path.abspath(path), os.path.abspath(root)]) == os.path.abspath(root)


def mount_id(path):
    """st_dev alone cannot detect EXDEV across bind mounts of one filesystem."""
    matches = []
    with open("/proc/self/mountinfo", encoding="utf-8") as handle:
        for line in handle:
            fields = line.split()
            if len(fields) < 6:
                raise Deferred("mount topology unavailable or malformed")
            point = re.sub(r"\\([0-7]{3})", lambda m: chr(int(m[1], 8)), fields[4])
            if contained(path, point):
                matches.append((len(point), int(fields[0])))
    if not matches:
        raise Deferred("cannot establish publication mount boundary")
    return max(matches)[1]


class Pipeline:
    def __init__(self, bridge, job):
        self.b = bridge
        self.job = job
        self.root = os.path.join(os.path.dirname(bridge.JOBS_DIR), "pipeline")
        self.path = os.path.join(self.root, job["id"] + ".json")
        self.state = read_json(self.path)
        self.state.setdefault("evidence", {})
        self.state.setdefault("seasons", {})
        self.state.setdefault("admitted", {})
        self.settings = bridge.STRICT_SETTINGS
        self.budget = Budget(self.settings["seconds"], self.settings["bytes"], self.guard)
        self.guarded_version = None
        self.warmed = 0
        self.shortlisted = 0
        self.finalists = set()
        self.stability_finalists = set()
        self.finalist_limit, self.stability_limit = 3, 2
        self.cache_pending = False
        self.dependency_pending = False
        self.discovery_pending = False
        self.source_rotation = False
        self.quality_upgrade = False
        self.audio_upgrade = False
        self.gapped = []
        self.library_seasons = {}
        self.playable = set()

    def guard(self):
        path = self.b._job_path(self.job["id"])
        try:
            stat = os.stat(path)
            version = (stat.st_ino, stat.st_mtime_ns, stat.st_size, self.job.get("revision"))
        except FileNotFoundError:
            version = None
        # This runs for every network chunk. Job files are replaced, never
        # edited, so an unchanged file cannot hold a new status or revision.
        if version is None or version != self.guarded_version:
            current = self.b._read_job(path)
            if not current or current.get("status") == "cancelled":
                raise BudgetStopped("request cancelled")
            if current.get("revision") != self.job.get("revision"):
                raise BudgetStopped("request revision changed")
            self.guarded_version = version
        if self.b.viewer_needs_data():
            raise BudgetStopped("yielding to active playback (or unavailable session API)")

    def save(self, progress=False):
        self.state["updated"] = time.time()
        self.state["probeBytesReserved"] = self.budget.used
        self.state["attemptShortlisted"] = self.shortlisted
        self.state["attemptFinalists"] = sorted(self.finalists)
        self.state["attemptStabilityFinalists"] = sorted(self.stability_finalists)
        self.state["jobRevision"] = self.job.get("revision")
        if progress:
            # Read only after an attempt, whose last save always lists them.
            self.state["progressMilestones"] = progress_milestones(self.state, self.b)
            self.state["progressCounter"] = len(self.state["progressMilestones"])
        atomic_json(self.path, self.state)

    def storage_check(self):
        self.state["storageVerified"] = False
        staging = os.path.realpath(self.b.STRICT_STAGING_ROOT)
        publication = os.path.realpath(self.b.STRMROOT)
        if contained(publication, staging):
            raise Deferred("staging cannot contain the publication root")
        if contained(staging, publication):
            translated = os.path.normpath(os.path.join(
                self.b.JF_STRM_ROOT, os.path.relpath(staging, publication)))
            if os.path.normpath(self.b.JF_STAGING_ROOT) != translated:
                raise Deferred("staging path translation does not match STRM/Jellyfin roots")
        try:
            raw, _ = self.b.http_get(self.b.JF_URL + "/Library/VirtualFolders",
                                     headers=self.b.jellyfin_headers(), timeout=self.budget.timeout())
            libraries = json.loads(raw)
        except (OSError, HTTPException, ValueError) as error:
            raise DependencyUnavailable(
                f"Jellyfin library preflight unavailable: {type(error).__name__}") from error
        locations = [p for library in libraries for p in library.get("Locations", [])]
        self.state["watchedRoots"] = locations
        if not locations or not self.b.JF_STAGING_ROOT:
            raise Deferred("actual Jellyfin watched roots or staging translation unknown")
        if any(contained(self.b.JF_STAGING_ROOT, root) or contained(root, self.b.JF_STAGING_ROOT)
               for root in locations):
            raise Deferred("Jellyfin watches staging or its ancestor; no invisible staging guarantee")
        if not any(contained(self.b.JF_STRM_ROOT + "/TV", root) for root in locations):
            raise Deferred("Jellyfin TV watch root not verified")
        os.makedirs(staging, exist_ok=True)
        if os.stat(staging).st_dev != os.stat(publication).st_dev:
            raise Deferred("staging/publication must share a filesystem for atomic rename")
        stage_mount = mount_id(staging)
        if stage_mount != mount_id(publication):
            raise Deferred("staging/publication cross mount boundaries; rename can fail EXDEV")
        self.state["stagingRoot"] = staging
        self.state["publicationMountId"] = stage_mount
        self.state["storageVerified"] = True
        self.state["storageVerifiedAt"] = time.time()

    def warm(self, source):
        if source.get("kind") == "hls":
            if getattr(self.b, "HLS", None):
                self.b.HLS.request(source["identity"])
            return
        require_series_match(source["filePath"], source["episode"].get("series"))
        require_release_quality(source["filePath"], source_quality_tier(source))
        reserve = self.b.JF_METADATA_WARM_RESERVE_BYTES
        if self.settings["warmBytes"] < reserve:
            raise Deferred("warm budget smaller than gateway prefix/tail reservation")
        now = time.time()
        cooldowns = {revision: until for revision, until in self.state.get("warmCooldowns", {}).items()
                     if float(until) > now}
        # Budget several distinct episode sources per attempt; a single global
        # gate let a whole season prepare only one file per scheduler visit.
        if (self.warmed >= reserve * self.settings.get("warmSources", 1)
                or now < cooldowns.get(source["revision"], 0)):
            return
        self.budget.check()
        lane = ("repair" if int(self.job.get("priority") or 0) >= 100
                else "later" if self.far_from_done(source["episode"]) else "request")
        with STATE_LOCK:
            if time.monotonic() < WARM_RETRY_UNTIL.get(lane, 0):
                raise CachePending("maintenance warm queue full; honoring Retry-After")
        if not self.b.gateway_metadata_available():
            raise DependencyUnavailable("gateway lacks bounded maintenance queue")
        disk = os.statvfs(self.b.STRMROOT)
        if disk.f_bavail * disk.f_frsize < self.b.JF_METADATA_MIN_FREE_BYTES + reserve:
            raise DependencyUnavailable("maintenance warm disk reserve exhausted")
        self.warmed += reserve
        self.state["warmLeases"] = {
            hash_: expiry for hash_, expiry in self.state.get("warmLeases", {}).items()
            if expiry > time.time()
        }
        self.state["warmLeases"][source["hash"]] = time.time() + self.b.TORR_ORPHAN_GRACE_SECONDS
        self.save()
        headers = {"X-STRM-Warm": "maintenance"}
        if lane != "repair":
            headers["X-STRM-Warm-Class"] = lane
        request = Request(source["url"], headers=headers, method="HEAD")
        try:
            with self.b.urlopen(request, timeout=self.budget.timeout(10)) as response:
                if response.getcode() not in (200, 202):
                    raise DependencyUnavailable("maintenance warm unavailable; retry queued durably")
                control = getattr(response, "headers", None) or {}
                resting = control.get("X-STRM-Warm") == "resting"
                silences = control.get("X-STRM-Source-Silences", "")
        except HTTPError as error:
            if error.code == 503:
                delay = (error.headers or {}).get("Retry-After", "")
                if re.fullmatch(r"[0-9]{1,3}", delay):
                    with STATE_LOCK:
                        WARM_RETRY_UNTIL[lane] = max(
                            WARM_RETRY_UNTIL.get(lane, 0), time.monotonic() + min(30, int(delay)))
                raise CachePending("maintenance warm queue full; preparation will retry") from error
            raise DependencyUnavailable(f"maintenance control unavailable: HTTP {error.code}") from error
        except (OSError, HTTPException) as error:
            raise DependencyUnavailable(f"maintenance control unavailable: {type(error).__name__}") from error
        if resting:
            self.warmed -= reserve
            if re.fullmatch(r"[0-9]{1,4}", silences) and int(silences) >= PREPARATION_FAILURE_LIMIT:
                # The gateway judges the torrent, so each of its files need not fail in turn.
                self.state.setdefault("preparationFailures", {})[preparation_key(source)] = {
                    "until": time.time() + PREPARATION_COOLDOWN_SECONDS, "hash": source["hash"],
                    "index": source["index"], "revision": source["revision"],
                }
                self.source_rotation = True
                self.save()
                raise Deferred(f"source {source['hash']} gave no data {silences} times; "
                               "alternate episode source required")
            raise CachePending("torrent resting after giving no data")
        self.state["nextWarm"] = time.time() + self.b.STARTUP_CACHE_WAIT_SECONDS
        cooldowns[source["revision"]] = self.state["nextWarm"]
        self.state["warmCooldowns"] = cooldowns
        self.state["lastWarmRevision"] = source["revision"]
        warmed = self.state.setdefault("warmRevisions", [])
        if source["revision"] in warmed:
            warmed.remove(source["revision"])
        warmed.append(source["revision"])
        self.save()

    def far_from_done(self, episode):
        """Whether this season cannot appear soon, so others should be prepared first."""
        season = str(episode["season"])
        if season == "0":
            return True
        expected = (self.state.get("expected") or {}).get(season) or {}
        shown = self.state.get("admitted", {})
        if not expected or any(key in shown for key in expected):
            return False
        if self.already_in_library(season, expected):
            return True
        candidates = self.state["seasons"].get(season, {}).get("candidates", [])
        absent = unproven = 0
        for key in expected:
            sources = [c["sources"][key] for c in candidates if key in c["sources"]]
            absent += not sources
            unproven += bool(sources) and not any(self.receipt(s).get("checks", 0) >= 2 for s in sources)
        return (unproven > FINISH_SOON_EPISODES or absent > GAP_EPISODES or absent * 3 > len(expected))

    def receipt(self, source):
        return state_receipt(source, self.state, self.b)

    def audio_rank(self, receipt):
        if not getattr(self.b, "PREFER_ENGLISH_AUDIO", False):
            return 0
        return audio_policy.preference(receipt.get("audio"), self.state.get("originalLanguage"),
                                       ("jpn",) if self.state.get("animated") else ())

    def measurement(self, source, checks=2):
        proof = self.receipt(source)
        admitted = valid_receipt(source, proof, self.b, checks)
        if source.get("kind") == "hls":
            return self.b.HLS.measurement(source, proof, admitted=admitted)
        return source_selection.measure(
            source, proof, admitted=admitted, compatible=True, runtime=source["episode"]["runtime"],
            original=self.state.get("originalLanguage"),
            alternatives=("jpn",) if self.state.get("animated") else (),
            prefer_english=bool(getattr(self.b, "PREFER_ENGLISH_AUDIO", False)), minimum_checks=checks)

    def record_strike(self, source, observation):
        """Count distinct failed warms durably.

        The gateway forgets a result after two hours or a restart, which is
        often sooner than a job's next turn, so its own counter may never
        reach the limit for a dead source.
        """
        strikes = self.state.setdefault("preparationStrikes", {})
        key = preparation_key(source)
        previous = strikes.get(key, {})
        if not observation:
            return previous.get("count", 0)
        if not observation["noProgress"]:
            strikes.pop(key, None)
            return 0
        rotated = self.state.get("preparationFailures", {}).get(key, {})
        if observation["at"] > max(previous.get("at", 0), rotated.get("at", 0)):
            same = previous.get("bytes") == observation["bytes"]
            strikes[key] = {"at": observation["at"], "bytes": observation["bytes"],
                            "count": previous["count"] + 1 if same else 1}
        return strikes.get(key, {}).get("count", 0)

    def rotate_stalled(self, source, observation):
        failures = self.state.setdefault("preparationFailures", {})
        key = preparation_key(source)
        previous = failures.get(key, {})
        strikes = self.record_strike(source, observation)
        consumed = (previous.get("attempts", 0)
                    if observation and previous.get("epoch") == observation["epoch"] else 0)
        slow = (observation and self.b.TORR_STREAM_MIN_MIBPS >= .5
                and observation.get("slowProgress", 0) >= PREPARATION_FAILURE_LIMIT)
        repeated = (observation and (observation["noProgress"] >= PREPARATION_FAILURE_LIMIT or slow)
                    and observation["attempts"] - consumed >= PREPARATION_FAILURE_LIMIT)
        if observation and (repeated or strikes >= PREPARATION_FAILURE_LIMIT):
            self.state["preparationStrikes"].pop(key, None)
            failures[key] = {
                **observation, "until": time.time() + PREPARATION_COOLDOWN_SECONDS,
                "hash": source["hash"], "index": source["index"], "revision": source["revision"],
            }
            self.state["evidence"].pop(source["revision"], None)
            self.source_rotation = True
            self.save()
            reason = (f"{observation['slowProgress']} completed below-floor warms" if slow
                      else f"{max(strikes, observation['noProgress'])} completed no-progress warms")
            message = (f"source {source['hash']} file {source['index']} rotated after "
                       f"{reason}; "
                       "cached bytes retained, alternate episode source required")
            self.b.log("strict source rotation:", self.job["id"], message)
            raise Deferred(message)

    def prepare_or_rotate(self, source, observation, warm=True):
        self.rotate_stalled(source, observation)
        if warm:
            self.warm(source)

    def healthy_wait(self, source):
        """An outstanding warm of this source has not failed yet."""
        return (float(self.state.get("warmCooldowns", {}).get(source["revision"], 0)) > time.time()
                and preparation_key(source) not in self.state.get("preparationStrikes", {}))

    def verify(self, source, episode, stable=False, warm=True):
        self.budget.check()
        if source.get("episode") != episode:
            raise Deferred("source evidence identifies a different episode revision")
        require_series_match(source["filePath"], episode.get("series"))
        require_release_quality(source["filePath"], source_quality_tier(source))
        existing = self.receipt(source)
        try:
            cache = cache_status(self.b, source, self.budget)
        except CachePending as error:
            self.prepare_or_rotate(source, error.observation, warm)
            raise
        if not cache["ready"]:
            self.prepare_or_rotate(source, cache.get("maintenance"), warm)
            raise CachePending("matching source prefix/tail not ready")
        if existing.get("fullCache") and not cache["full"]:
            self.state["evidence"].pop(source["revision"], None)
            existing = {}
        observed_audio = existing.get("audio")
        if getattr(self.b, "PREFER_ENGLISH_AUDIO", False):
            if not observed_audio:
                try:
                    observed_audio = self.b.inspect_source_audio(
                        source, timeout=self.budget.timeout(), check=self.budget.check)
                except audio_policy.AudioUnavailable as error:
                    raise Deferred(str(error)) from error
            if self.audio_rank({"audio": observed_audio}) < 0:
                raise Deferred("audio has neither English nor an acceptable original-language track")
            if existing and not existing.get("audio"):
                existing = {**existing, "audio": observed_audio}
                self.state["evidence"][source["revision"]] = existing
                self.save()
        if existing and (not stable or existing.get("checks", 0) >= 2):
            return existing
        if cache["full"]:
            sample = {"speed": 1e12, "headroom": 1e12, "startup": 0, "fullCache": True,
                      "coverage": source["length"]}
        else:
            if source["hash"] not in self.finalists and len(self.finalists) >= self.finalist_limit:
                raise BudgetStopped(f"aggregate attempt expensive finalists ({self.finalist_limit}) exhausted")
            self.finalists.add(source["hash"])
            if existing:
                if source["hash"] not in self.stability_finalists and len(self.stability_finalists) >= self.stability_limit:
                    raise BudgetStopped(f"aggregate attempt stability finalists ({self.stability_limit}) exhausted")
                self.stability_finalists.add(source["hash"])
            sample = origin_sample(self.b, source, cache, episode, self.budget,
                                   self.settings, existing.get("checks", 0),
                                   previous=existing.get("batches", []))
        if existing:
            sample["speed"] = min(sample["speed"], existing["speed"])
            sample["headroom"] = min(sample["headroom"], existing["headroom"])
            sample["startup"] = max(sample["startup"], existing["startup"])
        ttl = self.settings["evidenceTTL"]
        if not sample["fullCache"]:
            ttl = min(ttl, self.settings["speedEvidenceTTL"])
        sample.update(version=PROOF_VERSION, revision=source["revision"], expires=time.time() + ttl,
                      checked=time.time(), checks=existing.get("checks", 0) + 1)
        if observed_audio:
            sample["audio"] = observed_audio
        if not valid_receipt(source, sample, self.b):
            raise Deferred("generated source evidence failed proof validation")
        self.state["evidence"][source["revision"]] = sample
        self.state["progressCounter"] = self.state.get("progressCounter", 0) + 1
        self.save()
        return sample

    def shown(self, expected):
        """Sources of episodes that are published, still approved and start from cache."""
        if self.quality_upgrade:
            return {}
        found = {}
        for key, episode in expected.items():
            entry = self.state["admitted"].get(key)
            if not (entry and entry["episode"] == episode and admission_current(entry, self.state, self.b)):
                continue
            source = entry["source"]
            if self.audio_upgrade and self.audio_rank(self.receipt(source)) < 2:
                continue
            if source["revision"] not in self.playable:
                try:
                    cache = cache_status(self.b, source, self.budget)
                except Deferred:
                    continue
                if not cache["ready"] or (self.receipt(source)["fullCache"] and not cache["full"]):
                    continue
                self.playable.add(source["revision"])
            found[key] = source
        return found

    @staticmethod
    def gap_small(expected, shown):
        missing = len(expected) - len(shown)
        return bool(shown) and missing <= GAP_EPISODES and missing * 3 <= len(expected)

    def gap_allowed(self, season, expected, missing, unsourced=()):
        """Whether a season may be visible while these episodes are missing."""
        if (not missing or self.quality_upgrade or len(missing) > GAP_EPISODES
                or len(missing) * 3 > len(expected)):
            return False
        age = time.time() - self.state.get("seasonSince", {}).get(season, time.time())
        last = max(expected, key=lambda key: expected[key]["number"])
        if set(missing) == {last}:
            return age >= (GAP_LAST_SEARCH_SECONDS if last in unsourced else GAP_LAST_CHECK_SECONDS)
        return age >= GAP_WAIT_SECONDS

    def imdb_id(self):
        if "imdbId" not in self.state:
            result = self.b.tmdb_get(f"/tv/{self.state['tmdbId']}/external_ids") or {}
            value = str(result.get("imdb_id") or "")
            if not re.fullmatch(r"tt\d{5,12}", value):
                return None
            self.state["imdbId"] = value
        return self.state["imdbId"]

    def finder_links(self, season, expected, missing, tier, candidates):
        """Torrents that stream add-ons list for exactly the missing episodes.

        The add-on only suggests: file names pass the same checks as any
        other torrent, here first and again on the torrent's own file list.
        """
        if not self.b.STREAM_FINDERS or not missing or int(season) == 0:
            return []  # Specials are numbered differently everywhere; add-ons list none.
        season_state, now = self.state["seasons"][season], time.time()
        asked = season_state.setdefault("finderAsked", {})
        tried = season_state["finderTried"] = {
            hash_: at for hash_, at in season_state.get("finderTried", {}).items()
            if at > now - FINDER_RETRY_SECONDS}
        due = [key for key in missing if asked.get(key, 0) <= now - FINDER_RECHECK_SECONDS]
        imdb = self.imdb_id() if due else None
        if not imdb:
            return []
        held = {candidate["hash"] for candidate in candidates}
        packs, links = len(missing) > GAP_EPISODES, {}
        room = 8 - self.shortlisted
        for key in due[:FINDER_EPISODES_PER_ATTEMPT]:
            # What this attempt cannot open must not count as asked or tried.
            places = min(2, room - len(links))
            if places <= 0:
                break
            self.budget.check()
            episode = expected[key]
            streams = self.b.find_episode_streams(imdb, episode["season"], episode["number"])
            if streams is None:
                break
            usable = []
            for stream in streams:
                if stream["hash"] in held or stream["hash"] in tried or stream["hash"] in links:
                    continue
                try:
                    map_files([{"id": 1, "length": 1, "path": stream["path"]}], {key: episode},
                              self.b.MEDIA_EXT)
                    require_series_match(stream["path"], episode.get("series"))
                    require_release_quality(stream["path"], tier)
                except Deferred:
                    continue
                pack = not EPISODE.search(stream["name"])
                usable.append(((stream["seeders"] >= 5, pack == packs,
                                -release_quality_class(stream["path"]),
                                stream["seeders"] * (1000 + self.b.release_language_bonus(stream["name"]))),
                               stream))
            usable.sort(key=lambda item: item[0], reverse=True)
            self.b.log("strict stream finder:", self.job["id"], key, len(usable), "of", len(streams), "usable")
            for _, stream in usable[:places]:
                links[stream["hash"]] = stream["link"]
            if len(usable) <= places:
                asked[key] = now
        tried.update((hash_, now) for hash_ in links)
        return list(links.values())

    def discover(self, season, expected):
        season_state = self.state["seasons"].setdefault(season, {})
        revision = digest(expected)
        series = next(iter(expected.values()))["series"]
        if self.audio_upgrade:
            unchanged = {entry["source"]["revision"] for key, entry in self.state["admitted"].items()
                         if key in expected and self.audio_rank(self.receipt(entry["source"])) < 2}
            retained = []
            for candidate in season_state.get("candidates", []):
                sources = {key: source for key, source in candidate["sources"].items()
                           if key in expected and source["revision"] not in unchanged}
                if sources:
                    retained.append({**candidate, "sources": sources,
                                     "size": sum(source["length"] for source in sources.values())})
            season_state["candidates"] = retained
        upgrading = self.quality_upgrade
        tier = 0 if upgrading else season_state.get("qualityTier", 0)
        if not valid_quality_tier(tier):
            tier = season_state["qualityTier"] = 0
        resume_hashes = []
        if (season_state.get("metadataRevision") != revision
                or season_state.get("minimumReleaseHeight") != MIN_RELEASE_HEIGHT):
            for candidate in season_state.get("candidates", [])[:3]:
                try:
                    if not candidate.get("sources") or not re.fullmatch(r"[0-9a-f]{40}|[0-9a-f]{64}", candidate["hash"]):
                        continue
                    for source in candidate["sources"].values():
                        require_series_match(source["filePath"], series)
                        require_release_quality(source["filePath"], tier)
                    resume_hashes.append(candidate["hash"])
                except (Deferred, KeyError, TypeError):
                    self.b.log("discarding incompatible retained candidate:", self.job["id"], season)
        if season_state.get("metadataRevision") != revision:
            # New episodes keep the season's earned quality fallback/upgrade schedule.
            kept = {key: season_state[key] for key in ("qualityTier", "qualityUpgrade")
                    if key in season_state}
            season_state.clear()
            season_state.update(metadataRevision=revision, candidates=[], **kept)
        if season_state.get("minimumReleaseHeight") != MIN_RELEASE_HEIGHT:
            season_state.update(minimumReleaseHeight=MIN_RELEASE_HEIGHT, candidates=[], discovered=0,
                                retainedMetadataResumed=[])
            if season_state.get("journal", {}).get("phase") == "prepared":
                season_state.pop("journal")
        season_state["candidateOwnership"] = "active"
        now = time.time()
        self.state["preparationStrikes"] = {
            key: strike for key, strike in self.state.get("preparationStrikes", {}).items()
            if strike["at"] > now - PREPARATION_STRIKE_SECONDS
        }
        failures = self.state["preparationFailures"] = {
            key: failure for key, failure in self.state.get("preparationFailures", {}).items()
            if failure["until"] > now - 86400
        }
        cooled = {key for key, failure in failures.items() if failure["until"] > now}
        if cooled:
            retained, lost = [], set()
            for candidate in season_state["candidates"]:
                sources = {key: source for key, source in candidate["sources"].items()
                           if preparation_key(source) not in cooled}
                if len(sources) != len(candidate["sources"]):
                    self.source_rotation = True
                    lost.update(set(candidate["sources"]) - set(sources))
                if sources:
                    retained.append({**candidate, "sources": sources,
                                     "size": sum(s["length"] for s in sources.values())})
            season_state["candidates"] = retained
            if any(copies(key, retained) < SPARE_COPIES for key in lost):
                season_state["discovered"] = 0
        admissible = []
        for candidate in season_state["candidates"]:
            sources = {}
            for key, source in candidate["sources"].items():
                # Malformed retained sources are rejected by the coverage proofs below.
                if isinstance(source.get("filePath"), str):
                    try:
                        require_release_quality(source["filePath"], tier)
                    except Deferred:
                        continue
                sources[key] = source
            if len(sources) != len(candidate["sources"]):
                season_state["discovered"] = 0
            if sources:
                admissible.append({**candidate, "sources": sources,
                                   "size": sum(s["length"] for s in sources.values())})
        season_state["candidates"] = admissible
        candidates = season_state["candidates"]
        shown = self.shown(expected)
        wanted = {key: episode for key, episode in expected.items() if key not in shown} or expected
        covered = {key for candidate in candidates for key in candidate["sources"]} | (set(expected) - set(wanted))
        rotation = season_state.get("tierSearch")
        if rotation_exhausted(season_state, tier, wanted, candidates):
            # Evidence, not elapsed time alone: a whole query rotation ran at
            # this tier and still cannot cover the season.
            if upgrading:
                if not rotation.get("hits") or not candidates:
                    season_state.setdefault("qualityUpgrade", {})["exhausted"] = True
                    self.save()
                    raise DiscoveryPending("no 720p-or-higher release found for quality upgrade")
            elif tier < QUALITY_TIERS - 1 and (
                    not rotation.get("hits") or not candidates
                    or now - rotation.get("since", now) >= QUALITY_FALLBACK_SECONDS):
                tier += 1
                season_state.update(qualityTier=tier, searchCursor=0, discovered=0)
                season_state.pop("tierSearch", None)
                self.b.log("strict TV quality fallback:", self.job["id"], season,
                           f"tier {tier - 1} -> {tier}",
                           "no matching releases" if not rotation.get("hits")
                           else "no viable candidates" if not candidates else "no viable source in window")
                self.save()
        # Resume the same tournament until its receipts finish, not the first
        # season episode over and over after each restart.
        if (set(expected) <= covered and season_state.get("discovered", 0) + min(
                self.settings["evidenceTTL"], SHORTLIST_SECONDS) > time.time()
                and all("filePath" in source and "episode" in source
                        for c in candidates for source in c["sources"].values())):
            if season_state.pop("pendingSearches", None) is not None:
                self.save()
            return candidates
        if self.shortlisted >= 8:
            raise BudgetStopped("aggregate attempt shortlist (8) exhausted")
        missing = sorted(set(expected) - covered, key=lambda key: expected[key]["number"])
        target = f" S{int(season):02d}"
        focused = bool(missing and (candidates or len(wanted) < len(expected)))
        if focused:
            target += f"E{expected[missing[0]]['number']:02d}"
        modes = ((4 if series.get("absoluteNumbering") else 3) if focused
                 else (3 if series.get("absoluteNumbering") else 2))
        # Trackers index accented titles unaccented; query the folded form first.
        names = list(dict.fromkeys(variant for name in series["names"]
                                   for variant in (ascii_fold(name), name)))
        # Revisit the canonical title between aliases after an indexer recovers.
        search_names = ([name for alias in names[1:] for name in (names[0], alias)]
                        if len(names) > 1 else names)
        query_count = len(search_names) * modes
        focus = digest([missing[0] if focused else None, modes, search_names])
        if season_state.get("searchFocus", focus) != focus:
            season_state["searchCursor"] = 0
        season_state["searchFocus"] = focus
        search_cursor = season_state.get("searchCursor", 0) % query_count

        def query_at(cursor):
            suffix = target
            if cursor % modes == modes - 1:
                suffix = f" Season {int(season):02d}"
            elif focused and cursor % modes == modes - 2:
                suffix = f" S{int(season):02d}"
            elif series.get("absoluteNumbering") and cursor % modes:
                episode = expected[missing[0]] if focused else {}
                suffix = f" - {episode['absoluteNumber']:02d}" if "absoluteNumber" in episode else ""
            return search_names[(cursor // modes) % len(search_names)] + suffix

        suggested = []
        pending_hashes = pending_metadata_hashes(season_state)
        resuming_metadata = bool(pending_hashes and not resume_hashes)
        if season_state.get("retainedResumeSince", 0) + RETAINED_RESUME_SECONDS <= time.time():
            season_state.update(retainedMetadataResumed=[], retainedResumeSince=time.time())
        retained_hashes = (retained_metadata_hashes(season_state, wanted)
                           if not resume_hashes and not resuming_metadata else [])
        if resume_hashes:
            links = ["magnet:?xt=urn:btih:" + hash_ for hash_ in resume_hashes]
        elif resuming_metadata:
            links = ["magnet:?xt=urn:btih:" + hash_ for hash_ in pending_hashes]
        elif suggested := self.finder_links(season, expected, missing, tier, candidates):
            links = suggested
        else:
            pending = season_state.get("pendingSearches", {})
            if pending.get("focus") != focus:
                pending = {"focus": focus, "queries": {}}
            # An empty answer costs one search, not the whole attempt.
            for turn in range(min(SEARCHES_PER_ATTEMPT, query_count)):
                if turn:
                    search_cursor = (search_cursor + 1) % query_count
                    season_state["searchCursor"] = search_cursor
                query = query_at(search_cursor)
                search_focus = SearchFocus(season, expected, candidates, missing) if focused else None
                try:
                    links = self.b.search_prowlarr_candidates(query, "tv", limit=8, series=series,
                                                              quality_tier=tier, focus=search_focus) or []
                except DependencyUnavailable as error:
                    pending["queries"][str(search_cursor)] = {
                        "query": query[:512], "error": str(error)[:512],
                    }
                    season_state["pendingSearches"] = pending
                    season_state["searchCursor"] = (search_cursor + 1) % query_count
                    self.save()
                    if not retained_hashes:
                        if (set(expected) <= covered
                                and all("filePath" in source and source.get("episode") == expected.get(key)
                                        for candidate in candidates
                                        for key, source in candidate["sources"].items())):
                            self.dependency_pending = True
                            self.b.log("retained complete coverage continues despite unavailable fresh query:",
                                       self.job["id"], season)
                            return candidates
                        # The failed query stays pending; ask the next one now.
                        if (turn + 1 < min(SEARCHES_PER_ATTEMPT, query_count)
                                and self.budget.remaining() >= SEARCH_RESERVE_SECONDS):
                            continue
                        raise
                    self.dependency_pending = True
                    self.b.log("retained metadata continues despite unavailable fresh query:",
                               self.job["id"], season)
                    links = []
                    break
                else:
                    rotation = season_state.get("tierSearch")
                    if (not isinstance(rotation, dict) or rotation.get("tier") != tier
                            or rotation.get("focus") != focus):
                        rotation = season_state["tierSearch"] = {
                            "tier": tier, "focus": focus, "total": query_count, "done": [], "hits": 0,
                            "since": time.time()}
                    if search_cursor not in rotation["done"]:
                        rotation["done"].append(search_cursor)
                    rotation["hits"] += len(links) + (search_focus.skipped if search_focus else 0)
                    pending["queries"].pop(str(search_cursor), None)
                    if pending["queries"]:
                        season_state["pendingSearches"] = pending
                    else:
                        season_state.pop("pendingSearches", None)
                if links or retained_hashes or self.budget.remaining() < SEARCH_RESERVE_SECONDS:
                    break
        if not resuming_metadata and not suggested:
            season_state["searchCursor"] = (search_cursor + 1) % query_count
        links = links[:8]
        cursor = 0 if suggested else season_state.get("cursor", 0) % max(len(links), 1)
        links = links[cursor:] + links[:cursor]
        retained_links = ["magnet:?xt=urn:btih:" + hash_ for hash_ in retained_hashes]
        if retained_links:
            retained_xt = {"urn:btih:" + hash_ for hash_ in retained_hashes}
            fresh_links = [
                link for link in links
                if not retained_xt.intersection(
                    value.lower() for value in parse_qs(urlparse(link).query).get("xt", []))
            ]
            links = (retained_links + fresh_links)[:8]
            if fresh_links:
                season_state["searchCursor"] = search_cursor
        errors = []
        # Partial releases survive bounded searches; only fresh per-file receipts
        # can authorize their eventual complete-season assembly.
        if not any(set(c["sources"]) != set(expected) for c in candidates):
            candidates = []
        season_state["candidates"] = candidates
        diagnostics = ([{"candidate": digest(link), "phase": "metadata-deferred",
                         "hash": link.rsplit(":", 1)[-1]} for link in links[:8]]
                       if resuming_metadata else [])
        season_state["discoveryAttempts"] = diagnostics
        for position, link in enumerate(links[:8]):
            self.budget.check()
            if self.shortlisted >= 8:
                break
            self.shortlisted += 1
            diagnostic = {"candidate": digest(link), "phase": "adding"}
            if resuming_metadata:
                diagnostic["metadataResumed"] = True
                diagnostic["hash"] = link.rsplit(":", 1)[-1]
                diagnostics[position] = diagnostic
            else:
                diagnostics.append(diagnostic)
            if link in retained_links:
                hash_ = link.rsplit(":", 1)[-1]
                diagnostic.update(hash=hash_, metadataResumed=True, retainedMetadataResumed=True)
                season_state.setdefault("retainedMetadataResumed", []).append(hash_)
            elif retained_links and not suggested:
                season_state["searchCursor"] = (search_cursor + 1) % query_count
            self.save()
            hash_ = self.b.torrserver_add(link)
            if not hash_:
                errors.append("torrent add unavailable")
                diagnostic["phase"] = "add-unavailable"
                self.save()
                continue
            diagnostic.update(hash=hash_, phase="metadata")
            self.save()
            metadata_files = []
            try:
                files = self.b.torrserver_files(hash_, tries=1, delay=0)
                metadata_files = files if isinstance(files, list) else []
                diagnostic.update(
                    fileCount=len(metadata_files),
                    videoCount=sum(str(file.get("path", "")).lower().endswith(self.b.MEDIA_EXT)
                                   for file in metadata_files),
                    samplePaths=[str(file.get("path", ""))[-256:] for file in metadata_files[:3]],
                    phase="mapping",
                )
                mapped = map_files(files, expected, self.b.MEDIA_EXT, partial=True)
                for key, file in mapped.items():
                    require_series_match(file["path"], expected[key].get("series"))
                    require_release_quality(file["path"], tier)
                sources = {key: source_record(self.b, hash_, file, expected[key])
                           for key, file in mapped.items()}
                if any(preparation_key(source) in cooled for source in sources.values()):
                    self.source_rotation = True
                sources = {key: source for key, source in sources.items()
                           if preparation_key(source) not in cooled}
                if not sources:
                    diagnostic["phase"] = "source-preparation-cooldown"
                    continue
                retained = next((c for c in candidates if c["hash"] == hash_), None)
                if retained:
                    retained["torrentEpisodeIds"] = sorted(mapped)
                    retained["mappingVersion"] = MAPPING_VERSION
                    if any(key in retained["sources"] and retained["sources"][key] != source
                           for key, source in sources.items()):
                        raise Deferred("retained torrent file metadata changed; refusing conflicting identity")
                    sources = {key: source for key, source in sources.items() if key not in retained["sources"]}
                sources = {key: source for key, source in sources.items()
                           if sum(key in candidate["sources"] for candidate in candidates) < 3}
                if not sources:
                    diagnostic["phase"] = "episode-alternatives-full"
                    continue
                if retained:
                    retained["sources"].update(sources)
                    if link in retained_links:
                        retained["restoredEpisodeIds"] = sorted(
                            set(retained.get("restoredEpisodeIds", [])) | set(sources))
                    retained["mappedEpisodeIds"] = sorted(
                        set(retained.get("mappedEpisodeIds", [])) | set(retained["sources"]))
                    retained["size"] = sum(s["length"] for s in retained["sources"].values())
                    diagnostic["phase"] = "restored-fragment"
                    self.save()
                    continue
                candidates.append({"hash": hash_, "sources": sources,
                                   "mappedEpisodeIds": sorted(sources),
                                   "torrentEpisodeIds": sorted(mapped),
                                   "mappingVersion": MAPPING_VERSION,
                                   "language": self.b.release_language_bonus(
                                       " ".join(parse_qs(urlparse(link).query).get("dn", []))
                                       + " " + " ".join(file["path"] for file in mapped.values())),
                                   "size": sum(s["length"] for s in sources.values())})
                diagnostic["phase"] = "complete-metadata" if set(sources) == set(expected) else "partial-metadata"
            except Deferred as error:
                errors.append(str(error))
                diagnostic.update(phase="metadata-deferred" if not metadata_files else "mapping-rejected",
                                  error=str(error))
            finally:
                self.b.torrserver_release(hash_)
            if len(candidates) == 3 and all(set(c["sources"]) == set(expected) for c in candidates):
                break
        season_state.update(candidates=candidates, discovered=time.time(), errors=errors)
        self.save()
        if not candidates and not shown:
            if suggested:
                raise DiscoveryPending("no usable stream finder suggestion; search continues")
            if season_state.get("pendingSearches", {}).get("queries"):
                raise DependencyUnavailable("incomplete Prowlarr queries pending; query rotation continues")
            if not links and season_state["searchCursor"]:
                raise DiscoveryPending("no complete candidates discovered; query rotation pending")
            if (not upgrading and tier < QUALITY_TIERS - 1
                    and rotation_exhausted(season_state, tier, wanted, candidates)):
                raise DiscoveryPending(f"quality tier {tier} rotation exhausted; trying fallback tier")
            raise Deferred("; ".join(errors) or "no complete candidates discovered")
        return candidates

    def preparation_order(self, expected, candidates):
        keys = sorted(expected, key=lambda key: expected[key]["number"])
        previous = self.state.get("lastWarmRevision")
        if previous:
            for position, key in enumerate(keys):
                if any(candidate["sources"].get(key, {}).get("revision") == previous
                       for candidate in candidates):
                    return keys[position + 1:] + keys[:position + 1]
        return keys

    def preparation_candidates(self, key, candidates):
        warmed = {revision: position for position, revision
                  in enumerate(self.state.get("warmRevisions", []))}
        evidence = self.state.get("evidence", {})
        struck = {name.split(":", 1)[0] for field in ("preparationStrikes", "preparationFailures")
                  for name in self.state.get(field, {})}

        def track_record(candidate):
            """Files of a torrent that delivered before fail far less often."""
            if any(evidence.get(source["revision"], {}).get("checks", 0)
                   for source in candidate["sources"].values()):
                return 2
            return 0 if candidate.get("hash") in struck else 1

        return sorted(candidates, key=lambda candidate: (
            self.audio_rank(self.receipt(candidate["sources"][key])),
            -source_quality_tier(candidate["sources"][key]),
            self.receipt(candidate["sources"][key]).get("checks", 0),
            self.receipt(candidate["sources"][key]).get("headroom", 0),
            key not in candidate.get("restoredEpisodeIds", []),
            -warmed.get(candidate["sources"][key]["revision"], -1),
            candidate.get("language", 0), track_record(candidate),
            -candidate["sources"][key]["length"]), reverse=True)

    def tournament(self, season, expected):
        since = self.state.setdefault("seasonSince", {})
        if season not in since:
            started = self.job.get("created") if self.state["seasons"].get(season) else None
            since[season] = started if finite(started) else time.time()
        candidates = self.discover(season, expected)
        warmed = set(self.state.get("warmRevisions", []))
        for candidate in candidates:
            for source in candidate["sources"].values():
                if source["revision"] not in warmed:
                    continue
                try:
                    cache = cache_status(self.b, source, self.budget)
                except CachePending as error:
                    self.rotate_stalled(source, error.observation)
                else:
                    if not cache["ready"]:
                        self.rotate_stalled(source, cache.get("maintenance"))
        if (any(set(candidate["sources"]) != set(expected) for candidate in candidates)
                or self.shown(expected)):
            return self.assemble(season, expected, candidates)
        viable = list(candidates)
        errors = []
        pending = []
        failed_files = set()
        # Round-robin episode work gives finalists the same budget, retaining
        # every successful source-specific receipt before the next network call.
        for key in self.preparation_order(expected, candidates):
            for candidate in self.preparation_candidates(key, viable):
                try:
                    self.verify(candidate["sources"][key], expected[key])
                except BudgetStopped:
                    raise
                except CachePending as error:
                    errors.append(f"{candidate['hash']} {key}: {error}")
                    if candidate not in pending:
                        pending.append(candidate)
                except DependencyUnavailable as error:
                    self.dependency_pending = True
                    errors.append(f"{candidate['hash']} {key}: {error}")
                    if candidate not in pending:
                        pending.append(candidate)
                    viable.remove(candidate)
                except ATTEMPT_ERRORS as error:
                    errors.append(f"{candidate['hash']} {key}: {error}")
                    failed_files.add((candidate["hash"], key))
                    viable.remove(candidate)
                    if candidate in pending:
                        pending.remove(candidate)
        viable = [candidate for candidate in viable if candidate not in pending]
        self.state["seasons"][season]["errors"] = errors
        self.save()
        if not viable:
            retained = []
            for candidate in candidates:
                sources = {key: source for key, source in candidate["sources"].items()
                           if (candidate["hash"], key) not in failed_files}
                if sources:
                    retained.append({**candidate, "sources": sources,
                                     "size": sum(source["length"] for source in sources.values())})
            if failed_files and retained:
                self.state["seasons"][season].update(candidates=retained, discovered=0)
                self.save()
                if set(expected) <= {
                        key for candidate in retained for key in candidate["sources"]}:
                    return self.assemble(season, expected, retained)
            if pending:
                self.cache_pending = True
                # Keep the exact warm targets until the normal discovery TTL.
                # Queued preparation is not a failed throughput observation.
                self.state["seasons"][season]["candidates"] = pending
                self.save()
                raise CachePending("; ".join(errors))
            # Rediscover on the next attempt, but keep receipts to resume matching
            # sources. Failed candidates do not permanently monopolize the slots.
            self.state["seasons"][season]["discovered"] = 0
            self.state["seasons"][season]["cursor"] = (
                self.state["seasons"][season].get("cursor", 0) + 3
            ) % 8
            self.save()
            raise Deferred("; ".join(errors) or "no admitted complete candidate")

        def rank(candidate):
            receipts = [self.receipt(s) for s in candidate["sources"].values()]
            if getattr(self.b, "HLS", None):
                measurement = source_selection.combine([self.measurement(source, checks=1)
                                                        for source in candidate["sources"].values()])
                if measurement is None:
                    raise Deferred("candidate has no comparable qualified measurements")
                return source_selection.rank(measurement)
            return (min(self.audio_rank(receipt) for receipt in receipts),
                    -max(source_quality_tier(s) for s in candidate["sources"].values()),
                    min(r["headroom"] for r in receipts), min(r["speed"] for r in receipts),
                    -max(r["startup"] for r in receipts), candidate["language"], -candidate["size"])

        if getattr(self.b, "PREFER_ENGLISH_AUDIO", False) and len(viable) > 1:
            return self.assemble(season, expected, viable)
        while viable:
            winner = max(viable, key=rank)
            if all(self.receipt(source).get("checks", 0) >= 2 for source in winner["sources"].values()):
                return winner
            try:
                for key, source in winner["sources"].items():
                    self.verify(source, expected[key], stable=True)
                # A passing but slower recheck may promote another finalist.
                # Its initial score is only an upper bound until it is stable.
            except BudgetStopped:
                raise
            except (CachePending, DependencyUnavailable) as error:
                self.cache_pending = isinstance(error, CachePending)
                self.dependency_pending = isinstance(error, DependencyUnavailable)
                self.save()
                raise
            except ATTEMPT_ERRORS as error:
                errors.append(f"winner stability: {error}")
                for source in winner["sources"].values():
                    self.state["evidence"].pop(source["revision"], None)
                viable.remove(winner)
                self.save()
        raise Deferred("; ".join(errors))

    def prepare_covered(self, expected, candidates):
        """Cache found episodes while another is still being searched for.

        Origin proofs expire, so they wait until the season has full coverage.
        """
        limit = self.b.JF_METADATA_WARM_RESERVE_BYTES * self.settings.get("warmSources", 1)
        for key in self.preparation_order(expected, candidates):
            options = [candidate for candidate in candidates if key in candidate["sources"]]
            for candidate in self.preparation_candidates(key, options):
                if self.warmed >= limit:
                    return
                source = candidate["sources"][key]
                try:
                    try:
                        cache = cache_status(self.b, source, self.budget)
                    except CachePending as error:
                        cache = {"ready": False, "maintenance": error.observation}
                    if not cache["ready"]:
                        self.prepare_or_rotate(source, cache.get("maintenance"))
                    break
                except BudgetStopped:
                    raise
                except (CachePending, DependencyUnavailable) as error:
                    self.b.log("strict covered preparation paused:", self.job["id"], error)
                    return
                except ATTEMPT_ERRORS:
                    continue

    def assemble(self, season, expected, candidates):
        """Resume per-file proofs across torrents until the season may be shown."""
        shown = self.shown(expected)
        covered = {key for candidate in candidates for key in candidate["sources"]} | set(shown)
        missing = set(expected) - covered
        if missing and (covered == set(shown) or not self.gap_allowed(season, expected, missing, missing)):
            if len(covered) * 2 >= len(expected):
                self.gapped.append((expected, candidates))
            # One gap must not end the turn for the job's other seasons.
            raise DiscoveryPending("season assembly discovery pending; missing " + ",".join(sorted(missing)))
        # Episodes often come from separate torrents, so an assembly checks more
        # of them per attempt. The time and byte budgets still bound it.
        self.finalist_limit, self.stability_limit = 6, 6
        selected, errors = dict(shown), []
        wanted = [key for key in expected if key in covered and key not in shown]
        cache_pending = dependency_pending = False
        unproven = sum(not any(self.receipt(candidate["sources"][key]).get("checks", 0)
                               for candidate in candidates if key in candidate["sources"])
                       for key in wanted)
        nearly_complete = unproven <= NEARLY_COMPLETE_EPISODES and unproven * 2 <= len(expected)
        for key in self.preparation_order(expected, candidates):
            if key not in wanted:
                continue
            options = [candidate for candidate in candidates if key in candidate["sources"]]
            for candidate in self.preparation_candidates(key, options):
                source = candidate["sources"][key]
                # One copy per episode is enough until it fails, unless the
                # whole season waits for it. Alternatives are still checked,
                # so an already cached one is used.
                waiting = not nearly_complete and any(self.healthy_wait(option["sources"][key])
                              for option in options if key in option["sources"])
                try:
                    self.verify(source, expected[key], warm=not waiting)
                    if self.receipt(source).get("checks", 0) < 2:
                        self.verify(source, expected[key], stable=True)
                    previous = selected.get(key)
                    comparable = bool(getattr(self.b, "HLS", None))
                    improvement = previous is None
                    if previous is not None:
                        improvement = (source_selection.better(self.measurement(source), self.measurement(previous))
                                       if comparable else self.audio_rank(self.receipt(source)) > self.audio_rank(self.receipt(previous)))
                    if improvement:
                        selected[key] = source
                    if not comparable and (not getattr(self.b, "PREFER_ENGLISH_AUDIO", False) or self.audio_rank(self.receipt(source)) == 2):
                        break
                except BudgetStopped:
                    raise
                except (CachePending, DependencyUnavailable) as error:
                    cache_pending |= isinstance(error, CachePending)
                    dependency_pending |= isinstance(error, DependencyUnavailable)
                    errors.append(f"{source['hash']} {key}: {error}")
                except ATTEMPT_ERRORS as error:
                    errors.append(f"{source['hash']} {key}: {error}")
                    candidate["sources"].pop(key)
                    if copies(key, candidates) < SPARE_COPIES:
                        self.state["seasons"][season]["discovered"] = 0
                    self.save()
        season_state = self.state["seasons"][season]
        season_state["candidates"] = [candidate for candidate in candidates if candidate["sources"]]
        season_state["errors"] = errors
        self.save()
        if (set(selected) == set(expected) or set(selected) > set(shown)
                and self.gap_allowed(season, expected, set(expected) - set(selected), missing)):
            return {"sources": selected}
        if missing and set(selected) == covered:
            raise DiscoveryPending("season assembly discovery pending; missing " + ",".join(sorted(missing)))
        if dependency_pending:
            raise DependencyUnavailable("; ".join(errors))
        if cache_pending:
            raise CachePending("; ".join(errors))
        raise Deferred("; ".join(errors) or "no verified complete season assembly")

    def nearest_gap(self, expected, ready):
        """Fewest unproven episodes in any fully sourced, unpublished season."""
        gaps = []
        for season, episodes in expected.items():
            candidates = self.state["seasons"].get(season, {}).get("candidates", [])
            if not episodes or season in ready:
                continue
            if set(episodes) - {key for c in candidates for key in c["sources"]}:
                continue
            gaps.append(sum(not any(self.receipt(c["sources"][key]).get("checks", 0)
                                    for c in candidates if key in c["sources"])
                            for key in episodes))
        return min(gaps, default=None)

    def show_dir(self):
        target = self.job.get("targetPath")
        if not target:
            return self.b._tv_show_dir(self.job["title"], self.job.get("year"))
        show = os.path.dirname(target)
        if re.fullmatch(r"(?i)Season \d+(?: - Added [0-9a-f]{12})?", os.path.basename(show)):
            show = os.path.dirname(show)
        return show

    def already_in_library(self, season, expected):
        """Whether every episode has a file already, for example from before this pipeline."""
        if season not in self.library_seasons:
            try:
                found = self.existing_paths(self.show_dir(), expected)
            except (Deferred, OSError):
                found = {}
            self.library_seasons[season] = set(found) == set(expected)
        return self.library_seasons[season]

    def existing_paths(self, show_dir, expected):
        pairs = {(v["season"], v["number"]): key for key, v in expected.items()}
        found = {}
        for root, dirs, names in os.walk(show_dir):
            dirs[:] = [name for name in dirs if not name.startswith(".")]
            for name in names:
                if name.lower().endswith(self.b.MEDIA_EXT):
                    if identity(name) in pairs:
                        raise Deferred("non-STRM episode already occupies requested identity; resolve duplicate media first")
                    continue
                if not name.endswith(".strm"):
                    continue
                pair = identity(name)
                if pair in pairs:
                    key = pairs[pair]
                    if key in found:
                        raise Deferred("duplicate legacy paths; explicit operator resolution required")
                    found[key] = os.path.join(root, name)
        return found

    def pointer_snapshot(self, path):
        if (os.path.islink(path) or not os.path.isfile(path)
                or not contained(os.path.realpath(path), os.path.realpath(self.b.STRMROOT))):
            raise Deferred("existing pointer is not a regular engine-library file")
        with open(path, encoding="utf-8") as handle:
            content = handle.read(16385)
        if len(content) > 16384:
            raise Deferred("existing pointer exceeds the publication snapshot limit")
        return content

    def publish(self, season, expected, winner):
        from xml.sax.saxutils import escape
        sources = winner["sources"]
        if (set(sources) != set(expected)
                or any(sources[key].get("episode") != episode for key, episode in expected.items())):
            raise Deferred("publication sources do not match the requested series/episode revision")
        # Cache receipts expire independently from origin samples; refresh all
        # selected cache coverage immediately before preparing the transaction.
        for source in sources.values():
            # HLS identity is the TMDB id and its picture size was measured.
            if source.get("kind") != "hls":
                require_series_match(source["filePath"], source["episode"].get("series"))
                require_release_quality(source["filePath"], source_quality_tier(source))
            receipt = self.receipt(source)
            cache = cache_status(self.b, source, self.budget)
            if (not receipt or receipt.get("checks", 0) < 2 or not cache["ready"]
                    or (receipt["fullCache"] and not cache["full"])):
                if not cache["ready"]:
                    self.warm(source)
                raise Deferred("publication evidence expired or cache coverage changed")
        self.storage_check()
        show = self.show_dir()
        if not contained(os.path.realpath(show), os.path.realpath(self.b.STRMROOT)):
            raise Deferred("publication target outside STRM_ROOT")
        if contained(os.path.realpath(show), self.state["stagingRoot"]):
            raise Deferred("publication target overlaps staging")
        if mount_id(os.path.realpath(show)) != self.state["publicationMountId"]:
            raise Deferred("publication target crosses a mount boundary")
        found = self.existing_paths(show, expected)
        previous = {key: self.pointer_snapshot(path) for key, path in found.items()}
        final_dir = os.path.join(show, f"Season {int(season):02d}")
        missing = set(expected) - set(found)
        if found and missing and os.path.isdir(final_dir) and os.listdir(final_dir):
            # Never add previously invisible episodes one by one. Additional
            # aired episodes live in an atomic, same-season sibling group.
            final_dir = os.path.join(show, f"Season {int(season):02d} - Added {digest(sorted(missing))[:12]}")
        if missing and os.path.isdir(final_dir) and os.listdir(final_dir):
            raise Deferred("atomic episode-group destination is occupied; resolve its unidentified contents")
        if not found and os.path.isdir(final_dir) and os.listdir(final_dir):
            raise Deferred("nonempty legacy season directory without identifiable episodes; operator repair required")
        transaction = digest(["publication-v2", season, sources, found])[:24]
        stage = os.path.join(self.b.STRICT_STAGING_ROOT, self.job["id"], transaction)
        os.makedirs(stage, exist_ok=True)
        group_stage = os.path.join(stage, "new-episodes") if found and missing else stage
        if missing:
            os.makedirs(group_stage, exist_ok=True)
        entries = {}
        for key, episode in expected.items():
            name = f"{self.b.safe_name(self.job['title'])} S{episode['season']:02d}E{episode['number']:02d}"
            final = found.get(key) or os.path.join(final_dir, name + ".strm")
            if mount_id(os.path.realpath(final)) != self.state["publicationMountId"]:
                raise Deferred("existing episode path crosses a mount boundary")
            draft = os.path.join(group_stage if key in missing else stage, name + ".strm")
            with open(draft, "w", encoding="utf-8") as handle:
                handle.write(sources[key]["url"] + "\n")
                handle.flush()
                os.fsync(handle.fileno())
            nfo = (f"<episodedetails><title>{escape(episode.get('title') or name)}</title>"
                   f"<season>{episode['season']}</season><episode>{episode['number']}</episode>"
                   f'<uniqueid type="tmdb" default="true">{episode["id"]}</uniqueid>'
                   "</episodedetails>")
            with open(os.path.splitext(draft)[0] + ".nfo", "w", encoding="utf-8") as handle:
                handle.write(nfo)
                handle.flush()
                os.fsync(handle.fileno())
            entries[key] = {"path": final, "source": sources[key], "episode": episode,
                            "draft": draft}
        sync_directory(stage)
        expected_names = {os.path.relpath(e["draft"], stage) for e in entries.values()}
        expected_names |= {os.path.splitext(name)[0] + ".nfo" for name in list(expected_names)}
        actual_names = {os.path.relpath(os.path.join(root, name), stage)
                        for root, _, names in os.walk(stage) for name in names}
        if actual_names != expected_names:
            raise Deferred("staging contains unexpected files; refusing to publish unvalidated content")
        journal = {"phase": "prepared", "entries": entries, "stage": stage,
                   "newEpisodeGroup": {"stage": group_stage, "path": final_dir, "identities": sorted(missing)}
                   if missing else None,
                   "transaction": transaction, "metadataRevision": digest(expected)}
        self.state["seasons"][season]["journal"] = journal
        self.save()
        if self.b.strict_mode(self.job) != "strict":
            raise Deferred("shadow: validated season staged; publication disabled")
        with self.b.JOB_LOCK:
            self.budget.check()
            if any(not self.receipt(source) for source in sources.values()):
                raise Deferred("source evidence expired while preparing publication")
            if any(self.pointer_snapshot(found[key]) != content for key, content in previous.items()):
                raise Deferred("existing source changed while preparing publication")
            replaced = {os.path.relpath(found[key], self.b.STRMROOT): content
                        for key, content in previous.items()
                        if content.strip() != sources[key]["url"]}
            if replaced:
                archive = os.path.join(self.b.STRMROOT, ".retired-sources")
                if os.path.islink(archive):
                    raise Deferred("retired-source archive must not be a symlink")
                os.makedirs(archive, mode=0o700, exist_ok=True)
                atomic_json(os.path.join(archive, self.job["id"], digest(replaced) + ".json"), {
                    "version": 1, "jobId": self.job["id"], "transaction": transaction,
                    "archivedAt": time.time(), "replaced": replaced,
                })
            # A crash between file moves can leave old admitted files visible,
            # but can never expose an unvalidated pointer. Re-entry revalidates
            # and rolls forward at the same paths; it never deletes old content.
            journal["phase"] = "publishing"
            self.save()
            os.makedirs(show, exist_ok=True)
            show_nfo = os.path.join(show, "tvshow.nfo")
            if not os.path.exists(show_nfo):
                with open(show_nfo, "x", encoding="utf-8") as handle:
                    handle.write(f'<tvshow><title>{escape(self.job["title"])}</title>'
                                 f'<uniqueid type="tmdb" default="true">{self.state["tmdbId"]}'
                                 "</uniqueid></tvshow>")
            if found:
                for key, entry in entries.items():
                    if key not in found:
                        continue
                    os.makedirs(os.path.dirname(entry["path"]), exist_ok=True)
                    os.replace(entry["draft"], entry["path"])
                    nfo = os.path.splitext(entry["path"])[0] + ".nfo"
                    if not os.path.exists(nfo):
                        os.replace(os.path.splitext(entry["draft"])[0] + ".nfo", nfo)
                    sync_directory(os.path.dirname(entry["path"]))
            if missing:
                # All replacement failures occur before any new episode is
                # exposed. The entire newly missing set becomes visible at once.
                sync_directory(group_stage)
                os.replace(group_stage, final_dir)
                sync_directory(show)
            journal["phase"] = "committed"
            season_state = self.state["seasons"][season]
            season_state["candidateOwnership"] = "retired"
            if max(source_quality_tier(source) for source in sources.values()):
                season_state["qualityUpgrade"] = {"next": time.time() + QUALITY_UPGRADE_INTERVAL_SECONDS}
            else:
                season_state.pop("qualityUpgrade", None)
                season_state.pop("tierSearch", None)
                season_state["qualityTier"] = 0
            self.state["admitted"].update(entries)
            self.state["refreshPending"] = sorted(set(self.state.get("refreshPending", []))
                                                 | {e["path"] for e in entries.values()})
            self.state["progressCounter"] = self.state.get("progressCounter", 0) + 1
            self.save()
        return [e["path"] for e in entries.values()]

    def indexed(self, expected, *, recent=False):
        paths = {}
        for key, episode in expected.items():
            entry = self.state["admitted"].get(key)
            if (entry and entry["episode"] == episode
                    and admission_current(entry, self.state, self.b)):
                paths[key] = self.b.JF_STRM_ROOT + "/" + os.path.relpath(entry["path"], self.b.STRMROOT)
        if not paths:
            return list(expected)
        def absent(items):
            return [key for key in expected if key not in paths
                    or not indexed_identity(items.get(paths[key]), self.state["admitted"][key], self.b)]

        global SHARED_INDEX
        # Completing a request needs a scan that began after this call. Workers that
        # ask together queue here and share the next scan.
        oldest = time.monotonic() - (SHARED_INDEX_SECONDS if recent else 0)
        def shared():
            bridge, scanned, cache = SHARED_INDEX
            if (bridge is self.b and scanned > oldest
                    and (cache.get("complete") or set(paths.values()) <= set(cache.get("items", {})))):
                return cache["items"]
            return None
        items = shared()
        if items is None:
            with SHARED_INDEX_LOCK:
                items = shared()
                if items is None:
                    self.budget.check()
                    started, cache = time.monotonic(), {}
                    items = indexed_items(self.b, set(paths.values()), cache)
                    SHARED_INDEX = (self.b, started, cache)
        return absent(items)

    def upgrade_quality(self, expected, seasons):
        """Best effort: replace a published fallback season with a 720p+ release.

        Runs only once the job is otherwise complete; failures never reopen it.
        """
        for season in seasons:
            season_state = self.state["seasons"].setdefault(season, {})
            episodes = expected[season]
            fallback = max((source_quality_tier(self.state["admitted"][key]["source"])
                            for key in episodes if key in self.state["admitted"]), default=0)
            if not fallback:
                if season_state.pop("qualityUpgrade", None) is not None:
                    self.save()
                continue
            now = time.time()
            upgrade = season_state.get("qualityUpgrade")
            if not isinstance(upgrade, dict) or not isinstance(upgrade.get("next"), (int, float)):
                season_state["qualityUpgrade"] = {"next": now + QUALITY_UPGRADE_INTERVAL_SECONDS}
                self.save()
                continue
            if "until" not in upgrade:
                if now < upgrade["next"]:
                    continue
                upgrade["until"] = now + QUALITY_UPGRADE_WINDOW_SECONDS
                season_state.pop("tierSearch", None)
                self.save()
            elif now >= upgrade["until"] or upgrade.get("exhausted"):
                journal = season_state.get("journal") or {}
                if journal.get("phase") == "prepared":
                    season_state.pop("journal")
                season_state.update(candidateOwnership="retired", candidates=[], discovered=0)
                season_state.pop("tierSearch", None)
                season_state["qualityUpgrade"] = {"next": now + QUALITY_UPGRADE_INTERVAL_SECONDS}
                self.b.log("strict TV quality upgrade unavailable; keeping fallback:", self.job["id"], season)
                self.save()
                continue
            self.quality_upgrade = True
            try:
                winner = self.tournament(season, episodes)
                if max(source_quality_tier(source) for source in winner["sources"].values()):
                    raise Deferred("quality upgrade selected a fallback source")
                if getattr(self.b, "PREFER_ENGLISH_AUDIO", False) and any(
                        self.audio_rank(self.receipt(source)) < self.audio_rank(
                            self.receipt(self.state["admitted"][key]["source"]))
                        for key, source in winner["sources"].items()):
                    raise Deferred("quality upgrade would downgrade verified audio")
                self.publish(season, episodes, winner)
                self.b.log("strict TV quality upgraded to 720p+:", self.job["id"], season)
            except ATTEMPT_ERRORS as error:
                season_state = self.state["seasons"].setdefault(season, {})
                season_state.setdefault("qualityUpgrade", upgrade)["lastError"] = str(error)[:512]
                self.save()
                self.b.log("strict TV quality upgrade pending:", self.job["id"], season, str(error))
            finally:
                self.quality_upgrade = False
            # One upgrade attempt per run; it shares the attempt budget.
            return

    def upgrade_audio(self, expected, seasons):
        """Best effort: retain admitted episodes until an English improvement is ready."""
        if not getattr(self.b, "PREFER_ENGLISH_AUDIO", False) or not seasons:
            return
        records = self.state.setdefault("audioUpgrades", {})
        start = seasons.index(self.state["nextAudioSeason"]) if self.state.get("nextAudioSeason") in seasons else 0
        for season in seasons[start:] + seasons[:start]:
            episodes = expected[season]
            current = {key: self.state["admitted"][key]["source"] for key in episodes}
            revision = digest({key: source["revision"] for key, source in current.items()})
            now = time.time()
            record = records.get(season, {})
            if record.get("revision") != revision:
                record = records[season] = {"revision": revision}
            if now < record.get("next", 0) and "until" not in record:
                continue
            if "until" in record and now >= record["until"]:
                record.pop("until")
                record["next"] = now + AUDIO_UPGRADE_INTERVAL_SECONDS
                season_state = self.state["seasons"].setdefault(season, {})
                if "until" not in season_state.get("qualityUpgrade", {}):
                    season_state["candidateOwnership"] = "retired"
                self.save()
                continue
            wanted = {key: episode for key, episode in episodes.items()
                      if self.audio_rank(self.receipt(current[key])) < 2}
            if not wanted:
                records[season] = {"revision": revision, "next": now + AUDIO_UPGRADE_INTERVAL_SECONDS}
                self.save()
                continue
            record.setdefault("until", now + AUDIO_UPGRADE_WINDOW_SECONDS)
            self.state["nextAudioSeason"] = seasons[(seasons.index(season) + 1) % len(seasons)]
            self.save()
            self.audio_upgrade = True
            try:
                self.budget.check()
                hls = getattr(self.b, "HLS", None)
                if hls:
                    hls.request_episodes(self.state["tmdbId"], list(wanted.values()),
                                         self.b.hls_sources.LIBRARY, audio_upgrade=True)
                keys = list(wanted)
                at = keys.index(record["nextEpisode"]) if record.get("nextEpisode") in keys else 0
                key = keys[at]
                record["nextEpisode"] = keys[(at + 1) % len(keys)]
                self.save()
                winner = self.season_winner(season, {key: wanted[key]})
                replacements = {
                    key: source for key, source in winner["sources"].items()
                    if key in wanted and source["revision"] != current[key]["revision"]
                    and self.audio_rank(self.receipt(source)) == 2
                    and self.audio_rank(self.receipt(current[key])) < 2
                }
                if not replacements:
                    raise Deferred("no verified English improvement ready; keeping admitted sources")
                self.publish(season, episodes, {"sources": {**current, **replacements}})
                self.refresh_pending()
                records[season] = {
                    "revision": digest({key: self.state["admitted"][key]["source"]["revision"] for key in episodes}),
                    "nextEpisode": record["nextEpisode"],
                    "next": (0 if any(self.audio_rank(self.receipt(self.state["admitted"][key]["source"])) < 2
                                      for key in episodes)
                             else time.time() + AUDIO_UPGRADE_INTERVAL_SECONDS),
                }
                self.save()
                self.b.log("strict TV verified English upgrade:", self.job["id"], season, sorted(replacements))
            except ATTEMPT_ERRORS as error:
                record["lastError"] = str(error)[:512]
                self.save()
                self.b.log("strict TV audio upgrade pending; keeping admitted sources:", self.job["id"], season, str(error))
            finally:
                self.audio_upgrade = False
            return

    def hls_winner(self, season, expected, allow_fallback=False):
        """Admitted files plus validated HLS streams for every other episode."""
        hls = getattr(self.b, "HLS", None)
        if not hls:
            return None
        sources = (self.shown(expected) if self.audio_upgrade else
                   {key: self.state["admitted"][key]["source"] for key, episode in expected.items()
                   if self.state["admitted"].get(key, {}).get("episode") == episode
                   and admission_current(self.state["admitted"][key], self.state, self.b)})
        wanted = {key: episode for key, episode in expected.items() if key not in sources}
        found = hls.season_sources(self.state["tmdbId"], wanted) if wanted else None
        if not found:
            return None
        if any(not valid_receipt(source, proof, self.b, 2) for source, proof in found.values()):
            return None
        if getattr(self.b, "PREFER_ENGLISH_AUDIO", False) and any(
                self.audio_rank(proof) < (0 if allow_fallback else 2) for _, proof in found.values()):
            return None
        for key, (source, proof) in found.items():
            sources[key] = source
            self.state["evidence"][source["revision"]] = proof
        self.state["seasons"].setdefault(season, {})
        self.gapped = [gap for gap in self.gapped if gap[0] is not expected]
        return {"sources": sources}

    def season_winner(self, season, expected):
        fallback = self.hls_winner(season, expected, allow_fallback=True)
        deadline = self.budget.deadline
        if fallback:
            self.budget.deadline = min(deadline, time.monotonic() + TRANSPORT_COMPARISON_SECONDS)
        try:
            try:
                winner = self.tournament(season, expected)
            except BudgetStopped:
                if not fallback or time.monotonic() < self.budget.deadline or time.monotonic() >= deadline:
                    raise
                self.budget.deadline = deadline
                self.budget.check()
                winner = fallback
            except ATTEMPT_ERRORS:
                winner = fallback or self.hls_winner(season, expected, allow_fallback=True)
                if not winner:
                    raise
        finally:
            self.budget.deadline = deadline
        self.budget.check()
        if winner:
            hls = getattr(self.b, "HLS", None)
            if hls:
                for key, source in list(winner["sources"].items()):
                    alternate = hls.season_sources(self.state["tmdbId"], {key: expected[key]})
                    if not alternate:
                        continue
                    replacement, proof = alternate[key]
                    previous = self.receipt(source)
                    current = self.measurement(source)
                    admitted = valid_receipt(replacement, proof, self.b, 2)
                    challenger = hls.measurement(replacement, proof, admitted=admitted)
                    if admitted and (source_selection.better(challenger, current)
                                     or self.audio_rank(proof) > self.audio_rank(previous)):
                        winner["sources"][key] = replacement
                        self.state["evidence"][replacement["revision"]] = proof
                    self.state["lastTransportComparison"] = {
                        "at": time.time(), "episode": key, "incumbent": current, "hls": challenger,
                        "selected": winner["sources"][key].get("kind", "torrent")}
                    self.b.log("strict qualified source comparison:", self.job["id"],
                               json.dumps(self.state["lastTransportComparison"], sort_keys=True))
            return winner

    def admitted_ready(self, episodes):
        for key, episode in episodes.items():
            entry = self.state["admitted"].get(key)
            if (not entry or entry["episode"] != episode
                    or not admission_current(entry, self.state, self.b)):
                return False
            source = entry["source"]
            try:
                cache = cache_status(self.b, source, self.budget)
            except Deferred:
                self.warm(source)
                return False
            if not cache["ready"] or (self.receipt(source)["fullCache"] and not cache["full"]):
                return False
        return True

    def refresh_pending(self):
        paths = self.state.get("refreshPending", [])
        if paths:
            self.budget.check()
            if self.b.jf_refresh(paths):
                for path in paths:
                    self.b.enqueue_strm_subtitles(path)
                self.state["refreshPending"] = []
                self.save()

    def reconcile_admitted_index(self, expected):
        admitted = self.state.get("admitted", {})
        current = {}
        for episodes in expected.values():
            shown = self.shown(episodes)
            if self.gap_small(episodes, shown):
                current.update((key, episodes[key]) for key in shown)
        if not current:
            return
        self.budget.check()
        missing = self.indexed(current, recent=True)
        if missing:
            self.state["refreshPending"] = sorted(
                set(self.state.get("refreshPending", []))
                | {admitted[key]["path"] for key in missing})
            self.save()
            self.refresh_pending()

    def run(self):
        LOCAL.budget = self.budget
        made = []
        focus_season = None
        ready = []
        try:
            self.state.update(status="validating", metadataValid=False, lastError=None,
                              failureClass=None, metadataErrors={}, metadataDependencySeasons=[])
            self.budget.check()
            self.storage_check()
            self.b.log("strict TV phase:", self.job["id"], "TMDB metadata")
            metadata_errors = {}
            dependency_errors = set()
            ignored_seasons = []
            tmdb_id, expected, awaiting = expected_metadata(
                self.b, self.job, metadata_errors, dependency_errors, ignored_seasons,
                audio_metadata=self.state if getattr(self.b, "PREFER_ENGLISH_AUDIO", False) else None)
            expected = preserve_alias_order(expected, self.state.get("expected", {}))
            if ignored_seasons:
                self.b.log("strict TV requested seasons absent from TMDB ignored:",
                           self.job["id"], sorted(ignored_seasons))
            self.dependency_pending = bool(dependency_errors)
            self.state.update(tmdbId=tmdb_id, expected=expected, awaitingRelease=awaiting,
                              metadataValid=not metadata_errors, metadataErrors=metadata_errors,
                              ignoredSeasons=sorted(ignored_seasons),
                              metadataDependencySeasons=sorted(dependency_errors),
                              missingEpisodeIds=[key for episodes in expected.values() for key in episodes])
            seasons = sorted(expected, key=int)
            optional = optional_seasons(season for season in self.job.get("seasons") or []
                                        if int(season) not in ignored_seasons)
            regular = [season for season in seasons if season not in optional]
            awaiting = [season for season in awaiting or [] if str(season) not in optional]
            ordered = self.b.STRICT_SETTINGS.get("seasonOrder", "earliest") == "earliest"
            start = (regular.index(self.state["nextSeason"])
                     if not ordered and self.state.get("nextSeason") in regular else 0)
            order = regular[start:] + regular[:start] + [season for season in seasons if season in optional]
            self.state["attemptSeasonOrder"] = order
            self.state.pop("publicationBlockedBySeason", None)
            self.state["heldSeasons"] = []
            self.save()
            self.b.log("strict TV phase:", self.job["id"], "candidate discovery/admission")
            self.refresh_pending()
            self.reconcile_admitted_index(expected)
            errors = [f"metadata season {season}: {error}"
                      for season, error in metadata_errors.items() if season not in optional]
            for season, error in metadata_errors.items():
                if season in optional:
                    self.b.log("strict TV optional season metadata skipped:", self.job["id"], season, error)
            optional_retry, optional_done, optional_skipped = [], set(), set()
            gaps = 0
            for season in order:
                episodes = expected[season]
                self.budget.check()
                if ordered and season in regular:
                    blockers = [int(value) for value in metadata_errors
                                if value not in optional and int(value) < int(season)]
                    blocked = self.state.get("publicationBlockedBySeason")
                    if blocked is not None:
                        blockers.append(blocked)
                    if blockers:
                        self.state["publicationBlockedBySeason"] = min(blockers)
                        self.state["heldSeasons"].append(int(season))
                        continue
                if not episodes:
                    continue
                if season in optional:
                    if len(errors) > gaps:
                        # Specials never compete with unfinished regular seasons.
                        continue
                    if self.admitted_ready(episodes):
                        optional_done.add(season)
                        # Expiring receipts later re-prove specials in a fresh window.
                        self.state.get("optionalSince", {}).pop(season, None)
                        continue
                    # Kept outside the per-season record, which tournaments rebuild.
                    # A changed episode set (new specials) opens a fresh window.
                    windows = self.state.setdefault("optionalSince", {})
                    identity = digest(sorted(episodes))
                    window = windows.get(season)
                    if not isinstance(window, dict) or window.get("episodes") != identity:
                        window = windows[season] = {"at": time.time(), "episodes": identity}
                        self.save()
                    if time.time() - window["at"] >= OPTIONAL_SEASON_GRACE_SECONDS:
                        optional_skipped.add(season)
                        continue
                try:
                    if self.admitted_ready(episodes):
                        ready.append(season)
                        continue
                    if focus_season is None:
                        focus_season = season
                        if season in regular and not ordered:
                            self.state["nextSeason"] = regular[(regular.index(season) + 1) % len(regular)]
                        elif season in regular:
                            self.state["nextSeason"] = season
                        self.save()
                    hls = getattr(self.b, "HLS", None)
                    if hls:
                        # Asked for early so a stream is ready if torrents fail.
                        hls.request_episodes(tmdb_id, [
                            episode for key, episode in episodes.items()
                            if not admission_current(self.state["admitted"].get(key), self.state, self.b)],
                            2 if self.job.get("monitor") else 1)
                    winner = self.season_winner(season, episodes)
                    made.extend(self.publish(season, {key: episode for key, episode in episodes.items()
                                                      if key in winner["sources"]}, winner))
                    if set(episodes) - set(winner["sources"]):
                        filled = self.hls_winner(season, episodes)
                        if filled:
                            winner = filled
                            made.extend(self.publish(season, episodes, winner))
                    if season in optional:
                        optional_done.add(season)
                        self.state.get("optionalSince", {}).pop(season, None)
                    self.refresh_pending()
                    absent = sorted(set(episodes) - set(winner["sources"]))
                    if absent:
                        raise SeasonGap("season is visible; still looking for " + ",".join(absent))
                except BudgetStopped:
                    raise
                except ATTEMPT_ERRORS as error:
                    if ordered and season in regular:
                        self.state["publicationBlockedBySeason"] = int(season)
                        self.state["nextSeason"] = season
                    if season not in optional and self.gap_small(episodes, self.shown(episodes)):
                        # Visible already: retry at a slowing pace behind hidden seasons.
                        gaps += 1
                    elif isinstance(error, DependencyUnavailable):
                        self.dependency_pending = True
                    elif isinstance(error, CachePending):
                        self.cache_pending = True
                    elif isinstance(error, DiscoveryPending):
                        self.discovery_pending = True
                    message = f"season {season}: {error}"
                    (optional_retry if season in optional else errors).append(message)
                    self.state["seasons"].setdefault(season, {})["lastError"] = str(error)
            # Complete seasons had first claim on this attempt's warm budget.
            for episodes, candidates in self.gapped:
                self.prepare_covered(episodes, candidates)
            if optional_skipped and not errors:
                self.b.log("strict TV optional seasons unavailable; request completes without them:",
                           self.job["id"], sorted(optional_skipped, key=int))
            self.state["optionalSeasonsSkipped"] = sorted(optional_skipped, key=int)
            # Specials keep the job retrying only within their bounded grace window.
            errors.extend(optional_retry)
            all_expected = {key: ep for season, eps in expected.items()
                            if season not in optional or season in optional_done
                            for key, ep in eps.items()}
            # A postponed attempt cannot complete, so a recent scan is enough for its report.
            missing = self.indexed(all_expected, recent=bool(errors))
            self.state["missingEpisodeIds"] = missing
            if missing and not made:
                paths = [self.state["admitted"][key]["path"] for key in missing
                         if key in self.state["admitted"]]
                if paths:
                    self.b.jf_refresh(paths)
            if errors:
                raise (SeasonGap if gaps == len(errors) else Deferred)("; ".join(errors))
            if missing:
                raise IndexPending("awaiting exact Jellyfin indexing/admission: " + ",".join(missing))
            self.upgrade_quality(expected, ready)
            self.upgrade_audio(expected, ready)
            if awaiting or not all_expected:
                self.state.update(status="awaiting-release", lastError=None,
                                  statusDetail=("currently aired identities admitted; awaiting release/closure recheck"
                                                if all_expected else "no aired episodes yet; awaiting release"))
                self.save()
                return False
            self.state.update(status="fulfilled", lastError=None)
            self.save()
            return True
        except ATTEMPT_ERRORS as error:
            if isinstance(error, BudgetStopped) and focus_season is not None:
                focused = self.state["seasons"].get(focus_season, {})
                journal = focused.get("journal") or {}
                revisions = {source["revision"] for candidate in focused.get("candidates", [])
                             for source in candidate["sources"].values()}
                progress = [marker for marker in progress_milestones(self.state, self.b)
                            if marker.split(":")[1] in revisions]
                if (journal.get("phase") not in ("prepared", "committed")
                        and advance_progress(dict(self.job), progress)):
                    # Finish genuinely advancing partial proofs before they
                    # expire. An exhausted shortlist with no progress rotates.
                    self.state["nextSeason"] = focus_season
            self.state["lastError"] = str(error)
            self.state["failureClass"] = (
                "attempt-yield" if isinstance(error, BudgetStopped)
                else "season-gap" if isinstance(error, SeasonGap)
                else "indexing" if isinstance(error, IndexPending)
                else "dependency-unavailable" if self.dependency_pending or isinstance(error, DependencyUnavailable)
                else "source-rotation" if self.source_rotation
                else "discovery" if self.discovery_pending or isinstance(error, DiscoveryPending)
                else "cache-preparation" if self.cache_pending or isinstance(error, CachePending) else None)
            if self.state.get("status") != "awaiting-release":
                self.state["status"] = "deferred"
            self.b.log("strict TV deferred:", self.job["id"], str(error))
            return False
        finally:
            try:
                self.state["nearestGap"] = self.nearest_gap(self.state.get("expected") or {}, ready)
                self.save(progress=True)
            finally:
                LOCAL.budget = None


def admission_current(entry, state, bridge):
    if not isinstance(entry, dict):
        return False
    source = entry.get("source", {})
    if (not isinstance(source, dict) or entry.get("episode") != source.get("episode")
            or not state_receipt(source, state, bridge, checks=2)):
        return False
    try:
        with open(entry["path"], encoding="utf-8") as handle:
            return handle.read().strip() == source["url"]
    except FileNotFoundError:
        return False


def invalidate_repair(bridge, job, seasons, reason="confirmed health failure"):
    """Called under JOB_LOCK only for a completed repair being reopened."""
    path = os.path.join(os.path.dirname(bridge.JOBS_DIR), "pipeline", job["id"] + ".json")
    state = read_json(path)
    if not state:
        return
    wanted = {int(season) for season in seasons}
    affected = {key: entry for key, entry in state.get("admitted", {}).items()
                if entry["episode"]["season"] in wanted}
    revocation_path = os.path.join(os.path.dirname(bridge.JOBS_DIR), "source-revocations.json")
    revoked = read_json(revocation_path)
    for key, entry in affected.items():
        source = entry["source"]
        if source.get("kind") != "hls":
            revoked[f"{source['hash']}:{source['index']}"] = time.time()
        elif getattr(bridge, "HLS", None):
            bridge.HLS.revoke(source["identity"])
        state.get("evidence", {}).pop(source["revision"], None)
        state["admitted"].pop(key, None)
    atomic_json(revocation_path, revoked)
    for season in wanted:
        state.get("seasons", {}).pop(str(season), None)
    state.update(status="deferred", lastError=reason + ": fresh source admission required")
    atomic_json(path, state)


def indexed_identity(item, entry, bridge):
    ep = entry["episode"]
    return bool(item and item.get("ParentIndexNumber") == ep["season"]
                and item.get("IndexNumber") == ep["number"]
                and item.get("IndexNumberEnd") in (None, ep["number"])
                and str((item.get("ProviderIds") or {}).get("Tmdb")) == str(ep["id"])
                and bridge._jf_source_matches(item, entry["source"]["url"]))


def compact_index_item(item):
    """Keep identity only, never a catalog's nested codec/stream DTO graphs."""
    path, item_id = item.get("Path"), item.get("Id")
    providers = item.get("ProviderIds") or {}
    if not isinstance(providers, dict):
        return None
    provider = str(providers.get("Tmdb") or "")
    sources = item.get("MediaSources") or []
    if (not isinstance(path, str) or len(path) > 4096
            or not isinstance(item_id, str) or len(item_id) > 128
            or len(provider) > 128 or not isinstance(sources, list) or len(sources) > 32):
        return None
    if any(item.get(field) is not None and type(item[field]) is not int
           for field in ("ParentIndexNumber", "IndexNumber", "IndexNumberEnd")):
        return None
    compact_sources = []
    for source in sources:
        if not isinstance(source, dict):
            return None
        source_path = source.get("Path")
        if not isinstance(source_path, str) or len(source_path) > 8192:
            continue
        query = parse_qs(urlparse(source_path).query)
        link = (query.get("link") or [""])[0].lower()
        index = (query.get("index") or [""])[0]
        if re.fullmatch(r"[0-9a-f]{40}|[0-9a-f]{64}", link) and re.fullmatch(r"\d{1,12}", index):
            # _jf_source_matches compares hash/index, not route or hostname.
            compact_sources.append({"Path": f"/?link={link}&index={index}"})
        elif urlparse(source_path).path.startswith("/hls/play/"):
            compact_sources.append({"Path": source_path})
    return {
        "Id": item_id, "Path": path, "ProviderIds": {"Tmdb": provider},
        "ParentIndexNumber": item.get("ParentIndexNumber"), "IndexNumber": item.get("IndexNumber"),
        "IndexNumberEnd": item.get("IndexNumberEnd"), "MediaSources": compact_sources,
    }


def index_item_weight(path, item):
    if item is None:
        return 128 + 4 * len(path)
    return 1024 + 4 * (len(path) + len(item["Id"]) + len(item["ProviderIds"]["Tmdb"])
                       + sum(len(source["Path"]) + 128 for source in item["MediaSources"]))


def indexed_items(bridge, wanted_paths, index_cache=None):
    wanted = set(wanted_paths)
    if not wanted:
        return {}
    if index_cache is not None and index_cache.get("format") == "compact-v1":
        cached = index_cache.get("items", {})
        if wanted.issubset(cached):
            return {path: cached[path] for path in wanted}
    items, compact_cache, cache_bytes, start = {}, {}, 0, 0
    complete = True
    logger = getattr(bridge, "log", None)
    if callable(logger):
        logger("Jellyfin exact-index scan:", len(wanted), "requested paths; bounded identity projection")
    while True:
        try:
            page = bridge._jf_media_page(start, 100, fields="Path,ProviderIds,MediaSources")
        except (OSError, HTTPException, ValueError) as error:
            raise DependencyUnavailable(
                f"Jellyfin exact-index API unavailable: {type(error).__name__}") from error
        rows = page.get("Items") or []
        for item in rows:
            path = item.get("Path")
            if not isinstance(path, str):
                continue
            wanted_item = path in wanted
            cache_item = index_cache is not None and cache_bytes < EXACT_INDEX_CACHE_BYTES
            if not wanted_item and not cache_item and path not in compact_cache:
                complete = False
                continue
            compact = compact_index_item(item)
            if wanted_item:
                # Continue through the catalog to detect duplicates on later pages.
                items[path] = None if path in items else compact
            if path in compact_cache:
                compact_cache[path] = None
            elif cache_item:
                weight = index_item_weight(path, compact)
                if cache_bytes + weight <= EXACT_INDEX_CACHE_BYTES:
                    compact_cache[path] = compact
                    cache_bytes += weight
                else:
                    complete = False
        start += len(rows)
        finished = not rows or start >= page.get("TotalRecordCount", 0)
        # Release the decoded page before allocating/decoding its successor.
        if rows:
            del item
        del rows, page
        if finished:
            break
    if index_cache is not None:
        # Prefer this request's identities (including negative lookups) over
        # unrelated early catalog rows when the cache reaches its byte ceiling.
        items = {path: items.get(path) for path in wanted}
        preferred, cache_bytes = {}, 0
        for group in (items, compact_cache):
            for path, item in group.items():
                if path in preferred:
                    continue
                weight = index_item_weight(path, item)
                if cache_bytes + weight <= EXACT_INDEX_CACHE_BYTES:
                    preferred[path] = item
                    cache_bytes += weight
                else:
                    complete = False
        index_cache.clear()
        index_cache.update(format="compact-v1", items=preferred, bytes=cache_bytes, complete=complete)
    return items


def state_tmdb_id(state):
    return state.get("tmdbId")


def reconcile_request(bridge, request, jellyfin_items, index_cache=None):
    """Return True only for the STRM lane. Ordinary download items stay untouched."""
    media = request.get("media") or {}
    if (media.get("mediaType") != "tv" or request.get("is4k")
            or not media.get("id") or not media.get("tmdbId")):
        return False
    tmdb_id = str(media.get("tmdbId") or "")
    matching = [item for item in jellyfin_items if item.get("Type") == "Series"
                and str((item.get("ProviderIds") or {}).get("Tmdb")) == tmdb_id]
    if any(item.get("Path") and not contained(item["Path"], bridge.JF_STRM_ROOT) for item in matching):
        return False
    pipeline_root = os.path.join(os.path.dirname(bridge.JOBS_DIR), "pipeline")
    owners = []
    for job in bridge.list_jobs("tv"):
        state_path = os.path.join(pipeline_root, job["id"] + ".json")
        try:
            owned = (str(job.get("tmdbId") or read_unchanged(state_path, state_tmdb_id) or "") == tmdb_id
                     or (media.get("tvdbId") and str(job.get("externalId")) == str(media["tvdbId"])))
            state = read_json(state_path) if owned else {}
        except (OSError, ValueError) as error:
            bridge.log("strict availability state unreadable:", job["id"], error)
            owned = (str(job.get("tmdbId") or "") == tmdb_id
                     or (media.get("tvdbId") and str(job.get("externalId")) == str(media["tvdbId"])))
            state = {}
        if owned:
            owners.append((job, state))
    if not owners and not matching:
        return False
    if (owners and all(job.get("status") == "cancelled" for job, _ in owners)
            and any(job.get("deletedByUser") for job, _ in owners)):
        # A user deleted the title in Jellyfin; never resurrect it as "processing".
        bridge.log("strict availability skipped for user-deleted title:", tmdb_id)
        return True
    if not owners and bridge.STRICT_TV_MODE == "legacy":
        return False
    if owners and all(bridge.strict_mode(job) == "legacy" for job, _ in owners):
        return False
    requested = [s["seasonNumber"] for s in request.get("seasons") or [] if "seasonNumber" in s]
    # Media status is shared across requests: a narrow completed request must
    # not mark a broader, still-incomplete request for the same title available.
    wanted = sorted(set(requested) | {int(season) for job, _ in owners
                                 if job.get("status") != "cancelled"
                                 for season in job.get("seasons") or []})
    available, season_complete = False, []
    indexed_episode_count = 0
    incomplete_seasons = set()
    ignored_seasons = []
    try:
        metadata_errors = {}
        dependency_errors = set()
        _, expected, awaiting = expected_metadata(bridge, {
            "title": "", "tmdbId": tmdb_id, "seasons": wanted,
        }, metadata_errors, dependency_errors, ignored_seasons)
        for season, error in metadata_errors.items():
            bridge.log("strict availability season metadata deferred:", tmdb_id, season, error)
        if dependency_errors:
            return True
        entries = {}
        for job, state in owners:
            if job.get("status") == "cancelled":
                continue
            for key, entry in state.get("admitted", {}).items():
                if admission_current(entry, state, bridge):
                    receipt = state["evidence"][entry["source"]["revision"]]
                    cache = cache_status(bridge, entry["source"], Budget(seconds=15, byte_limit=0))
                    if not cache["ready"] or (receipt["fullCache"] and not cache["full"]):
                        continue
                    entries[key] = entry
        retained_expected = {}
        for key, entry in entries.items():
            retained_expected.setdefault(str(entry["episode"]["season"]), {})[key] = entry["episode"]
        expected = preserve_alias_order(expected, retained_expected)
        if index_cache is None:
            index_cache = {}
        wanted_paths = {
            bridge.JF_STRM_ROOT + "/" + os.path.relpath(entry["path"], bridge.STRMROOT)
            for entry in entries.values()
        }
        items = indexed_items(bridge, wanted_paths, index_cache)
        indexed_episode_count = sum(
            indexed_identity(items.get(
                bridge.JF_STRM_ROOT + "/" + os.path.relpath(entry["path"], bridge.STRMROOT)
            ), entry, bridge)
            for entry in entries.values()
        )
        for season, episodes in expected.items():
            complete = bool(episodes)
            for key, episode in episodes.items():
                entry = entries.get(key)
                if not entry or entry["episode"] != episode:
                    complete = False
                    continue
                path = bridge.JF_STRM_ROOT + "/" + os.path.relpath(entry["path"], bridge.STRMROOT)
                if not indexed_identity(items.get(path), entry, bridge):
                    complete = False
            if complete:
                season_complete.append({"seasonNumber": int(season)})
        optional = optional_seasons(season for season in wanted if season not in ignored_seasons)
        if set(requested) == {0}:
            optional = set()  # An explicit specials-only request still needs its own episodes.
        completed = {season["seasonNumber"] for season in season_complete}
        aired_seasons = [season for season, episodes in expected.items()
                         if episodes and season not in optional]
        available = (not set(metadata_errors) - optional and bool(aired_seasons)
                     and all(int(season) in completed for season in aired_seasons))
        if available:
            # Seerr completes a request only when every requested season is
            # available; best-effort specials must not hold it in processing.
            season_complete.extend({"seasonNumber": int(season)} for season in sorted(optional)
                                   if int(season) not in completed)
        incomplete_seasons = {int(season) for season in expected if season not in optional} - completed
    except DependencyUnavailable as error:
        bridge.log("strict availability dependency deferred; status unchanged:", tmdb_id, error)
        return True
    except ATTEMPT_ERRORS as error:
        bridge.log("strict availability metadata deferred:", tmdb_id, error)
    if not available and incomplete_seasons:
        # Legacy files remain visible, but never fabricate admission receipts.
        # A broader Seerr request cannot invalidate an independently complete season.
        with bridge.JOB_LOCK:
            for job, state in owners:
                current = bridge._read_job(bridge._job_path(job["id"]))
                # A merged job that already gave up on optional specials must not
                # be re-run (and immediately re-fulfilled) by a specials-only request.
                given_up = {int(s) for s in (state or {}).get("optionalSeasonsSkipped") or []}
                # A repair closed because its files play has no receipts by design.
                if (current and current.get("status") == "fulfilled"
                        and not current.get("repairUnneeded")
                        and (incomplete_seasons - given_up).intersection(
                            int(s) for s in current.get("seasons") or [])):
                    current.update(status="deferred", nextAttempt=0,
                                   lastError="exact availability reconciliation requires revalidation")
                    bridge._write_job(current)
        bridge.JOB_WAKE.set()
    status = "available" if available else "partial" if indexed_episode_count else "processing"
    enforce = bridge.STRICT_TV_MODE == "strict" or any(
        bridge.strict_mode(job) == "strict" for job, _ in owners
    )
    if not enforce:
        bridge.log("shadow Seerr availability audit:", tmdb_id, status, "(no status mutation)")
        return True
    desired = {"available": 5, "partial": 4, "processing": 3}[status]
    current = media.get("status4k" if request.get("is4k") else "status")
    incomplete_flags = any(s.get("status") != 5 for s in request.get("seasons") or []
                           if s.get("seasonNumber") not in ignored_seasons)
    media_flags = {s.get("seasonNumber"): s.get("status") for s in media.get("seasons") or []}
    if status == "partial" and any(media_flags.get(s["seasonNumber"]) != 5 for s in season_complete):
        # Seerr's partial route ignores seasons. Its available route updates
        # them; always restore the aggregate partial state, including on failure.
        try:
            bridge.http_post(f"{bridge.SEERR_URL}/api/v1/media/{media['id']}/available",
                             data={"is4k": False, "seasons": season_complete},
                             headers={"X-Api-Key": bridge.SEERR_KEY}, timeout=15)
        finally:
            bridge.http_post(f"{bridge.SEERR_URL}/api/v1/media/{media['id']}/partial",
                             data={"is4k": False},
                             headers={"X-Api-Key": bridge.SEERR_KEY}, timeout=15)
        return True
    if current != desired or (available and incomplete_flags):
        payload = {"is4k": bool(request.get("is4k"))}
        if available:
            payload["seasons"] = season_complete
        bridge.http_post(f"{bridge.SEERR_URL}/api/v1/media/{media['id']}/{status}", data=payload,
                         headers={"X-Api-Key": bridge.SEERR_KEY}, timeout=15)
    return True
