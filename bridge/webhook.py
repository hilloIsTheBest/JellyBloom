#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
Jellyseerr webhook -> STRM generator (stdlib only).

Pipeline:
  Jellyseerr -> this server -> Prowlarr search -> best magnet/http ->
  TorrServer stream URL -> write .strm -> optional Jellyfin refresh.

Auth: Authorization: Bearer <SECRET>  OR  X-Secret: <SECRET>  OR  ?secret=<SECRET>
"""

from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import urlencode, quote_plus, urlparse, parse_qs
from urllib.error import HTTPError, URLError
from urllib.request import Request, urlopen
from datetime import datetime, timezone
from http.client import HTTPException
from strm_subtitles import SubtitleCompanion, release_language_bonus, EXPECTED_ERRORS as SUBTITLE_ERRORS
import strict_pipeline
import state_store
import hls_sources
import audio_policy
import original_language
import source_selection
import base64, contextlib, hashlib, hmac, io, json, math, os, re, sys, threading, time, traceback
from concurrent.futures import Future, ThreadPoolExecutor, wait as wait_futures
STATE_GUARD = None
STATE_SNAPSHOTS = None
HLS = None  # opt-in HLS sources; see hls_sources.configure

# ----- ENV (already set by your compose) -----
PROWLARR = os.getenv("PROWLARR_URL", "http://127.0.0.1:9696").rstrip("/")
PKEY     = os.getenv("PROWLARR_API_KEY", "").strip()
TORR     = os.getenv("TORRSERVER_URL", "http://127.0.0.1:8090").rstrip("/")
STRMROOT = os.getenv("STRM_ROOT", "/strm").rstrip("/")
JF_URL   = os.getenv("JF_URL", "http://jellyfin:8096").rstrip("/")
JF_KEY   = os.getenv("JF_API_KEY", "").strip()
JF_USER_ID = os.getenv("JF_USER_ID", "").strip()
JF_STRM_ROOT = os.getenv("JF_STRM_ROOT", "/media/stream-files").rstrip("/")
JF_METADATA_TIMEOUT = int(os.getenv("JF_METADATA_TIMEOUT", "180"))
JF_METADATA_RETRY_SECONDS = int(os.getenv("JF_METADATA_RETRY_SECONDS", "60"))
JF_METADATA_DISCOVERY_SECONDS = int(os.getenv("JF_METADATA_DISCOVERY_SECONDS", "300"))
JF_METADATA_PAGE_SIZE = int(os.getenv("JF_METADATA_PAGE_SIZE", "100"))
JF_METADATA_QUEUE_LIMIT = int(os.getenv("JF_METADATA_QUEUE_LIMIT", "2048"))
JF_STRM_REPROBE = os.getenv("JF_STRM_REPROBE", "false").lower() == "true"
PREFER_ENGLISH_AUDIO = os.getenv("PREFER_ENGLISH_AUDIO", "false").lower() == "true"
JF_METADATA_MIN_FREE_BYTES = int(os.getenv("JF_METADATA_MIN_FREE_BYTES", str(64 * 1024 ** 3)))
JF_METADATA_WARM_RESERVE_BYTES = 136 * 1024 ** 2
SECRET   = os.getenv("SECRET_TOKEN", "").strip()
PUB_TORR = os.getenv("PUBLIC_TORRSERVER_BASE", "http://127.0.0.1:8090").rstrip("/")
TMDB_KEY = os.getenv("TMDB_API_KEY", "").strip()
SEERR_URL = os.getenv("SEERR_URL", "").rstrip("/")
SEERR_KEY = os.getenv("SEERR_API_KEY", "").strip()
PORT     = int(os.getenv("PORT", "5002"))
PROWLARR_SEARCH_TIMEOUT = int(os.getenv("PROWLARR_SEARCH_TIMEOUT", "45"))
PROWLARR_SEARCH_ATTEMPTS = int(os.getenv("PROWLARR_SEARCH_ATTEMPTS", "3"))
PROWLARR_SEARCH_INTERVAL = float(os.getenv("PROWLARR_SEARCH_INTERVAL", "3"))
PROWLARR_RESULT_CACHE_SECONDS = int(os.getenv("PROWLARR_RESULT_CACHE_SECONDS", "900"))
CONTROL_RESPONSE_MAX_BYTES = int(os.getenv("CONTROL_RESPONSE_MAX_BYTES", str(4 * 1024 ** 2)))
JOB_RETRY_SECONDS = int(os.getenv("JOB_RETRY_SECONDS", "900"))
JOB_RETRY_MAX_SECONDS = int(os.getenv("JOB_RETRY_MAX_SECONDS", "1800"))
JOB_WORKERS = max(1, int(os.getenv("JOB_WORKERS", "2")))
TORR_STREAM_PROBE_TIMEOUT = int(os.getenv("TORR_STREAM_PROBE_TIMEOUT", "120"))
TORR_STREAM_PROBE_BYTES = int(os.getenv("TORR_STREAM_PROBE_BYTES", "262144"))
TORR_STREAM_MID_PROBE_BYTES = int(os.getenv("TORR_STREAM_MID_PROBE_BYTES", "4194304"))
TORR_STREAM_MID_PROBE_OFFSET = int(os.getenv("TORR_STREAM_MID_PROBE_OFFSET", "134217728"))
TORR_STREAM_TAIL_PROBE_BYTES = int(os.getenv("TORR_STREAM_TAIL_PROBE_BYTES", "1048576"))
TORR_STREAM_MAX_START_SECONDS = float(os.getenv("TORR_STREAM_MAX_START_SECONDS", "15"))
TORR_STREAM_MIN_MIBPS = float(os.getenv("TORR_STREAM_MIN_MIBPS", "1"))
TORR_STREAM_TAIL_MIN_MIBPS = float(os.getenv("TORR_STREAM_TAIL_MIN_MIBPS", "0.5"))
TORR_STREAM_SPEED_FACTOR = float(os.getenv("TORR_STREAM_SPEED_FACTOR", "1.5"))
STARTUP_CACHE_WAIT_SECONDS = int(os.getenv("STARTUP_CACHE_WAIT_SECONDS", "420"))
REPAIR_FAIRNESS_TURNS = max(1, int(os.getenv("REPAIR_FAIRNESS_TURNS", "3")))
STARTUP_CACHE_POLL_SECONDS = float(os.getenv("STARTUP_CACHE_POLL_SECONDS", "5"))
TORR_ADD_TIMEOUT = int(os.getenv("TORR_ADD_TIMEOUT", "15"))
TORR_MANAGED_CATEGORY = os.getenv("TORR_MANAGED_CATEGORY", "strmbridge").strip()
TORR_CLEANUP_INTERVAL_SECONDS = int(os.getenv("TORR_CLEANUP_INTERVAL_SECONDS", "300"))
TORR_SAVED_RETENTION_SECONDS = 14 * 86400
TORR_SAVED_PRUNE_BATCH = 300
TORR_ORPHAN_GRACE_SECONDS = int(os.getenv("TORR_ORPHAN_GRACE_SECONDS", "1800"))
STRM_HEALTH_INTERVAL_SECONDS = int(os.getenv("STRM_HEALTH_INTERVAL_SECONDS", "1800"))
STRM_HEALTH_BATCH_SIZE = int(os.getenv("STRM_HEALTH_BATCH_SIZE", "12"))
STRM_HEALTH_FAILURE_THRESHOLD = int(os.getenv("STRM_HEALTH_FAILURE_THRESHOLD", "3"))
STRM_HEALTH_PROBE_BYTES = int(os.getenv("STRM_HEALTH_PROBE_BYTES", "65536"))
STRM_HEALTH_PROBE_OFFSET = int(os.getenv("STRM_HEALTH_PROBE_OFFSET", "134217728"))
STRM_HEALTH_SPEED_PROBE_BYTES = int(os.getenv("STRM_HEALTH_SPEED_PROBE_BYTES", str(8 * 1024 ** 2)))
STRM_HEALTH_SPEED_PROBES_PER_TICK = max(0, int(os.getenv("STRM_HEALTH_SPEED_PROBES_PER_TICK", "2")))
STRM_HEALTH_SPEED_FACTOR = max(1.0, float(os.getenv("STRM_HEALTH_SPEED_FACTOR", "1.2")))
STRM_HEALTH_SPEED_MIN_SECONDS = max(1.0, float(os.getenv("STRM_HEALTH_SPEED_MIN_SECONDS", "5")))
STRM_HEALTH_SLOW_CONFIRM_SECONDS = max(300, int(os.getenv("STRM_HEALTH_SLOW_CONFIRM_SECONDS", "7200")))
SPOOF_API_KEY = os.getenv("SPOOF_API_KEY", "")
SEERR_RECONCILE_SECONDS = int(os.getenv("SEERR_RECONCILE_SECONDS", "300"))
STRM_DELETE_SWEEP_SECONDS = int(os.getenv("STRM_DELETE_SWEEP_SECONDS", "300"))
STRM_DELETE_CONFIRM_SECONDS = int(os.getenv("STRM_DELETE_CONFIRM_SECONDS", "300"))
STRM_DELETE_MIN_PARENT_ENTRIES = int(os.getenv("STRM_DELETE_MIN_PARENT_ENTRIES", "3"))
STRM_DELETE_REASON = "deleted by user in Jellyfin"
SONARR_PARTIAL_RETRY_ENABLED = os.getenv("SONARR_PARTIAL_RETRY_ENABLED", "true").lower() == "true"
DOWNLOAD_RETRY_LOCK = threading.Lock()
PROWLARR_INDEXERS_MOVIE = [
    int(v) for v in os.getenv("PROWLARR_INDEXERS_MOVIE", "").split(",") if v.strip()
]
PROWLARR_INDEXERS_TV = [
    int(v) for v in os.getenv("PROWLARR_INDEXERS_TV", "").split(",") if v.strip()
]
PROWLARR_SEARCH_LOCK = threading.BoundedSemaphore(
    max(1, int(os.getenv("PROWLARR_SEARCH_CONCURRENCY", "3"))))
PROWLARR_PACE_LOCK = threading.Lock()
PROWLARR_INDEXER_CACHE = {"expires": 0, "movie": [], "tv": []}
PROWLARR_SEARCH_STATE = {"last": 0}
PROWLARR_RESULT_CACHE = {}
# Stremio-style add-on addresses that list torrents per episode; empty = off.
STREAM_FINDERS = [value.strip().removesuffix("/manifest.json").rstrip("/")
                  for value in os.getenv("STREAM_FINDER_URLS", "").split(",") if value.strip()]
STREAM_FINDER_INTERVAL = float(os.getenv("STREAM_FINDER_INTERVAL_SECONDS", "2"))
STREAM_FINDER_PAUSE_SECONDS = 600
STREAM_FINDER_AGENT = "Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36"
STREAM_FINDER_NOT_VIDEO = (".rar", ".zip", ".7z", ".iso", ".exe", ".scr")
STREAM_FINDER_LOCK = threading.Lock()
STREAM_FINDER_STATE = {"last": 0.0}
STREAM_FINDER_CACHE, STREAM_FINDER_PAUSED = {}, {}
ACTIVE_TORRENT_HASHES = {}
ACTIVE_TORRENT_LOCK = threading.Lock()
# Lock order: maintenance slot -> lifecycle -> active registry. In particular,
# add's HTTP call and registration must be indivisible with respect to removal.
TORRENT_LIFECYCLE_LOCK = threading.RLock()
FAILED_TORRENT_LINKS = {}
FAILED_TORRENT_LOCK = threading.Lock()
FAILED_TORRENT_BACKOFF_SECONDS = int(os.getenv("FAILED_TORRENT_BACKOFF_SECONDS", "1800"))


class MaintenanceGate:
    """Lock-compatible exclusive handle plus shared job/auxiliary slots.

    Up to ``job_slots`` strict jobs (distinct titles) run concurrently; one
    auxiliary metadata/health/subtitle task may run beside them. Exclusive
    holders (orphan cleanup, tests) exclude every slot, preserving the old
    single-lock guarantee for torrent removal.
    """

    def __init__(self, job_slots):
        self._cond = threading.Condition(threading.Lock())
        self.job_slots = max(1, int(job_slots))
        self._jobs = 0
        self._aux = 0
        self._exclusive = False

    def _idle(self):
        return not self._exclusive and not self._jobs and not self._aux

    def acquire(self, blocking=True, timeout=-1):
        with self._cond:
            if blocking:
                ok = self._cond.wait_for(self._idle, None if timeout is None or timeout < 0 else timeout)
            else:
                ok = self._idle()
            if ok:
                self._exclusive = True
            return ok

    def release(self):
        with self._cond:
            if not self._exclusive:
                raise RuntimeError("release unlocked maintenance gate")
            self._exclusive = False
            self._cond.notify_all()

    def locked(self):
        with self._cond:
            return not self._idle()

    def __enter__(self):
        self.acquire()
        return self

    def __exit__(self, *exc):
        self.release()
        return False

    def try_job(self):
        with self._cond:
            if self._exclusive or self._jobs >= self.job_slots:
                return False
            self._jobs += 1
            return True

    def release_job(self):
        with self._cond:
            if self._jobs <= 0:
                raise RuntimeError("release of unheld maintenance job slot")
            self._jobs -= 1
            self._cond.notify_all()

    @contextlib.contextmanager
    def auxiliary(self, blocking=True):
        with self._cond:
            available = lambda: not self._exclusive and not self._aux
            ok = self._cond.wait_for(available) if blocking else available()
            if ok:
                self._aux += 1
        try:
            yield ok
        finally:
            if ok:
                with self._cond:
                    self._aux -= 1
                    self._cond.notify_all()


MAINTENANCE_LOCK = MaintenanceGate(JOB_WORKERS)
PLAYBACK_STATE = {"expires": 0, "active": True}
PLAYBACK_STATE_LOCK = threading.Lock()
GATEWAY_STATE = {"expires": 0, "metadataReady": False}
VIEWER_IDLE_SECONDS = 120
VIEWER_STATE = {"expires": 0, "needsData": True}
MAINTENANCE_ERRORS = (OSError, URLError, HTTPException, ValueError, KeyError)
STRICT_TV_MODE = os.getenv("STRICT_TV_MODE", "shadow")
STRICT_TV_CANARY_IDS = set(filter(None, os.getenv("STRICT_TV_CANARY_IDS", "").split(",")))
STRICT_STAGING_ROOT = os.getenv("STRICT_STAGING_ROOT", os.path.join(STRMROOT, "_staging"))
JF_STAGING_ROOT = os.getenv("JF_STAGING_ROOT", os.path.join(JF_STRM_ROOT, "_staging"))
STRICT_SETTINGS = {
    "seconds": float(os.getenv("STRICT_ATTEMPT_SECONDS", "480")),
    "bytes": int(os.getenv("STRICT_PROBE_BYTES", str(256 * 1024 ** 2))),
    "sampleBytes": int(os.getenv("STRICT_SAMPLE_BYTES", str(32 * 1024 ** 2))),
    "minSampleBytes": int(os.getenv("STRICT_MIN_SAMPLE_BYTES", str(8 * 1024 ** 2))),
    "minSampleSeconds": float(os.getenv("STRICT_SAMPLE_SECONDS", "2")),
    "windowSeconds": float(os.getenv("STRICT_WINDOW_SECONDS", "5")),
    "evidenceTTL": int(os.getenv("STRICT_EVIDENCE_TTL_SECONDS", "172800")),
    "speedEvidenceTTL": max(300, int(os.getenv("STRICT_SPEED_EVIDENCE_TTL_SECONDS", "86400"))),
    "warmBytes": int(os.getenv("STRICT_WARM_BYTES", str(136 * 1024 ** 2))),
    "warmSources": max(1, int(os.getenv("STRICT_WARM_SOURCES", "4"))),
    "seasonOrder": os.getenv("STRICT_SEASON_ORDER", "earliest").strip().lower(),
}
if STRICT_SETTINGS["seasonOrder"] not in ("earliest", "rotating"):
    raise ValueError("STRICT_SEASON_ORDER must be earliest or rotating")


def strict_mode(job):
    if job["id"] in STRICT_TV_CANARY_IDS or str(job.get("externalId")) in STRICT_TV_CANARY_IDS:
        return "strict"
    return STRICT_TV_MODE if STRICT_TV_MODE in ("strict", "shadow", "legacy") else "shadow"

TMDB_BASE = "https://api.themoviedb.org/3"
TMDB_IMG  = "https://image.tmdb.org/t/p/original"

def log(*a): print(*a, flush=True)

def jellyfin_headers():
    return {"Authorization": f"MediaBrowser Token={json.dumps(JF_KEY)}"}

def _req(url, method="GET", headers=None, data=None, timeout=15, *, deadline=None):
    if isinstance(data, (dict, list)):
        data = json.dumps(data).encode("utf-8")
        headers = {**(headers or {}), "Content-Type": "application/json"}
    req = Request(url, headers=headers or {}, data=data, method=method)
    budget = strict_pipeline.current_budget()

    def remaining_timeout(limit):
        if deadline is not None:
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                raise TimeoutError("control request deadline exceeded")
            limit = min(limit, remaining)
        return budget.timeout(limit) if budget else limit

    with urlopen(req, timeout=remaining_timeout(timeout)) as r:
        declared = r.headers.get("Content-Length")
        if declared and int(declared) > CONTROL_RESPONSE_MAX_BYTES:
            raise ValueError(f"control response exceeds {CONTROL_RESPONSE_MAX_BYTES} bytes: {urlparse(url).path}")
        # The reconciliation/maintenance threads have no attempt-local budget;
        # they must still never call an unbounded read() on a control response.
        with io.BytesIO() as body:
            received = 0
            while True:
                if budget or deadline is not None:
                    strict_pipeline.socket_timeout(r, remaining_timeout(5))
                chunk = r.read1(min(65536, CONTROL_RESPONSE_MAX_BYTES - received + 1))
                if budget or deadline is not None:
                    remaining_timeout(5)
                if not chunk:
                    return body.getvalue(), r.getcode()
                received += len(chunk)
                if received > CONTROL_RESPONSE_MAX_BYTES:
                    raise ValueError(f"control response exceeds {CONTROL_RESPONSE_MAX_BYTES} bytes: {urlparse(url).path}")
                body.write(chunk)

def http_get(url, headers=None, timeout=10, *, deadline=None):
    return _req(url, "GET", headers, None, timeout, deadline=deadline)
def http_post(url, data=None, headers=None, timeout=15):  return _req(url, "POST", headers, data, timeout)

def seerr_scan_recently_added():
    if not SEERR_URL or not SEERR_KEY:
        return
    try:
        http_post(
            f"{SEERR_URL}/api/v1/settings/jobs/jellyfin-recently-added-scan/run",
            headers={"X-Api-Key": SEERR_KEY},
            timeout=15,
        )
        log("seerr recently-added scan triggered")
    except Exception as e:
        log("seerr recently-added scan failed:", e)

def seerr_update_status(title, year, media_type, status, tvdb_id=None, tmdb_id=None):
    if not SEERR_URL or not SEERR_KEY:
        return False
    try:
        if not tmdb_id and media_type == "tv" and tvdb_id:
            found = tmdb_get(f"/find/{tvdb_id}", external_source="tvdb_id")
            results = (found or {}).get("tv_results") or []
            if results:
                tmdb_id = results[0].get("id")
        if not tmdb_id:
            params = {"query": title}
            if year:
                params["first_air_date_year" if media_type == "tv" else "year"] = year
            found = tmdb_get(f"/search/{media_type}", **params)
            results = (found or {}).get("results") or []
            if results:
                tmdb_id = results[0].get("id")
        if not tmdb_id:
            raise RuntimeError("TMDB media ID not found")

        raw, _ = http_get(
            f"{SEERR_URL}/api/v1/{media_type}/{tmdb_id}",
            headers={"X-Api-Key": SEERR_KEY},
            timeout=15,
        )
        media_id = ((json.loads(raw or b"{}") or {}).get("mediaInfo") or {}).get("id")
        if not media_id:
            # Titles added outside Seerr have no request to update.
            log("seerr has no media record for", title)
            return True
        http_post(
            f"{SEERR_URL}/api/v1/media/{media_id}/{status}",
            data={"is4k": False},
            headers={"X-Api-Key": SEERR_KEY},
            timeout=15,
        )
        log("seerr media status:", status, "for", title)
        return True
    except Exception as e:
        log("seerr media status update failed:", e)
        return False

def http_delete(url, headers=None, timeout=15):
    return _req(url, "DELETE", headers, None, timeout)

def _job_tmdb_id(job):
    if job.get("kind") == "movie":
        return job.get("tmdbId") or job.get("externalId")
    if job.get("tmdbId"):
        return job["tmdbId"]
    state = strict_pipeline.read_json(
        os.path.join(os.path.dirname(JOBS_DIR), "pipeline", job["id"] + ".json"))
    if state.get("tmdbId"):
        return state["tmdbId"]
    if job.get("externalId"):
        found = tmdb_get(f"/find/{job['externalId']}", external_source="tvdb_id")
        results = (found or {}).get("tv_results") or []
        if results:
            return results[0].get("id")
    return None

def seerr_delete_media(job):
    """Forget a user-deleted title in Seerr so it can be requested again.

    Returns True when Seerr no longer tracks the title (deleted or absent)."""
    if not SEERR_URL or not SEERR_KEY:
        log("seerr media delete skipped: Seerr not configured:", job["id"])
        return True
    media_type = "movie" if job.get("kind") == "movie" else "tv"
    headers = {"X-Api-Key": SEERR_KEY}
    tmdb_id = None
    try:
        tmdb_id = _job_tmdb_id(job)
        if not tmdb_id:
            log("seerr media delete deferred: TMDB id unknown:", job["id"], job.get("title"))
            return False
        raw, _ = http_get(f"{SEERR_URL}/api/v1/{media_type}/{tmdb_id}", headers=headers, timeout=15)
        media_id = ((json.loads(raw or b"{}") or {}).get("mediaInfo") or {}).get("id")
        if not media_id:
            log("seerr media delete: no Seerr media record:", media_type, tmdb_id, job.get("title"))
            return True
        http_delete(f"{SEERR_URL}/api/v1/media/{media_id}", headers=headers, timeout=15)
        log("seerr media deleted after user deletion:", media_type, tmdb_id, "media", media_id,
            job.get("title"))
        return True
    except HTTPError as e:
        if e.code == 404:
            log("seerr media delete: already absent:", media_type, tmdb_id, job.get("title"))
            return True
        log("seerr media delete failed:", media_type, tmdb_id, e)
    except Exception as e:
        log("seerr media delete failed:", media_type, tmdb_id, e)
    return False

def seerr_requested_seasons(tvdb_id):
    if not SEERR_URL or not SEERR_KEY or not tvdb_id:
        return []
    try:
        raw, _ = http_get(
            f"{SEERR_URL}/api/v1/request?"
            + urlencode({"take": 1000, "skip": 0, "sort": "added"}),
            headers={"X-Api-Key": SEERR_KEY},
            timeout=15,
        )
        seasons = set()
        for request in (json.loads(raw or b"{}") or {}).get("results") or []:
            media = request.get("media") or {}
            if str(media.get("tvdbId") or "") != str(tvdb_id):
                continue
            if request.get("status") not in (2, 5):
                continue
            seasons.update(
                int(season["seasonNumber"])
                for season in request.get("seasons") or []
                if season.get("seasonNumber") is not None
                and int(season["seasonNumber"]) >= 0
            )
        return sorted(seasons)
    except Exception as e:
        log("seerr requested-season lookup failed:", tvdb_id, e)
        return []

def jellyfin_request_media(requests):
    wanted = {
        ("Series" if media.get("mediaType") == "tv" else "Movie", str(media["tmdbId"]))
        for request in requests if request.get("status") in (2, 5)
        if (media := request.get("media") or {}).get("tmdbId")
        and media.get("mediaType") in ("tv", "movie")
    }
    if not wanted:
        return []
    matched, start = [], 0
    while True:
        raw, _ = http_get(f"{JF_URL}/Items?" + urlencode({
            "Recursive": "true", "IncludeItemTypes": "Series,Movie",
            "Fields": "ProviderIds,Path", "EnableImages": "false",
            "StartIndex": start, "Limit": 100,
        }), headers=jellyfin_headers(), timeout=30)
        page = json.loads(raw or b"{}")
        del raw
        rows = page.get("Items") or []
        for item in rows:
            provider = str((item.get("ProviderIds") or {}).get("Tmdb") or "")
            if (item.get("Type"), provider) in wanted:
                matched.append({key: item.get(key) for key in ("Id", "Type", "Path")}
                               | {"ProviderIds": {"Tmdb": provider}})
        start += len(rows)
        finished = not rows or start >= page.get("TotalRecordCount", 0)
        if rows:
            del item
        del rows, page
        if finished:
            return matched


def reconcile_seerr_availability():
    if not SEERR_URL or not SEERR_KEY:
        return
    seerr_headers = {"X-Api-Key": SEERR_KEY}
    jf_headers = jellyfin_headers()
    cursor_path = os.path.join(os.path.dirname(JOBS_DIR), "reconcile-cursor.json")
    cursor = int(strict_pipeline.read_json(cursor_path).get("cursor", 0))
    raw, _ = http_get(
        f"{SEERR_URL}/api/v1/request?"
        + urlencode({"take": 100, "skip": cursor, "sort": "added"}),
        headers=seerr_headers,
        timeout=30,
    )
    requests = (json.loads(raw or b"{}") or {}).get("results") or []
    del raw
    retry_partial_downloads(requests)
    jellyfin_items = jellyfin_request_media(requests)
    jellyfin_by_tmdb = {
        (item.get("Type"), str((item.get("ProviderIds") or {}).get("Tmdb"))): item
        for item in jellyfin_items
        if (item.get("ProviderIds") or {}).get("Tmdb")
    }
    strict_index_cache = {}

    for request in requests:
        if request.get("status") not in (2, 5):
            continue
        if strict_pipeline.reconcile_request(
                sys.modules[__name__], request, jellyfin_items, strict_index_cache):
            continue
        media = request.get("media") or {}
        media_type = media.get("mediaType")
        tmdb_id = media.get("tmdbId")
        media_id = media.get("id")
        if media_type not in ("movie", "tv") or not tmdb_id or not media_id:
            continue
        item_type = "Series" if media_type == "tv" else "Movie"
        jellyfin_item = jellyfin_by_tmdb.get((item_type, str(tmdb_id)))
        if not jellyfin_item:
            continue

        details = tmdb_get(f"/{media_type}/{tmdb_id}") or {}
        title = details.get("name") or details.get("title") or f"TMDB {tmdb_id}"
        desired_status = "available"
        available_seasons = []
        request_seasons_incomplete = False
        if media_type == "tv":
            wanted_seasons = {
                int(season["seasonNumber"])
                for season in request.get("seasons") or []
                if season.get("seasonNumber") is not None
            }
            if any(season > 0 for season in wanted_seasons):
                wanted_seasons.discard(0)
            request_seasons_incomplete = any(
                int(season.get("seasonNumber", -1)) in wanted_seasons
                and season.get("status") != 5
                for season in request.get("seasons") or []
            )
            available_seasons = [
                {"seasonNumber": season}
                for season in sorted(wanted_seasons)
            ]
            if not wanted_seasons:
                continue
            expected = {
                int(season["season_number"]): int(season["episode_count"])
                for season in details.get("seasons") or []
                if season.get("season_number") is not None
                and season.get("episode_count")
            }
            raw, _ = http_get(
                f"{JF_URL}/Shows/{jellyfin_item['Id']}/Episodes?"
                + urlencode({
                    "UserId": JF_USER_ID,
                    "Fields": "ProviderIds",
                    "Limit": 10000,
                }),
                headers=jf_headers,
                timeout=30,
            )
            present = {}
            for episode in (json.loads(raw or b"{}") or {}).get("Items") or []:
                season_number = episode.get("ParentIndexNumber")
                if season_number is not None:
                    season_number = int(season_number)
                    present[season_number] = present.get(season_number, 0) + 1
            complete = all(
                expected.get(season, 0) > 0
                and present.get(season, 0) >= expected[season]
                for season in wanted_seasons
            )
            if not complete:
                if not any(present.get(season, 0) for season in wanted_seasons):
                    continue
                desired_status = "partial"

        is_4k = bool(request.get("is4k"))
        current_status = media.get("status4k" if is_4k else "status")
        desired_value = 5 if desired_status == "available" else 4
        if (
            (current_status == desired_value or current_status == 5)
            and not (desired_status == "available" and request_seasons_incomplete)
        ):
            continue
        payload = {"is4k": is_4k}
        if desired_status == "available" and available_seasons:
            payload["seasons"] = available_seasons
        http_post(
            f"{SEERR_URL}/api/v1/media/{media_id}/{desired_status}",
            data=payload,
            headers=seerr_headers,
            timeout=15,
        )
        log(
            "seerr reconciliation:",
            title,
            "download" if is_4k else "stream",
            current_status,
            "->",
            desired_status,
        )
    strict_pipeline.atomic_json(cursor_path, {"cursor": cursor + len(requests) if len(requests) == 100 else 0})

def _partial_download_candidates(server_id, series, episodes, wanted, queue, state, now):
    if not series.get("monitored"):
        return []
    series_id = series["id"]
    queued = {item.get("episodeId") for item in queue if item.get("seriesId") == series_id}
    if None in queued or 0 in queued:
        return []
    monitored = {s["seasonNumber"] for s in series.get("seasons", []) if s.get("monitored")}
    candidates = []
    for season in set(wanted) & monitored:
        season_episodes = [e for e in episodes if e.get("seasonNumber") == season]
        if not any(e.get("hasFile") for e in season_episodes):
            continue
        key = f"{server_id}:{series_id}:{season}"
        previous = state.get("seasons", {}).get(key, {})
        if previous and now < previous.get("lastSearch", 0) + 21600:
            continue
        missing = []
        for episode in season_episodes:
            if (episode.get("hasFile") or not episode.get("monitored")
                    or episode["id"] in queued or not episode.get("airDateUtc")):
                continue
            aired = datetime.fromisoformat(episode["airDateUtc"].replace("Z", "+00:00"))
            if aired.tzinfo is None:
                raise ValueError("Sonarr episode air date has no timezone")
            if aired.timestamp() <= now:
                missing.append(episode)
        if missing:
            searched = previous.get("episodes", {})
            missing.sort(key=lambda e: (searched.get(str(e["id"]), 0), e["episodeNumber"]))
            candidates.append({
                "key": key, "seriesId": series_id, "season": season,
                "lastSearch": previous.get("lastSearch", 0),
                "episodeIds": [e["id"] for e in missing[:6]],
            })
    return candidates


def retry_partial_downloads(requests):
    """Retry native Sonarr requests, never convert downloads into STRM jobs."""
    wanted_requests = [
        r for r in requests if r.get("status") in (2, 5)
        and r.get("serverId") is not None
        and (r.get("media") or {}).get("mediaType") == "tv"
        and (r.get("media") or {}).get("tvdbId")
    ]
    if not SONARR_PARTIAL_RETRY_ENABLED or not wanted_requests:
        return
    with DOWNLOAD_RETRY_LOCK:
        path = os.path.join(os.path.dirname(JOBS_DIR), "download-retry.json")
        state = strict_pipeline.read_json(path)
        now = time.time()
        if now < state.get("nextCheck", 0):
            return
        # Persist the short admission lease before a possibly ambiguous control POST.
        state["nextCheck"] = now + 300
        strict_pipeline.atomic_json(path, state)
        try:
            disk = os.statvfs(STRMROOT)
            if disk.f_bavail * disk.f_frsize < JF_METADATA_MIN_FREE_BYTES + JF_METADATA_WARM_RESERVE_BYTES:
                raise ValueError("download retry deferred: media filesystem below free-space reserve")
            raw, _ = http_get(SEERR_URL + "/api/v1/settings/sonarr",
                              headers={"X-Api-Key": SEERR_KEY}, timeout=15)
            candidates = []
            clients = {}
            for server in json.loads(raw):
                server_id = server["id"]
                scoped = [r for r in wanted_requests if r["serverId"] == server_id]
                root = server.get("activeDirectory") or ""
                if not scoped or not root or strict_pipeline.contained(root, SPOOF_ROOT_TV):
                    continue
                base = (("https" if server.get("useSsl") else "http") + "://"
                        + server["hostname"] + ":" + str(server["port"])
                        + (server.get("baseUrl") or "").rstrip("/") + "/api/v3/")
                headers = {"X-Api-Key": server["apiKey"]}

                def get(endpoint):
                    body, code = http_get(base + endpoint, headers=headers, timeout=20)
                    if code != 200:
                        raise ValueError(f"Sonarr recovery unexpected HTTP {code}")
                    return json.loads(body)

                commands = get("command")
                if any(c.get("status") in ("queued", "started")
                       and (c.get("name", "").endswith("Search") or c.get("name") == "RssSync")
                       for c in commands):
                    log("download partial retry waiting for active Sonarr search:", server_id)
                    continue
                queue = []
                for page in range(1, 11):
                    result = get(f"queue?page={page}&pageSize=100&includeUnknownSeriesItems=true")
                    queue.extend(result["records"])
                    if len(queue) >= result["totalRecords"]:
                        break
                else:
                    raise ValueError("Sonarr download queue exceeds bounded recovery inventory")
                scopes = {}
                for request in scoped:
                    tvdb_id = int(request["media"]["tvdbId"])
                    scopes.setdefault(tvdb_id, set()).update(
                        int(s["seasonNumber"]) for s in request.get("seasons", [])
                    )
                for series in get("series"):
                    if series.get("tvdbId") not in scopes or not series.get("monitored"):
                        continue
                    episodes = get("episode?seriesId=" + str(series["id"]))
                    candidates.extend(_partial_download_candidates(
                        server_id, series, episodes, scopes[series["tvdbId"]], queue, state, now))
                clients[server_id] = (base, headers)
            candidates.sort(key=lambda c: (c["season"] == 0, c["lastSearch"], c["key"]))
            if candidates:
                selected = candidates[0]
                server_id = int(selected["key"].split(":")[0])
                base, headers = clients[server_id]
                body, code = http_post(base + "command", headers=headers, timeout=20,
                                      data={"name": "EpisodeSearch", "episodeIds": selected["episodeIds"]})
                command = json.loads(body)
                if code not in (200, 201) or not command.get("id") or command.get("status") not in (
                        "queued", "started", "completed"):
                    raise ValueError("Sonarr did not accept bounded missing-episode search")
                previous = state.setdefault("seasons", {}).get(selected["key"], {})
                searched = previous.get("episodes", {})
                searched.update({str(e): now for e in selected["episodeIds"]})
                state["seasons"][selected["key"]] = {
                    **selected, "lastSearch": now, "episodes": searched, "commandId": command["id"],
                }
                state["nextCheck"] = now + 3600
                log("download partial retry accepted:", selected["key"],
                    "episodes", selected["episodeIds"], "Sonarr command", command["id"])
            state.pop("lastError", None)
            strict_pipeline.atomic_json(path, state)
        except (OSError, HTTPException, ValueError, KeyError, TypeError) as error:
            state["lastError"] = f"{type(error).__name__}: {error}"
            strict_pipeline.atomic_json(path, state)
            log("download partial retry deferred:", state["lastError"])


def seerr_reconcile_worker():
    time.sleep(20)
    while True:
        try:
            reconcile_seerr_availability()
        except Exception as e:
            log("seerr reconciliation failed:", e)
        time.sleep(max(60, SEERR_RECONCILE_SECONDS))

# ----- TMDB (backs Radarr/Sonarr /movie(series)/lookup so Boxarr can match box office) -----
def tmdb_get(path, *, require_available=False, **params):
    if not TMDB_KEY:
        if require_available:
            raise strict_pipeline.DependencyUnavailable("TMDB API key unavailable")
        return None
    params["api_key"] = TMDB_KEY
    url = f"{TMDB_BASE}{path}?{urlencode(params)}"
    try:
        body, code = http_get(url, timeout=12)
        if code != 200:
            raise strict_pipeline.DependencyUnavailable(f"TMDB unexpected response: HTTP {code}")
        result = json.loads(body)
        if require_available and not isinstance(result, dict):
            raise ValueError("TMDB response is not an object")
        return result
    except strict_pipeline.BudgetStopped:
        raise
    except HTTPError as error:
        log("tmdb_get error:", path, "HTTP", error.code)
        if require_available:
            if error.code == 429 or error.code >= 500:
                raise strict_pipeline.DependencyUnavailable(
                    f"TMDB dependency unavailable: HTTP {error.code}") from error
            raise strict_pipeline.Deferred(f"TMDB rejected metadata request: HTTP {error.code}") from error
    except (OSError, HTTPException, ValueError, strict_pipeline.DependencyUnavailable) as error:
        log("tmdb_get error:", path, type(error).__name__)
        if require_available:
            raise strict_pipeline.DependencyUnavailable(
                f"TMDB dependency unavailable: {type(error).__name__}") from error
    return None

def _tmdb_to_radarr(m, app="radarr"):
    date  = m.get("release_date") or m.get("first_air_date") or ""
    year  = int(date[:4]) if date[:4].isdigit() else 0
    title = m.get("title") or m.get("name") or ""
    orig  = m.get("original_title") or m.get("original_name") or title
    tid   = m.get("id") or 0
    imgs  = []
    if m.get("poster_path"):   imgs.append({"coverType":"poster","remoteUrl":TMDB_IMG+m["poster_path"]})
    if m.get("backdrop_path"): imgs.append({"coverType":"fanart","remoteUrl":TMDB_IMG+m["backdrop_path"]})
    obj = {
        "title": title, "originalTitle": orig, "sortTitle": title.lower(),
        "year": year, "tmdbId": tid, "titleSlug": str(tid),
        "overview": m.get("overview") or "", "images": imgs,
        "status": "released", "monitored": False, "hasFile": False, "isAvailable": True,
        "qualityProfileId": 1, "added": "0001-01-01T00:00:00Z",
        "runtime": m.get("runtime") or 0, "genres": [],
        "ratings": {"tmdb": {"value": m.get("vote_average") or 0, "votes": m.get("vote_count") or 0}},
        "remotePoster": (TMDB_IMG+m["poster_path"]) if m.get("poster_path") else None,
        "rootFolderPath": SPOOF_ROOT_TV if app=="sonarr" else SPOOF_ROOT_MOVIE,
    }
    if app == "sonarr":
        obj["tvdbId"] = 0
        ns = m.get("number_of_seasons") or 0
        seasons = []
        if m.get("seasons"):
            for s in m["seasons"]:
                sn = s.get("season_number", 0)
                seasons.append({"seasonNumber": sn, "monitored": sn != 0})
        elif ns:
            seasons = [{"seasonNumber": i, "monitored": True} for i in range(1, ns + 1)]
        obj["seasons"] = seasons
        ended = (m.get("status") == "Ended")
        obj["status"] = "ended" if ended else "continuing"
        obj["ended"]  = ended
    return obj

def tmdb_lookup(term, app="radarr"):
    term = (term or "").strip()
    kind = "tv" if app == "sonarr" else "movie"
    # External-id lookups (Jellyseerr/Sonarr use tvdb:, Jellyseerr/Radarr use tmdb:, some use imdb:)
    m = re.match(r'^(tmdb|tvdb|imdb):\s*(.+)$', term, re.I)
    if m:
        src, idv = m.group(1).lower(), m.group(2).strip()
        if src == "tmdb":
            obj = tmdb_get(f"/{kind}/{idv}")
            return [_tmdb_to_radarr(obj, app)] if obj else []
        ext = "tvdb_id" if src == "tvdb" else "imdb_id"
        res = tmdb_get(f"/find/{idv}", external_source=ext)
        arr = (res or {}).get("tv_results" if kind == "tv" else "movie_results") or []
        out = []
        for x in arr[:5]:
            det = tmdb_get(f"/{kind}/{x.get('id')}") if kind == "tv" else x  # enrich TV w/ seasons
            o = _tmdb_to_radarr(det or x, app)
            if src == "tvdb": o["tvdbId"] = int(idv) if idv.isdigit() else 0
            if src == "imdb": o["imdbId"] = idv
            out.append(o)
        return out
    # Plain text search (Boxarr box-office titles)
    yr = None
    mo = re.search(r'\b(19|20)\d{2}\b', term)
    if mo: yr = mo.group(0)
    q = re.sub(r'\s*\(?(19|20)\d{2}\)?\s*$', '', term).strip() or term
    params = {"query": q}
    if yr: params["year" if kind == "movie" else "first_air_date_year"] = yr
    res = tmdb_get(f"/search/{kind}", **params)
    return [_tmdb_to_radarr(m, app) for m in (res or {}).get("results", [])[:20]]

def safe_name(s): return re.sub(r'[\\/:*?"<>|]+', "_", (s or "").strip())

def resolve_link(link, timeout=5, _redirects=0):
    """Return a torrserver-addable link. Real magnets pass through. Prowlarr http
    'download' URLs that 302 to a magnet are resolved to that magnet; otherwise the
    http URL (a real .torrent) is returned for torrserver to fetch itself."""
    if not link or not isinstance(link, str): return None
    budget = strict_pipeline.current_budget()
    if budget:
        timeout = budget.timeout(timeout)
    if _redirects > 5:
        log("Prowlarr link exceeded redirect bound")
        return None
    if link.startswith("magnet:"): return link
    if not link.startswith("http"): return None
    parsed = urlparse(link)
    if parsed.hostname in ("127.0.0.1", "localhost") and parsed.port == 9696:
        link = f"{PROWLARR}{parsed.path}"
        if parsed.query:
            link += f"?{parsed.query}"
    from urllib.request import build_opener, HTTPRedirectHandler
    class _NoRedirect(HTTPRedirectHandler):
        def redirect_request(self, req, fp, code, msg, headers, newurl):
            return None
    try:
        response = build_opener(_NoRedirect).open(
            Request(link, headers={"X-Api-Key": PKEY}), timeout=timeout
        )
        content_type = response.headers.get("Content-Type", "").lower()
        disposition = response.headers.get("Content-Disposition", "").lower()
        response.close()
        if "bittorrent" in content_type or ".torrent" in disposition:
            return link
        return None
    except HTTPError as e:
        location = e.headers.get("Location", "")
        if location.startswith("magnet:"):
            return location
        if location.startswith(("http://", "https://")):
            return resolve_link(location, timeout, _redirects + 1)
    except Exception:
        return None

RELEASE_LINK_WAIT = 30
RELEASE_LINK_SHORT_WAIT = 8
# Page lookups share the tracker's one-request-per-two-seconds allowance with every
# search. The rest are looked up by the title's next attempts, a few at a time.
RELEASE_LINKS_PER_SEARCH = 3
RELEASE_LINK_POOL = ThreadPoolExecutor(max_workers=1, thread_name_prefix="release-page")
RELEASE_LINK_LOCK = threading.Lock()
RELEASE_LINKS = {}

def background_link(item, may_start):
    """Return a remembered link, a running lookup, or None."""
    key = item.get("guid") or item.get("downloadUrl")
    urls = [item[k] for k in ("magnetUrl", "downloadUrl", "guid")
            if isinstance(item.get(k), str) and item[k].startswith("http")]
    if not isinstance(key, str) or not urls:
        return None

    def lookup():
        for url in urls:
            link = resolve_link(url, timeout=45)
            if link:
                return link
        return None

    with RELEASE_LINK_LOCK:
        known = RELEASE_LINKS.get(key)
        if known and known[1].done():
            link = None if known[1].exception() else known[1].result()
            if link or time.monotonic() - known[0] < 1800:
                return link
            known = None
        if known:
            return known[1]
        if not may_start:
            return None
        while len(RELEASE_LINKS) >= 5000:
            RELEASE_LINKS.pop(next(iter(RELEASE_LINKS)))
        future = RELEASE_LINK_POOL.submit(lookup)
        RELEASE_LINKS[key] = (time.monotonic(), future)
        return future

def _available_prowlarr_indexers(media_type):
    indexers = PROWLARR_INDEXERS_TV if media_type == "tv" else PROWLARR_INDEXERS_MOVIE
    now = time.time()
    if PROWLARR_INDEXER_CACHE["expires"] > now:
        healthy = PROWLARR_INDEXER_CACHE[media_type]
        return [item for item in indexers if item in healthy] if indexers else healthy
    headers = {"X-Api-Key": PKEY}
    raw_indexers, _ = http_get(f"{PROWLARR}/api/v1/indexer", headers=headers, timeout=15)
    raw_status, _ = http_get(f"{PROWLARR}/api/v1/indexerstatus", headers=headers, timeout=15)
    statuses, configured = json.loads(raw_status), json.loads(raw_indexers)
    if not isinstance(statuses, list) or not isinstance(configured, list):
        raise ValueError("Prowlarr indexer health response must be a list")
    unavailable = set()
    expires = now + 300
    for status in statuses:
        if not isinstance(status, dict):
            raise ValueError("Prowlarr indexer status must be an object")
        indexer_id = status.get("indexerId")
        if type(indexer_id) is not int or indexer_id <= 0:
            raise ValueError("Prowlarr indexer status has an invalid indexer ID")
        disabled_until = status.get("disabledTill")
        if not disabled_until:
            continue
        try:
            if not isinstance(disabled_until, str):
                raise ValueError("invalid backoff date")
            parsed = datetime.fromisoformat(disabled_until.replace("Z", "+00:00"))
            if parsed.tzinfo is None:
                raise ValueError("backoff date lacks timezone")
            if parsed.timestamp() > now:
                unavailable.add(indexer_id)
                expires = min(expires, parsed.timestamp())
        except (TypeError, ValueError):
            log("prowlarr malformed indexer backoff; excluding indexer", indexer_id)
            unavailable.add(indexer_id)
            continue
    capable = {"movie": [], "tv": []}
    for indexer in configured:
        if not isinstance(indexer, dict):
            raise ValueError("Prowlarr indexer definition must be an object")
        indexer_id = int(indexer.get("id") or 0)
        if not indexer.get("enable") or not indexer_id or indexer_id in unavailable:
            continue
        capabilities = indexer.get("capabilities")
        if not isinstance(capabilities, dict):
            raise ValueError("Prowlarr indexer capabilities must be an object")
        categories = capabilities.get("categories") or []
        if not isinstance(categories, list) or any(not isinstance(c, dict) for c in categories):
            raise ValueError("Prowlarr indexer categories must be a list of objects")
        category_ids = {int(category.get("id") or 0) for category in categories}
        if any(2000 <= category_id < 3000 for category_id in category_ids):
            capable["movie"].append(indexer_id)
        if any(5000 <= category_id < 6000 for category_id in category_ids):
            capable["tv"].append(indexer_id)
    PROWLARR_INDEXER_CACHE.update(capable)
    PROWLARR_INDEXER_CACHE["expires"] = expires
    healthy = capable[media_type]
    return [item for item in indexers if item in healthy] if indexers else healthy

def _torrent_candidate_key(value):
    parsed = urlparse(value)
    if parsed.scheme != "magnet":
        return value
    hashes = set()
    for topic in parse_qs(parsed.query).get("xt", []):
        if not topic.lower().startswith("urn:btih:"):
            continue
        hash_ = topic[9:]
        if re.fullmatch(r"[a-fA-F0-9]{40}", hash_):
            hashes.add(hash_.lower())
        elif re.fullmatch(r"[a-zA-Z2-7]{32}", hash_):
            hashes.add(base64.b32decode(hash_, casefold=True).hex())
        else:
            return value
    return ("btih", next(iter(hashes))) if len(hashes) == 1 else value


def _search_prowlarr_indexers(query, media_type, indexer_ids, *, timeout=None):
    timeout = PROWLARR_SEARCH_TIMEOUT if timeout is None else timeout
    params = {
        "query": query,
        "type": media_type,
        "limit": 50,
        "indexerIds": indexer_ids,
    }
    url = f"{PROWLARR}/api/v1/search?{urlencode(params, doseq=True)}"
    raw, _ = http_get(
        url,
        headers={"X-Api-Key": PKEY},
        timeout=timeout,
        deadline=time.monotonic() + timeout,
    )
    items = json.loads(raw)
    if not isinstance(items, list) or any(not isinstance(item, dict) for item in items):
        raise ValueError("Prowlarr search response must be a list of releases")
    return items

def find_episode_streams(imdb_id, season, episode):
    """Torrents that Stremio-style add-ons list for one episode; None if none answered."""
    found, answered = {}, False
    for base in STREAM_FINDERS:
        url = f"{base}/stream/series/{imdb_id}:{int(season)}:{int(episode)}.json"
        with STREAM_FINDER_LOCK:
            now = time.time()
            cached = STREAM_FINDER_CACHE.get(url)
            if cached and cached[0] > now:
                streams = cached[1]
            elif STREAM_FINDER_PAUSED.get(base, 0) > now:
                continue
            else:
                strict_pipeline.checked_sleep(max(0, STREAM_FINDER_STATE["last"] + STREAM_FINDER_INTERVAL - now))
                STREAM_FINDER_STATE["last"] = time.time()
                try:
                    raw, _ = http_get(url, headers={"User-Agent": STREAM_FINDER_AGENT}, timeout=30)
                    streams = _finder_streams(json.loads(raw))
                except strict_pipeline.BudgetStopped:
                    raise
                except (OSError, HTTPException, ValueError, TypeError, AttributeError) as error:
                    STREAM_FINDER_PAUSED[base] = time.time() + STREAM_FINDER_PAUSE_SECONDS
                    # The address can carry a private add-on configuration.
                    log("stream finder paused:", urlparse(base).hostname, getattr(error, "code", type(error).__name__))
                    continue
                if len(STREAM_FINDER_CACHE) >= 2000:
                    STREAM_FINDER_CACHE.clear()
                STREAM_FINDER_CACHE[url] = (time.time() + 6 * 3600, streams)
        answered = True
        for stream in streams:
            if stream["hash"] not in found or found[stream["hash"]]["seeders"] < stream["seeders"]:
                found[stream["hash"]] = stream
    return list(found.values()) if answered else None

def _finder_streams(answer):
    streams = []
    for item in (answer.get("streams") or [])[:200]:
        hash_ = str(item.get("infoHash") or "").lower()
        lines = [line.strip() for line in str(item.get("title") or item.get("description") or "").split("\n")]
        seeders = re.search("\U0001F464\\s*(\\d+)", "\n".join(lines))
        seeders = int(seeders[1]) if seeders else 0
        file = str((item.get("behaviorHints") or {}).get("filename") or "").rsplit("/", 1)[-1]
        name = lines[0]
        if not re.fullmatch(r"[0-9a-f]{40}", hash_) or not name or not seeders:
            continue
        if not file:
            # Single-file torrents are often named without an extension; the
            # torrent's own file list decides later whether it is a video.
            file = name if name.lower().endswith(MEDIA_EXT + STREAM_FINDER_NOT_VIDEO) else name + ".mkv"
        trackers = [value[8:] for value in item.get("sources") or []
                    if isinstance(value, str) and re.match(r"tracker:(?:udp|https?)://", value)][:8]
        streams.append({
            "hash": hash_, "name": name, "seeders": seeders,
            "path": file if file.rsplit(".", 1)[0] == name.rsplit(".", 1)[0] else f"{name}/{file}",
            "link": "magnet:?xt=urn:btih:" + hash_ + "&" + urlencode(
                [("dn", name)] + [("tr", tracker) for tracker in trackers]),
        })
    return streams

def search_prowlarr_candidates(query, media_type, limit=8, *, series=None, quality_tier=0,
                               focus=None):
    if not strict_pipeline.valid_quality_tier(quality_tier):
        raise ValueError("invalid release quality tier")
    cache_key = (media_type, query.casefold(), strict_pipeline.digest(series) if series else None,
                 strict_pipeline.MIN_RELEASE_HEIGHT if series is not None else None, quality_tier,
                 focus.key if focus else None)
    query_text = re.sub(r"[^a-z0-9]+", " ", strict_pipeline.ascii_fold(query).lower())
    release_year = next(iter(re.findall(r"\b(?:19|20)\d{2}\b", query_text)), None)
    season_matches = list(re.finditer(
        r"\b(?:s0*(\d{1,3})(?:e0*(\d{1,4}))?|season\s*0*(\d{1,3}))\b", query_text))
    season_match = season_matches[-1] if season_matches else None
    season_number = int(season_match.group(1) or season_match.group(3)) if season_match else None
    episode_number = int(season_match.group(2)) if season_match and season_match.group(2) else None
    absolute_number = None
    if series is not None and series.get("absoluteNumbering") and season_number is None:
        try:
            absolute_number = int(strict_pipeline.absolute_match(query)[1])
        except strict_pipeline.Deferred:
            pass
    ignored = {"a", "an", "and", "the", "of", "s"}
    title_query = (query_text[:season_match.start()] + " " + query_text[season_match.end():]
                   if season_match else query_text)
    required_words = [
        word for word in title_query.split()
        if word not in ignored
        and not re.fullmatch(r"(?:19|20)\d{2}", word)
        and not re.fullmatch(r"s0*\d{1,3}(?:e0*\d{1,4})?", word)
        and not (absolute_number is not None and word.isdigit() and int(word) == absolute_number)
    ]

    def matches_request(item):
        try:
            strict_pipeline.require_release_quality(str(item.get("title") or ""), quality_tier)
        except strict_pipeline.Deferred:
            return False
        if series is not None:
            try:
                if not strict_pipeline.matches_series_release(str(item.get("title") or ""), series):
                    return False
            except strict_pipeline.Deferred:
                return False
        release = re.sub(r"[^a-z0-9]+", " ", strict_pipeline.ascii_fold(str(item.get("title", ""))).lower())
        if not release or not all(word in release.split() for word in required_words):
            return False
        if release_year and re.search(r"\b(?:19|20)\d{2}\b", release):
            if release_year not in release.split():
                return False
        if season_number is not None:
            if not re.search(rf"\bs0*{season_number}(?:e\d+)*\b", release) and \
               not re.search(rf"\bseason\s*0*{season_number}\b", release) and \
               not re.search(rf"\b0*{season_number}x\d+\b", release):
                return False
        if episode_number is not None:
            numbered = list(strict_pipeline.EPISODE.finditer(str(item.get("title") or "")))
            if numbered:
                try:
                    joined = strict_pipeline.joined_episodes(str(item["title"]))
                    if joined:
                        if joined[0] != season_number or episode_number not in joined[1]:
                            return False
                    elif strict_pipeline.identity(str(item["title"])) != (season_number, episode_number):
                        return False
                except strict_pipeline.Deferred:
                    return False
        if absolute_number is not None:
            try:
                if int(strict_pipeline.absolute_match(str(item.get("title") or ""))[1]) != absolute_number:
                    return False
            except strict_pipeline.Deferred:
                return False
        return True

    def release_score(item):
        release = re.sub(r"[^a-z0-9]+", " ", str(item.get("title", "")).lower())
        season_pack = bool(
            season_number is not None
            and (re.search(rf"\bs0*{season_number}\b", release)
                 or re.search(rf"\bseason\s*0*{season_number}\b", release))
            and not strict_pipeline.EPISODE.search(str(item.get("title") or ""))
        )
        seeders = max(0, int(item.get("seeders") or 0))
        weighted = seeders * (1000 + release_language_bonus(item.get("title", "")))
        title = str(item.get("title") or "")
        quality_class = strict_pipeline.release_quality_class(title)
        heights = list(map(int, strict_pipeline.RELEASE_HEIGHT.findall(title)))
        height = min(heights) if heights else 0
        quality = 3 if height == 1080 else 2 if height > 1080 else 1
        # Fallback tiers never outrank a labelled HD release.
        preferred_shape = (bool(strict_pipeline.EPISODE.search(title))
                           if episode_number is not None else season_pack)
        return (seeders > 0, preferred_shape, -quality_class, quality, weighted,
                seeders, item.get("size", 0))

    with PROWLARR_SEARCH_LOCK:
        cached = PROWLARR_RESULT_CACHE.get(cache_key)
        if cached and cached["expires"] > time.time():
            if focus:
                focus.skipped += cached.get("skipped", 0)
            return cached["candidates"][:limit]
        try:
            indexers = _available_prowlarr_indexers(media_type)
        except strict_pipeline.BudgetStopped:
            raise
        except (OSError, HTTPException, ValueError, TypeError, KeyError) as e:
            log("prowlarr indexer discovery failed:", type(e).__name__)
            if series is not None:
                raise strict_pipeline.DependencyUnavailable("Prowlarr indexer health unavailable") from e
            return None
        if not indexers:
            log("prowlarr has no healthy", media_type, "indexers")
            if series is not None:
                raise strict_pipeline.DependencyUnavailable("Prowlarr configured indexers unavailable or in backoff")
            return None
        with PROWLARR_PACE_LOCK:
            now = time.time()
            wait_seconds = max(0, PROWLARR_SEARCH_INTERVAL - (now - PROWLARR_SEARCH_STATE["last"]))
            PROWLARR_SEARCH_STATE["last"] = now + wait_seconds
        if wait_seconds > 0:
            strict_pipeline.checked_sleep(wait_seconds)
        deadline = time.monotonic() + PROWLARR_SEARCH_TIMEOUT
        complete = True
        items, result_count, retained_bytes = [], 0, 0
        fields = ("title", "seeders", "size", "magnetUrl", "guid", "downloadUrl", "infoHash")

        def provider(indexer):
            # Each provider gets the whole shared deadline concurrently; serial
            # slicing gave slow-but-healthy trackers ~10 s and lost their results.
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                raise TimeoutError("Prowlarr logical search deadline reached")
            batch = _search_prowlarr_indexers(query, media_type, [indexer], timeout=remaining)
            # Filter inside the worker so full provider payloads are never retained.
            return len(batch), [{key: item[key] for key in fields if key in item}
                                for item in batch if matches_request(item)]

        pool = ThreadPoolExecutor(max_workers=len(indexers), thread_name_prefix="prowlarr-search")
        try:
            pending = [(indexer, pool.submit(provider, indexer)) for indexer in indexers]
            for position, (indexer, future) in enumerate(pending):
                budget = strict_pipeline.current_budget()
                while not future.done():
                    if budget:
                        budget.check()
                    remaining = deadline - time.monotonic()
                    if remaining <= 0:
                        break
                    wait_futures([future], timeout=min(remaining, 1))
                if not future.done():
                    complete = False
                    log("prowlarr logical search deadline reached:", media_type, position, "of", len(indexers))
                    # Other providers ran concurrently and may already have results.
                    continue
                try:
                    count, matches = future.result()
                except strict_pipeline.BudgetStopped:
                    raise
                except (OSError, HTTPException, ValueError, TypeError) as e:
                    complete = False
                    if isinstance(e, HTTPError):
                        # Prowlarr may have started a backoff since the last health snapshot.
                        PROWLARR_INDEXER_CACHE["expires"] = 0
                    log("prowlarr provider search failed:", indexer, type(e).__name__)
                    continue
                result_count += count
                for compact in matches:
                    size = len(json.dumps(compact, separators=(",", ":")).encode())
                    if retained_bytes + size > CONTROL_RESPONSE_MAX_BYTES:
                        complete = False
                        continue
                    retained_bytes += size
                    items.append(compact)
                matches = None
        finally:
            pool.shutdown(wait=False, cancel_futures=True)
        if not complete:
            log("prowlarr partial search:", media_type, len(items), "matching releases retained")
    if series is not None:
        log("prowlarr strict series filter:", series["tmdbId"], len(items), "of", result_count, "results")
    skipped = 0
    if focus:
        wanted = [item for item in items if not focus.skips(item)]
        skipped = len(items) - len(wanted)
        focus.skipped += skipped
        items = wanted
    items.sort(key=release_score, reverse=True)
    candidates = []
    candidate_keys = set()

    def add_candidate(value):
        if not value:
            return
        key = _torrent_candidate_key(value)
        if key not in candidate_keys:
            candidate_keys.add(key)
            candidates.append(value)

    def direct_magnet(item):
        return next((item[k] for k in ("magnetUrl", "guid", "downloadUrl")
                     if isinstance(item.get(k), str) and item[k].startswith("magnet:")), None)

    def resolved_link(item):
        for k in ("magnetUrl", "downloadUrl", "guid"):
            v = item.get(k)
            link = resolve_link(v) if isinstance(v, str) and v.startswith("http") else None
            if link:
                return link
        return None

    # Trackers that publish the torrent ID resolve at once. The others need a page
    # fetch that Prowlarr spaces out, so those run in the background and are kept.
    release_name = lambda item: re.sub(r"[^a-z0-9]+", "", str(item.get("title") or "").lower())
    published = {release_name(it) for it in items if it.get("infoHash") or direct_magnet(it)}
    items = [it for it in items if it.get("infoHash") or direct_magnet(it)
             or release_name(it) not in published]
    found, slow, ready = [], [], set()
    for start in range(0, len(items), 8):
        if len(ready) >= 8:
            break
        batch = items[start:start + 8]
        links = [direct_magnet(it) for it in batch]
        quick = [i for i, link in enumerate(links) if link is None and batch[i].get("infoHash")]
        if quick:
            budget = strict_pipeline.current_budget()
            if budget:
                budget.check()
            with ThreadPoolExecutor(max_workers=8, thread_name_prefix="release-link") as pool:
                for i, link in zip(quick, pool.map(lambda i: resolved_link(batch[i]), quick)):
                    links[i] = link
        for item, link in zip(batch, links):
            if link is None and not item.get("infoHash"):
                link = background_link(item, len(slow) < RELEASE_LINKS_PER_SEARCH)
                if isinstance(link, Future):
                    slow.append(link)
            found.append(link)
            if isinstance(link, str):
                ready.add(_torrent_candidate_key(link))
    enough = 3 if series is not None else 8
    # A late link is remembered, so a search that already has a source need not wait for it.
    deadline = time.monotonic() + (RELEASE_LINK_SHORT_WAIT if ready else RELEASE_LINK_WAIT)
    while any(not f.done() for f in slow) and time.monotonic() < deadline:
        if len(ready | {_torrent_candidate_key(f.result()) for f in slow
                        if f.done() and f.result()}) >= enough:
            break
        strict_pipeline.checked_sleep(.25)
    for link in found:
        if isinstance(link, Future):
            if not link.done():
                complete = False
                continue
            link = link.result()
        if len(candidates) < 8:
            add_candidate(link)
    if not candidates and not complete:
        if series is not None:
            raise strict_pipeline.DependencyUnavailable(
                "Prowlarr search incomplete; retry without rejecting sources")
        return None
    if complete:
        PROWLARR_RESULT_CACHE[cache_key] = {
            "skipped": skipped,
            "candidates": candidates,
            "expires": time.time() + (PROWLARR_RESULT_CACHE_SECONDS if candidates else 60),
        }
    return candidates[:limit]

def search_prowlarr(query, media_type):
    candidates = search_prowlarr_candidates(query, media_type, limit=1)
    return candidates[0] if candidates else None

def normalize_stream_url(url):
    if PUB_TORR and url.startswith(("http://", "https://")) and not hls_sources.is_hls_url(url):
        try:
            from urllib.parse import urlparse
            u = urlparse(url); base = f"{u.scheme}://{u.netloc}"
            return url.replace(base, PUB_TORR, 1)
        except Exception: pass
    return url

def request_startup_cache(url):
    """Queue a gateway prefix warm and report whether it is already complete."""
    public_url = normalize_stream_url(url)
    try:
        req = Request(public_url, headers={"X-STRM-Warm": "required"}, method="HEAD")
        with urlopen(req, timeout=20) as response:
            return response.headers.get("X-STRM-Cache") == "prefix"
    except Exception:
        # The gateway queues the warm before proxying a cold HEAD, so a client-side
        # timeout does not mean the cache fill was lost.
        return False

def enqueue_startup_cache(url):
    """Queue a bounded background prefix warm without waiting for origin bytes."""
    public_url = normalize_stream_url(url)
    budget = strict_pipeline.current_budget()
    try:
        req = Request(public_url, headers={"X-STRM-Warm": "enqueue"}, method="HEAD")
        with urlopen(req, timeout=budget.timeout(20) if budget else 20) as response:
            if budget:
                budget.check()
            return response.getcode() in (200, 202)
    except strict_pipeline.BudgetStopped:
        raise
    except Exception as e:
        log("startup prefix enqueue failed:", public_url, e)
        return False

def wait_for_startup_cache(url, cancelled=None):
    deadline = time.monotonic() + STARTUP_CACHE_WAIT_SECONDS
    while True:
        if cancelled and cancelled():
            log("startup preparation yielded to an already validated alternative")
            return False
        if request_startup_cache(url):
            log("startup prefix cached:", normalize_stream_url(url))
            return True
        if time.monotonic() >= deadline:
            log("startup prefix cache timed out:", normalize_stream_url(url))
            return False
        time.sleep(STARTUP_CACHE_POLL_SECONDS)

# Only ever stream real media containers; never .exe/.iso/.bat/etc.
MEDIA_EXT = (".mp4",".mkv",".avi",".mov",".m4v",".ts",".wmv",".flv",".webm",
             ".mpg",".mpeg",".m2ts",".vob",".ogv",".3gp")

def torrserver_add(link):
    with TORRENT_LIFECYCLE_LOCK:
        return _torrserver_add(link)

def _torrserver_add(link):
    link_key = hashlib.sha256(link.encode("utf-8")).hexdigest()
    with FAILED_TORRENT_LOCK:
        retry_at = float(FAILED_TORRENT_LINKS.get(link_key) or 0)
        if retry_at > time.time():
            log("torrserver add skipped recently failed candidate")
            return None
        FAILED_TORRENT_LINKS.pop(link_key, None)
    try:
        raw,_ = http_post(f"{TORR}/torrents",
                          data={
                              "action":"add",
                              "link":link,
                              "category":TORR_MANAGED_CATEGORY,
                              "save_to_db":True,
                          }, timeout=TORR_ADD_TIMEOUT)
        hash_ = (json.loads(raw or b"{}") or {}).get("hash")
        if hash_:
            with FAILED_TORRENT_LOCK:
                FAILED_TORRENT_LINKS.pop(link_key, None)
            with ACTIVE_TORRENT_LOCK:
                hash_ = hash_.lower()
                ACTIVE_TORRENT_HASHES[hash_] = ACTIVE_TORRENT_HASHES.get(hash_, 0) + 1
        return hash_
    except Exception as e:
        with FAILED_TORRENT_LOCK:
            # Transient control-plane failures do not condemn this torrent.
            # Job backoff still bounds retries; only invalid-input responses
            # enter the per-candidate blacklist.
            if isinstance(e, HTTPError) and e.code in (400, 422):
                FAILED_TORRENT_LINKS[link_key] = time.time() + FAILED_TORRENT_BACKOFF_SECONDS
            else:
                FAILED_TORRENT_LINKS.pop(link_key, None)
        log("torrserver add failed:", e); return None

def torrserver_release(hash_):
    if not hash_:
        return
    with ACTIVE_TORRENT_LOCK:
        hash_ = hash_.lower()
        remaining = ACTIVE_TORRENT_HASHES.get(hash_, 0) - 1
        if remaining > 0:
            ACTIVE_TORRENT_HASHES[hash_] = remaining
        else:
            ACTIVE_TORRENT_HASHES.pop(hash_, None)

def torrent_control_timeout(maximum):
    budget = strict_pipeline.current_budget()
    return budget.timeout(maximum) if budget else maximum

def torrent_catalog_objects(response, budget):
    phase, depth, quoted, escaped = "start", 0, False, False
    record = bytearray()
    received, count = 0, 0
    while True:
        budget.check()
        strict_pipeline.socket_timeout(response, budget.timeout(5))
        chunk = response.read1(65536)
        budget.check()
        if not chunk:
            if phase != "end":
                raise ValueError("truncated torrent catalog")
            return
        received += len(chunk)
        if received > 256 * 1024 ** 2:
            raise ValueError("torrent catalog exceeds 256 MiB streaming limit")
        for byte in chunk:
            if depth:
                record.append(byte)
                if len(record) > CONTROL_RESPONSE_MAX_BYTES:
                    raise ValueError("torrent catalog item exceeds control item limit")
                if quoted:
                    if escaped:
                        escaped = False
                    elif byte == 92:
                        escaped = True
                    elif byte == 34:
                        quoted = False
                elif byte == 34:
                    quoted = True
                elif byte in (123, 91):
                    depth += 1
                elif byte in (125, 93):
                    depth -= 1
                    if not depth:
                        item = json.loads(record)
                        record.clear()
                        count += 1
                        if count > 100000:
                            raise ValueError("torrent catalog exceeds 100000 items")
                        yield item
                        del item
                        phase = "delimiter"
                continue
            if byte in (9, 10, 13, 32):
                continue
            if phase == "start" and byte == 91:
                phase = "first"
            elif phase in ("first", "value") and byte == 123:
                record.append(byte)
                depth = 1
            elif phase in ("first", "delimiter") and byte == 93:
                phase = "end"
            elif phase == "delimiter" and byte == 44:
                phase = "value"
            else:
                raise ValueError("invalid torrent catalog array framing")

def torrserver_list(timeout=15):
    budget = strict_pipeline.current_budget() or strict_pipeline.Budget(seconds=timeout)
    request = Request(f"{TORR}/torrents", data=b'{"action":"list"}',
                      headers={"Content-Type": "application/json"}, method="POST")
    compact = []
    with urlopen(request, timeout=budget.timeout(timeout)) as response:
        for item in torrent_catalog_objects(response, budget):
            hash_ = item.get("hash")
            if not isinstance(hash_, str) or not re.fullmatch(r"[0-9a-fA-F]{40}|[0-9a-fA-F]{64}", hash_):
                raise ValueError("invalid torrent catalog hash")
            category = item.get("category") or ""
            if not isinstance(category, str) or len(category) > 256:
                raise ValueError("invalid torrent catalog category")
            timestamp = float(item.get("timestamp") or 0)
            if not math.isfinite(timestamp) or timestamp < 0:
                raise ValueError("invalid torrent catalog timestamp")
            compact.append({"hash": hash_, "category": category, "timestamp": timestamp})
    return compact

CACHE_PIN_GRACE_SECONDS = 3 * 86400

def cache_pins():
    """Saved starts that waiting work still needs, as (torrent hashes, file keys).

    Holding a torrent in TorrServer costs little, so every candidate stays there;
    its saved start is large and is worth keeping only while a check of that file
    is recent or its season is being published.
    """
    budget = strict_pipeline.current_budget()
    now, hashes, keys = time.time(), set(), set()
    # HLS sources own no torrent, so they pin nothing.
    key = lambda source: f"{source['hash']}-{source['index']}"
    torrent_entries = lambda journal: [entry for entry in journal.get("entries", {}).values()
                                       if entry["source"].get("kind") != "hls"]
    pipeline_root = os.path.join(os.path.dirname(JOBS_DIR), "pipeline")
    for job in list_jobs("tv"):
        if budget:
            budget.check()
        state = strict_pipeline.read_json(os.path.join(pipeline_root, job["id"] + ".json"))
        hashes.update(hash_ for hash_, expiry in state.get("warmLeases", {}).items()
                      if float(expiry) > now)
        if job.get("status") == "cancelled":
            continue
        evidence = state.get("evidence", {})
        for season in state.get("seasons", {}).values():
            journal = season.get("journal") or {}
            if journal.get("phase") in ("prepared", "publishing"):
                keys.update(key(entry["source"]) for entry in torrent_entries(journal))
            ownership = season.get("candidateOwnership") or (
                "retired" if journal.get("phase") == "committed" or job.get("status") == "fulfilled" else "active")
            if ownership != "active":
                continue
            for candidate in season.get("candidates", []):
                for source in candidate.get("sources", {}).values():
                    checked = evidence.get(source.get("revision"))
                    if checked and float(checked.get("expires") or 0) + CACHE_PIN_GRACE_SECONDS > now:
                        keys.add(key(source))
    with ACTIVE_TORRENT_LOCK:
        hashes.update(ACTIVE_TORRENT_HASHES)
    return hashes, keys

def referenced_torrent_hashes():
    budget = strict_pipeline.current_budget()
    hashes = set()
    pattern = re.compile(r"(?:[?&]link=)([0-9a-fA-F]{40})(?:[&#]|$)")
    staging = os.path.realpath(STRICT_STAGING_ROOT)
    for root, directories, files in os.walk(STRMROOT):
        if budget:
            budget.check()
        directories[:] = [name for name in directories
                          if os.path.realpath(os.path.join(root, name)) != staging]
        for name in files:
            if budget:
                budget.check()
            if not name.endswith(".strm"):
                continue
            try:
                with open(os.path.join(root, name), encoding="utf-8") as handle:
                    match = pattern.search(handle.read().strip())
                if match:
                    hashes.add(match.group(1).lower())
            except OSError:
                continue
    pipeline_root = os.path.join(os.path.dirname(JOBS_DIR), "pipeline")
    for job in list_jobs("tv"):
        if budget:
            budget.check()
        state = strict_pipeline.read_json(os.path.join(pipeline_root, job["id"] + ".json"))
        now = time.time()
        # A warm can outlive its request or candidate after cancellation/rotation.
        # Expired cooling leases are safe to release only when the gateway is
        # idle, which is checked separately immediately before every removal.
        hashes.update(hash_ for hash_, expiry in state.get("warmLeases", {}).items()
                      if float(expiry) > now)
        for season in state.get("seasons", {}).values():
            candidates = season.get("candidates", [])
            journal = season.get("journal") or {}
            sources = [source for candidate in candidates for source in candidate.get("sources", {}).values()]
            sources += [entry["source"] for entry in journal.get("entries", {}).values()
                        if entry["source"].get("kind") != "hls"]
            # Infer the last warm submission, not the last unrelated state save.
            # Otherwise monitoring another season would renew retired losers.
            last_warm = state.get("nextWarm", 0) - STARTUP_CACHE_WAIT_SECONDS
            if ("warmLeases" not in state
                    and last_warm + TORR_ORPHAN_GRACE_SECONDS > now):
                hashes.update(source["hash"] for source in sources
                              if source.get("revision") == state.get("lastWarmRevision"))
            if job.get("status") != "cancelled":
                # Current candidates/journals are work ownership, not proof of
                # readiness. Replacement/cancellation retires them; neither a
                # discovery refresh nor expired evidence retires pending work.
                ownership = season.get("candidateOwnership")
                if ownership is None:
                    # Old checkpoints have no explicit retirement marker.
                    ownership = ("retired" if journal.get("phase") == "committed"
                                 or job.get("status") == "fulfilled" else "active")
                if ownership == "active":
                    hashes.update(candidate["hash"] for candidate in candidates)
                    hashes.update(strict_pipeline.pending_metadata_hashes(season))
                if journal.get("phase") in ("prepared", "publishing"):
                    hashes.update(entry["source"]["hash"] for entry in journal.get("entries", {}).values()
                                  if entry["source"].get("kind") != "hls")
    if budget:
        budget.check()
    return hashes

def torrent_cleanup_idle():
    """Do not race external gateway warmers, including across worker restarts."""
    if maintenance_deferred():
        return False
    try:
        raw, _ = http_get(f"{PUB_TORR}/healthz", timeout=torrent_control_timeout(10))
        torrent_control_timeout(10)
        state = json.loads(raw)
        if not isinstance(state, dict):
            log("torrserver cleanup deferred: invalid gateway maintenance state")
            return False
        queued = state.get("maintenanceQueued")
        # An unknown/old gateway must not silently authorize destructive cleanup.
        return (type(queued) is int and queued == 0
                and state.get("maintenanceActive", False) is False)
    except (OSError, ValueError, TypeError) as error:
        log("torrserver cleanup deferred: gateway maintenance state unavailable:", error)
        return False

def torrserver_remove_if_orphan(hash_, reason):
    if not TORRENT_LIFECYCLE_LOCK.acquire(blocking=False):
        log("torrserver cleanup deferred: lifecycle operation in progress")
        return False
    try:
        return _torrserver_remove_if_orphan(hash_, reason)
    finally:
        TORRENT_LIFECYCLE_LOCK.release()

def _torrserver_remove_if_orphan(hash_, reason):
    if not hash_:
        return False
    hash_ = hash_.lower()
    with ACTIVE_TORRENT_LOCK:
        if hash_ in ACTIVE_TORRENT_HASHES:
            return False
    if hash_ in referenced_torrent_hashes():
        return False
    try:
        raw,_ = http_post(f"{TORR}/torrents",
                          data={"action":"get","hash":hash_}, timeout=torrent_control_timeout(15))
        torrent_control_timeout(15)
        torrent = json.loads(raw or b"{}") or {}
        if torrent.get("category") != TORR_MANAGED_CATEGORY:
            return False
        if not torrent_cleanup_idle():
            return False
        # Metadata/gateway lookups may have blocked while references appeared.
        with ACTIVE_TORRENT_LOCK:
            if hash_ in ACTIVE_TORRENT_HASHES:
                return False
        if hash_ in referenced_torrent_hashes():
            return False
        http_post(f"{TORR}/torrents",
                  data={"action":"rem","hash":hash_}, timeout=torrent_control_timeout(15))
        torrent_control_timeout(15)
        log("torrserver removed orphan:", hash_, reason)
        return True
    except strict_pipeline.BudgetStopped:
        raise
    except HTTPError as e:
        if e.code != 404:
            log("torrserver orphan removal failed:", hash_, e)
    except Exception as e:
        log("torrserver orphan removal failed:", hash_, e)
    return False

def cleanup_torrserver_orphans():
    if not MAINTENANCE_LOCK.acquire(blocking=False):
        return
    previous_budget = strict_pipeline.current_budget()
    strict_pipeline.LOCAL.budget = strict_pipeline.Budget(seconds=30)
    try:
        if torrent_cleanup_idle():
            _cleanup_torrserver_orphans()
    except strict_pipeline.BudgetStopped as error:
        log("torrserver cleanup deferred:", error)
    finally:
        strict_pipeline.LOCAL.budget = previous_budget
        MAINTENANCE_LOCK.release()

def _cleanup_torrserver_orphans():
    referenced = referenced_torrent_hashes()
    with ACTIVE_TORRENT_LOCK:
        active = set(ACTIVE_TORRENT_HASHES)
    now = time.time()
    removed = 0
    for torrent in torrserver_list():
        torrent_control_timeout(15)
        if removed >= 8:
            break
        hash_ = str(torrent.get("hash") or "").lower()
        if not hash_ or hash_ in referenced or hash_ in active:
            continue
        if torrent.get("category") != TORR_MANAGED_CATEGORY:
            continue
        age = now - float(torrent.get("timestamp") or now)
        if age < TORR_ORPHAN_GRACE_SECONDS:
            continue
        if torrserver_remove_if_orphan(hash_, "periodic cleanup"):
            removed += 1
    if removed:
        log("torrserver cleanup removed", removed, "unreferenced torrents")

def prune_saved_torrents():
    """Drop long unused saved entries; unlike orphan cleanup, work may be running."""
    if playback_active():
        return None
    previous_budget = strict_pipeline.current_budget()
    strict_pipeline.LOCAL.budget = strict_pipeline.Budget(seconds=180)
    removed = 0
    try:
        cutoff = time.time() - TORR_SAVED_RETENTION_SECONDS
        old = sorted((item["timestamp"], item["hash"].lower()) for item in torrserver_list(timeout=90)
                     if item["category"] == TORR_MANAGED_CATEGORY and 0 < item["timestamp"] < cutoff)
        referenced, checked = set(), -1
        for _, hash_ in old:
            if removed >= TORR_SAVED_PRUNE_BATCH:
                break
            # Re-read often, so work that started meanwhile is protected.
            if removed % 10 == 0 and checked != removed:
                referenced, checked = referenced_torrent_hashes(), removed
                if not referenced or playback_active():
                    break
            if hash_ in referenced or not TORRENT_LIFECYCLE_LOCK.acquire(blocking=False):
                continue
            try:
                with ACTIVE_TORRENT_LOCK:
                    if hash_ in ACTIVE_TORRENT_HASHES:
                        continue
                http_post(f"{TORR}/torrents", data={"action": "rem", "hash": hash_},
                          timeout=torrent_control_timeout(15))
                removed += 1
            finally:
                TORRENT_LIFECYCLE_LOCK.release()
    except strict_pipeline.BudgetStopped as error:
        log("saved torrent pruning stopped early:", error)
    finally:
        strict_pipeline.LOCAL.budget = previous_budget
        if removed:
            log("saved torrent pruning removed", removed, "entries unused for 14 days")
    return removed

def torrserver_cleanup_worker():
    next_prune = time.monotonic() + 600
    while True:
        if time.monotonic() >= next_prune:
            next_prune = time.monotonic() + 3600
            try:
                if prune_saved_torrents() is None:
                    next_prune = 0
            except Exception as e:
                log("saved torrent pruning failed:", e)
        try:
            cleanup_torrserver_orphans()
        except Exception as e:
            log("torrserver cleanup worker failed:", e)
        time.sleep(TORR_CLEANUP_INTERVAL_SECONDS)

def torrserver_files(h, tries=20, delay=4):
    # Add/get can return before GotInfo. Saved same-hash data may already
    # contain the exact list; it does not establish current streaming readiness.
    for attempt in range(tries):
        try:
            raw,_ = http_post(f"{TORR}/torrents",
                              data={"action":"get","hash":h}, timeout=15)
            fs, origin = strict_pipeline.torrent_file_metadata(json.loads(raw or b"{}"), h)
            if fs:
                log("torrserver file metadata:", h, origin, len(fs), "files; mapping only")
                return fs
        except strict_pipeline.BudgetStopped:
            raise
        except strict_pipeline.Deferred as error:
            log("torrserver file metadata rejected:", h, error)
            if strict_pipeline.current_budget():
                raise
            return []
        except Exception as e:
            log("torrserver get failed:", e)
        if attempt + 1 < tries:
            strict_pipeline.checked_sleep(delay)
    return []

def pick_media_file(files):
    vids = [f for f in files if str(f.get("path","")).lower().endswith(MEDIA_EXT)]
    if not vids: return None
    vids.sort(key=lambda f: f.get("length",0), reverse=True)  # biggest video = the feature
    return vids[0]

def _probe_stream_range(url, start, size, label, min_mibps):
    started = time.monotonic()
    try:
        req = Request(url, headers={"Range": f"bytes={start}-{start + size - 1}"})
        with urlopen(req, timeout=TORR_STREAM_PROBE_TIMEOUT) as response:
            first = response.read1(min(65536, size))
            first_byte_seconds = time.monotonic() - started
            received = len(first)
            while received < size and time.monotonic() - started < TORR_STREAM_PROBE_TIMEOUT:
                chunk = response.read1(min(262144, size - received))
                if not chunk:
                    break
                received += len(chunk)
            elapsed = max(time.monotonic() - started, 0.001)
            speed_mibps = received / 1048576 / elapsed
            valid_status = (
                response.getcode() == 206
                and response.headers.get("Content-Range", "").startswith(f"bytes {start}-")
                if start > 0
                else response.getcode() in (200, 206)
            )
            if not valid_status or received < size:
                log("torrserver", label, "probe returned insufficient media bytes",
                    response.getcode(), received)
                return False, first_byte_seconds, speed_mibps
            if first_byte_seconds > TORR_STREAM_MAX_START_SECONDS:
                log("torrserver", label, "probe rejected slow startup:",
                    round(first_byte_seconds, 2), "seconds")
                return False, first_byte_seconds, speed_mibps
            if speed_mibps < min_mibps:
                log("torrserver", label, "probe rejected slow source:",
                    round(speed_mibps, 2), "MiB/s")
                return False, first_byte_seconds, speed_mibps
            log("torrserver", label, "probe accepted:", round(first_byte_seconds, 2),
                "seconds startup,", round(speed_mibps, 2), "MiB/s")
        return True, first_byte_seconds, speed_mibps
    except Exception as e:
        log("torrserver", label, "probe failed:", e)
        return False, None, None

def probe_stream(url, total_length=None, expected_duration_seconds=7200):
    """Require fast startup plus sustained reads beyond the permanent prefix."""
    required_mibps = TORR_STREAM_MIN_MIBPS
    if total_length and expected_duration_seconds:
        playback_mibps = int(total_length) / 1048576 / expected_duration_seconds
        required_mibps = max(
            TORR_STREAM_MIN_MIBPS,
            playback_mibps * TORR_STREAM_SPEED_FACTOR,
        )
    log("torrserver required sustained speed:", round(required_mibps, 2), "MiB/s")
    ok, _, _ = _probe_stream_range(
        url, 0, TORR_STREAM_PROBE_BYTES, "opening", required_mibps
    )
    if not ok:
        return False
    if total_length:
        total_length = int(total_length)
        mid_size = min(TORR_STREAM_MID_PROBE_BYTES, total_length)
        latest_mid_start = total_length - mid_size
        mid_start = min(TORR_STREAM_MID_PROBE_OFFSET, latest_mid_start)
        if mid_start >= TORR_STREAM_PROBE_BYTES:
            ok, _, _ = _probe_stream_range(
                url, mid_start, mid_size, "post-prefix", required_mibps
            )
            if not ok:
                return False
        if total_length > TORR_STREAM_TAIL_PROBE_BYTES:
            ok, _, _ = _probe_stream_range(
                url,
                total_length - TORR_STREAM_TAIL_PROBE_BYTES,
                TORR_STREAM_TAIL_PROBE_BYTES,
                "tail",
                TORR_STREAM_TAIL_MIN_MIBPS,
            )
            if not ok:
                return False
    return True

def torrserver_stream(link, alternative=None):
    h = torrserver_add(link)
    if not h: return None
    keep = False
    try:
        f = pick_media_file(torrserver_files(h))
        if not f:
            log("no media file in torrent", h)
            return None
        try:
            strict_pipeline.require_release_quality(str(f.get("path", "")))
        except strict_pipeline.Deferred as error:
            log("candidate media quality rejected:", h, str(error))
            return None
        fname = os.path.basename(str(f.get("path","video")))
        url = f"{TORR}/stream/{quote_plus(fname)}?link={h}&index={f.get('id')}&play"
        if alternative and alternative():
            return None
        if not probe_stream(url, f.get("length")):
            return None
        ready = (wait_for_startup_cache(url, cancelled=alternative) if alternative
                 else wait_for_startup_cache(url))
        if not ready:
            return None
        keep = True
        return normalize_stream_url(url)
    finally:
        torrserver_release(h)
        if not keep:
            torrserver_remove_if_orphan(h, "candidate validation failed")

def first_title(path):
    # Jellyfin ignores targeted updates in a library that was empty at its last scan.
    library = os.path.relpath(path, STRMROOT).split(os.sep)[0]
    entries = os.listdir(os.path.join(STRMROOT, library))
    return sum(not name.startswith(".") for name in entries) == 1

def jf_refresh(paths):
    if not (JF_URL and JF_KEY and paths):
        return False
    updates = []
    for path in paths:
        relative = os.path.relpath(path, STRMROOT)
        updates.append({
            "Path": os.path.join(JF_STRM_ROOT, relative),
            "UpdateType": "Created",
        })
    try:
        _, code = http_post(
            f"{JF_URL}/Library/Media/Updated",
            data={"Updates": updates},
            headers=jellyfin_headers(),
            timeout=15,
        )
        refreshed = code == 204
        if refreshed:
            _jf_invalidate_strm_targets(paths)
            enqueue_jf_metadata(paths)
            if any(first_title(path) for path in paths):
                http_post(f"{JF_URL}/Library/Refresh", data={},
                          headers=jellyfin_headers(), timeout=15)
        return refreshed
    except Exception as e:
        log("Jellyfin targeted refresh failed:", e)
        return False

def _jf_refresh_item(item_id, *, force_source=False):
    _, code = http_post(
        f"{JF_URL}/Items/{quote_plus(item_id)}/Refresh?"
        + urlencode({
            "MetadataRefreshMode": "FullRefresh" if force_source else "ValidationOnly",
            "ImageRefreshMode": "ValidationOnly", "ReplaceAllMetadata": "false",
        }),
        headers=jellyfin_headers(), timeout=15,
    )
    if code != 204:
        raise ValueError(f"Jellyfin item refresh rejected: {item_id} ({code})")

def jf_subtitle_refresh(paths):
    for path in paths:
        jellyfin_path = os.path.join(JF_STRM_ROOT, os.path.relpath(path, STRMROOT))
        item = _jf_item_for_path(jellyfin_path)
        if not item:
            if not os.path.isfile(path):
                continue
            log("Jellyfin subtitle refresh waiting for indexed item:", jellyfin_path)
            return False
        _jf_refresh_item(item["Id"])
    return True

SUBTITLES = SubtitleCompanion(
    STRMROOT, TORR, jf_subtitle_refresh,
    languages=tuple(language.strip() for language in
                    os.getenv("STRM_SUBTITLE_LANGUAGES", "eng").split(",") if language.strip()),
    # Sleeping torrents need time to find peers, and a torrent's files never change.
    log=log, timeout=30, recheck_seconds=30 * 86400, queue_limit=8192,
)

def enqueue_strm_subtitles(path):
    try:
        with open(path, encoding="utf-8") as handle:
            if hls_sources.is_hls_url(handle.readline().strip()):
                return False  # the companion reads torrent files only
    except OSError:
        pass
    try:
        return SUBTITLES.enqueue(path)
    except SUBTITLE_ERRORS as error:
        log("STRM subtitle enqueue deferred:", path, error)
        return False

JF_METADATA_PATH = os.path.join(STRMROOT, ".strmbridge", "metadata-jobs.json")
JF_METADATA_STATE_PATH = os.path.join(STRMROOT, ".strmbridge", "metadata-state.json")
JF_METADATA_LOCK = threading.Lock()
JF_METADATA_WAKE = threading.Event()

def _read_jf_metadata_jobs():
    try:
        with open(JF_METADATA_PATH, encoding="utf-8") as handle:
            jobs = json.load(handle)
            if not isinstance(jobs, dict):
                raise ValueError("Jellyfin metadata queue must be an object")
            return jobs
    except FileNotFoundError:
        return {}

def _write_jf_metadata_jobs(jobs):
    strict_pipeline.atomic_json(JF_METADATA_PATH, jobs)

def enqueue_jf_metadata(paths, items=None, priority=0, force_analysis=False):
    items = items or {}
    with JF_METADATA_LOCK:
        jobs = _read_jf_metadata_jobs()
        for path in paths:
            try:
                with open(path, encoding="utf-8") as handle:
                    stream_url = handle.readline().strip()
            except OSError as e:
                log("Jellyfin metadata enqueue failed:", path, e)
                continue
            if hls_sources.is_hls_url(stream_url) and not JF_STRM_REPROBE:
                continue  # pre-analysis needs the torrent gateway; Jellyfin probes on play
            relative = os.path.relpath(path, STRMROOT)
            jellyfin_path = os.path.join(JF_STRM_ROOT, relative)
            key = hashlib.sha256(jellyfin_path.encode("utf-8")).hexdigest()[:20]
            existing = jobs.get(key)
            if existing and existing.get("streamUrl") == stream_url:
                existing["priority"] = min(existing.get("priority", 0), priority)
                existing["forceAnalysis"] = existing.get("forceAnalysis", False) or force_analysis
                if path in items:
                    existing["itemId"] = items[path]["Id"]
                continue
            jobs[key] = {
                "localPath": path,
                "jellyfinPath": jellyfin_path,
                "streamUrl": stream_url,
                "attempts": 0,
                "nextAttempt": time.time() + 5,
                "revision": time.time_ns(),
                "itemId": (items.get(path) or {}).get("Id"),
                "priority": priority,
                "forceAnalysis": priority == 0 or force_analysis,
            }
        _write_jf_metadata_jobs(jobs)
    JF_METADATA_WAKE.set()

def _jf_media_page(start=0, limit=100, recent=False, user_id=None, fields=None,
                   item_types="Movie,Episode"):
    params = {
        "Recursive": "true",
        "IncludeItemTypes": item_types,
        "Fields": fields or "Path,MediaStreams,MediaSources,ProviderIds,ProductionYear,SeriesName,SeriesId,ParentIndexNumber",
        "EnableImages": "false", "EnableUserData": "false",
        "StartIndex": start, "Limit": limit,
        "SortBy": "DateCreated,SortName", "SortOrder": "Descending",
    }
    if recent:
        params.update({
            "UserId": user_id or JF_USER_ID,
            "SortBy": "DatePlayed", "EnableUserData": "true",
        })
    raw, _ = http_get(
        f"{JF_URL}/Items?" + urlencode(params),
        headers=jellyfin_headers(),
        timeout=30,
    )
    return json.loads(raw)

def _jf_recent_media(limit=20):
    raw, _ = http_get(
        f"{JF_URL}/Users", headers=jellyfin_headers(), timeout=15,
    )
    users = sorted(
        (user for user in json.loads(raw)
         if not (user.get("Policy") or {}).get("IsDisabled") and user.get("LastActivityDate")),
        key=lambda user: user["LastActivityDate"], reverse=True,
    )
    items = {}
    for user in users[:5]:
        page = _jf_media_page(0, limit, recent=True, user_id=user["Id"])
        for item in page.get("Items") or []:
            if (item.get("UserData") or {}).get("LastPlayedDate"):
                items[item["Id"]] = item
    return sorted(
        items.values(), key=lambda item: item["UserData"]["LastPlayedDate"], reverse=True,
    )[:limit]

def _jf_item_by_id(item_id, jellyfin_path):
    try:
        raw, _ = http_get(
            f"{JF_URL}/Items?Ids={quote_plus(item_id)}&Fields=Path,ProviderIds,MediaStreams,MediaSources",
            headers=jellyfin_headers(), timeout=20,
        )
    except HTTPError as error:
        if error.code != 404:
            raise
        return None
    return next((item for item in json.loads(raw).get("Items") or []
                 if item.get("Path") == jellyfin_path), None)

def _jf_find_paths(wanted):
    """Yield full items for these paths. Scans paths only: full pages are 14 times larger."""
    wanted, start = set(wanted), 0
    while wanted:
        page = _jf_media_page(start, 250, fields="Path")
        items = page.get("Items") or []
        for found in items:
            path = found.get("Path")
            if path in wanted:
                wanted.discard(path)
                item = _jf_item_by_id(found["Id"], path)
                if item:
                    yield item
        start += len(items)
        if not items or start >= page.get("TotalRecordCount", 0):
            return

def _jf_item_for_path(jellyfin_path, item_id=None):
    item = _jf_item_by_id(item_id, jellyfin_path) if item_id else None
    return item or next(_jf_find_paths([jellyfin_path]), None)

def _jf_metadata_complete(item):
    return bool(item and int(item.get("RunTimeTicks") or 0) > 0
                and any(stream.get("Type") == "Video" for stream in item.get("MediaStreams") or []))

def _jf_source_matches(item, stream_url):
    def identity(url):
        query = parse_qs(urlparse(url).query)
        link = (query.get("link") or [""])[0].lower()
        index = (query.get("index") or [""])[0]
        return (link, index) if link and index else normalize_stream_url(url)
    expected = identity(stream_url)
    return any(identity(source.get("Path") or "") == expected
               for source in (item or {}).get("MediaSources") or [])

def _jf_invalidate_strm_targets(paths):
    wanted = {}
    for path in paths:
        with open(path, encoding="utf-8") as handle:
            wanted[os.path.join(JF_STRM_ROOT, os.path.relpath(path, STRMROOT))] = handle.readline().strip()
    for item in _jf_find_paths(wanted):
        if not _jf_source_matches(item, wanted[item["Path"]]):
            # Force the local STRM provider even if mtime appears unchanged.
            # The item-refresh API does not enable remote content probing.
            _jf_refresh_item(item["Id"], force_source=True)
            log("Jellyfin STRM target invalidated:", item["Path"])

def playback_active():
    with PLAYBACK_STATE_LOCK:
        if time.monotonic() < PLAYBACK_STATE["expires"]:
            return PLAYBACK_STATE["active"]
        try:
            raw, _ = http_get(
                f"{JF_URL}/Sessions", headers=jellyfin_headers(), timeout=10,
            )
            sessions = json.loads(raw)
            if not isinstance(sessions, list) or any(not isinstance(s, dict) for s in sessions):
                raise ValueError("invalid Jellyfin session response")
            now = time.monotonic()
            paused, active = {}, False
            for session in sessions:
                item = session.get("NowPlayingItem")
                if not item:
                    continue
                play = session.get("PlayState") or {}
                if not isinstance(play, dict):
                    raise ValueError("invalid Jellyfin playback state")
                sid, position = session.get("Id"), play.get("PositionTicks")
                if (play.get("IsPaused") is not True or not isinstance(sid, str) or not sid
                        or type(position) is not int or position < 0
                        or not isinstance(item, dict) or not item.get("Id")):
                    active = True
                    continue
                prior = PLAYBACK_STATE.get("paused", {}).get(sid, {})
                since = (prior["since"] if prior.get("position") == position
                         and prior.get("item") == item["Id"] else now)
                paused[sid] = {"since": since, "position": position, "item": item["Id"]}
                active |= now - since < 60
            PLAYBACK_STATE.update(paused=paused, known=True)
        except MAINTENANCE_ERRORS as error:
            log("Jellyfin session check failed; deferring maintenance:", error)
            PLAYBACK_STATE.update(paused={}, known=False)
            active = True
        PLAYBACK_STATE.update(expires=time.monotonic() + 10, active=active)
        return active

def viewer_needs_data():
    """Whether preparing requests now could slow down somebody watching.

    A player often holds its whole episode long before it ends, and library
    files never use the gateway. The gateway cancels preparation by itself as
    soon as a viewer reads again. Unknown sessions or gateways count as in use.
    """
    if not playback_active():
        return False
    if not PLAYBACK_STATE.get("known"):
        return True
    if HLS and HLS.viewer_active(VIEWER_IDLE_SECONDS):
        return True  # HLS reads bypass the gateway's viewer clock
    if time.monotonic() < VIEWER_STATE["expires"]:
        return VIEWER_STATE["needsData"]
    needs = True
    try:
        raw, _ = http_get(f"{PUB_TORR}/healthz", timeout=5)
        idle = json.loads(raw).get("viewerIdleSeconds")
        needs = type(idle) is not int or idle < VIEWER_IDLE_SECONDS
    except MAINTENANCE_ERRORS as error:
        log("gateway viewer check failed; deferring preparation:", error)
    VIEWER_STATE.update(expires=time.monotonic() + 5, needsData=needs)
    return needs

def maintenance_deferred():
    return foreground_jobs_pending() or playback_active()

def gateway_metadata_available():
    if time.monotonic() < GATEWAY_STATE["expires"]:
        return GATEWAY_STATE["metadataReady"]
    ready = False
    try:
        raw, _ = http_get(f"{PUB_TORR}/healthz", timeout=10)
        ready = "maintenanceQueued" in json.loads(raw)
        if not ready:
            log("Jellyfin metadata deferred: gateway lacks bounded maintenance support")
    except MAINTENANCE_ERRORS as error:
        log("Jellyfin metadata gateway capability check failed:", error)
    GATEWAY_STATE.update(expires=time.monotonic() + 30, metadataReady=ready)
    return ready

def _read_jf_metadata_state():
    try:
        with open(JF_METADATA_STATE_PATH, encoding="utf-8") as handle:
            state = json.load(handle)
            if not isinstance(state, dict):
                raise ValueError("Jellyfin metadata state must be an object")
            return state
    except FileNotFoundError:
        return {}

def _write_jf_metadata_state(state):
    strict_pipeline.atomic_json(JF_METADATA_STATE_PATH, state)

def _jf_audio_revision(stream_url):
    stream = stream_url.strip()
    if HLS and hls_sources.is_hls_url(stream):
        identity = urlparse(stream).path[len(hls_sources.PLAY_PATH):].split("/", 1)[0]
        candidate = HLS.store.candidate(identity)
        stream += "\n" + ((candidate or {}).get("fingerprint") or "")
    return hashlib.sha256(stream.encode()).hexdigest()

def _jf_needs_audio_reprobe(item, stream_url, state):
    if not JF_STRM_REPROBE:
        return False
    try:
        if "eng" in audio_policy.evidence(item.get("MediaStreams") or [])["languages"]:
            return False
    except audio_policy.AudioUnavailable:
        pass
    key = hashlib.sha256(item["Path"].encode()).hexdigest()[:20]
    checked = state.get("audioReprobes", {}).get(key, {})
    return checked.get("revision") != _jf_audio_revision(stream_url)

def discover_jf_metadata(state):
    with JF_METADATA_LOCK:
        capacity = max(0, JF_METADATA_QUEUE_LIMIT - len(_read_jf_metadata_jobs()))
    audio_only = not capacity
    if audio_only and not (PREFER_ENGLISH_AUDIO and HLS):
        return
    cursor = "movieAudioCursor" if audio_only else "cursor"
    start = int(state.get(cursor, 0))
    page = (_jf_media_page(start, JF_METADATA_PAGE_SIZE, item_types="Movie") if audio_only
            else _jf_media_page(start, min(JF_METADATA_PAGE_SIZE, capacity)))
    recent = [] if audio_only else _jf_recent_media(min(20, capacity))
    candidates = {}
    audio_candidates = set()
    recent_paths = {item.get("Path") for item in recent}
    for item in recent + (page.get("Items") or []):
        path = item.get("Path") or ""
        if not path.startswith(JF_STRM_ROOT + "/") or not path.endswith(".strm"):
            continue
        local_path = os.path.join(STRMROOT, os.path.relpath(path, JF_STRM_ROOT))
        if os.path.isfile(local_path):
            if not audio_only:
                enqueue_strm_subtitles(local_path)
            with open(local_path, encoding="utf-8") as handle:
                stream_url = handle.readline().strip()
            if item.get("Type") == "Movie" and _jf_source_matches(item, stream_url):
                enqueue_movie_audio_upgrade(item, local_path)
            if audio_only:
                continue
            if _jf_needs_audio_reprobe(item, stream_url, state):
                audio_candidates.add(local_path)
            if (not _jf_metadata_complete(item) or not _jf_source_matches(item, stream_url)
                    or local_path in audio_candidates):
                candidates[local_path] = item
    for path, item in list(candidates.items())[:capacity]:
        enqueue_jf_metadata([path], items={path: item},
                            priority=10 if item["Path"] in recent_paths else 100,
                            force_analysis=path in audio_candidates)
    consumed = len(page.get("Items") or [])
    state[cursor] = start + consumed
    if not consumed or state[cursor] >= page.get("TotalRecordCount", 0):
        state[cursor] = 0
    state["lastDiscovery"] = time.time()
    state["discovered"] = int(state.get("discovered", 0)) + min(len(candidates), capacity)
    _write_jf_metadata_state(state)
    log("Jellyfin movie audio discovery:" if audio_only else "Jellyfin legacy metadata discovery:",
        consumed if audio_only else min(len(candidates), capacity), "candidates; cursor", state[cursor])

def _jf_cache_ready(stream_url):
    request = Request(
        normalize_stream_url(stream_url),
        headers={"X-STRM-No-Read-Ahead": "true", "X-STRM-Cache-Only": "true"},
        method="HEAD",
    )
    with urlopen(request, timeout=20) as response:
        return response.headers.get("X-STRM-Metadata-Ready") == "true"

def inspect_source_audio(source, *, timeout=15, check=lambda: None):
    return audio_policy.inspect_cached(normalize_stream_url(source["url"]), timeout=timeout, check=check)

def _jf_reprobe(item, stream_url, timeout):
    revision = hashlib.sha256(stream_url.strip().encode()).hexdigest()
    raw, code = http_post(
        f"{JF_URL}/StrmMediaInfo/{quote_plus(item['Id'])}/Refresh",
        data={"SourceRevision": revision}, headers=jellyfin_headers(), timeout=timeout)
    result = json.loads(raw or b"{}")
    if code != 200 or (result.get("SourceRevision") or result.get("sourceRevision")) != revision:
        raise ValueError("STRM reprobe did not confirm the current source revision")
    refreshed = _jf_item_by_id(item["Id"], item["Path"])
    return _jf_metadata_complete(refreshed) and _jf_source_matches(refreshed, stream_url)

def _jf_analyze_item(item, stream_url):
    if hls_sources.is_hls_url(stream_url):
        return JF_STRM_REPROBE and _jf_reprobe(item, stream_url, JF_METADATA_TIMEOUT)
    prepare = Request(
        normalize_stream_url(stream_url),
        headers={"X-STRM-Analysis": "prepare"},
        method="HEAD",
    )
    with urlopen(prepare, timeout=20) as response:
        token = response.headers.get("X-STRM-Analysis-Token")
        ttl_header = response.headers.get("X-STRM-Analysis-TTL")
    if not token:
        raise ValueError("Range-cache gateway did not supply an analysis lease")
    started = time.monotonic()
    try:
        ttl = int(ttl_header or 0)
        if ttl <= 15:
            raise ValueError("Range-cache analysis lease is too short")
        item_id = item["Id"]
        if JF_STRM_REPROBE:
            return _jf_reprobe(item, stream_url, min(JF_METADATA_TIMEOUT, ttl - 15))
        if not _jf_source_matches(item, stream_url):
            _jf_refresh_item(item_id, force_source=True)
            refresh_deadline = time.monotonic() + min(30, ttl - 15)
            while time.monotonic() < refresh_deadline:
                raw, _ = http_get(
                    f"{JF_URL}/Items?Ids={quote_plus(item_id)}&Fields=MediaSources",
                    headers=jellyfin_headers(), timeout=10,
                )
                refreshed = json.loads(raw).get("Items") or []
                if refreshed and _jf_source_matches(refreshed[0], stream_url):
                    break
                time.sleep(1)
            else:
                raise TimeoutError("Jellyfin has not adopted the current STRM source")
        remaining = min(JF_METADATA_TIMEOUT, ttl - 15) - (time.monotonic() - started)
        if remaining <= 0:
            raise TimeoutError("Jellyfin source refresh exhausted the analysis budget")
        raw, _ = http_post(
            f"{JF_URL}/Items/{quote_plus(item_id)}/PlaybackInfo?"
            + urlencode({
                "UserId": JF_USER_ID,
                "AutoOpenLiveStream": "false",
            }),
            data={
                "UserId": JF_USER_ID,
                "MediaSourceId": item_id,
                "EnableDirectPlay": True,
                "EnableDirectStream": True,
                "EnableTranscoding": False,
            },
            headers=jellyfin_headers(),
            timeout=remaining,
        )
        response = json.loads(raw or b"{}") or {}
        return any(
            _jf_metadata_complete(source)
            and _jf_source_matches({"MediaSources": [source]}, stream_url)
            for source in response.get("MediaSources") or []
        )
    finally:
        complete = Request(
            normalize_stream_url(stream_url),
            headers={"X-STRM-Analysis": "complete", "X-STRM-Analysis-Token": token},
            method="HEAD",
        )
        try:
            with urlopen(complete, timeout=10):
                pass
        except HTTPError as error:
            if error.code != 409:
                log("Jellyfin analysis lease release failed:", item["Id"], error)
        except (OSError, URLError, HTTPException) as error:
            log("Jellyfin analysis lease release failed:", item["Id"], error)

def _jf_discover_due_metadata():
    state = _read_jf_metadata_state()
    if time.time() - state.get("lastDiscovery", 0) >= JF_METADATA_DISCOVERY_SECONDS:
        discover_jf_metadata(state)
    return state

def jf_metadata_tick():
    with MAINTENANCE_LOCK.auxiliary(blocking=False) as acquired:
        if not acquired:
            return
        state = _jf_discover_due_metadata()
        if maintenance_deferred() or not gateway_metadata_available():
            return
        _jf_metadata_work(state)
        _jf_original_language_work(state)

def _jf_original_language_work(state):
    if not JF_STRM_REPROBE or time.time() < state.get("nextOriginalLanguageRepair", 0):
        return
    state["nextOriginalLanguageRepair"] = time.time() + 300
    _write_jf_metadata_state(state)

    def get(path):
        raw, _ = http_get(JF_URL + path, headers=jellyfin_headers(), timeout=20)
        return json.loads(raw)

    def post(path, body):
        raw, _ = http_post(JF_URL + path, data=body, headers=jellyfin_headers(), timeout=30)
        return json.loads(raw)

    try:
        result = original_language.repair(get, post,
            lambda kind, identity: tmdb_get(f"/{kind}/{identity}", require_available=True),
            apply=True, limit=2, automatic=True,
            read_source=lambda item: original_language.local_source(item, STRMROOT, JF_STRM_ROOT))
        state["lastOriginalLanguageRepair"] = {"checked": time.time(), **result}
        _write_jf_metadata_state(state)
        if result["repaired"]:
            log("Jellyfin missing original languages repaired:", result["repaired"])
    except (*MAINTENANCE_ERRORS, original_language.Unavailable, strict_pipeline.Deferred) as error:
        log("Jellyfin original-language repair deferred:", type(error).__name__)

def _jf_metadata_candidates(due, last_group):
    priorities = {}
    for key, job in due:
        relative = os.path.relpath(job["localPath"], STRMROOT)
        group = os.path.join(*relative.split(os.sep)[:2])
        groups = priorities.setdefault(job.get("priority", 0), {})
        groups.setdefault(group, []).append((key, job, group))
    selected = []
    for priority in sorted(priorities):
        groups = priorities[priority]
        order = list(groups)
        if last_group in order:
            start = order.index(last_group) + 1
            order = order[start:] + order[:start]
        for offset in range(12):
            for group in order:
                if offset < len(groups[group]):
                    selected.append(groups[group][offset])
                    if len(selected) == 12:
                        return selected
    return selected

def _jf_metadata_work(state, foreground_turn=False):
    with JF_METADATA_LOCK:
        jobs = _read_jf_metadata_jobs()
    due = sorted(
        ((key, job) for key, job in jobs.items()
         if float(job.get("nextAttempt", 0)) <= time.time()),
        key=lambda pair: (pair[1].get("priority", 0), pair[1].get("nextAttempt", 0)),
    )
    # Keep the existing work cap, but prevent a large series monopolizing it.
    previous_group = state.get("lastMetadataGroup")
    for job_key, job, group in _jf_metadata_candidates(due, previous_group):
        if (playback_active() if foreground_turn else maintenance_deferred()):
            break
        state["lastMetadataGroup"] = group
        success = False
        analyzed = False
        try:
            try:
                with open(job["localPath"], encoding="utf-8") as handle:
                    current_url = handle.readline().strip()
            except FileNotFoundError:
                current_url = None
            if current_url is not None and hls_sources.is_hls_url(current_url) and not JF_STRM_REPROBE:
                current_url = None  # the queued torrent analysis no longer applies
            if current_url is not None and current_url != job["streamUrl"]:
                enqueue_jf_metadata([job["localPath"]])
                continue
            item = (_jf_item_for_path(job["jellyfinPath"], job.get("itemId"))
                    if current_url is not None else None)
            if item:
                job["itemId"] = item["Id"]
            if current_url is None:
                log("Jellyfin metadata job removed for deleted or HLS STRM:", job["localPath"])
                success = True
            elif (_jf_metadata_complete(item) and _jf_source_matches(item, job["streamUrl"])
                  and not job.get("forceAnalysis")):
                success = True
            elif item and (hls_sources.is_hls_url(job["streamUrl"]) or _jf_cache_ready(job["streamUrl"])):
                analyzed = True
                success = _jf_analyze_item(item, job["streamUrl"])
                if success:
                    if JF_STRM_REPROBE:
                        state.setdefault("audioReprobes", {})[job_key] = {
                            "revision": _jf_audio_revision(job["streamUrl"]), "checked": time.time()}
                        _write_jf_metadata_state(state)
                    log("Jellyfin STRM metadata analyzed:", job["jellyfinPath"])
            elif item and time.time() >= state.get("nextWarm", 0):
                state["nextWarm"] = time.time() + STARTUP_CACHE_WAIT_SECONDS
                _write_jf_metadata_state(state)
                disk = os.statvfs(STRMROOT)
                if (disk.f_bavail * disk.f_frsize
                        < JF_METADATA_MIN_FREE_BYTES + JF_METADATA_WARM_RESERVE_BYTES):
                    log("Jellyfin metadata warm deferred: media disk free-space reserve")
                else:
                    request = Request(
                        normalize_stream_url(job["streamUrl"]),
                        headers={"X-STRM-Warm": "maintenance"}, method="HEAD",
                    )
                    with urlopen(request, timeout=10):
                        pass
        except MAINTENANCE_ERRORS as error:
            log("Jellyfin STRM metadata deferred:", job["jellyfinPath"], error)
        with JF_METADATA_LOCK:
            jobs = _read_jf_metadata_jobs()
            current = jobs.get(job_key)
            if not current or current.get("revision") != job.get("revision"):
                continue
            if success:
                jobs.pop(job_key, None)
            else:
                current["itemId"] = job.get("itemId")
                attempts = int(current.get("attempts", 0)) + 1
                current["attempts"] = attempts
                current["nextAttempt"] = time.time() + min(
                    JF_METADATA_RETRY_SECONDS * (2 ** min(attempts - 1, 4)), 1800,
                )
            _write_jf_metadata_jobs(jobs)
        if analyzed:
            break
    if state.get("lastMetadataGroup") != previous_group:
        _write_jf_metadata_state(state)

def jf_metadata_worker():
    while True:
        try:
            jf_metadata_tick()
            with MAINTENANCE_LOCK.auxiliary():
                # Requests are nearly always waiting, so only playback may hold subtitles back.
                if not playback_active():
                    SUBTITLES.tick()
        except MAINTENANCE_ERRORS as error:
            log("Jellyfin metadata worker deferred:", error)
        JF_METADATA_WAKE.wait(20)
        JF_METADATA_WAKE.clear()

def write_strm(outpath, url):
    os.makedirs(os.path.dirname(outpath), exist_ok=True)
    with open(outpath, "w", encoding="utf-8") as f: f.write(url.strip() + "\n")
    enqueue_strm_subtitles(outpath)

def make_strm(title, year=None, media="movie", season=None, episode=None, url=None):
    if media.lower().startswith("tv") and season and episode:
        name = f"{safe_name(title)} S{int(season):02d}E{int(episode):02d}.strm"
        out  = os.path.join(STRMROOT, "TV", name)
    else:
        out = movie_strm_path(title, year)
    write_strm(out, url)
    return out if jf_refresh([out]) else None

def movie_strm_path(title, year=None):
    name = f"{safe_name(title)} ({year}).strm" if year else f"{safe_name(title)}.strm"
    return os.path.join(STRMROOT, "Movies", name)

def extract(d, *keys):
    for k in keys:
        if isinstance(d, dict) and k in d and d[k]: return d[k]
    return None

def parse_payload(d):
    """Works with Seerr's default template (subject='Title (Year)') and {title,year,type} shapes."""
    if not isinstance(d, dict): return {}
    title = extract(d, "title", "name")
    year  = extract(d, "year")
    typ   = (extract(d, "type", "mediaType", "media_type") or "movie").lower()
    season= d.get("season", d.get("seasonNumber"))
    episode=extract(d, "episode", "episodeNumber")

    # nested shapes
    media = extract(d, "media") or {}
    request = extract(d, "request") or {}
    typ   = (extract(media, "media_type") or extract(request, "media_type") or typ).lower()
    title = title or extract(media, "title") or extract(request, "title") or extract(request.get("media",{}), "title")
    year  = year  or extract(media, "year")  or extract(request, "year")  or extract(request.get("media",{}), "year")

    # Seerr default webhook template carries no "title", only subject="Title (Year)"
    subject = extract(d, "subject")
    if not title and subject:
        m = re.match(r'^(.*?)\s*\((\d{4})\)\s*$', str(subject).strip())
        if m: title, year = m.group(1).strip(), (year or m.group(2))
        else: title = str(subject).strip()
    if typ in ("tv","show","series","tvshow"): typ = "tv"
    return {"title": title, "year": year, "type": typ, "season": season, "episode": episode}

def authorized(path, headers, qs):
    if not SECRET: return True
    h = {k.lower(): v for k,v in headers.items()}
    if h.get("authorization","").lower().startswith("bearer ") and h["authorization"].split(None,1)[1] == SECRET: return True
    if h.get("x-secret","") == SECRET: return True
    if (qs.get("secret") or [""])[0] == SECRET: return True
    return False

def spoof_authorized(rawpath, headers):
    """Optional login for the Radarr/Sonarr routes; off while SPOOF_API_KEY is empty."""
    parsed = urlparse(rawpath)
    if not SPOOF_API_KEY or not _spoof_app(parsed.path)[1].lower().startswith("/api/v3"):
        return True
    given = headers.get("X-Api-Key") or (parse_qs(parsed.query or "").get("apikey") or [""])[0]
    return hmac.compare_digest(given.encode(), SPOOF_API_KEY.encode())

# ===================== Radarr/Sonarr v3 SPOOF (strm provider server) =====================
# Presents a minimal Radarr v5 / Sonarr v4 API so Jellyseerr + Boxarr accept this as a
# real *arr server. Instead of downloading, "add movie/series" triggers .strm creation via
# the existing Prowlarr -> TorrServer pipeline. Radarr = /radarr base, Sonarr = /sonarr base.
SPOOF_ROOT_MOVIE = os.path.join(STRMROOT, "Movies")
SPOOF_ROOT_TV    = os.path.join(STRMROOT, "TV")
JOBS_DIR = os.path.join(STRMROOT, ".strmbridge", "jobs")
TV_EP_RE = re.compile(r'[Ss](\d{1,2})[\s._-]*[Ee](\d{1,2})')
JOB_LOCK = threading.Lock()
JOB_WAKE = threading.Event()
ACTIVE_JOB_IDS = set()
ACTIVE_JOB_KEYS = {}


def job_title_keys(job):
    """Identity tokens; jobs sharing any token touch the same title.

    Request titles come from Seerr and repair titles from Jellyfin, so the
    external id and resolved publish location also identify the title.
    """
    kind = job.get("kind")
    keys = {(kind, "title", str(job.get("title") or "").casefold())}
    for field in ("tmdbId", "externalId"):
        if job.get(field):
            keys.add((kind, field, str(job[field])))
    try:
        published = _published_path(job)
    except Exception:
        published = None
    if published:
        keys.add(("path", os.path.realpath(published)))
    return keys
HEALTH_STATE_PATH = os.path.join(STRMROOT, ".strmbridge", "health-state")

def _job_path(job_id):
    return os.path.join(JOBS_DIR, f"{job_id}.json")

MOVIE_SOURCES_SLOW = "every release found was too slow or unusable"

def hls_movie_audio_rank(tmdb_id):
    proof = HLS.store.proof(hls_sources.identity_of("movie", tmdb_id)) if HLS and tmdb_id else None
    return audio_policy.preference((proof or {}).get("audio"), (proof or {}).get("originalLanguage"))

def hls_movie_url(tmdb_id, allow_fallback=False):
    """A validated HLS stream, or None after queueing the title for one."""
    if not HLS or not tmdb_id:
        return None
    url = HLS.movie_url(tmdb_id)
    if url and PREFER_ENGLISH_AUDIO and hls_movie_audio_rank(tmdb_id) < (0 if allow_fallback else 2):
        return None
    if not url:
        HLS.request(hls_sources.identity_of("movie", tmdb_id), hls_sources.REQUEST)
    return url

def qualify_movie_torrent(link, details, budget):
    """Use the TV origin sampler and existing caches; never label a cached burst as peer speed."""
    hash_ = torrserver_add(link)
    if not hash_:
        return None
    keep = False
    try:
        names = list(dict.fromkeys(name for name in (details.get("title"), details.get("original_title")) if name))
        series = {"tmdbId": str(details["id"]), "names": names,
                  "year": int(details["release_date"][:4])}
        matching = []
        for file in torrserver_files(hash_):
            path = str(file.get("path", ""))
            if (not path.lower().endswith(MEDIA_EXT) or type(file.get("id")) is not int or file["id"] < 1
                    or type(file.get("length")) is not int or file["length"] <= 0):
                continue
            try:
                strict_pipeline.require_release_quality(path)
                height = strict_pipeline.RELEASE_HEIGHT.search(os.path.basename(path))
                if height and strict_pipeline.matches_series_title(os.path.basename(path)[:height.start()], series):
                    matching.append(file)
            except strict_pipeline.Deferred:
                continue
        file = pick_media_file(matching)
        if not file:
            return None
        path = str(file["path"])
        origin = f"{TORR}/stream/{quote_plus(os.path.basename(path))}?link={hash_}&index={file['id']}&play"
        source = {"hash": hash_, "index": file["id"], "length": file["length"], "filePath": path,
                  "origin": origin, "url": normalize_stream_url(origin), "qualityTier": 0,
                  "revision": strict_pipeline.digest([details["id"], hash_, file["id"], path, file["length"]])}
        try:
            cache = strict_pipeline.cache_status(sys.modules[__name__], source, budget)
        except strict_pipeline.CachePending:
            cache = {"ready": False}
        if not cache["ready"]:
            budget.check()
            keep = enqueue_startup_cache(source["url"])
            return None
        audio = inspect_source_audio(source, timeout=budget.timeout(), check=budget.check)
        runtime = int(details["runtime"]) * 60
        samples = []
        for ordinal in range(2):
            budget.check()
            if cache["full"]:
                sample = {"speed": 1e12, "headroom": 1e12, "startup": 0, "fullCache": True}
            else:
                sample = strict_pipeline.origin_sample(
                    sys.modules[__name__], source, cache, {"runtime": runtime}, budget, STRICT_SETTINGS,
                    ordinal, previous=samples[-1].get("batches") if samples else None)
            samples.append(sample)
        checked = time.time()
        proof = {"revision": source["revision"], "checked": checked,
                 "expires": checked + STRICT_SETTINGS["evidenceTTL"], "checks": 2,
                 "speed": min(sample["speed"] for sample in samples),
                 "startup": max(sample["startup"] for sample in samples),
                 "fullCache": cache["full"], "audio": audio}
        measurement = source_selection.measure(
            source, proof, admitted=True, compatible=True, runtime=runtime,
            original=details.get("original_language"),
            alternatives=("jpn",) if any(genre.get("id") == 16 for genre in details.get("genres", [])) else (),
            prefer_english=PREFER_ENGLISH_AUDIO)
        if measurement is None:
            return None
        keep = True
        return {"source": source, "proof": proof, "measurement": measurement}
    finally:
        torrserver_release(hash_)
        if not keep:
            torrserver_remove_if_orphan(hash_, "movie qualification failed")


def select_movie_transport(title, year, tmdb_id, job=None, *, qualified=False):
    native = HLS.movie_choice(tmdb_id)
    best = native
    previous = strict_pipeline.current_budget()
    prior_guard = previous.guard if previous else None

    def guard():
        if prior_guard:
            prior_guard()
        if viewer_needs_data():
            raise strict_pipeline.BudgetStopped("yielding movie qualification to active playback")
        if job is not None:
            current = _read_job(_job_path(job["id"]))
            if not current or current.get("status") == "cancelled" or current.get("revision") != job.get("revision"):
                raise strict_pipeline.BudgetStopped("movie request cancelled or revised")

    budget = previous or strict_pipeline.Budget(STRICT_SETTINGS["seconds"], STRICT_SETTINGS["bytes"], guard)
    budget.guard = guard
    deadline = budget.deadline
    if native:
        budget.deadline = min(deadline, time.monotonic() + strict_pipeline.TRANSPORT_COMPARISON_SECONDS)
    strict_pipeline.LOCAL.budget = budget
    try:
        budget.check()
        details = tmdb_get(f"/movie/{tmdb_id}", require_available=True) or {}
        if (str(details.get("id")) != str(tmdb_id) or not details.get("title")
                or not details.get("release_date") or not source_selection.finite(details.get("runtime"), 1)):
            raise strict_pipeline.DependencyUnavailable("movie identity/runtime metadata unavailable")
        links = search_prowlarr_candidates(f"{title} {year}".strip() if year else title, "movie")
        if links is None:
            raise strict_pipeline.DependencyUnavailable("movie search unavailable")
        for link in links[:3]:
            budget.check()
            try:
                candidate = qualify_movie_torrent(link, details, budget)
            except strict_pipeline.BudgetStopped:
                raise
            except (*strict_pipeline.ATTEMPT_ERRORS, audio_policy.AudioUnavailable) as error:
                log("movie contender not qualified:", type(error).__name__)
                continue
            if candidate and source_selection.better(candidate["measurement"], (best or {}).get("measurement")):
                best = candidate
    except strict_pipeline.BudgetStopped:
        if not native or time.monotonic() < budget.deadline or time.monotonic() >= deadline:
            raise
        budget.deadline = deadline
        budget.check()
    except strict_pipeline.DependencyUnavailable:
        if not native:
            raise
        budget.deadline = deadline
        budget.check()
    else:
        budget.deadline = deadline
        budget.check()
    finally:
        budget.deadline = deadline
        budget.guard = prior_guard
        strict_pipeline.LOCAL.budget = previous
    latest = HLS.movie_choice(tmdb_id)
    if latest and (best is native or source_selection.better(latest["measurement"], (best or {}).get("measurement"))):
        best = latest
    elif best is native:
        best = None
    if best:
        measurement = best["measurement"]
        log("movie qualified transport selected:", "HLS" if best["source"].get("kind") == "hls" else "torrent",
            json.dumps(measurement, sort_keys=True))
    return best if qualified else best["source"]["url"] if best else None


def enqueue_movie_audio_upgrade(item, path):
    if (not PREFER_ENGLISH_AUDIO or not HLS or not path.endswith(".strm")
            or not _deletion_target_allowed("movie", path)):
        return None
    tmdb_id = (item.get("ProviderIds") or {}).get("Tmdb")
    if not str(tmdb_id or "").isdigit():
        return None
    owners = [job for job in list_jobs("movie") if not job.get("audioUpgrade")
              and job.get("status") == "fulfilled" and not job.get("deletedByUser")
              and str(_job_tmdb_id(job)) == str(tmdb_id)
              and os.path.realpath(_published_path(job)) == os.path.realpath(path)]
    if not owners:
        return None
    owner = owners[0]
    return enqueue_job("movie", owner["title"], owner.get("year"),
                       external_id=owner.get("externalId"), tmdb_id=tmdb_id,
                       target_path=path, priority=100, audio_upgrade=True)


def upgrade_movie_audio(job):
    path, tmdb_id = job.get("targetPath"), _job_tmdb_id(job)
    previous = strict_pipeline.current_budget()
    prior_guard = previous.guard if previous else None

    def check():
        if prior_guard:
            prior_guard()
        current = _read_job(_job_path(job["id"]))
        if (not current or current.get("status") == "cancelled"
                or current.get("revision") != job.get("revision")
                or playback_active() or foreground_jobs_pending()):
            raise strict_pipeline.BudgetStopped("movie audio upgrade yielded or cancelled")
        if (not path or not path.endswith(".strm") or not _deletion_target_allowed("movie", path)
                or not os.path.isfile(path) or os.path.islink(path)
                or not strict_pipeline.contained(os.path.realpath(path), os.path.realpath(SPOOF_ROOT_MOVIE))):
            raise strict_pipeline.BudgetStopped("movie audio upgrade target is no longer an engine STRM")
        if not any(not owner.get("audioUpgrade") and owner.get("status") == "fulfilled"
                   and str(_job_tmdb_id(owner)) == str(tmdb_id)
                   and os.path.realpath(_published_path(owner)) == os.path.realpath(path)
                   for owner in list_jobs("movie")):
            raise strict_pipeline.BudgetStopped("movie audio upgrade no longer has an admitted owner")

    if not PREFER_ENGLISH_AUDIO or not HLS or not tmdb_id:
        raise strict_pipeline.Deferred("movie audio upgrades are not enabled")
    check()
    with open(path, "rb") as handle:
        before = handle.read(8193)
    if len(before) > 8192:
        raise strict_pipeline.Deferred("movie audio upgrade target is oversized")
    url = before.decode("utf-8").strip()
    identity = hls_sources.identity_of("movie", tmdb_id)
    HLS.request(identity, hls_sources.LIBRARY, {"qualifyAudio": True})
    if hls_sources.is_hls_url(url):
        proof = HLS.store.proof(identity)
        if url != HLS.url(identity) or not proof or not proof.get("boundAudio"):
            raise strict_pipeline.Deferred("current movie audio is not bound to verified evidence")
        observed = proof.get("audio")
    else:
        parsed = urlparse(url)
        if not (parsed.path.startswith("/stream/") and any(
                (parsed.scheme, parsed.netloc) == (base.scheme, base.netloc)
                for base in map(urlparse, (TORR, PUB_TORR)))):
            raise strict_pipeline.Deferred("current movie is not an engine torrent source")
        observed = inspect_source_audio({"url": url}, check=check)
    if audio_policy.preference(observed) == 2:
        enqueue_jf_metadata([path], priority=100, force_analysis=True)
        return True
    budget = previous or strict_pipeline.Budget(STRICT_SETTINGS["seconds"], STRICT_SETTINGS["bytes"])
    budget.guard = check
    strict_pipeline.LOCAL.budget = budget
    try:
        choice = select_movie_transport(job["title"], job.get("year"), tmdb_id, job, qualified=True)
        if not choice or (choice.get("measurement") or {}).get("audioRank") != 2:
            return True
        budget.check()
        replacement = choice["source"]["url"]
        if choice["source"].get("kind") == "hls" and not HLS.measurement(
                choice["source"], choice["proof"], admitted=True):
            raise strict_pipeline.Deferred("movie English qualification changed before publication")
        with JOB_LOCK:
            check()
            with open(path, "rb") as handle:
                if handle.read(8193) != before:
                    raise strict_pipeline.BudgetStopped("movie source changed during audio qualification")
            strict_pipeline.atomic_file(path, lambda handle: handle.write((replacement.strip() + "\n").encode("utf-8")))
        enqueue_strm_subtitles(path)
        enqueue_jf_metadata([path], priority=100, force_analysis=True)
        log("movie verified English upgrade:", job["id"])
        return True
    finally:
        budget.guard = prior_guard
        strict_pipeline.LOCAL.budget = previous


def stream_movie_job(title, year, target_path=None, tmdb_id=None, job=None):
    try:
        q = f"{title} {year}".strip() if year else title
        original = None
        competing = bool(HLS and tmdb_id)
        if not competing and PREFER_ENGLISH_AUDIO and tmdb_id:
            details = tmdb_get(f"/movie/{tmdb_id}", require_available=True) or {}
            if str(details.get("id")) != str(tmdb_id):
                raise strict_pipeline.DependencyUnavailable("movie audio-language metadata unavailable")
            original = details.get("original_language")
        fallback, fallback_rank = None, -1
        url = select_movie_transport(title, year, tmdb_id, job) if competing else None
        candidates = [] if competing else search_prowlarr_candidates(q, "movie")
        if candidates is None:
            raise strict_pipeline.DependencyUnavailable("movie search unavailable")
        if not candidates and not competing:
            log("spoof movie: no magnet for", q)
            raise strict_pipeline.Deferred("no suitable release found yet")
        for link in candidates:
            url = torrserver_stream(link)
            if url and PREFER_ENGLISH_AUDIO:
                try:
                    observed = inspect_source_audio({"url": url})
                    rank = audio_policy.preference(observed, original)
                except audio_policy.AudioUnavailable:
                    rank = -1
                if rank < 2:
                    if rank > fallback_rank:
                        fallback, fallback_rank = url, rank
                    url = None
            if url:
                break
        if not url and PREFER_ENGLISH_AUDIO and not competing:
            url = fallback
        if not url:
            log("spoof movie: no stream for", q)
            raise strict_pipeline.Deferred(
                MOVIE_SOURCES_SLOW if candidates else "no suitable release found yet")
        if target_path:
            write_strm(target_path, url)
            out = target_path if jf_refresh([target_path]) else None
        else:
            out = make_strm(title, year, "movie", None, None, url)
        if not out:
            log("spoof movie: Jellyfin refresh failed for", q)
            return False
        seerr_scan_recently_added()
        if not seerr_update_status(title, year, "movie", "available", tmdb_id=tmdb_id):
            raise strict_pipeline.DependencyUnavailable("Seerr status update failed")
        log("spoof movie STRM:", out, "->", url.split("?", 1)[0] if hls_sources.is_hls_url(url) else url)
        return True
    except strict_pipeline.Deferred:
        raise
    except Exception as e:
        log("stream_movie_job error:", e)
        return False

def _tv_show_dir(title, year=None):
    legacy = os.path.join(SPOOF_ROOT_TV, safe_name(title))
    if year:
        dated = os.path.join(SPOOF_ROOT_TV, safe_name(f"{title} ({year})"))
        if os.path.isdir(dated) or not os.path.isdir(legacy):
            return dated
    return legacy

def _write_tv_episodes(title, year, files, hash_, wanted_season=None, target_dir=None):
    pending = []
    show_dir = target_dir or _tv_show_dir(title, year)
    existing_paths = {}
    if target_dir and os.path.isdir(target_dir):
        for name in os.listdir(target_dir):
            match = TV_EP_RE.search(name)
            if name.endswith(".strm") and match:
                existing_paths[(int(match[1]), int(match[2]))] = os.path.join(target_dir, name)
    for f in files:
        p = str(f.get("path",""))
        if not p.lower().endswith(MEDIA_EXT): continue
        fname = os.path.basename(p)
        m = TV_EP_RE.search(fname)
        if m:
            s,e = int(m.group(1)), int(m.group(2))
            if wanted_season is not None and s != int(wanted_season):
                continue
            name = f"{safe_name(title)} S{s:02d}E{e:02d}.strm"
        else:
            if wanted_season is not None:
                continue
            name = f"{safe_name(os.path.splitext(fname)[0])}.strm"
        internal_url = f"{TORR}/stream/{quote_plus(fname)}?link={hash_}&index={f.get('id')}&play"
        out = existing_paths.get((s, e)) if m else None
        out = out or os.path.join(show_dir, name)
        pending.append((out, internal_url, f.get("length")))
    pending.sort(key=lambda item: item[0])
    if not pending or not probe_stream(
        pending[0][1], pending[0][2], expected_duration_seconds=2700
    ):
        return []
    if not wait_for_startup_cache(pending[0][1]):
        return []
    for _, internal_url, _ in pending[1:]:
        enqueue_startup_cache(internal_url)
    made = []
    for out, internal_url, _ in pending:
        write_strm(out, normalize_stream_url(internal_url))
        made.append(out)
    return made

def _existing_tv_episodes(title, year, season, target_dir=None):
    show_dir = target_dir or _tv_show_dir(title, year)
    try:
        names = os.listdir(show_dir)
    except OSError:
        return set()
    prefix = f"{safe_name(title)} S{int(season):02d}E"
    episodes = set()
    for name in names:
        if (not target_dir and not name.startswith(prefix)) or not name.endswith(".strm"):
            continue
        match = TV_EP_RE.search(name)
        if match and int(match.group(1)) == int(season):
            episodes.add(int(match.group(2)))
    return episodes

def tmdb_season_episode_counts(title, year=None, tvdb_id=None):
    tmdb_id = None
    if tvdb_id:
        found = tmdb_get(f"/find/{tvdb_id}", external_source="tvdb_id")
        results = (found or {}).get("tv_results") or []
        if results:
            tmdb_id = results[0].get("id")
    if not tmdb_id:
        params = {"query": title}
        if year:
            params["first_air_date_year"] = year
        found = tmdb_get("/search/tv", **params)
        results = (found or {}).get("results") or []
        if results:
            tmdb_id = results[0].get("id")
    details = tmdb_get(f"/tv/{tmdb_id}") if tmdb_id else None
    return {
        int(season["season_number"]): int(season["episode_count"])
        for season in (details or {}).get("seasons") or []
        if season.get("season_number") is not None and season.get("episode_count")
    }

def stream_tv_job(title, year, seasons, external_id=None, force_seasons=None, target_dir=None,
                  job=None):
    if job is None:
        job = enqueue_job("tv", title, year, seasons, external_id,
                          target_path=os.path.join(target_dir, "repair.strm") if target_dir else None)
    if strict_mode(job) != "legacy":
        return strict_pipeline.Pipeline(sys.modules[__name__], job).run()
    try:
        complete = True
        all_made = []
        forced = {int(season) for season in (force_seasons or [])}
        expected_counts = tmdb_season_episode_counts(title, year, external_id)
        for season in (seasons or [None]):
            q = f"{title} S{int(season):02d}" if season else (f"{title} {year}".strip() if year else title)
            expected = expected_counts.get(int(season)) if season is not None else None
            present = len(_existing_tv_episodes(title, year, season, target_dir)) if season is not None else 0
            force_replace = season is not None and int(season) in forced
            if expected and present >= expected and not force_replace:
                log("spoof tv already complete:", present, "of", expected, "eps for", q)
                continue
            if force_replace:
                log("spoof tv replacing unhealthy existing season:", q)
            candidates = search_prowlarr_candidates(q, "tv")
            if not candidates:
                log("spoof tv: no magnet for", q)
                complete = False
                continue
            made = set()
            for link in candidates:
                h = torrserver_add(link)
                if not h:
                    continue
                candidate_made = []
                try:
                    files = torrserver_files(h, tries=10, delay=3)
                    candidate_made = _write_tv_episodes(title, year, files, h, season, target_dir)
                    made.update(candidate_made)
                finally:
                    torrserver_release(h)
                    if not candidate_made:
                        torrserver_remove_if_orphan(h, "TV candidate validation failed")
                if season is None and made:
                    break
                if expected and (
                    len(made) >= expected
                    if force_replace
                    else len(_existing_tv_episodes(title, year, season, target_dir)) >= expected
                ):
                    break
            present = len(_existing_tv_episodes(title, year, season, target_dir)) if season is not None else len(made)
            completed_count = len(made) if force_replace else present
            season_complete = completed_count >= expected if expected else bool(completed_count)
            log("spoof tv STRM:", completed_count, "of", expected or "unknown", "eps for", q)
            complete = complete and season_complete
            all_made.extend(made)
        if all_made and not jf_refresh(all_made):
            log("spoof tv: Jellyfin targeted refresh failed for", title)
            return False
        if all_made:
            seerr_scan_recently_added()
            status = "available" if complete else "partial"
            if not seerr_update_status(title, year, "tv", status, external_id):
                return False
        return complete
    except Exception as e:
        log("stream_tv_job error:", e)
        return False

def _read_job(path):
    try:
        with open(path, encoding="utf-8") as handle:
            job = json.load(handle)
            if not isinstance(job, dict):
                raise ValueError("STRM job must be an object")
            return job
    except FileNotFoundError:
        return None

def _write_job(job):
    strict_pipeline.atomic_json(_job_path(job["id"]), job)

def list_jobs(kind=None):
    os.makedirs(JOBS_DIR, exist_ok=True)
    jobs = []
    for name in sorted(os.listdir(JOBS_DIR)):
        if not name.endswith(".json"):
            continue
        job = _read_job(os.path.join(JOBS_DIR, name))
        if job and (kind is None or job.get("kind") == kind):
            jobs.append(job)
    jobs.sort(key=lambda job: (
        int(job.get("priority") or 0) >= 100,
        float(job.get("lastAttempt") or job.get("created") or 0),
        float(job.get("nextAttempt") or 0),
        job.get("id") or "",
    ))
    return jobs

def foreground_jobs_pending():
    now = time.time()
    return any(
        int(job.get("priority") or 0) < 100
        and job_eligible(job)
        and float(job.get("nextAttempt") or 0) <= now
        for job in list_jobs()
    )

def job_eligible(job):
    if job.get("status") == "cancelled":
        return False
    if job.get("status") == "fulfilled" and job.get("repairUnneeded"):
        return False
    return (job.get("status") != "fulfilled"
            or (job.get("kind") == "tv" and strict_mode(job) != "legacy")
            or bool(job.get("audioUpgrade")))

def enqueue_job(kind, title, year=None, seasons=None, external_id=None,
                target_path=None, priority=50, tmdb_id=None, audio_upgrade=False, speed_repair=False):
    identity = f"{kind}|{external_id or ''}|{title.casefold()}"
    if audio_upgrade:
        identity = "audio|" + identity + "|" + os.path.realpath(target_path)
    if target_path and priority >= 100:
        # A season repair must not merge with a viewer's all-season request and
        # consequently force replacement of otherwise healthy seasons.
        identity = "repair|" + identity
        if kind == "tv":
            identity += "|" + ",".join(str(n) for n in sorted(seasons or []))
    job_id = hashlib.sha256(identity.encode("utf-8")).hexdigest()[:20]
    with JOB_LOCK:
        existing = _read_job(_job_path(job_id)) if os.path.exists(_job_path(job_id)) else {}
        if audio_upgrade and existing:
            return existing
        reopening_repair = bool(existing and target_path and priority >= 100
                                and existing.get("status") in ("fulfilled", "awaiting-release")
                                and job_id not in ACTIVE_JOB_IDS)
        if existing and target_path and priority >= 100 and not reopening_repair:
            reported = existing.get("repairPaths") or [existing.get("targetPath")]
            if target_path not in reported and existing.get("status") != "cancelled":
                existing["repairPaths"] = reported + [target_path]
                _write_job(existing)
            if (speed_repair and not existing.get("speedRepair")
                    and existing.get("status") != "cancelled" and job_id not in ACTIVE_JOB_IDS):
                existing.update(speedRepair=True, nextAttempt=0, revision=time.time_ns())
                existing.pop("repairUnneeded", None)
                _write_job(existing)
            return existing
        # A repair closed because its files play again replaced nothing, so
        # there is no failed replacement source to revoke.
        if reopening_repair and kind == "tv" and not existing.get("repairUnneeded"):
            strict_pipeline.invalidate_repair(sys.modules[__name__], existing, seasons or [])
        merged_seasons = sorted({
            int(season) for season in (list(existing.get("seasons") or []) + list(seasons or []))
            if season is not None
        })
        # A user deletion is a tombstone, not an operator cancellation: a fresh
        # request for the same title reopens it.
        tombstoned = bool(existing.get("deletedByUser"))
        job = {
            **existing,
            "id": job_id,
            "kind": kind,
            "title": title,
            "year": year,
            "seasons": merged_seasons,
            "externalId": external_id,
            "tmdbId": tmdb_id or existing.get("tmdbId"),
            "targetPath": target_path or existing.get("targetPath"),
            "priority": max(int(existing.get("priority") or 0), int(priority)),
            "attempts": int(existing.get("attempts") or 0),
            "created": existing.get("created") or time.time(),
            "status": "cancelled" if existing.get("status") == "cancelled" and not tombstoned else "queued",
            "nextAttempt": 0 if reopening_repair or tombstoned else existing.get("nextAttempt", 0) if existing else 0,
            "revision": time.time_ns(),
        }
        if reopening_repair:
            job.pop("repairUnneeded", None)
            job.update(failureStreak=0, lastError="confirmed health failure; repair reopened",
                       targetPath=target_path, repairPaths=[target_path])
        if audio_upgrade:
            job["audioUpgrade"] = True
        if speed_repair:
            job["speedRepair"] = True
        if tombstoned:
            for field in ("deletedByUser", "seerrDeletePending", "seerrMediaDeleted", "publishedPath"):
                job.pop(field, None)
            job.update(lastError=None, statusDetail=None, failureStreak=0, failureClass=None)
            log("strm job reopened after user deletion:", job_id, title)
        _write_job(job)
    JOB_WAKE.set()
    return job

def repair_unneeded(job):
    """A source that failed when the repair was queued may deliver again."""
    if (int(job.get("priority") or 0) < 100 or job.get("monitor") or job.get("audioUpgrade")
            or job.get("releaseChecks") or job.get("requalifyLegacy") or job.get("speedRepair")):
        return False
    paths = job.get("repairPaths") or [job.get("targetPath")]
    return all(path and path.endswith(".strm") and os.path.isfile(path)
               and _existing_stream_healthy(path) for path in paths)

def _job_result(job):
    if job.get("audioUpgrade"):
        return upgrade_movie_audio(job)
    if job.get("kind") == "movie":
        return stream_movie_job(
            job["title"],
            job.get("year"),
            target_path=job.get("targetPath"),
            tmdb_id=_job_tmdb_id(job),
            job=job,
        )
    seasons = list(job.get("seasons") or [])
    if not seasons and job.get("externalId"):
        seasons = seerr_requested_seasons(job["externalId"])
        if seasons:
            job["seasons"] = seasons
            with JOB_LOCK:
                path = _job_path(job["id"])
                current = _read_job(path) if os.path.exists(path) else None
                if current and current.get("revision") == job.get("revision"):
                    current["seasons"] = seasons
                    _write_job(current)
                    log("strm job recovered requested seasons:", job["id"], seasons)
    return stream_tv_job(
        job["title"],
        job.get("year"),
        seasons,
        job.get("externalId"),
        force_seasons=seasons if job.get("targetPath") else None,
        target_dir=os.path.dirname(job["targetPath"]) if job.get("targetPath") else None,
        job=job,
    )

SHORT_SEASON_EPISODES = 12
NEAR_COMPLETE_EPISODES = 3


def progress_rank(job):
    gap = job.get("nearestGap")
    near = type(gap) is int and gap <= NEAR_COMPLETE_EPISODES
    classes = ("attempt-yield", "cache-preparation", "discovery") + (("source-rotation",) if near else ())
    if (job.get("status") != "deferred" or int(job.get("priority") or 0) >= 100
            or job.get("failureClass") not in classes
            or not any(marker.startswith("proof:") for marker in job.get("progressMilestones", []))):
        return (2, 0)
    streak = job.get("failureStreak")
    if streak == 0 and job.get("failureClass") != "source-rotation":
        return (0, 0)
    # One stalled turn may separate warming from proof. Never displace fresh progress.
    missing = job.get("missingEpisodeIds")
    if (job.get("kind") == "tv" and isinstance(missing, list)
            and 0 < len(missing) <= SHORT_SEASON_EPISODES):
        # Nearly complete seasons that keep stalling share one rank, so they
        # take turns by age instead of the smallest one monopolizing it.
        return (1, len(missing) if streak == 1 else SHORT_SEASON_EPISODES + 1)
    # missingEpisodeIds lists a whole season until it publishes, so a long
    # season with one unproven episode needs its own signal.
    if job.get("kind") == "tv" and near:
        return (1, SHORT_SEASON_EPISODES + 1)
    return (2, 0)


def advancing_request(job):
    return progress_rank(job)[0] < 2


def job_tick(allow_repairs=True):
    # Bounded concurrent job slots (distinct titles) shared with metadata,
    # source-health and movie work. Nonblocking acquisition leaves due jobs
    # untouched rather than consuming their deadline while queued.
    if not MAINTENANCE_LOCK.try_job():
        return False
    job = None
    try:
        now = time.time()
        jobs = list_jobs()
        scheduler_path = os.path.join(os.path.dirname(JOBS_DIR), "scheduler.json")
        scheduler = strict_pipeline.read_json(scheduler_path)
        prefer_new = scheduler.get("lastClass") != "new"
        # Alternate progress-first and oldest-first retries. A renewal alone
        # cannot reset failureStreak; the pipeline tracks durable milestones.
        prefer_progress = not scheduler.get("lastProgressTurn")
        due_foreground = any(
            int(c.get("priority") or 0) < 100 and job_eligible(c)
            and float(c.get("nextAttempt") or 0) <= now for c in jobs
        )
        due_repair = allow_repairs and any(
            int(c.get("priority") or 0) >= 100 and job_eligible(c)
            and float(c.get("nextAttempt") or 0) <= now for c in jobs
        )
        # A permanently non-empty foreground backlog must not starve repairs
        # of already-published titles forever.
        repair_turn = (due_foreground and due_repair
                       and int(scheduler.get("foregroundSinceRepair", 0)) >= REPAIR_FAIRNESS_TURNS)
        jobs.sort(key=lambda c: (
            (int(c.get("priority") or 0) >= 100) != repair_turn,
            not bool(c.get("operatorRetryAt")),
            c.get("failureClass") != "indexing",
            (not bool(c.get("attempts") or c.get("lastAttempt"))) != prefer_new,
            progress_rank(c) if prefer_progress else (0, 0),
            float(c.get("lastAttempt") or c.get("created") or 0),
        ))
        if due_foreground and int(scheduler.get("foregroundTurns", 0)) >= 3:
            with JF_METADATA_LOCK:
                metadata_due = any(
                    float(j.get("nextAttempt", 0)) <= now
                    for j in _read_jf_metadata_jobs().values()
                )
            if metadata_due and not playback_active() and gateway_metadata_available():
                with MAINTENANCE_LOCK.auxiliary(blocking=False) as acquired:
                    if acquired:
                        with JOB_LOCK:
                            scheduler = strict_pipeline.read_json(scheduler_path)
                            if int(scheduler.get("foregroundTurns", 0)) >= 3:
                                scheduler["foregroundTurns"] = 0
                                strict_pipeline.atomic_json(scheduler_path, scheduler)
                            else:
                                acquired = False
                    if acquired:
                        log("Jellyfin metadata fairness turn after three foreground attempts")
                        _jf_metadata_work(_jf_discover_due_metadata(), foreground_turn=True)
                        return True
        for candidate in jobs:
            if not job_eligible(candidate):
                continue
            if float(candidate.get("nextAttempt") or 0) > now:
                continue
            if not allow_repairs and int(candidate.get("priority") or 0) >= 100:
                continue
            if int(candidate.get("priority") or 0) >= 100 and due_foreground and not repair_turn:
                continue
            if viewer_needs_data():
                continue
            with JOB_LOCK:
                if candidate["id"] in ACTIVE_JOB_IDS:
                    continue
                current = _read_job(_job_path(candidate["id"]))
                if (not current or current.get("revision") != candidate.get("revision")
                        or not job_eligible(current)
                        or float(current.get("nextAttempt") or 0) > time.time()):
                    continue
                # Request and per-season repair jobs of one title share its
                # series folder and sources; never run them concurrently.
                keys = job_title_keys(current)
                if any(keys & active for active in ACTIVE_JOB_KEYS.values()):
                    continue
                # Re-read under the lock so two workers cannot both claim
                # the same progress-first turn or lose fairness counters.
                scheduler = strict_pipeline.read_json(scheduler_path)
                if int(current.get("priority") or 0) < 100 and current.get("attempts"):
                    resumed = advancing_request(current)
                    if resumed and prefer_progress and scheduler.get("lastProgressTurn"):
                        continue
                    scheduler["lastProgressTurn"] = prefer_progress and resumed
                ACTIVE_JOB_IDS.add(candidate["id"])
                ACTIVE_JOB_KEYS[candidate["id"]] = keys
                job = current
                job.pop("operatorRetryAt", None)
                job.update(lastAttempt=now, status="running")
                _write_job(job)
                scheduler["lastClass"] = "retry" if candidate.get("attempts") else "new"
                if int(job.get("priority") or 0) < 100:
                    scheduler["foregroundTurns"] = min(
                        3, int(scheduler.get("foregroundTurns", 0)) + 1,
                    )
                    scheduler["foregroundSinceRepair"] = min(
                        REPAIR_FAIRNESS_TURNS, int(scheduler.get("foregroundSinceRepair", 0)) + 1,
                    )
                else:
                    scheduler["foregroundSinceRepair"] = 0
                strict_pipeline.atomic_json(scheduler_path, scheduler)
            break
        if job is None:
            return False
        log(
            "strm job started:",
            job["id"],
            job["title"],
            "priority",
            int(job.get("priority") or 0),
            "lane",
            "repair" if allow_repairs else "request",
        )
        movie_failure = None
        unneeded = False
        if job["kind"] == "movie":
            job["lastError"] = None
        try:
            unneeded = repair_unneeded(job)
            success = unneeded or _job_result(job)
        except Exception as e:
            log("strm job worker error:", job["id"], e)
            job["lastError"] = (str(e) if isinstance(e, strict_pipeline.Deferred)
                                else f"{type(e).__name__}: {e}")
            if job["kind"] == "movie":
                movie_failure = ("dependency-unavailable"
                                 if isinstance(e, strict_pipeline.DependencyUnavailable) else None)
            success = False
        with JOB_LOCK:
            try:
                path = _job_path(job["id"])
                current = _read_job(path) if os.path.exists(path) else None
                if current and current.get("revision") == job.get("revision"):
                    state_path = os.path.join(os.path.dirname(JOBS_DIR), "pipeline", job["id"] + ".json")
                    try:
                        state = strict_pipeline.read_json(state_path)
                    except (OSError, ValueError) as error:
                        state = {"status": "deferred", "lastError": f"pipeline state unreadable: {error}"}
                    if movie_failure:
                        state = {**state, "failureClass": movie_failure}
                    milestones = set(state.get("progressMilestones", []))
                    improved = strict_pipeline.advance_progress(current, milestones)
                    current["progressMilestones"] = sorted(milestones)
                    if success:
                        current.update(status="fulfilled", lastError=None, missingEpisodeIds=[],
                                       failureStreak=0, failureClass=None)
                        if unneeded:
                            current["repairUnneeded"] = True
                        elif current.get("audioUpgrade"):
                            current.update(monitor=True, nextAttempt=time.time() + strict_pipeline.AUDIO_UPGRADE_INTERVAL_SECONDS)
                        elif current["kind"] == "tv" and strict_mode(current) != "legacy":
                            current.update(monitor=True, nextAttempt=time.time() + min(
                                86400, max(300, STRICT_SETTINGS["evidenceTTL"] / 2)))
                        _write_job(current)
                        log("strm repair closed; the published files play:" if unneeded
                            else "strm job complete:", job["id"], job["title"])
                    else:
                        current["attempts"] = int(current.get("attempts") or 0) + 1
                        current["failureStreak"] = (0 if improved else
                            int(current.get("failureStreak", current["attempts"] - 1)) + 1)
                        delay = strict_pipeline.retry_delay(max(1, current["failureStreak"]))
                        if state.get("failureClass") in (
                                "cache-preparation", "source-rotation", "dependency-unavailable",
                                "attempt-yield", "indexing", "discovery"):
                            delay = strict_pipeline.retry_delay(1)
                        elif (current["kind"] == "tv" and strict_pipeline.variable_source_failure(
                                state.get("lastError"))) or job.get("lastError") == MOVIE_SOURCES_SLOW:
                            delay = min(delay, strict_pipeline.retry_delay(3))
                        if state.get("failureClass") == "source-rotation":
                            current["failureStreak"] = 0
                        awaiting = state.get("status") == "awaiting-release"
                        if awaiting:
                            current["releaseChecks"] = 1 if improved else int(current.get("releaseChecks", 0)) + 1
                            current["failureStreak"] = 0
                            delay = strict_pipeline.retry_delay(current["releaseChecks"])
                        current["nextAttempt"] = time.time() + delay
                        current.update(status=state.get("status") or "deferred",
                                       lastError=None if awaiting else
                                       state.get("lastError") or job.get("lastError")
                                       or "stream fulfillment not ready; retry scheduled",
                                       statusDetail=state.get("statusDetail"),
                                       failureClass=state.get("failureClass"),
                                       missingEpisodeIds=state.get("missingEpisodeIds", []),
                                       nearestGap=state.get("nearestGap"))
                        _write_job(current)
                        log("strm job deferred:", job["id"], job["title"], "retry_seconds", delay)
            finally:
                ACTIVE_JOB_IDS.discard(job["id"])
                ACTIVE_JOB_KEYS.pop(job["id"], None)
        return True
    finally:
        if job:
            with JOB_LOCK:
                ACTIVE_JOB_IDS.discard(job["id"])
                ACTIVE_JOB_KEYS.pop(job["id"], None)
        MAINTENANCE_LOCK.release_job()


def job_worker(allow_repairs):
    while True:
        try:
            worked = job_tick(allow_repairs)
        except Exception as error:
            log("job scheduler deferred after error:", error)
            worked = False
        if not worked:
            JOB_WAKE.wait(20)
            JOB_WAKE.clear()

# ----- User deletion tombstones (Jellyfin "Delete media" on a streamed title) -----
# Partial deletes (an episode or season inside a surviving series folder) are
# not tombstoned; the normal pipeline may republish them.

def _published_path(job):
    """Where a job's title is (or would be) published: series dir or movie file."""
    if job.get("kind") == "movie":
        return job.get("targetPath") or movie_strm_path(job["title"], job.get("year"))
    if job.get("kind") != "tv":
        return None
    show = (os.path.dirname(job["targetPath"]) if job.get("targetPath")
            else _tv_show_dir(job["title"], job.get("year")))
    if job.get("targetPath") and re.fullmatch(
            r"(?i)Season \d+(?: - Added [0-9a-f]{12})?", os.path.basename(show)):
        show = os.path.dirname(show)
    return show

def _deletion_root(kind):
    return {"tv": SPOOF_ROOT_TV, "movie": SPOOF_ROOT_MOVIE}.get(kind)

def _deletion_target_allowed(kind, path):
    root = _deletion_root(kind)
    if not root or not path:
        return False
    path, root = os.path.abspath(path), os.path.abspath(root)
    if path == root or not strict_pipeline.contained(path, root):
        return False
    top = os.path.relpath(path, root).split(os.sep)[0]
    if top in ("_staging", ".strmbridge", "..") or top.startswith("."):
        return False
    return not any(strict_pipeline.contained(path, os.path.abspath(guarded)) for guarded in (
        STRICT_STAGING_ROOT, os.path.join(STRMROOT, ".strmbridge")))

def _deletion_parent_healthy(kind, state):
    """A missing/stale/emptied mount must never look like a user deletion."""
    root = _deletion_root(kind)
    try:
        count = len(os.listdir(root)) if os.path.isdir(root) else -1
    except OSError as error:
        log("strm deletion sweep: library root unreadable:", root, error)
        count = -1
    previous = int(state["parents"].get(kind) or 0)
    if count >= 0:
        state["parents"][kind] = count
    healthy = count >= STRM_DELETE_MIN_PARENT_ENTRIES and count * 2 >= previous
    if not healthy:
        log("strm deletion sweep: library root not trusted; no deletions inferred:",
            root, "entries", count, "previous", previous)
    return healthy

def _tombstone_hashes(job, record):
    hashes = set(record.get("hashes") or [])
    try:
        state = strict_pipeline.read_json(
            os.path.join(os.path.dirname(JOBS_DIR), "pipeline", job["id"] + ".json"))
        hashes.update(str(entry["source"]["hash"]).lower()
                      for entry in (state.get("admitted") or {}).values()
                      if (entry.get("source") or {}).get("hash"))
    except (OSError, ValueError, KeyError, TypeError, AttributeError) as error:
        log("strm deletion: pipeline state unreadable:", job["id"], error)
    return sorted(hashes)

def _tombstone_deleted_job(job_id, record, now):
    with JOB_LOCK:
        current = _read_job(_job_path(job_id))
        if (not current or current.get("status") == "cancelled"
                or job_id in ACTIVE_JOB_IDS or os.path.lexists(record["path"])):
            return None
        current.update(
            status="cancelled", statusDetail=STRM_DELETE_REASON, lastError=STRM_DELETE_REASON,
            deletedByUser=now, publishedPath=record["path"], seerrDeletePending=True,
            nextAttempt=0, revision=time.time_ns(),
        )
        _write_job(current)
    log("strm job tombstoned:", job_id, current.get("title"), "->", STRM_DELETE_REASON,
        record["path"])
    for hash_ in _tombstone_hashes(current, record):
        try:
            torrserver_remove_if_orphan(hash_, STRM_DELETE_REASON)
        except Exception as error:
            log("strm deletion: torrent release deferred to periodic cleanup:", hash_, error)
    return current

def strm_deletion_sweep(now=None):
    now = time.time() if now is None else now
    state_path = os.path.join(os.path.dirname(JOBS_DIR), "deletion-sweep.json")
    state = strict_pipeline.read_json(state_path)
    state["parents"] = dict(state.get("parents") or {})
    previous = state.get("jobs") or {}
    healthy = {kind: _deletion_parent_healthy(kind, state) for kind in ("tv", "movie")}
    tracked, confirmed = {}, []
    for job in list_jobs():
        kind = job.get("kind")
        if kind not in healthy or job.get("status") == "cancelled":
            continue
        record = dict(previous.get(job["id"]) or {})
        path = _published_path(job)
        if _deletion_target_allowed(kind, path) and os.path.lexists(path):
            hashes = set(record.get("hashes") or [])
            if kind == "movie" and os.path.isfile(path) and (hash_ := _stream_source_key(path)):
                hashes.add(hash_.lower())
            tracked[job["id"]] = {"path": path, "hashes": sorted(hashes), "observed": now}
            continue
        if not record.get("path") or not _deletion_target_allowed(kind, record["path"]):
            continue
        if os.path.lexists(record["path"]) or not healthy[kind]:
            record.pop("missingSince", None)
        elif record.get("missingSince") is None:
            record["missingSince"] = now
            log("strm deletion suspected; confirming on next sweep:", job["id"], record["path"])
        elif now - float(record["missingSince"]) >= STRM_DELETE_CONFIRM_SECONDS:
            confirmed.append((job["id"], record))
        tracked[job["id"]] = record
    state["jobs"] = tracked
    strict_pipeline.atomic_json(state_path, state)
    for job_id, record in confirmed:
        if _tombstone_deleted_job(job_id, record, now):
            tracked.pop(job_id, None)
    if confirmed:
        strict_pipeline.atomic_json(state_path, state)
    seerr_done = {}
    for job in list_jobs():
        if not (job.get("status") == "cancelled" and job.get("deletedByUser")
                and job.get("seerrDeletePending")):
            continue
        key = (job.get("kind"), str(job.get("tmdbId") or job.get("externalId") or job["id"]))
        if key not in seerr_done:
            seerr_done[key] = seerr_delete_media(job)
        if not seerr_done[key]:
            continue
        with JOB_LOCK:
            current = _read_job(_job_path(job["id"]))
            if current and current.get("status") == "cancelled" and current.get("seerrDeletePending"):
                current.pop("seerrDeletePending", None)
                current["seerrMediaDeleted"] = time.time()
                _write_job(current)

def strm_deletion_worker():
    time.sleep(60)
    while True:
        try:
            strm_deletion_sweep()
        except Exception as e:
            log("strm deletion sweep failed:", e)
        time.sleep(max(60, STRM_DELETE_SWEEP_SECONDS))

def _read_health_state():
    try:
        with open(HEALTH_STATE_PATH, encoding="utf-8") as handle:
            state = json.load(handle)
            if not isinstance(state, dict):
                raise ValueError("STRM health state must be an object")
            return state
    except FileNotFoundError:
        return {}

def _write_health_state(state):
    strict_pipeline.atomic_json(HEALTH_STATE_PATH, state)

def _jellyfin_strm_media():
    media = []
    start = 0
    while True:
        page = _jf_media_page(
            start, 100, fields="Path,ProviderIds,ProductionYear,SeriesName,SeriesId,ParentIndexNumber",
        )
        items = page.get("Items") or []
        for item in items:
            jellyfin_path = str(item.get("Path") or "")
            if (not jellyfin_path.startswith(JF_STRM_ROOT + "/")
                    or not jellyfin_path.endswith(".strm")):
                continue
            local_path = os.path.join(
                STRMROOT, os.path.relpath(jellyfin_path, JF_STRM_ROOT),
            )
            if os.path.isfile(local_path):
                summary = {key: item.get(key) for key in (
                    "Id", "Type", "Name", "Path", "RunTimeTicks", "SeriesId",
                    "ParentIndexNumber", "SeriesName", "ProductionYear",
                )}
                summary["ProviderIds"] = item.get("ProviderIds") or {}
                media.append((local_path, summary))
        start += len(items)
        finished = not items or start >= page.get("TotalRecordCount", 0)
        if items:
            del item
        del items, page
        if finished:
            break
    media.sort(key=lambda entry: entry[0])
    return media

def _jellyfin_series_details(series_id):
    raw, _ = http_get(
        f"{JF_URL}/Items?"
        + urlencode({"Ids": series_id, "Fields": "ProviderIds,ProductionYear"}),
        headers=jellyfin_headers(),
        timeout=15,
    )
    items = json.loads(raw).get("Items") or []
    if not items:
        raise ValueError(f"Jellyfin series not found: {series_id}")
    return items[0]

def _existing_stream_healthy(path, *, observation=None, runtime_ticks=None, check_speed=False,
                             next_speed_offset=0, expected_source=None):
    """Check delivery; optionally measure idle-time flow beyond the cached prefix."""
    speed_check, data = False, bytearray()
    try:
        with open(path, encoding="utf-8") as handle:
            url = handle.readline().strip()
        if not url:
            return False
        if observation is not None:
            observation["source"] = hashlib.sha256(url.encode()).hexdigest()
        parsed = urlparse(url)
        if parsed.path.startswith(hls_sources.PLAY_PATH):
            # With HLS switched off these files cannot play, so let repair replace them.
            return HLS.health(url) if HLS else False
        if not parsed.path.startswith("/stream/"):
            raise ValueError("STRM health probe requires a TorrServer stream path")
        origin_url = f"{TORR}{parsed.path}?{parsed.query}"
        start = STRM_HEALTH_PROBE_OFFSET
        probe_bytes = STRM_HEALTH_PROBE_BYTES
        total_bytes = 0
        speed_check = False
        required, speed_bytes = None, 0
        if gateway_metadata_available():
            cache_request = Request(
                url, headers={"X-STRM-Cache-Only": "true"}, method="HEAD",
            )
            with urlopen(cache_request, timeout=10) as cached:
                total_bytes = int(cached.headers.get("Content-Length") or 0)
                prefix_bytes = int(cached.headers.get("X-STRM-Prefix-Bytes") or 0)
                hot_bytes = int(cached.headers.get("X-STRM-Hot-Bytes") or 0)
                tail_bytes = int(cached.headers.get("X-STRM-Tail-Bytes") or 0)
            cached_end = prefix_bytes + hot_bytes
            if total_bytes > 0 and cached_end >= total_bytes - tail_bytes:
                return "cached"
            start = max(start, cached_end)
            if total_bytes > 0:
                if start >= total_bytes - tail_bytes:
                    start = cached_end
                speed_check = (check_speed and observation is not None
                               and type(runtime_ticks) in (int, float) and runtime_ticks > 0
                               and math.isfinite(runtime_ticks)
                               and not foreground_jobs_pending())
                if speed_check:
                    required = total_bytes / 1048576 / (runtime_ticks / 10000000) * STRM_HEALTH_SPEED_FACTOR
                    speed_bytes = max(probe_bytes, min(STRM_HEALTH_SPEED_PROBE_BYTES,
                        math.ceil(required * 1048576 * STRM_HEALTH_SPEED_MIN_SECONDS * 2)))
                    speed_start = max(start, next_speed_offset if observation["source"] == expected_source else 0)
                    if speed_start + speed_bytes <= total_bytes - tail_bytes:
                        start, probe_bytes = speed_start, speed_bytes
                    else:
                        speed_check = False
                probe_bytes = min(probe_bytes, total_bytes - tail_bytes - start)
        end = start + probe_bytes - 1
        request = Request(origin_url, headers={
            "Range": f"bytes={start}-{end}",
            "X-STRM-No-Read-Ahead": "true",
        })
        if speed_check:
            observation["speedProbe"] = True
        started = time.monotonic()
        flow_started, flow_bytes = None, 0
        next_guard = started
        with urlopen(request, timeout=TORR_STREAM_PROBE_TIMEOUT) as response:
            data = bytearray()
            while (len(data) < probe_bytes
                   and time.monotonic() - started < TORR_STREAM_PROBE_TIMEOUT):
                if observation is not None and time.monotonic() >= next_guard:
                    if playback_active() or speed_check and foreground_jobs_pending():
                        return None
                    next_guard = time.monotonic() + 0.5
                if observation is not None:
                    remaining = TORR_STREAM_PROBE_TIMEOUT - (time.monotonic() - started)
                    strict_pipeline.socket_timeout(response, max(0.001, min(5, remaining)))
                chunk = response.read1(min(65536, probe_bytes - len(data)))
                if not chunk:
                    break
                data.extend(chunk)
                if flow_started is None:
                    flow_started = time.monotonic()
                else:
                    flow_bytes += len(chunk)
            elapsed = max(time.monotonic() - started, 0.001)
            healthy = (
                response.getcode() == 206
                and response.headers.get("Content-Range", "").startswith(f"bytes {start}-")
                and len(data) == probe_bytes
            )
            if not healthy:
                log("strm health incomplete range:", path, len(data), "bytes in",
                    round(elapsed, 1), "s")
            elif speed_check and flow_bytes > 0:
                flow_seconds = max(time.monotonic() - flow_started, 0.001)
                speed = flow_bytes / 1048576 / flow_seconds
                observation.update(speedMiBps=round(speed, 4), requiredMiBps=round(required, 4))
                # A short fast burst may clear a strike, but cannot condemn a source.
                if speed >= required:
                    observation["speedOK"] = True
                elif (probe_bytes >= speed_bytes
                      and flow_seconds >= STRM_HEALTH_SPEED_MIN_SECONDS):
                    observation["speedOK"] = False
                observation["rangeEnd"] = start + probe_bytes
            if speed_check and not healthy and len(data) >= STRM_HEALTH_PROBE_BYTES:
                # A larger speed sample timing out is not a failed small liveness probe.
                return None
            return healthy
    except HTTPError as e:
        if e.code in (429, 503):
            return None
        if e.code != 416:
            log("strm health probe failed:", path, e)
            return False
        try:
            request = Request(
                origin_url,
                headers={
                    "Range": f"bytes=-{STRM_HEALTH_PROBE_BYTES}",
                    "X-STRM-No-Read-Ahead": "true",
                },
            )
            with urlopen(request, timeout=TORR_STREAM_PROBE_TIMEOUT) as response:
                return len(response.read(STRM_HEALTH_PROBE_BYTES)) > 0
        except Exception as suffix_error:
            log("strm health suffix probe failed:", path, suffix_error)
            return None if getattr(suffix_error, "code", None) in (429, 503) else False
    except Exception as e:
        log("strm health probe failed:", path, e)
        if speed_check and len(data) >= STRM_HEALTH_PROBE_BYTES:
            return None
        return False

def _stream_source_key(path):
    try:
        with open(path, encoding="utf-8") as handle:
            parsed = urlparse(handle.readline().strip())
        link = (parse_qs(parsed.query).get("link") or [None])[0]
        return link or None
    except OSError:
        return None

def _health_batch(media, state):
    if not media:
        return []
    cursor = int(state.get("cursor", 0))
    failures = state.get("failures") or {}
    slow = state.get("slowFailures") or {}
    # Recheck failed sources next cycle, rather than after another whole-library
    # rotation; reserve half the batch for discovering other broken items.
    retry_paths = sorted(
        (path for path, _ in media if int(failures.get(path, 0)) > 0),
        key=lambda path: ((state.get("lastProbe") or {}).get(path, 0), path),
    )[:max(1, STRM_HEALTH_BATCH_SIZE // 2)]
    slow_paths = sorted((path for path, _ in media if int(slow.get(path, 0)) > 0
                         and path not in retry_paths),
                        key=lambda path: ((state.get("lastProbe") or {}).get(path, 0), path))
    # Leave a speed-check slot for a different source to corroborate origin health.
    if slow_paths and len(retry_paths) < max(1, STRM_HEALTH_BATCH_SIZE // 2):
        retry_paths.append(slow_paths[0])
    by_path = dict(media)
    batch = [(path, by_path[path], None) for path in retry_paths]
    chosen = set(retry_paths)
    for offset in range(len(media)):
        if len(batch) >= STRM_HEALTH_BATCH_SIZE:
            break
        path, item = media[(cursor + offset) % len(media)]
        if path not in chosen:
            batch.append((path, item, (cursor + offset + 1) % len(media)))
            chosen.add(path)
    return batch

def strm_health_tick():
    media = _jellyfin_strm_media()
    state = _read_health_state()
    failures = state.get("failures") or {}
    slow = state.get("slowFailures") or {}
    slow_checked = state.get("slowChecked") or {}
    sources = state.get("sources") or {}
    speed_offsets = state.get("speedOffsets") or {}
    cursor = int(state.get("cursor") or 0)
    batch = _health_batch(media, state)
    results = []
    next_cursor = cursor
    last_probe = state.get("lastProbe") or {}
    speed_probes = 0
    for path, item, cursor_after in batch:
        with MAINTENANCE_LOCK.auxiliary():
            if playback_active():
                break
            observation = {}
            speed_check = speed_probes < STRM_HEALTH_SPEED_PROBES_PER_TICK
            healthy = _existing_stream_healthy(path, observation=observation,
                runtime_ticks=item.get("RunTimeTicks"), check_speed=speed_check,
                next_speed_offset=speed_offsets.get(path, 0), expected_source=sources.get(path))
            if observation.get("speedProbe"):
                speed_probes += 1
            if playback_active():
                break
            revision = observation.get("source")
            if revision:
                try:
                    with open(path, encoding="utf-8") as handle:
                        current = hashlib.sha256(handle.readline().strip().encode()).hexdigest()
                except OSError:
                    current = None
                if current != revision:
                    healthy = None
                    observation.pop("speedOK", None)
                elif sources.get(path) != revision:
                    failures.pop(path, None)
                    slow.pop(path, None)
                    slow_checked.pop(path, None)
                    sources[path] = revision
                    speed_offsets.pop(path, None)
                if current == revision and observation.get("rangeEnd"):
                    speed_offsets[path] = observation["rangeEnd"]
        results.append((path, item, healthy, observation))
        if cursor_after is not None:
            next_cursor = cursor_after
        last_probe[path] = time.time()
    # A dropped VPN looks like many dead sources. Only believe a failure when
    # another source delivered in the same round.
    origin_works = any(healthy is True for _, _, healthy, _ in results)
    replacements = 0
    queued_replacements = set()
    series_cache = {}
    for path, item, healthy, observation in results:
        speed_bad = healthy is True and observation.get("speedOK") is False
        speed_good_elsewhere = any(
            other != path and result is True and proof.get("speedOK") is True
            and proof.get("source") != observation.get("source")
            for other, _, result, proof in results)
        if healthy and not speed_bad:
            failures.pop(path, None)
            if healthy == "cached" or observation.get("speedOK") is True:
                slow.pop(path, None)
                slow_checked.pop(path, None)
            continue
        if speed_bad:
            failures.pop(path, None)
            if not speed_good_elsewhere:
                continue
            now = time.time()
            count = (int(slow.get(path, 0)) if now - slow_checked.get(path, 0)
                     <= STRM_HEALTH_SLOW_CONFIRM_SECONDS else 0) + 1
            slow[path], slow_checked[path] = count, now
            log("strm health slow source:", observation.get("source"),
                observation["speedMiBps"], "<", observation["requiredMiBps"], "MiB/s; strike", count)
        elif healthy is None or not origin_works:
            continue
        else:
            count = int(failures.get(path) or 0) + 1
            failures[path] = count
        if count >= STRM_HEALTH_FAILURE_THRESHOLD and replacements < 2:
            if playback_active():
                break
            if item.get("Type") == "Episode":
                series_id = item.get("SeriesId")
                season = item.get("ParentIndexNumber")
                if not series_id or season is None:
                    log("strm health cannot identify TV season:", path)
                    continue
                if series_id not in series_cache:
                    try:
                        series_cache[series_id] = _jellyfin_series_details(series_id)
                    except MAINTENANCE_ERRORS as error:
                        log("strm health series lookup deferred:", series_id, error)
                        continue
                series = series_cache[series_id]
                providers = series.get("ProviderIds") or {}
                tvdb_id, tmdb_id = providers.get("Tvdb"), providers.get("Tmdb")
                replacement_key = ("tv", series_id, int(season))
                if replacement_key in queued_replacements:
                    failures[path] = 0
                    continue
                enqueue_job(
                    "tv",
                    item.get("SeriesName") or series.get("Name") or "series",
                    series.get("ProductionYear"),
                    seasons=[int(season)],
                    external_id=int(tvdb_id) if str(tvdb_id or "").isdigit() else None,
                    tmdb_id=int(tmdb_id) if str(tmdb_id or "").isdigit() else None,
                    target_path=path,
                    priority=100,
                    speed_repair=speed_bad,
                )
            else:
                providers = item.get("ProviderIds") or {}
                tmdb_id = providers.get("Tmdb")
                replacement_key = ("movie", path)
                enqueue_job(
                    "movie",
                    item.get("Name") or os.path.splitext(os.path.basename(path))[0],
                    item.get("ProductionYear"),
                    external_id=int(tmdb_id) if str(tmdb_id or "").isdigit() else None,
                    target_path=path,
                    priority=100,
                    speed_repair=speed_bad,
                )
            queued_replacements.add(replacement_key)
            failures[path] = 0
            slow.pop(path, None)
            slow_checked.pop(path, None)
            replacements += 1
            log("strm health queued replacement:", path)
    current_paths = {path for path, _ in media}
    failures = {
        path: count for path, count in failures.items()
        if path in current_paths
    }
    state["cursor"] = next_cursor if media else 0
    state["failures"] = failures
    state["slowFailures"] = {path: count for path, count in slow.items() if path in current_paths}
    state["slowChecked"] = {path: at for path, at in slow_checked.items() if path in current_paths}
    state["sources"] = {path: revision for path, revision in sources.items() if path in current_paths}
    state["speedOffsets"] = {path: offset for path, offset in speed_offsets.items() if path in current_paths}
    state["lastProbe"] = {
        path: checked for path, checked in last_probe.items() if path in current_paths
    }
    _write_health_state(state)
    outcomes = [healthy for _, _, healthy, _ in results]
    log("strm health checked", len(outcomes), "failed", outcomes.count(False),
        "busy", outcomes.count(None), "replacements", replacements)

def strm_health_worker():
    while True:
        try:
            if not playback_active():
                strm_health_tick()
        except Exception as e:
            log("strm health worker failed:", e)
        time.sleep(STRM_HEALTH_INTERVAL_SECONDS)

def queued_spoof_items(kind):
    out = []
    for job in list_jobs(kind):
        if job.get("audioUpgrade") or job.get("status") == "cancelled" or (
                kind != "movie" and job.get("status") in strict_pipeline.TERMINAL):
            continue
        item = {
            "id": int(job["id"][:8], 16) & 0x7fffffff,
            "title": job["title"],
            "year": job.get("year") or 0,
            "monitored": True,
            "added": "0001-01-01T00:00:00Z",
            "jobStatus": job.get("status", "queued"),
            "lastError": job.get("lastError"),
            "nextRetry": job.get("nextAttempt"),
            "missingEpisodeIds": job.get("missingEpisodeIds", []),
            "attempts": job.get("attempts", 0),
        }
        if kind == "movie":
            path = job.get("targetPath") or movie_strm_path(job["title"], job.get("year"))
            has_file = (job.get("status") == "fulfilled"
                        and strict_pipeline.contained(os.path.realpath(path), os.path.realpath(STRMROOT))
                        and os.path.isfile(path))
            item.update({"hasFile": has_file, "tmdbId": job.get("externalId") or 0,
                         "status": "released" if has_file else "tba",
                         "isAvailable": has_file, "qualityProfileId": 1,
                         "rootFolderPath": SPOOF_ROOT_MOVIE})
        else:
            item.update({
                "tvdbId": job.get("externalId") or 0,
                "seasons": [
                    {"seasonNumber": season, "monitored": True}
                    for season in job.get("seasons") or []
                ],
            })
        out.append(item)
    return out

def _spoof_app(path):
    if path.startswith("/radarr/") or path == "/radarr": return "radarr", path[len("/radarr"):] or "/"
    if path.startswith("/sonarr/") or path == "/sonarr": return "sonarr", path[len("/sonarr"):] or "/"
    return None, path

def spoof_get(rawpath):
    parsed = urlparse(rawpath)
    path = parsed.path
    qs   = parse_qs(parsed.query or "")
    app, sub = _spoof_app(path)
    if not sub.startswith("/api/v3"): return None
    app = app or "radarr"
    subl = sub.lower()
    if subl.startswith("/api/v3/system/status"):
        common = {"buildTime":"2024-09-01T00:00:00Z","isProduction":True,"isAdmin":True,
                  "startupPath":"/","osName":"linux","runtimeName":"netcore","authentication":"none"}
        if app=="sonarr":
            return {"appName":"Sonarr","instanceName":"Sonarr","version":"4.0.10.2544","urlBase":"/sonarr",**common}
        return {"appName":"Radarr","instanceName":"Radarr","version":"5.14.0.9383","urlBase":"/radarr",**common}
    if subl.startswith("/api/v3/qualityprofile"):   return [{"id":1,"name":"Any"}]
    if subl.startswith("/api/v3/languageprofile"):  return [{"id":1,"name":"Any"}]
    if subl.startswith("/api/v3/language"):         return [{"id":1,"name":"Any"}]
    if subl.startswith("/api/v3/rootfolder"):
        root = SPOOF_ROOT_TV if app=="sonarr" else SPOOF_ROOT_MOVIE
        return [{"id":1,"path":root,"accessible":True,"freeSpace":1099511627776,"totalSpace":2199023255552,"unmappedFolders":[]}]
    if subl.startswith("/api/v3/tag"):              return []
    if subl.startswith("/api/v3/qualitydefinition"):return []
    if subl.startswith("/api/v3/movie/lookup") or subl.startswith("/api/v3/series/lookup"):
        if "/lookup/tmdb" in subl:
            tid = (qs.get("tmdbId",[None])[0] or qs.get("tvdbId",[None])[0] or "").strip()
            return tmdb_lookup("tmdb:"+tid, app) if tid else []
        term = (qs.get("term",[None])[0] or qs.get("query",[None])[0] or "").strip()
        return tmdb_lookup(term, app)
    if subl.startswith("/api/v3/movie") and app=="radarr":  return queued_spoof_items("movie")
    if subl.startswith("/api/v3/series") and app=="sonarr": return queued_spoof_items("tv")
    return []

def spoof_post(path, data):
    app, sub = _spoof_app(path)
    if not sub.startswith("/api/v3"): return None
    app = app or "radarr"
    subl = sub.lower()
    now = time.strftime("%Y-%m-%dT%H:%M:%SZ")
    if subl.startswith("/api/v3/movie"):
        title = extract(data,"title") or "movie"; year = extract(data,"year")
        job = enqueue_job("movie", title, year, external_id=extract(data,"tmdbId"))
        log("spoof: movie add ->", title, year)
        return {"id": int(job["id"][:8], 16) & 0x7fffffff, "title": title, "year": year or 0,
                "hasFile": False, "monitored": True, "tmdbId": extract(data,"tmdbId") or 0, "added": now}
    if subl.startswith("/api/v3/series"):
        title = extract(data,"title") or "series"; year = extract(data,"year")
        seasons = [s.get("seasonNumber") for s in (extract(data,"seasons") or []) if s.get("monitored")]
        if not seasons:
            seasons = seerr_requested_seasons(extract(data,"tvdbId"))
            if seasons:
                log("spoof: recovered requested seasons from Seerr ->", seasons)
        job = enqueue_job("tv", title, year, seasons, extract(data,"tvdbId"))
        log("spoof: series add ->", title, year, "seasons", seasons)
        return {"id": int(job["id"][:8], 16) & 0x7fffffff, "title": title, "year": year or 0,
                "monitored": True, "tvdbId": extract(data,"tvdbId") or 0, "added": now}
    if subl.startswith("/api/v3/command"):
        return {"id": 1, "status": "queued", "name": extract(data,"name") or "cmd"}
    return {"id": 1, "status": "ok"}

class Handler(BaseHTTPRequestHandler):
    def log_message(self, format, *args):
        # Seerr sends its key in the address; keep it out of the log.
        super().log_message("%s", re.sub(r"(?i)((?:apikey|secret|sig)=)[^&\s\"]+", r"\1***", format % args))

    def _json(self, code, obj):
        try:
            payload = json.dumps(obj).encode("utf-8")
            self.send_response(code)
            self.send_header("Content-Type","application/json; charset=utf-8")
            self.send_header("Content-Length", str(len(payload)))
            self.end_headers()
            self.wfile.write(payload)
        except (BrokenPipeError, ConnectionResetError):
            pass

    def do_HEAD(self):
        if HLS and self.path.startswith(hls_sources.PLAY_PATH):
            return HLS.handle(self, head=True)
        self.send_error(501, "Unsupported method ('HEAD')")

    def do_GET(self):
        if HLS and self.path.startswith(hls_sources.PLAY_PATH):
            return HLS.handle(self)
        if self.path.startswith("/healthz"):
            return self._json(200, {"ok": True})
        if self.path.startswith("/debug/env"):
            return self._json(200, {
                "PROWLARR": PROWLARR, "TORRSERVER": TORR, "STRM_ROOT": STRMROOT,
                "JF_URL": JF_URL, "has_PROWLARR_KEY": bool(PKEY),
                "has_JF_KEY": bool(JF_KEY), "has_SECRET": bool(SECRET),
                "PUBLIC_TORRSERVER_BASE": PUB_TORR or None
            })
        parsed = urlparse(self.path)
        if parsed.path == "/hls/status":
            if not SECRET or not authorized(parsed.path, dict(self.headers), {}):
                return self._json(403, {"error": "authenticated operator token required"})
            return self._json(200, HLS.store.summary() if HLS else {"enabled": False})
        if parsed.path == "/hls/comparisons":
            if not SECRET or not authorized(parsed.path, dict(self.headers), {}):
                return self._json(403, {"error": "authenticated operator token required"})
            if not HLS:
                return self._json(503, {"enabled": False})
            try:
                return self._json(200, HLS.store.comparisons(
                    (parse_qs(parsed.query).get("identity") or [""])[0]))
            except ValueError:
                return self._json(400, {"error": "valid media identity required"})
        if parsed.path == "/cache-pins":
            # Torrent hashes strmbridge owns (published, staged, candidates,
            # journals, warm leases, in-flight). The range-cache gateway never
            # evicts these and skips eviction entirely if this route fails.
            try:
                if parse_qs(parsed.query).get("scope") == ["ready"]:
                    hashes, keys = cache_pins()
                    return self._json(200, {"hashes": sorted(hashes), "keys": sorted(keys)})
                hashes = referenced_torrent_hashes()
                with ACTIVE_TORRENT_LOCK:
                    hashes.update(ACTIVE_TORRENT_HASHES)
            except Exception as error:
                return self._json(503, {"error": f"cache pins unavailable: {error}"})
            return self._json(200, {"hashes": sorted(hashes)})
        if parsed.path == "/playback/active":
            if not SECRET or not authorized(parsed.path, dict(self.headers), {}):
                return self._json(403, {"error": "authenticated operator token required"})
            return self._json(200, {"active": playback_active()})
        if parsed.path == "/state/snapshots":
            if not SECRET or not authorized(parsed.path, dict(self.headers), {}):
                return self._json(403, {"error": "authenticated operator token required"})
            if STATE_SNAPSHOTS is None:
                return self._json(503, {"error": "state snapshots are not configured"})
            try:
                return self._json(200, STATE_SNAPSHOTS.status())
            except (OSError, ValueError) as error:
                return self._json(503, {"error": f"snapshot status unreadable: {error}"})
        if parsed.path == "/jobs" or re.fullmatch(r"/jobs/[0-9a-f]{20}", parsed.path):
            if not SECRET or not authorized(parsed.path, dict(self.headers), {}):
                return self._json(403, {"error": "authenticated operator token required"})
            if parsed.path == "/jobs":
                return self._json(200, list_jobs())
            job_id = parsed.path.rsplit("/", 1)[1]
            job = _read_job(_job_path(job_id))
            if not job:
                return self._json(404, {"error": "job not found"})
            try:
                state = strict_pipeline.read_json(os.path.join(
                    os.path.dirname(JOBS_DIR), "pipeline", job_id + ".json"))
            except (OSError, ValueError) as error:
                return self._json(503, {"job": job, "error": f"pipeline state unreadable: {error}"})
            return self._json(200, {"job": job, "pipeline": state})
        if not spoof_authorized(self.path, self.headers):
            return self._json(401, {"error": "unauthorized"})
        try:
            sp = spoof_get(self.path)
        except Exception as e:
            log("spoof_get error:", e); return self._json(200, [])
        if sp is not None:
            return self._json(200, sp)
        self._json(404, {"ok": False, "error": "not found"})

    def do_POST(self):
        try:
            parsed = urlparse(self.path); qs = parse_qs(parsed.query or ""); path = parsed.path or "/"
            length = int(self.headers.get("content-length","0") or 0)
            if length < 0 or length > 1048576:
                return self._json(413, {"error": "request body exceeds 1 MiB"})
            raw = self.rfile.read(length) if length>0 else b"{}"
            try: data = json.loads(raw or b"{}")
            except Exception: data = {}
            if path == "/state/snapshots":
                if not SECRET or not authorized(path, dict(self.headers), {}):
                    return self._json(403, {"error": "authenticated operator token required"})
                if STATE_SNAPSHOTS is None:
                    return self._json(503, {"error": "state snapshots are not configured"})
                try:
                    return self._json(202, STATE_SNAPSHOTS.start())
                except RuntimeError as error:
                    return self._json(409, {"error": str(error)})
            control = re.fullmatch(r"/jobs/([0-9a-f]{20})/(retry|cancel)", path)
            if control:
                if not SECRET or not authorized(path, dict(self.headers), {}):
                    return self._json(403, {"error": "authenticated operator token required"})
                with JOB_LOCK:
                    job = _read_job(_job_path(control[1]))
                    if not job:
                        return self._json(404, {"error": "job not found"})
                    requalify = data.get("requalify", False)
                    if type(requalify) is not bool:
                        return self._json(400, {"error": "requalify must be a boolean"})
                    if requalify and (control[2] != "retry" or job.get("kind") != "tv"
                                      or not job.get("targetPath")
                                      or int(job.get("priority") or 0) < 100
                                      or strict_mode(job) != "strict"):
                        return self._json(400, {"error": "requalification requires an existing strict-TV repair"})
                    if requalify and job["id"] in ACTIVE_JOB_IDS:
                        return self._json(409, {"error": "repair is already running"})
                    if requalify:
                        strict_pipeline.invalidate_repair(sys.modules[__name__], job, job.get("seasons") or [],
                                                          reason="operator requalification")
                        job["requalifyLegacy"] = True
                        job.pop("repairUnneeded", None)
                    job.update(status="cancelled" if control[2] == "cancel" else "queued",
                               revision=time.time_ns(), nextAttempt=0)
                    if control[2] == "cancel":
                        job["lastError"] = "explicit operator cancellation; published files retained"
                    else:
                        job["lastError"] = None
                        job["priority"] = 100 if requalify else min(int(job.get("priority") or 0), 50)
                        job["operatorRetryAt"] = time.time()
                        for field in ("deletedByUser", "seerrDeletePending", "seerrMediaDeleted"):
                            job.pop(field, None)
                    _write_job(job)
                JOB_WAKE.set()
                return self._json(200, job)

            if path in ("/hook/jellyseerr", "/webhook/jellyseerr", "/hook/sonarr", "/hook/radarr"):
                if not authorized(path, dict(self.headers), qs):
                    log("403 forbidden webhook from", self.client_address, "path", path)
                    return self._json(403, {"ok": False, "error": "forbidden"})

                # Treat Jellyseerr "Test" as a no-op OK so the UI succeeds
                notif = str(data.get("notification_type","")).lower()
                if "test" in notif or (data.get("event") == "test"):
                    return self._json(200, {"ok": True, "note": "webhook test accepted"})

                info = parse_payload(data)
                title, year, typ = info.get("title"), info.get("year"), info.get("type") or "movie"
                season, episode  = info.get("season"), info.get("episode")
                if not title:
                    # No title? Likely a non-media webhook -> acknowledge without action
                    return self._json(200, {"ok": True, "note": "no media title in payload"})

                media = data.get("media") or {}
                kind = "tv" if typ.startswith("tv") else "movie"
                requested = data.get("seasons") or ([season] if season is not None else [])
                seasons = [s.get("seasonNumber") if isinstance(s, dict) else s for s in requested]
                job = enqueue_job(
                    kind, title, year, seasons,
                    external_id=(media.get("tvdbId") or data.get("tvdbId")) if kind == "tv"
                    else (media.get("tmdbId") or data.get("tmdbId")),
                    tmdb_id=(media.get("tmdbId") or data.get("tmdbId")) if kind == "tv" else None,
                )
                return self._json(202, {"ok": True, "jobId": job["id"], "status": job["status"]})

            if not spoof_authorized(self.path, self.headers):
                return self._json(401, {"error": "unauthorized"})
            sp = spoof_post(path, data)
            if sp is not None:
                return self._json(201, sp)

            return self._json(404, {"ok": False, "error": "not found"})
        except Exception as e:
            traceback.print_exc()
            return self._json(500, {"ok": False, "error": str(e)})

def recover_interrupted_jobs():
    if STATE_GUARD is None:
        raise RuntimeError("exclusive state ownership required for job recovery")
    with JOB_LOCK:
        if ACTIVE_JOB_IDS:
            raise RuntimeError("job recovery must precede worker startup")
        for job in list_jobs():
            if job.get("status") == "running":
                job.update(status="deferred", statusDetail="Worker restarted; retry pending")
                _write_job(job)
                log("recovered interrupted job:", job["id"])


def initialize_state():
    global STATE_GUARD, STATE_SNAPSHOTS
    if STATE_GUARD is not None:
        raise RuntimeError("state services already initialized")
    root = os.path.join(STRMROOT, ".strmbridge")
    guard = state_store.acquire_state(
        root, require_marker=os.getenv("STRM_STATE_REQUIRE_MARKER", "false").lower() == "true")
    try:
        destination = os.getenv("STRM_STATE_BACKUP_DIR", "").strip()
        if destination:
            STATE_SNAPSHOTS = state_store.SnapshotManager(
                root, destination,
                log=log, interval=int(os.getenv("STRM_STATE_BACKUP_INTERVAL_SECONDS", "86400")),
                keep=int(os.getenv("STRM_STATE_BACKUP_KEEP", "7")),
            )
        STATE_GUARD = guard
    except Exception:
        guard.close()
        raise


if __name__ == "__main__":
    missing = [
        name for name, value in (
            ("PROWLARR_API_KEY", PKEY),
            ("JF_API_KEY", JF_KEY),
            ("JF_USER_ID", JF_USER_ID),
            ("SECRET_TOKEN", SECRET),
            ("TMDB_API_KEY", TMDB_KEY),
        )
        if not value
    ]
    if missing:
        raise RuntimeError("missing required environment: " + ", ".join(missing))
    # Published folders/files must stay group-writable so Jellyfin (gid 1000,
    # inherited via setgid library dirs) can delete titles a user removes.
    os.umask(0o002)
    initialize_state()
    strict_pipeline.durable_makedirs(JOBS_DIR)
    recover_interrupted_jobs()
    HLS = hls_sources.configure(sys.modules[__name__])
    if HLS:
        threading.Thread(target=HLS.worker, name="hls-source-worker", daemon=True).start()
        if HLS.settings.get("backupDirectory"):
            threading.Thread(target=HLS.backup_worker, name="hls-backup-worker", daemon=True).start()
    if STATE_SNAPSHOTS is not None:
        threading.Thread(target=STATE_SNAPSHOTS.worker, name="state-snapshot-scheduler", daemon=True).start()
    for worker_number in range(JOB_WORKERS):
        threading.Thread(
            target=job_worker,
            args=(worker_number == 0,),
            name=f"strm-job-worker-{worker_number + 1}",
            daemon=True,
        ).start()
    threading.Thread(
        target=seerr_reconcile_worker,
        name="seerr-reconcile-worker",
        daemon=True,
    ).start()
    threading.Thread(
        target=torrserver_cleanup_worker,
        name="torrserver-cleanup-worker",
        daemon=True,
    ).start()
    threading.Thread(
        target=strm_health_worker,
        name="strm-health-worker",
        daemon=True,
    ).start()
    threading.Thread(
        target=strm_deletion_worker,
        name="strm-deletion-worker",
        daemon=True,
    ).start()
    threading.Thread(
        target=jf_metadata_worker,
        name="jellyfin-metadata-worker",
        daemon=True,
    ).start()
    ThreadingHTTPServer(("0.0.0.0", PORT), Handler).serve_forever()
