"""Bounded source-matched text subtitles for STRM libraries (stdlib only).

Call enqueue(path) after a STRM write and for bounded legacy discovery pages.
Call tick() from the serialized maintenance lane, not a playback request.
on_change receives [local_strm_path] and must return True after Jellyfin accepts
the targeted library refresh. State and sidecars live on the writable STRM mount.
Network work holds no state lock; revision guards discard obsolete results.
No embedded extraction or video/audio downloads are performed.
"""

import hashlib
import json
import strict_pipeline
import os
from pathlib import Path, PurePosixPath
import re
import threading
import time
import uuid
from urllib.error import URLError
from urllib.parse import parse_qs, quote, urlencode, urlsplit
from urllib.request import HTTPRedirectHandler, Request, build_opener
from http.client import HTTPException


TEXT_EXTENSIONS = {".srt", ".ass", ".ssa", ".vtt"}
VIDEO_EXTENSIONS = {".mkv", ".mp4", ".avi", ".m4v", ".ts", ".webm"}
LANGUAGES = {
    "eng": ("en", "english"), "heb": ("he", "hebrew", "iw"),
    "jpn": ("ja", "japanese"), "spa": ("es", "spanish"),
    "fra": ("fr", "fre", "french"), "deu": ("de", "ger", "german"),
    "ita": ("it", "italian"), "por": ("pt", "portuguese"),
    "rus": ("ru", "russian"), "ara": ("ar", "arabic"),
    "kor": ("ko", "korean"), "zho": ("zh", "chi", "chinese"),
    "hin": ("hi", "hindi"), "nld": ("nl", "dut", "dutch"),
    "pol": ("pl", "polish"), "swe": ("sv", "swedish"),
    "dan": ("da", "danish"), "nor": ("no", "norwegian"),
    "fin": ("fi", "finnish"), "tur": ("tr", "turkish"),
    "ell": ("el", "gre", "greek"), "ces": ("cs", "cze", "czech"),
    "ron": ("ro", "rum", "romanian"), "hun": ("hu", "hungarian"),
    "ukr": ("uk", "ukrainian"), "tha": ("th", "thai"),
    "vie": ("vi", "vietnamese"), "ind": ("id", "indonesian"),
}
LANGUAGE_ALIAS = {alias: code for code, aliases in LANGUAGES.items()
                  for alias in (code,) + aliases}
EXPECTED_ERRORS = (OSError, URLError, HTTPException, ValueError)


def language_code(value):
    return LANGUAGE_ALIAS.get(str(value).casefold(), "und")


def release_language_bonus(title):
    """Soft title hints, never proof of available tracks or a rejection rule."""
    title = " ".join(_words(str(title)))
    dual = bool(re.search(
        r"\bdual(?: audio)?\b|\bmulti(?! (?:subs?|subtitles?)\b)(?: audio)?\b", title))
    subs = bool(re.search(
        r"\b(?:(?:multi|multiple|eng|english) (?:subs?|subtitles?)|subbed|subtitled)\b",
        title,
    ))
    dubbed = bool(re.search(r"\bdubbed\b", title))
    english_audio = re.search(
        r"\b(?:(?:eng|english) (?:audio|dub|dubbed)|(?:audio|dub|dubbed) (?:eng|english)(?! (?:subs?|subtitles?)\b))\b",
        title)
    if english_audio:
        return 250 + 30 * dual
    return 100 * dual + 60 * subs + 30 * dubbed


def source_identity(url):
    query = parse_qs(urlsplit(url).query)
    source = (query.get("link") or query.get("hash") or [""])[0].lower()
    index = int((query.get("index") or ["0"])[0])
    if not re.fullmatch(r"[0-9a-f]{40}|[0-9a-f]{64}", source) or index < 1:
        raise ValueError("STRM does not identify a torrent file")
    return source, index


def _words(value):
    return re.findall(r"[a-z0-9]+", value.casefold())


def _episode(value):
    match = re.search(r"(?i)\bs(\d{1,3})[ ._-]*e(\d{1,4})(?!\d)", value)
    return tuple(map(int, match.groups())) if match else None


def matching_sidecars(files, video_index, languages=()):
    """Only same-source exact stems, scoped Subs folders, or unique episodes."""
    if not isinstance(files, list) or any(
        not isinstance(file, dict) or not isinstance(file.get("path"), str)
        or type(file.get("id")) is not int or type(file.get("length")) is not int
        or file["id"] < 1 or file["length"] < 0 for file in files
    ):
        raise ValueError("Invalid torrent file metadata")
    if len({file["id"] for file in files}) != len(files):
        raise ValueError("Ambiguous torrent file IDs")
    videos = [f for f in files
              if PurePosixPath(str(f.get("path", ""))).suffix.lower() in VIDEO_EXTENSIONS]
    video = next((f for f in videos if f.get("id") == video_index), None)
    if video is None:
        raise ValueError("Selected video is absent from torrent metadata")
    selected = PurePosixPath(video["path"])
    stem_words = _words(selected.stem)
    episode = _episode(selected.name)
    unique_episode = episode and sum(
        _episode(PurePosixPath(f["path"]).name) == episode for f in videos) == 1
    candidates = []
    for file in files:
        path = PurePosixPath(str(file.get("path", "")))
        if path.suffix.lower() not in TEXT_EXTENSIONS:
            continue
        if path.is_absolute() or ".." in path.parts:
            continue
        words = _words(path.stem)
        exact = words[:len(stem_words)] == stem_words
        scoped = any(_words(part) == stem_words for part in path.parts[:-1])
        same_episode = unique_episode and _episode(path.name) == episode
        single_video_subdir = (
            len(videos) == 1 and selected.parent in path.parents
            and any(part.casefold() in ("subs", "subtitles") for part in path.parts)
        )
        if not (exact or scoped or same_episode or single_video_subdir):
            continue
        # Do not infer a language from the movie/series title itself.
        labels = words[len(stem_words):] if exact else words
        labels += [part.casefold() for part in path.parts[:-1]
                   if _words(part) != stem_words]
        codes = {LANGUAGE_ALIAS[word] for word in labels if word in LANGUAGE_ALIAS}
        language = next(iter(codes)) if len(codes) == 1 else "und"
        candidates.append({
            "id": int(file["id"]), "path": str(path), "length": int(file["length"]),
            "language": language, "extension": path.suffix.lower(),
            "forced": "forced" in labels, "sdh": "sdh" in labels,
        })
    preferred = [language_code(lang) for lang in languages]
    candidates.sort(key=lambda f: (
        preferred.index(f["language"]) if f["language"] in preferred else len(preferred),
        f["language"] == "und", f["length"], f["id"],
    ))
    return candidates


def validate_text(payload, extension):
    encoding = "utf-16" if payload.startswith((b"\xff\xfe", b"\xfe\xff")) else "utf-8-sig"
    text = payload.decode(encoding)
    if "\x00" in text or not text.strip():
        raise ValueError("Subtitle is empty or binary")
    if extension == ".srt":
        valid = re.search(r"\d{1,2}:\d{2}:\d{2}[,.]\d{3}\s*-->\s*\d", text)
    elif extension == ".vtt":
        valid = text.lstrip().startswith("WEBVTT") and "-->" in text
    else:
        valid = "[Events]" in text and re.search(r"(?m)^Dialogue\s*:", text)
    if not valid:
        raise ValueError("Downloaded payload is not the declared subtitle format")
    return text.encode("utf-8")


class _NoRedirects(HTTPRedirectHandler):
    def redirect_request(self, req, fp, code, msg, headers, newurl):
        raise ValueError("Unexpected redirect from configured TorrServer")


class SubtitleCompanion:
    def __init__(self, root, torrserver_url, on_change, *, languages=(),
                 log=print, max_files=4, max_file_bytes=2 * 1024 * 1024,
                 max_total_bytes=4 * 1024 * 1024, timeout=8,
                 retry_seconds=300, recheck_seconds=86400, queue_limit=2048):
        self.root = Path(root).resolve()
        self.torrserver_url = torrserver_url.rstrip("/")
        if urlsplit(self.torrserver_url).scheme not in ("http", "https"):
            raise ValueError("TorrServer must have an HTTP(S) origin")
        if min(max_files, max_file_bytes, max_total_bytes, timeout,
               retry_seconds, recheck_seconds, queue_limit) <= 0:
            raise ValueError("Subtitle limits must be positive")
        self.on_change = on_change
        self.languages = languages
        self.log = log
        self.max_files = max_files
        self.max_file_bytes = max_file_bytes
        self.max_total_bytes = max_total_bytes
        self.timeout = timeout
        self.retry_seconds = retry_seconds
        self.recheck_seconds = recheck_seconds
        self.queue_limit = queue_limit
        self.state_path = self.root / ".strmbridge" / "subtitle-jobs.json"
        self.lock = threading.RLock()
        self.tick_lock = threading.Lock()
        self.opener = build_opener(_NoRedirects())

    def _path(self, path):
        path = Path(path).resolve()
        if not path.is_relative_to(self.root) or path.suffix.lower() != ".strm":
            raise ValueError("Subtitle job must be a STRM inside the configured library")
        return path

    def _read(self):
        try:
            state = json.loads(self.state_path.read_text(encoding="utf-8"))
        except FileNotFoundError:
            return {}
        if not isinstance(state, dict):
            raise ValueError("Invalid subtitle state")
        return state

    @staticmethod
    def _atomic(path, payload):
        strict_pipeline.atomic_file(path, lambda handle: handle.write(payload))

    def _save(self, state):
        strict_pipeline.atomic_json(self.state_path, state)

    def _owned_path(self, path, record):
        name = record["name"]
        if (Path(name).name != name or not name.startswith(path.stem + ".strmbridge.")
                or Path(name).suffix not in TEXT_EXTENSIONS):
            raise ValueError("Invalid managed subtitle path")
        return path.parent / name

    def _matches(self, path, record):
        target = self._owned_path(path, record)
        if target.is_symlink():
            return False
        try:
            if target.stat().st_size > self.max_file_bytes * 2:
                return False
            return hashlib.sha256(target.read_bytes()).hexdigest() == record["sha256"]
        except FileNotFoundError:
            return False

    def _invalidate(self, path, job):
        for record in job.get("files", []):
            if self._matches(path, record):
                self._owned_path(path, record).unlink()
        job["files"] = []
        job["refreshPending"] = True

    def enqueue(self, path):
        path = self._path(path)
        with self.lock:
            url = path.read_text(encoding="utf-8").strip()
            state = self._read()
            key = str(path.relative_to(self.root))
            old = state.get(key)
            if old and old["source"] == url:
                return True
            if not old and len(state) >= self.queue_limit:
                self.log("subtitle queue full; discovery must retry:", str(path))
                return False
            if old:
                self._invalidate(path, old)
            state[key] = {
                "source": url, "files": [], "attempts": 0, "nextAttempt": 0,
                "status": "pending", "refreshPending": bool(old),
                "revision": uuid.uuid4().hex,
            }
            self._save(state)
        return True

    def _request(self, request, limit):
        deadline = time.monotonic() + self.timeout
        with self.opener.open(request, timeout=self.timeout) as response:
            if response.status not in (200, 206):
                raise ValueError("Unexpected TorrServer status")
            if response.status == 206 and (
                request.get_header("Range") != f"bytes=0-{limit - 1}"
                or response.headers.get("Content-Range") != f"bytes 0-{limit - 1}/{limit}"
            ):
                raise ValueError("TorrServer returned an unexpected subtitle range")
            declared = response.headers.get("Content-Length")
            if declared is not None and int(declared) > limit:
                raise ValueError("TorrServer response exceeds subtitle byte budget")
            chunks = []
            received = 0
            while received <= limit:
                if time.monotonic() >= deadline:
                    raise TimeoutError("Subtitle response deadline exceeded")
                chunk = response.read1(min(65536, limit + 1 - received))
                if not chunk:
                    break
                chunks.append(chunk)
                received += len(chunk)
            if received > limit:
                raise ValueError("TorrServer response exceeds subtitle byte budget")
            return b"".join(chunks)

    def _files(self, torrent_hash):
        request = Request(
            self.torrserver_url + "/torrents",
            data=json.dumps({"action": "get", "hash": torrent_hash}).encode(),
            headers={"Content-Type": "application/json"},
        )
        data = json.loads(self._request(request, 2 * 1024 * 1024))
        if not isinstance(data, dict):
            raise ValueError("Invalid torrent metadata response")
        # file_stats is empty until a torrent wakes up; its saved list is enough for matching.
        try:
            files, _ = strict_pipeline.torrent_file_metadata(data, torrent_hash)
        except strict_pipeline.Deferred as error:
            raise ValueError(str(error)) from error
        if not files:
            raise ValueError("Torrent file metadata is not ready")
        return files

    def _download(self, torrent_hash, candidate):
        query = urlencode({"link": torrent_hash, "index": candidate["id"]}) + "&play"
        url = self.torrserver_url + "/stream/" + quote(
            PurePosixPath(candidate["path"]).name, safe="") + "?" + query
        request = Request(url, headers={"Range": f"bytes=0-{candidate['length'] - 1}"})
        payload = self._request(request, candidate["length"])
        if len(payload) != candidate["length"]:
            raise ValueError("Incomplete subtitle sidecar")
        return validate_text(payload, candidate["extension"])

    def tick(self):
        """Process at most one due item; caller must pause for foreground use."""
        if not self.tick_lock.acquire(blocking=False):
            return False
        try:
            with self.lock:
                state = self._read()
                due = [(key, job) for key, job in state.items()
                       if job["nextAttempt"] <= time.time()]
                if not due:
                    return False
                key, job = min(due, key=lambda pair: pair[1]["nextAttempt"])
            self._run_job(key, job)
            return True
        finally:
            self.tick_lock.release()

    def _guarded_state(self, key, job, path, *, missing=False):
        """Called under the state lock; reject stale snapshots, including A-B-A."""
        state = self._read()
        latest = state.get(key)
        if (latest is None or latest.get("revision") != job.get("revision")
                or latest["source"] != job["source"]):
            return None
        try:
            current = path.read_text(encoding="utf-8").strip()
        except FileNotFoundError:
            return state if missing else None
        if current != job["source"]:
            self.enqueue(path)
            return None
        return None if missing else state

    def _commit(self, key, job, path, *, missing=False, delete=False):
        with self.lock:
            state = self._guarded_state(key, job, path, missing=missing)
            if state is None:
                return False
            if delete:
                del state[key]
            else:
                state[key] = job
            self._save(state)
            return True

    def _refresh(self, key, job, path, *, missing=False):
        with self.lock:
            if self._guarded_state(key, job, path, missing=missing) is None:
                return False
        if not self.on_change([str(path)]):
            raise OSError("Jellyfin subtitle refresh was not accepted")
        job["refreshPending"] = False
        return self._commit(key, job, path, missing=missing)

    def _publish(self, key, job, path, record, payload):
        with self.lock:
            state = self._guarded_state(key, job, path)
            if state is None:
                return False
            target = self._owned_path(path, record)
            if target.exists() or target.is_symlink():
                raise ValueError("Refusing to overwrite an unmanaged/modified subtitle")
            job["files"] = [f for f in job["files"] if f["name"] != record["name"]]
            job["files"].append(record)
            job["refreshPending"] = True
            state[key] = job
            # Journal and publish in one short critical section; enqueue either
            # invalidates this file afterwards or prevents this revision publishing.
            self._save(state)
            self._atomic(target, payload)
            return self._guarded_state(key, job, path) is not None

    def _run_job(self, key, job):
        path = self._path(self.root / key)
        missing = False
        try:
            try:
                current = path.read_text(encoding="utf-8").strip()
            except FileNotFoundError:
                missing = True
                with self.lock:
                    if self._guarded_state(key, job, path, missing=True) is None:
                        return
                    self._invalidate(path, job)
                    if not self._commit(key, job, path, missing=True):
                        return
                if self._refresh(key, job, path, missing=True):
                    self._commit(key, job, path, missing=True, delete=True)
                return
            if current != job["source"]:
                self.enqueue(path)
                return
            with self.lock:
                if self._guarded_state(key, job, path) is None:
                    return
            if job.get("refreshPending") and not self._refresh(key, job, path):
                return
            source, index = source_identity(current)
            candidates = matching_sidecars(self._files(source), index, self.languages)
            budget = 0
            selected = []
            for candidate in candidates:
                size = candidate["length"]
                if not 0 < size <= self.max_file_bytes or budget + size > self.max_total_bytes:
                    continue
                selected.append(candidate)
                budget += size
                if len(selected) >= self.max_files:
                    break
            job["matchingSidecars"] = len(candidates)
            job["selectedSidecars"] = len(selected)
            for candidate in selected:
                labels = [str(candidate["id"]), candidate["language"]]
                if candidate["forced"]:
                    labels.append("forced")
                if candidate["sdh"]:
                    labels.append("sdh")
                name = path.stem + ".strmbridge." + ".".join(labels) + candidate["extension"]
                with self.lock:
                    if self._guarded_state(key, job, path) is None:
                        return
                    previous = next((f for f in job["files"] if f["name"] == name), None)
                    if previous and self._matches(path, previous):
                        continue
                    target = path.parent / name
                    if target.exists() or target.is_symlink():
                        raise ValueError("Refusing to overwrite an unmanaged/modified subtitle")
                payload = self._download(source, candidate)
                record = {
                    "name": name, "language": candidate["language"],
                    "sha256": hashlib.sha256(payload).hexdigest(),
                }
                if not self._publish(key, job, path, record, payload):
                    return
            if job.get("refreshPending") and not self._refresh(key, job, path):
                return
            job.update(
                status=("ready" if job["files"] else
                        "sidecars_exceed_limits" if candidates else "no_matching_sidecars"),
                attempts=0, nextAttempt=time.time() + self.recheck_seconds,
            )
            job.pop("error", None)
            self._commit(key, job, path)
        except EXPECTED_ERRORS as error:
            job["attempts"] += 1
            job["nextAttempt"] = time.time() + min(
                self.recheck_seconds, self.retry_seconds * 2 ** min(job["attempts"] - 1, 8))
            job["status"] = "retry"
            job["error"] = type(error).__name__
            if self._commit(key, job, path, missing=missing):
                self.log("subtitle companion deferred:", str(path), type(error).__name__, str(error))

    def availability(self, path, media_streams=(), *, full_cache=False):
        """Report readiness without treating embedded discovery as extraction."""
        path = self._path(path)
        with self.lock:
            job = self._read().get(str(path.relative_to(self.root)), {})
            try:
                same_source = job.get("source") == path.read_text(encoding="utf-8").strip()
            except FileNotFoundError:
                same_source = False
            external = [record["language"] for record in job.get("files", [])
                        if same_source and self._matches(path, record)]
            embedded = [stream for stream in media_streams
                        if stream.get("Type") == "Subtitle" and not stream.get("IsExternal")]
            return {
                "provider": "source-torrent-sidecars",
                "externalTextReady": sorted(set(external)),
                "embedded": ("eligible_after_full_cache" if full_cache else "requires_full_cache")
                if embedded else "not_detected",
                "embeddedReady": False,
                "status": job.get("status", "not_queued") if same_source else "source_changed",
            }
