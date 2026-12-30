"""Track evidence and English-first ranking; release names are not evidence."""

import json
import re
import subprocess
import time
from urllib.parse import urlsplit

class AudioUnavailable(ValueError):
    pass


def language(value):
    # Subtitle helpers import the pipeline, so shared aliases must resolve lazily.
    from strm_subtitles import language_code
    return language_code(str(value or "").lower().replace("_", "-").split("-", 1)[0])


def evidence(streams, *, kind="container"):
    tracks = []
    for stream in streams:
        if (stream.get("codec_type") or stream.get("Type", "").lower()) != "audio":
            continue
        tags = stream.get("tags") or {}
        title = str(tags.get("title") or stream.get("Title") or "")[:256]
        code = language(tags.get("language") or stream.get("Language"))
        if code == "und":
            for name in ("english", "japanese"):
                if re.search(r"\b" + name + r"\b", title, re.I):
                    code = language(name)
                    break
        disposition = stream.get("disposition") or {}
        commentary = bool(disposition.get("comment") or disposition.get("visual_impaired")
                          or re.search(r"\b(commentary|descriptive|audio description|visually impaired)\b",
                                       title, re.I))
        tracks.append({"index": stream.get("index", stream.get("Index")), "language": code,
                       "title": title, "commentary": commentary})
    if not tracks:
        raise AudioUnavailable("no actual audio streams were observed")
    return {"version": 1, "kind": kind, "checked": time.time(), "tracks": tracks,
            "languages": sorted({track["language"] for track in tracks if not track["commentary"]})}


def preference(observed, original=None, fallbacks=()):
    """English, original-language fallback, unknown, then known wrong languages."""
    if not isinstance(observed, dict) or observed.get("version") != 1:
        return 0
    languages = set(observed.get("languages") or [])
    if "eng" in languages:
        return 2
    original = language(original)
    if (original != "und" and original in languages
            or languages.intersection(language(value) for value in fallbacks if language(value) != "und")):
        return 1
    if "und" in languages:
        return 0
    return -1


def inspect_cached(url, *, timeout=15, check=lambda: None):
    """Read stream tags through the gateway without fetching uncached movie data."""
    if urlsplit(url).scheme not in ("http", "https"):
        raise AudioUnavailable("audio probe requires an engine HTTP source")
    check()
    try:
        result = subprocess.run(
            ["ffprobe", "-v", "error", "-rw_timeout", "5000000",
             "-protocol_whitelist", "http,https,tcp,tls",
             "-headers", "X-STRM-Cache-Only: true\r\nX-STRM-No-Read-Ahead: true\r\n",
             "-probesize", "2097152", "-analyzeduration", "1000000",
             "-show_entries", "stream=codec_type,index:stream_tags=language,title:stream_disposition=comment,visual_impaired",
             "-of", "json", url], capture_output=True, timeout=timeout, check=False)
        check()
        if result.returncode or len(result.stdout) > 1024 ** 2:
            raise AudioUnavailable("cached source audio metadata is unavailable")
        return evidence(json.loads(result.stdout).get("streams") or [])
    except (OSError, subprocess.TimeoutExpired, ValueError) as error:
        raise AudioUnavailable("cached source audio probe failed") from error


def inspect_bytes(encoded):
    try:
        result = subprocess.run(
            ["ffprobe", "-v", "error", "-protocol_whitelist", "pipe",
             "-format_whitelist", "mov,mpegts,aac,mp3,matroska,ogg", "-show_entries",
             "stream=codec_type,index:stream_tags=language,title:stream_disposition=comment,visual_impaired",
             "-of", "json", "pipe:0"], input=encoded, capture_output=True, timeout=15, check=False)
        if result.returncode:
            raise AudioUnavailable("bounded audio sample could not be inspected")
        observed = evidence(json.loads(result.stdout).get("streams") or [])
        decoded = subprocess.run(
            ["ffmpeg", "-nostdin", "-v", "error", "-xerror", "-threads", "2",
             "-protocol_whitelist", "pipe", "-format_whitelist", "mov,mpegts,aac,mp3,matroska,ogg",
             "-i", "pipe:0", "-map", "0:a:0", "-frames:a", "1", "-vn", "-sn",
             "-progress", "pipe:1", "-f", "null", "-"],
            input=encoded, capture_output=True, timeout=15, check=False)
        if decoded.returncode or not any(int(value) > 0 for value in re.findall(
                rb"^out_time_us=(\d+)$", decoded.stdout, re.M)):
            raise AudioUnavailable("bounded audio sample could not be decoded")
        observed["decoded"] = True
        return observed
    except (OSError, subprocess.TimeoutExpired, ValueError) as error:
        raise AudioUnavailable("bounded audio sample is unavailable") from error
