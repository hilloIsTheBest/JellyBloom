"""Bounded, identity-bound repair of missing original-language metadata."""

import argparse
import hashlib
import json
import os
import posixpath
from pathlib import Path
from urllib.error import HTTPError
from urllib.parse import urlencode, urlsplit
from urllib.request import Request, urlopen

PLUGIN = "/Plugins/7a146e2b-79d4-4a2d-bfb1-c416dc33c7bc/Configuration"


class Unavailable(Exception):
    pass


def _origin(url):
    parsed = urlsplit(url)
    if parsed.scheme not in ("http", "https") or not parsed.hostname or parsed.username or parsed.password:
        return None
    try:
        port = parsed.port
        return parsed.scheme, parsed.hostname, port if port is not None else (443 if parsed.scheme == "https" else 80)
    except ValueError:
        return None


def _allowed_path(item, roots):
    path = posixpath.normpath(item.get("Path") or "")
    return path.startswith("/") and any(
        path.startswith(posixpath.normpath(root).rstrip("/") + "/") for root in roots)


def local_source(item, source_root, jellyfin_root):
    try:
        if not source_root or not jellyfin_root:
            return None
        relative = Path(item.get("Path") or "").relative_to(jellyfin_root)
        root = Path(source_root).resolve(strict=True)
        path = (root / relative).resolve(strict=True)
        if not path.is_relative_to(root) or path.suffix.lower() != ".strm":
            return None
        with path.open("r", encoding="utf-8-sig") as source:
            if os.fstat(source.fileno()).st_size > 8192:
                return None
            return source.readline(8193).strip()
    except (OSError, ValueError, UnicodeError):
        return None


def _source(item, origins, read_source=None):
    if not str(item.get("Path") or "").lower().endswith(".strm"):
        return None
    urls = ([read_source(item) or ""] if read_source else
            [source.get("Path") or "" for source in item.get("MediaSources") or []])
    for url in urls:
        origin = _origin(url)
        if origin is not None and origin in origins:
            return url
    return None


def _items(get, **parameters):
    for offset in range(0, 20000, 200):
        page = get("/Items?" + urlencode({
            "Recursive": "true", "EnableImages": "false", "EnableUserData": "false",
            "Fields": "Path,ProviderIds,OriginalLanguage,MediaSources,SeriesId",
            "StartIndex": offset, "Limit": 200, "SortBy": "SortName", **parameters}))
        items = page.get("Items") or []
        yield from items
        if not items or offset + len(items) >= page.get("TotalRecordCount", 0):
            return
    raise Unavailable("metadata inventory exceeded its bounded page limit")


def repair(get, post, tmdb, *, apply=False, limit=10, automatic=False, read_source=None):
    if not 1 <= limit <= 100:
        raise ValueError("repair limit must be between 1 and 100")
    result = dict(inspected=0, attempted=0, planned=0, repaired=0, noIdentity=0, noSource=0,
                  deferred=False, unavailable=False)
    status = get("/StrmMediaInfo/Status")
    if status.get("OriginalLanguageRepair") is not True:
        if automatic:
            return result
        raise Unavailable("the identity-bound metadata repair endpoint is unavailable")
    config = get(PLUGIN)
    if automatic and config.get("PreferEnglishWithOriginalFallback") is not True:
        return result
    roots = config.get("AllowedLibraryRoots") or []
    origins = {_origin(origin) for origin in config.get("AllowedSourceOrigins") or []}
    origins.discard(None)
    if not roots or not origins:
        raise Unavailable("engine metadata repair scope is not configured")
    for item in _items(get, IncludeItemTypes="Series,Movie"):
        result["inspected"] += 1
        if str(item.get("OriginalLanguage") or "").strip() or not _allowed_path(item, roots):
            continue
        tmdb_id = (item.get("ProviderIds") or {}).get("Tmdb")
        if not str(tmdb_id or "").isdigit():
            result["noIdentity"] += 1
            continue
        kind = "tv" if item.get("Type") == "Series" else "movie"
        source_item, source_url = item, _source(item, origins, read_source)
        if kind == "tv":
            source_item = next((episode for episode in _items(
                get, ParentId=item["Id"], IncludeItemTypes="Episode")
                if episode.get("SeriesId") == item["Id"] and _allowed_path(episode, roots)
                and _source(episode, origins, read_source)), None)
            source_url = _source(source_item, origins, read_source) if source_item else None
        if not source_url:
            result["noSource"] += 1
            continue
        status = get("/StrmMediaInfo/Status")
        if status.get("ViewerActive") or status.get("Busy"):
            result["deferred"] = True
            break
        result["attempted"] += 1
        details = tmdb(kind, str(tmdb_id))
        language = (details.get("original_language") or "").strip().lower()
        if str(details.get("id")) != str(tmdb_id) or not language.isalpha() or not 2 <= len(language) <= 3:
            raise Unavailable("TMDB original-language identity could not be verified")
        if language in ("und", "mul", "zxx", "mis", "xx"):
            result["unavailable"] = True
            if result["attempted"] >= limit:
                break
            continue
        request = {"SourceItemId": source_item["Id"], "TmdbId": str(tmdb_id),
                   "OriginalLanguage": language,
                   "SourceRevision": hashlib.sha256(source_url.strip().encode()).hexdigest()}
        result["planned"] += 1
        if apply:
            response = post("/StrmMediaInfo/" + item["Id"] + "/OriginalLanguage", request)
            if any(response.get(key) != value for key, value in {
                "ItemId": item["Id"], "TmdbId": str(tmdb_id), "OriginalLanguage": language,
                "SourceRevision": request["SourceRevision"]}.items()):
                raise Unavailable("metadata repair did not confirm the requested identity and revision")
            result["repaired"] += 1
        if result["attempted"] >= limit:
            break
    return result


def _json(url, headers, body=None):
    try:
        with urlopen(Request(url, headers=headers,
                             data=json.dumps(body).encode() if body is not None else None), timeout=30) as response:
            return json.load(response)
    except HTTPError as error:
        raise Unavailable("metadata endpoint returned HTTP " + str(error.code)) from None
    except (OSError, ValueError):
        raise Unavailable("metadata endpoint is unavailable or returned invalid JSON") from None


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--apply", action="store_true", help="apply verified repairs; otherwise dry-run")
    parser.add_argument("--limit", type=int, default=10)
    parser.add_argument("--source-root", default=os.environ.get("STRM_ROOT", "/strm"))
    parser.add_argument("--jellyfin-root", default=os.environ.get("JF_STRM_ROOT", "/media/stream-files"))
    arguments = parser.parse_args()
    base = os.environ.get("JF_URL", "").rstrip("/")
    key, tmdb_key = os.environ.get("JF_API_KEY"), os.environ.get("TMDB_API_KEY")
    if not base or not key or not tmdb_key:
        parser.error("JF_URL, JF_API_KEY and TMDB_API_KEY are required environment variables")
    headers = {"Authorization": 'MediaBrowser Token="' + key + '"', "Content-Type": "application/json"}
    try:
        result = repair(lambda path: _json(base + path, headers),
                        lambda path, body: _json(base + path, headers, body),
                        lambda kind, identity: _json("https://api.themoviedb.org/3/" + kind + "/" + identity
                                                    + "?" + urlencode({"api_key": tmdb_key}), {}),
                        apply=arguments.apply, limit=arguments.limit,
                        read_source=lambda item: local_source(item, arguments.source_root, arguments.jellyfin_root))
    except (Unavailable, ValueError) as error:
        parser.exit(1, str(error) + "\n")
    print(json.dumps({"apply": arguments.apply, **result}))


if __name__ == "__main__":
    main()
