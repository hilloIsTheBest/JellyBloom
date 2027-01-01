#!/usr/bin/env python3
"""Configure the Compose add-on without displaying or overwriting credentials."""
import argparse
import getpass
import math
import os
from pathlib import Path
import re
import secrets
import shutil
import subprocess
from urllib.parse import urlsplit
import uuid


URLS = ("JELLYFIN_URL", "SEERR_URL", "PROWLARR_URL", "STREAM_URL")
KEYS = ("JELLYFIN_API_KEY", "SEERR_API_KEY", "PROWLARR_API_KEY", "TMDB_API_KEY", "SECRET_TOKEN")
DIRECTORIES = ("DATA_DIR", "CACHE_DIR", "LIBRARY_DIR", "BACKUP_DIR")


def read_env(path):
    values = {}
    for line in path.read_text().splitlines():
        if not line.strip() or line.lstrip().startswith("#"):
            continue
        key, separator, value = line.partition("=")
        if not separator or not re.fullmatch(r"[A-Z][A-Z0-9_]*", key):
            raise ValueError("unsupported environment syntax; use literal KEY=value entries")
        if value.startswith("'"):
            if not value.endswith("'") or len(value) < 2:
                raise ValueError(f"{key}: unterminated quoted value")
            value = value[1:-1].replace("\\'", "'")
        elif value.startswith('"'):
            raise ValueError(f"{key}: use unquoted or single-quoted literal values")
        else:
            value = value.split(" #", 1)[0].strip()
        values[key] = value
    return values


def directory(root, value):
    return root / Path(value).expanduser()


def validate(values, root=None):
    root = Path(__file__).resolve().parent if root is None else root
    errors = []
    for key, value in values.items():
        if any(ord(char) < 32 for char in value) or "\\" in value:
            errors.append(f"{key}: control characters and backslashes are unsupported")
    for key in URLS + (("HLS_PUBLIC_URL",) if values.get("HLS_SOURCES_ENABLED") == "true" else ()):
        try:
            url = urlsplit(values.get(key, ""))
            valid = (url.scheme in ("http", "https") and url.hostname and not url.username
                     and not url.password and not url.query and not url.fragment
                     and "YOUR-" not in url.netloc and url.hostname not in ("localhost", "127.0.0.1", "::1"))
            url.port
        except ValueError:
            valid = False
        if not valid:
            errors.append(f"{key}: use a container-reachable HTTP(S) URL, without embedded credentials")
    required_keys = KEYS + (("HLS_RESOLVER_TOKEN",) if values.get("HLS_SOURCES_ENABLED") == "true" else ())
    for key in required_keys:
        if not values.get(key) or any(char.isspace() for char in values[key]):
            errors.append(f"{key}: a nonempty credential without whitespace is required")
    if len(values.get("SECRET_TOKEN", "")) < 32:
        errors.append("SECRET_TOKEN: use at least 32 characters")
    try:
        uuid.UUID(values.get("JELLYFIN_USER_ID", ""))
    except ValueError:
        errors.append("JELLYFIN_USER_ID: copy the user's UUID from the Jellyfin dashboard")
    if not values.get("JELLYFIN_LIBRARY_PATH", "").startswith("/"):
        errors.append("JELLYFIN_LIBRARY_PATH: use the absolute path inside Jellyfin, not the host path")
    for key in ("PUID", "PGID", "CACHE_TOTAL_GB", "CACHE_STARTS_GB", "CACHE_WATCHED_GB", "MIN_FREE_GB"):
        if not values.get(key, "").isdigit():
            errors.append(f"{key}: a nonnegative integer is required")
    for key, minimum in (("STRICT_SPEED_EVIDENCE_TTL_SECONDS", 300),
                         ("STRM_HEALTH_SPEED_PROBE_BYTES", 1048576),
                         ("STRM_HEALTH_SPEED_PROBES_PER_TICK", 0),
                         ("STRM_HEALTH_SLOW_CONFIRM_SECONDS", 300)):
        if key in values and (not values[key].isdigit() or int(values[key]) < minimum):
            errors.append(f"{key}: an integer of at least {minimum} is required")
    for key in ("STRM_HEALTH_SPEED_FACTOR", "STRM_HEALTH_SPEED_MIN_SECONDS"):
        if key not in values:
            continue
        try:
            value = float(values[key])
            if not math.isfinite(value) or value < 1:
                raise ValueError
        except ValueError:
            errors.append(f"{key}: a finite number of at least 1 is required")
    if all(values.get(key, "").isdigit() for key in ("CACHE_TOTAL_GB", "CACHE_STARTS_GB", "CACHE_WATCHED_GB")):
        if int(values["CACHE_TOTAL_GB"]) < 1 or any(int(values[key]) > int(values["CACHE_TOTAL_GB"])
                                                 for key in ("CACHE_STARTS_GB", "CACHE_WATCHED_GB")):
            errors.append("cache shares must fit within a positive CACHE_TOTAL_GB")
    for key in DIRECTORIES:
        if (not values.get(key) or directory(root, values[key]).resolve() in (Path("/"), root.resolve())):
            errors.append(f"{key}: select a dedicated non-root directory")
    return errors


def save(root, values):
    values = {key: str(Path(value).expanduser()) if key in DIRECTORIES and value.startswith("~") else value
              for key, value in values.items()}
    errors = validate(values, root)
    if errors:
        raise ValueError("\n".join(errors))
    destination = root / ".env"
    if os.path.lexists(destination):
        raise ValueError(".env already exists; edit it or run --check instead")
    lines = []
    for line in (root / ".env.example").read_text().splitlines():
        key = line.partition("=")[0]
        lines.append(key + "='" + values[key].replace("'", "\\'") + "'" if key in values else line)
    fd = os.open(destination, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
    with os.fdopen(fd, "w") as handle:
        handle.write("\n".join(lines) + "\n")
    vpn = root / "vpn.env"
    if not os.path.lexists(vpn):
        fd = os.open(vpn, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
        with os.fdopen(fd, "w") as handle:
            handle.write((root / "vpn.env.example").read_text())
    paths = [directory(root, values[key]) for key in DIRECTORIES]
    paths += [directory(root, values["DATA_DIR"]) / part for part in ("bridge", "torrserver", "hls")]
    paths += [directory(root, values["LIBRARY_DIR"]) / part for part in ("TV", "Movies", "_staging")]
    for path in paths:
        path.mkdir(parents=True, exist_ok=True)


def check(root, values, online=False):
    errors = validate(values, root)
    for name in (".env", "vpn.env"):
        path = root / name
        if not path.is_file() or path.stat().st_mode & 0o077:
            errors.append(f"{name}: create it with permissions 600")
    for key in DIRECTORIES:
        path = directory(root, values.get(key, "__missing__"))
        if not path.is_dir() or not os.access(path, os.W_OK | os.X_OK):
            errors.append(f"{key}: the directory must exist and be writable")
        elif values.get("PUID", "").isdigit() and values.get("PGID", "").isdigit():
            uid, gid, info = int(values["PUID"]), int(values["PGID"]), path.stat()
            shift = 6 if uid == info.st_uid else 3 if gid == info.st_gid else 0
            if uid != 0 and (info.st_mode >> shift) & 3 != 3:
                errors.append(f"{key}: configured PUID/PGID needs write and directory traversal permission")
    if errors:
        return errors
    if not shutil.which("docker"):
        return ["Docker Compose is required; install Docker with its Compose plugin first"]
    result = subprocess.run(["docker", "compose", "config", "--quiet"], cwd=root, capture_output=True)
    if result.returncode:
        return ["Compose validation failed; inspect docker compose config --quiet locally"]
    if online:
        code = '''import json, webhook as w
checks = [
    ("Jellyfin", w.JF_URL + "/Users", w.jellyfin_headers()),
    ("Seerr", w.SEERR_URL + "/api/v1/settings/about", {"X-Api-Key": w.SEERR_KEY}),
    ("Prowlarr", w.PROWLARR + "/api/v1/indexer", {"X-Api-Key": w.PKEY}),
]
failed = False
for name, url, headers in checks:
    try:
        raw, _ = w.http_get(url, headers=headers, timeout=15)
        data = json.loads(raw)
        if name == "Jellyfin" and not any(u.get("Id", "").replace("-", "").lower() == w.JF_USER_ID.replace("-", "").lower() for u in data):
            raise ValueError("user missing")
        print(name + ": authenticated OK")
    except Exception:
        failed = True
        print(name + ": check URL, API key and container connectivity")
try:
    if not w.tmdb_get("/configuration"):
        raise ValueError("empty configuration")
    print("TMDB: authenticated OK")
except Exception:
    failed = True
    print("TMDB: check v3 API key and container connectivity")
raise SystemExit(1 if failed else 0)
'''
        result = subprocess.run(["docker", "compose", "exec", "-T", "bridge", "python3", "-c", code],
                                cwd=root, capture_output=True, text=True, timeout=120)
        print(result.stdout, end="")
        if result.returncode:
            return ["Online checks failed; bridge must be running; no credential values were displayed"]
    return []


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--check", action="store_true", help="validate existing settings without changing them")
    parser.add_argument("--online", action="store_true", help="also check credentials from the running bridge")
    args = parser.parse_args()
    if args.online and not args.check:
        parser.error("--online requires --check")
    root = Path(__file__).resolve().parent
    try:
        if args.check:
            errors = check(root, read_env(root / ".env"), args.online)
            if errors:
                raise ValueError("\n".join(errors))
            print("Configuration checks passed. Verify an actual request and playback before using the library.")
            return
        if os.path.lexists(root / ".env"):
            raise ValueError(".env already exists; edit it or run --check instead")
        values = read_env(root / ".env.example")
        for key in URLS:
            values[key] = input(key + " (reachable from containers): ").strip().rstrip("/")
        for key in KEYS[:-1]:
            values[key] = getpass.getpass(key + ": ").strip()
        values["JELLYFIN_USER_ID"] = input("Jellyfin user UUID from the dashboard: ").strip()
        values["JELLYFIN_LIBRARY_PATH"] = input("Library mount inside Jellyfin [/media/streams]: ").strip() or "/media/streams"
        for key in DIRECTORIES:
            values[key] = input(key + " [" + values[key] + "]: ").strip() or values[key]
        values["CACHE_TOTAL_GB"] = input("Total cache GB [500]: ").strip() or "500"
        if values["CACHE_TOTAL_GB"].isdigit():
            share = str(min(150, int(values["CACHE_TOTAL_GB"]) // 3))
            values.update(CACHE_STARTS_GB=share, CACHE_WATCHED_GB=share)
        values["MIN_FREE_GB"] = input("Free disk space to preserve, GB [64]: ").strip() or "64"
        values.update(PUID=str(os.getuid()), PGID=str(os.getgid()), SECRET_TOKEN=secrets.token_urlsafe(32))
        save(root, values)
        print("Created protected .env and directories; existing vpn.env was preserved.")
        print("Fill vpn.env, mount the library in Jellyfin, then follow README.md. Nothing was started.")
    except (OSError, ValueError, subprocess.SubprocessError) as error:
        parser.exit(1, str(error) + "\n")
    except (KeyboardInterrupt, EOFError):
        parser.exit(1, "Configuration cancelled.\n")


if __name__ == "__main__":
    main()
