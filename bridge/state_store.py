"""Local state guard and immutable, bounded, point-in-time state backups."""
import fcntl
import hashlib
import io
import json
import os
from pathlib import Path
import re
import shutil
import stat
import tarfile
import threading
import time
import uuid

import strict_pipeline as durable

MARKER = "state-volume.json"
MAX_FILES = 4096
MAX_FILE_BYTES = 32 * 1024 ** 2
MAX_BYTES = 512 * 1024 ** 2
ARCHIVE_NAME = re.compile(r"^\d{8}T\d{6}Z-[0-9a-f]{32}\.tar\.gz$")


def json_object(data, *, from_file=False):
    def constant(value):
        raise ValueError(f"non-finite JSON value: {value}")

    def pairs(items):
        result = {}
        for key, value in items:
            if key in result:
                raise ValueError(f"duplicate JSON key: {key}")
            result[key] = value
        return result
    reader = json.load if from_file else json.loads
    value = reader(data, parse_constant=constant, object_pairs_hook=pairs)
    if not isinstance(value, dict):
        raise ValueError("state JSON must be an object")
    return value


def iter_state_files(root, check=lambda: None):
    root = Path(root)
    device = root.stat().st_dev
    def fail_walk(error):
        raise error
    for directory, dirs, names in os.walk(root, followlinks=False, onerror=fail_walk):
        check()
        if Path(directory) == root:
            dirs[:] = [name for name in dirs if name != ".snapshots"]
        for name in dirs:
            path = Path(directory) / name
            if path.is_symlink() or path.stat().st_dev != device:
                raise ValueError(f"unexpected state symlink/mount: {path}")
        for name in sorted(names):
            check()
            if name == ".worker.lock" or name.endswith((".new", ".tmp")):
                continue
            path = Path(directory) / name
            info = path.lstat()
            if (not stat.S_ISREG(info.st_mode) or info.st_dev != device
                    or not (name.endswith(".json") or path == root / "health-state")):
                raise ValueError(f"unexpected state file: {path}")
            yield path.relative_to(root).as_posix(), info.st_size


def state_files(root, check=lambda: None):
    files, total = [], 0
    for relative, size in iter_state_files(root, check):
        if size > MAX_FILE_BYTES:
            raise ValueError(f"state file exceeds {MAX_FILE_BYTES} bytes: {relative}")
        total += size
        if total > MAX_BYTES or len(files) >= MAX_FILES:
            raise ValueError("state snapshot size/file-count limit exceeded")
        files.append((relative, size))
    return sorted(files)


def read_object(path, *, limit=MAX_FILE_BYTES):
    with open(path, "rb") as handle:
        if limit is None:
            # Startup validates one existing file at a time, just like worker
            # readers, without imposing optional backup resource quotas.
            return json_object(handle, from_file=True)
        data = handle.read(limit + 1)
    if len(data) > limit:
        raise ValueError(f"state JSON exceeds {limit} bytes")
    return json_object(data)


def local_filesystem(root):
    path = str(Path(root).resolve())
    selected = ("", "")
    with open("/proc/self/mountinfo", encoding="utf-8") as handle:
        for line in handle:
            left, right = line.rstrip().split(" - ", 1)
            mount = left.split()[4].replace("\\040", " ").replace("\\134", "\\")
            if (path == mount or path.startswith(mount.rstrip("/") + "/")) and len(mount) > len(selected[0]):
                selected = (mount, right.split()[0])
    return selected[1] in {"ext4", "xfs", "btrfs", "zfs", "overlay"}


def acquire_state(root, require_marker=False):
    """Return the flock handle; the daemon must retain it until process exit."""
    root = Path(root)
    if require_marker and not root.is_dir():
        raise RuntimeError("required local state volume is missing; controlled migration required")
    durable.durable_makedirs(root)
    if root.is_symlink():
        raise RuntimeError("state root must not be a symlink")
    fd = os.open(root / ".worker.lock", os.O_RDWR | os.O_CREAT | os.O_NOFOLLOW, 0o600)
    handle = os.fdopen(fd, "a+b")
    try:
        try:
            fcntl.flock(handle, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError as error:
            raise RuntimeError("another strmbridge daemon owns this state volume") from error
        if require_marker:
            populated = False
            for name, _ in iter_state_files(root):
                read_object(root / name, limit=None)
                populated |= name not in (MARKER, "snapshot-status.json")
            if not local_filesystem(root):
                raise RuntimeError("required state volume is not on a recognized local filesystem")
            marker = read_object(root / MARKER, limit=None)
            if marker.get("format") != 1 or str(uuid.UUID(marker.get("volumeId", ""))) != marker.get("volumeId"):
                raise RuntimeError("invalid state volume marker; controlled migration required")
            if not populated:
                raise RuntimeError("required state volume contains no migrated state files")
        return handle
    except Exception:
        handle.close()
        raise


def verify_archive(path):
    actual, manifest, total = {}, None, 0
    with tarfile.open(path, "r|gz") as archive:
        for member in archive:
            if not member.isfile() or member.size > MAX_FILE_BYTES or member.size < 0:
                raise ValueError("invalid snapshot archive member")
            if member.name == "manifest.json":
                if manifest is not None:
                    raise ValueError("duplicate snapshot manifest")
                manifest = json_object(archive.extractfile(member).read(MAX_FILE_BYTES + 1))
                continue
            if (not member.name.startswith("state/") or member.name in actual
                    or any(part in ("", ".", "..") for part in member.name.split("/"))
                    or not (member.name.endswith(".json") or member.name == "state/health-state")):
                raise ValueError("invalid/duplicate snapshot path")
            total += member.size
            if total > MAX_BYTES or len(actual) >= MAX_FILES:
                raise ValueError("snapshot archive limits exceeded")
            data = archive.extractfile(member).read(MAX_FILE_BYTES + 1)
            json_object(data)
            actual[member.name] = {"bytes": len(data), "sha256": hashlib.sha256(data).hexdigest()}
    if not manifest or manifest.get("format") != 1 or manifest.get("files") != actual:
        raise ValueError("snapshot manifest/hash mismatch")
    return manifest


class SnapshotManager:
    def __init__(self, root, destination, *, log=print, interval=86400, keep=7,
                 wait_seconds=2, capture_seconds=2):
        self.root = Path(root).resolve()
        self.destination = Path(destination).resolve()
        if self.destination == self.root or self.destination.is_relative_to(self.root):
            raise ValueError("backup destination must be outside hot state")
        if not local_filesystem(self.root):
            raise ValueError("snapshots require a recognized local hot-state filesystem")
        if min(interval, keep, wait_seconds, capture_seconds) <= 0:
            raise ValueError("snapshot limits must be positive")
        self.log, self.interval, self.keep = log, interval, keep
        self.wait_seconds, self.capture_seconds = wait_seconds, capture_seconds
        self.running = threading.Lock()
        self.status_path = self.root / "snapshot-status.json"
        self.work = self.root / ".snapshots"

    def status(self):
        return durable.read_json(self.status_path, {"status": "never", "lastSuccess": 0})

    def update(self, **fields):
        status = self.status()
        status.update(fields, updated=time.time())
        durable.atomic_json(self.status_path, status)
        return status

    def start(self):
        if not self.running.acquire(blocking=False):
            raise RuntimeError("a snapshot is already in progress")
        name = time.strftime("%Y%m%dT%H%M%SZ", time.gmtime()) + "-" + uuid.uuid4().hex
        try:
            self.update(id=name, status="queued", lastAttempt=time.time(), error=None)
            threading.Thread(target=self.run, args=(name,), name="state-snapshot", daemon=True).start()
        except Exception:
            self.running.release()
            raise
        return {"id": name, "status": "queued"}

    def capture(self, pinned):
        # Pin exactly one on-disk point, not a quiescent network/application
        # transaction. Every hot-file mutation uses this gate; journals recover
        # operations whose next save has not occurred yet.
        if not durable.STATE_LOCK.acquire(timeout=self.wait_seconds):
            raise TimeoutError("snapshot barrier busy: atomic-state writer (STATE_LOCK)")
        try:
            deadline = time.monotonic() + self.capture_seconds
            def check():
                if time.monotonic() >= deadline:
                    raise TimeoutError("snapshot capture deadline exceeded")
            files = state_files(self.root, check)
            for name, _ in files:
                check()
                target = pinned / name
                target.parent.mkdir(parents=True, exist_ok=True)
                os.link(self.root / name, target, follow_symlinks=False)
            check()
            return files
        finally:
            durable.STATE_LOCK.release()

    def archive(self, name, pinned, files, output):
        manifest = {"format": 1, "id": name, "created": time.time(), "files": {},
                    "consistency": "crash-consistent atomic-state checkpoint; operations may be in flight",
                    "scope": "hot-state-only; media/staging remain on NAS"}
        with open(output, "xb") as target:
            os.chmod(output, 0o600)
            with tarfile.open(fileobj=target, mode="w:gz") as archive:
                for relative, size in files:
                    path = pinned / relative
                    value = read_object(path)
                    if relative == MARKER:
                        manifest["volumeId"] = value.get("volumeId")
                    del value
                    with open(path, "rb") as handle:
                        data = handle.read(MAX_FILE_BYTES + 1)
                    if len(data) != size:
                        raise ValueError("captured state changed outside atomic writer contract")
                    member = tarfile.TarInfo("state/" + relative)
                    member.size, member.mode = size, 0o600
                    archive.addfile(member, io.BytesIO(data))
                    manifest["files"][member.name] = {"bytes": size, "sha256": hashlib.sha256(data).hexdigest()}
                data = json.dumps(manifest, sort_keys=True, allow_nan=False).encode()
                member = tarfile.TarInfo("manifest.json")
                member.size, member.mode = len(data), 0o600
                archive.addfile(member, io.BytesIO(data))
            target.flush()
            os.fsync(target.fileno())
        durable.sync_directory(output.parent)
        verify_archive(output)
        return manifest

    def publish(self, output):
        if not self.destination.is_dir():
            raise RuntimeError("NAS backup directory missing; operator must provision it")
        draft = self.destination / (output.name + ".partial")
        final = self.destination / output.name
        checksum = hashlib.sha256()
        try:
            with open(output, "rb") as source, open(draft, "xb") as target:
                os.chmod(draft, 0o600)
                while chunk := source.read(128 * 1024):
                    checksum.update(chunk)
                    target.write(chunk)
                target.flush()
                os.fsync(target.fileno())
            copied = hashlib.sha256()
            with open(draft, "rb") as handle:
                while chunk := handle.read(128 * 1024):
                    copied.update(chunk)
            if copied.digest() != checksum.digest():
                raise ValueError("NAS snapshot readback checksum mismatch")
            os.replace(draft, final)
            durable.sync_directory(self.destination)
            return final, checksum.hexdigest()
        finally:
            if draft.exists():
                draft.unlink()

    def run(self, name):
        pinned, output = self.work / (name + ".capture"), self.work / (name + ".tar.gz")
        try:
            durable.durable_makedirs(self.work)
            if self.work.is_symlink() or self.work.stat().st_dev != self.root.stat().st_dev:
                raise RuntimeError("snapshot scratch must remain on the hot-state filesystem")
            if any(self.work.iterdir()):
                raise RuntimeError("unfinished local snapshot artifacts require operator inspection/removal")
            pinned.mkdir(mode=0o700)
            self.update(status="capturing")
            files = self.capture(pinned)
            self.update(status="archiving")
            manifest = self.archive(name, pinned, files, output)
            self.update(status="copying")
            final, checksum = self.publish(output)
            self.update(status="complete", lastSuccess=time.time(), archive=str(final),
                        sha256=checksum, files=len(files),
                        bytes=sum(entry["bytes"] for entry in manifest["files"].values()))
            archives = sorted(path for path in self.destination.iterdir()
                              if path != final and ARCHIVE_NAME.fullmatch(path.name)
                              and path.is_file() and not path.is_symlink())
            for path in archives[:max(0, len(archives) - self.keep + 1)]:
                path.unlink()
            durable.sync_directory(self.destination)
        except Exception as error:
            self.log("state snapshot failed:", type(error).__name__, str(error))
            self.update(status="failed", error=f"{type(error).__name__}: {error}")
        finally:
            try:
                if pinned.exists():
                    shutil.rmtree(pinned)
                output.unlink(missing_ok=True)
            finally:
                self.running.release()

    def worker(self):
        while True:
            try:
                state = self.status()
                now = time.time()
                if (now >= state.get("lastSuccess", 0) + self.interval
                        and now >= state.get("lastAttempt", 0) + 300 and not self.running.locked()):
                    self.start()
            except Exception as error:
                self.log("state snapshot scheduler deferred:", type(error).__name__, str(error))
            time.sleep(30)


if __name__ == "__main__":
    import argparse
    parser = argparse.ArgumentParser(description="Verify a snapshot; never restore state automatically")
    parser.add_argument("archive")
    args = parser.parse_args()
    manifest = verify_archive(args.archive)
    print(json.dumps({"id": manifest["id"], "files": len(manifest["files"]), "verified": True}))
