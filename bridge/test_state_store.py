import io
import json
import os
from pathlib import Path
import subprocess
import sys
import tarfile
import tempfile
import threading
import unittest
from unittest.mock import patch
from urllib.error import HTTPError
from urllib.request import Request, urlopen

import state_store as store
import strict_pipeline as durable
import webhook as bridge
from strm_subtitles import SubtitleCompanion


class StateStoreTests(unittest.TestCase):
    def setUp(self):
        self.directory = tempfile.TemporaryDirectory(dir=".test-work")
        self.addCleanup(self.directory.cleanup)
        self.base = Path(self.directory.name).resolve()
        self.root, self.nas = self.base / "state", self.base / "nas"
        self.root.mkdir()
        self.nas.mkdir()
        self.job_lock = threading.Lock()
        self.manager = store.SnapshotManager(self.root, self.nas, wait_seconds=.05,
                                             capture_seconds=1, keep=2, log=lambda *args: None)
        durable.atomic_json(self.root / "jobs" / "job.json", {"revision": 1, "status": "queued"})
        durable.atomic_json(self.root / "pipeline" / "job.json", {"revision": 1, "journal": "prepared"})

    def marker(self):
        durable.atomic_json(self.root / store.MARKER,
                            {"format": 1, "volumeId": "e2d89f90-24f9-49b4-9cb4-f1f74aa36e99"})

    def run_snapshot(self, n=1):
        name = f"20260910T0606{n:02d}Z-" + f"{n:032x}"
        self.assertTrue(self.manager.running.acquire(False))
        self.manager.run(name)
        return self.manager.status()

    def test_marker_required_missing_empty_and_remote_volumes_fail_closed(self):
        with self.assertRaises(FileNotFoundError):
            store.acquire_state(self.root, require_marker=True)
        self.assertFalse((self.root / store.MARKER).exists())
        self.marker()
        with patch.object(store, "local_filesystem", return_value=False):
            with self.assertRaisesRegex(RuntimeError, "local filesystem"):
                store.acquire_state(self.root, require_marker=True)
        with store.acquire_state(self.root, require_marker=True):
            pass
        empty = self.base / "empty"
        with self.assertRaisesRegex(RuntimeError, "missing"):
            store.acquire_state(empty, require_marker=True)
        empty.mkdir()
        durable.atomic_json(empty / store.MARKER, store.read_object(self.root / store.MARKER))
        with self.assertRaisesRegex(RuntimeError, "no migrated state"):
            store.acquire_state(empty, require_marker=True)

    def test_walk_errors_fail_startup_and_snapshot_without_pruning_good_backup(self):
        self.marker()
        self.manager.keep = 1
        first = self.run_snapshot(1)
        scan = store.os.scandir
        for directory in ("jobs", "pipeline"):
            for error_type in (OSError, PermissionError):
                with self.subTest(directory=directory, error=error_type.__name__):
                    def denied(path):
                        if str(path) == str(self.root / directory):
                            raise error_type("injected directory enumeration failure")
                        return scan(path)
                    with patch.object(store.os, "scandir", side_effect=denied), \
                            patch.object(self.manager, "publish") as publish:
                        with self.assertRaises(error_type):
                            store.acquire_state(self.root, require_marker=True)
                        result = self.run_snapshot(2)
                    self.assertEqual(result["status"], "failed")
                    self.assertIn("directory enumeration failure", result["error"])
                    publish.assert_not_called()
                    self.assertEqual(list(self.nas.glob("*.tar.gz")), [Path(first["archive"])])
                    store.verify_archive(first["archive"])
                    self.assertEqual(result["lastSuccess"], first["lastSuccess"])

    def test_2048_job_pipeline_pairs_boot_but_snapshot_file_quota_fails(self):
        self.marker()
        durable.atomic_json(self.root / "health-state", {"cursor": 0})
        # Include the existing fixture pair: exactly 2048 pairs plus marker/health.
        for number in range(2047):
            for directory in ("jobs", "pipeline"):
                (self.root / directory / f"{number:020x}.json").write_text('{"revision":1}', encoding="utf-8")
        self.assertEqual(sum(1 for _ in store.iter_state_files(self.root)), 4098)
        with store.acquire_state(self.root, require_marker=True):
            pass
        self.manager.capture_seconds = 10
        with patch.object(self.manager, "publish") as publish:
            result = self.run_snapshot()
        self.assertEqual(result["status"], "failed")
        self.assertIn("size/file-count limit", result["error"])
        publish.assert_not_called()
        self.assertEqual(list(self.nas.iterdir()), [])
        with store.acquire_state(self.root, require_marker=True):
            pass
        self.assertEqual(len(list((self.root / "jobs").glob("*.json"))), 2048)

    def test_valid_file_larger_than_backup_quota_does_not_prevent_restart(self):
        self.marker()
        first = self.run_snapshot(1)
        path = self.root / "large.json"
        durable.atomic_json(path, {"payload": "x" * (store.MAX_FILE_BYTES + 1024)})
        with store.acquire_state(self.root, require_marker=True):
            pass
        with patch.object(self.manager, "publish") as publish:
            result = self.run_snapshot(2)
        self.assertEqual(result["status"], "failed")
        self.assertIn("exceeds", result["error"])
        publish.assert_not_called()
        store.verify_archive(first["archive"])
        with store.acquire_state(self.root, require_marker=True):
            pass
        self.assertGreater(path.stat().st_size, store.MAX_FILE_BYTES)

    def test_total_backup_quota_is_not_a_startup_state_size_limit(self):
        self.marker()
        payload = self.root / "large-0.json"
        durable.atomic_json(payload, {"payload": "x" * (store.MAX_FILE_BYTES - 64)})
        # Immutable hardlink aliases make a real over-quota logical inventory
        # without repeatedly allocating that disk space in this fixture.
        for number in range(1, 17):
            os.link(payload, self.root / f"large-{number}.json")
        self.assertGreater(sum(size for _, size in store.iter_state_files(self.root)), store.MAX_BYTES)
        with store.acquire_state(self.root, require_marker=True):
            pass
        with patch.object(self.manager, "publish") as publish:
            result = self.run_snapshot()
        self.assertEqual(result["status"], "failed")
        self.assertIn("size/file-count limit", result["error"])
        publish.assert_not_called()
        self.assertEqual(list(self.nas.iterdir()), [])

    def test_default_legacy_startup_and_cross_process_singleton(self):
        empty = self.base / "legacy"
        with store.acquire_state(empty):
            self.assertFalse((empty / store.MARKER).exists())
            code = ("import state_store,sys; "
                    "state_store.acquire_state(sys.argv[1]); raise SystemExit('unexpected lock acquisition')")
            child = subprocess.run([sys.executable, "-c", code, str(empty)],
                                   capture_output=True, text=True, timeout=5)
            self.assertNotEqual(child.returncode, 0)
            self.assertIn("another strmbridge daemon", child.stderr)
        with store.acquire_state(empty):
            pass

    def test_pipeline_rewrite_matches_streaming_and_preserves_last_valid_state(self):
        path = self.root / "pipeline" / "job.json"
        value = {"seasons": {"2": [{"title": "caf\u00e9", "checks": 2}]}, "attempt": 1}
        reference = self.root / "reference.json"
        durable.atomic_json(reference, value)
        durable.atomic_json(path, value)
        self.assertEqual(path.read_bytes(), reference.read_bytes())
        with self.assertRaises(ValueError):
            durable.atomic_json(path, {"speed": float("inf")})
        self.assertEqual(path.read_bytes(), reference.read_bytes())
        self.assertFalse(Path(str(path) + ".new").exists())

    def test_large_pipeline_checkpoint_rewrite_stays_streamed(self):
        path = self.root / "pipeline" / "large.json"
        durable.atomic_json(path, {"payload": "x" * (8 * 1024 ** 2)})
        with patch.object(json.JSONEncoder, "encode", side_effect=AssertionError("whole document")):
            durable.atomic_json(path, {"revision": 2})
        self.assertEqual(store.read_object(path), {"revision": 2})

    def test_atomic_failure_keeps_old_json_and_cleans_draft(self):
        path = self.root / "jobs" / "job.json"
        for operation in ("fsync", "replace"):
            with self.subTest(operation=operation), patch.object(
                    durable.os, operation, side_effect=OSError("injected durability failure")):
                with self.assertRaises(OSError):
                    durable.atomic_json(path, {"revision": 2})
            self.assertEqual(store.read_object(path)["revision"], 1)
            self.assertFalse(Path(str(path) + ".new").exists())
        with self.assertRaises(ValueError):
            durable.atomic_json(path, {"bad": float("nan")})
        self.assertEqual(store.read_object(path)["revision"], 1)

    def test_atomic_save_fsyncs_file_then_parent_and_all_hot_writers_reuse_it(self):
        actual = durable.os.fsync
        calls = []
        def sync(fd):
            calls.append(os.readlink(f"/proc/self/fd/{fd}"))
            actual(fd)
        path = self.root / "jobs" / "job.json"
        with patch.object(durable.os, "fsync", side_effect=sync):
            durable.atomic_json(path, {"revision": 2})
        self.assertEqual(calls, [str(path) + ".new", str(path.parent)])
        with patch.object(durable, "atomic_json") as write:
            bridge._write_jf_metadata_jobs({})
            bridge._write_jf_metadata_state({})
            bridge._write_health_state({})
            subtitles = SubtitleCompanion(self.base, "http://origin", lambda paths: True)
            subtitles._save({})
            self.assertEqual(write.call_count, 4)

    def test_startup_and_reads_do_not_replace_corrupt_state_with_empty_queue(self):
        self.marker()
        path = self.root / "jobs" / "job.json"
        path.write_text("{broken", encoding="utf-8")
        with self.assertRaises(ValueError):
            store.acquire_state(self.root, require_marker=True)
        with self.assertRaises(ValueError):
            bridge._read_job(path)
        with patch.object(bridge, "HEALTH_STATE_PATH", str(path)), self.assertRaises(ValueError):
            bridge._read_health_state()
        self.assertEqual(path.read_text(), "{broken")

    def test_snapshot_manifest_hashes_health_legacy_name_and_json_integrity(self):
        self.marker()
        durable.atomic_json(self.root / "health-state", {"cursor": 2})
        result = self.run_snapshot()
        self.assertEqual(result["status"], "complete")
        manifest = store.verify_archive(result["archive"])
        self.assertIn("state/jobs/job.json", manifest["files"])
        self.assertIn("state/health-state", manifest["files"])
        self.assertEqual(manifest["volumeId"], store.read_object(self.root / store.MARKER)["volumeId"])
        self.assertEqual(list(self.manager.work.iterdir()), [])
        self.assertEqual(list(self.nas.glob("*.partial")), [])
        with tarfile.open(result["archive"]) as archive:
            job = json.load(archive.extractfile("state/jobs/job.json"))
        self.assertEqual(job["revision"], 1)

    def test_capture_pins_consistent_versions_then_allows_new_webhook_job(self):
        self.manager.work.mkdir()
        pinned = self.manager.work / "capture"
        pinned.mkdir()
        files = self.manager.capture(pinned)
        # The barrier is released before validation/compression/NAS work.
        with self.job_lock:
            durable.atomic_json(self.root / "jobs" / "job.json", {"revision": 2})
            durable.atomic_json(self.root / "pipeline" / "job.json", {"revision": 2})
            durable.atomic_json(self.root / "jobs" / "incoming.json", {"status": "queued"})
        output = self.manager.work / "check.tar.gz"
        self.manager.archive("check", pinned, files, output)
        with tarfile.open(output) as archive:
            self.assertEqual(json.load(archive.extractfile("state/jobs/job.json"))["revision"], 1)
            self.assertEqual(json.load(archive.extractfile("state/pipeline/job.json"))["revision"], 1)
            self.assertNotIn("state/jobs/incoming.json", archive.getnames())
        self.assertEqual(store.read_object(self.root / "jobs" / "incoming.json")["status"], "queued")

    def test_busy_mutation_barrier_is_bounded_and_names_the_contended_lock(self):
        entered, finish = threading.Event(), threading.Event()
        def writer():
            with durable.STATE_LOCK:
                entered.set()
                finish.wait(3)
        thread = threading.Thread(target=writer)
        thread.start()
        try:
            self.assertTrue(entered.wait(3))
            with self.assertRaisesRegex(TimeoutError, "atomic-state writer \\(STATE_LOCK\\)"):
                self.manager.capture(self.base / "unused")
        finally:
            finish.set()
            thread.join(3)
        self.assertFalse(thread.is_alive())
        self.assertEqual(list(self.nas.iterdir()), [])

    def test_corrupt_symlink_or_oversize_state_never_publishes_backup(self):
        bad = self.root / "bad.json"
        for failure in ("corrupt", "symlink", "oversize"):
            with self.subTest(failure=failure):
                if failure == "corrupt":
                    bad.write_text('{"nan":NaN}')
                elif failure == "symlink":
                    bad.symlink_to(self.root / "jobs" / "job.json")
                else:
                    with bad.open("wb") as handle:
                        handle.truncate(store.MAX_FILE_BYTES + 1)
                result = self.run_snapshot()
                self.assertEqual(result["status"], "failed")
                self.assertEqual(list(self.nas.iterdir()), [])
                bad.unlink()

    def test_failed_nas_publication_preserves_previous_archive_and_retention(self):
        first = self.run_snapshot(1)
        actual = durable.os.replace
        def failure(source, target):
            if str(source).endswith(".partial"):
                raise OSError("NAS publish failed")
            return actual(source, target)
        with patch.object(durable.os, "replace", side_effect=failure):
            second = self.run_snapshot(2)
        self.assertEqual(second["status"], "failed")
        self.assertEqual(second["lastSuccess"], first["lastSuccess"])
        store.verify_archive(first["archive"])
        self.run_snapshot(3)
        fourth = self.run_snapshot(4)
        self.assertEqual(fourth["status"], "complete")
        self.assertEqual(len(list(self.nas.glob("*.tar.gz"))), 2)
        self.assertFalse(Path(first["archive"]).exists())

    def test_archive_verifier_rejects_modified_json_with_original_manifest(self):
        result = self.run_snapshot()
        tampered = self.base / "tampered.tar.gz"
        with tarfile.open(result["archive"]) as source, tarfile.open(tampered, "w:gz") as target:
            for member in source:
                data = source.extractfile(member).read()
                if member.name == "state/jobs/job.json":
                    data = b'{"revision":99}'
                    member.size = len(data)
                target.addfile(member, io.BytesIO(data))
        with self.assertRaisesRegex(ValueError, "hash mismatch"):
            store.verify_archive(tampered)

    def test_snapshot_api_requires_auth_and_returns_async_status(self):
        server = bridge.ThreadingHTTPServer(("127.0.0.1", 0), bridge.Handler)
        self.addCleanup(server.server_close)
        self.addCleanup(server.shutdown)
        threading.Thread(target=server.serve_forever, daemon=True).start()
        base = f"http://127.0.0.1:{server.server_port}/state/snapshots"
        with patch.object(bridge, "STATE_SNAPSHOTS", self.manager), \
                patch.object(bridge, "SECRET", "snapshot-test"), \
                patch.object(self.manager, "start", return_value={"id": "test", "status": "queued"}) as start:
            for method in ("GET", "POST"):
                with self.assertRaises(HTTPError) as error:
                    urlopen(Request(base, method=method), timeout=3)
                self.assertEqual(error.exception.code, 403)
            with urlopen(Request(base, headers={"X-Secret": "snapshot-test"}, data=b"{}"), timeout=3) as response:
                self.assertEqual(response.status, 202)
                self.assertEqual(json.load(response)["status"], "queued")
            self.assertEqual(start.call_count, 1)
            with urlopen(Request(base, headers={"X-Secret": "snapshot-test"}), timeout=3) as response:
                self.assertEqual(response.status, 200)

    def test_live_snapshot_facility_accepts_webhooks_while_nas_copy_is_blocked(self):
        entered, finish = threading.Event(), threading.Event()
        publish = self.manager.publish
        def slow_publish(path):
            entered.set()
            if not finish.wait(5):
                raise TimeoutError("test NAS copy was not released")
            return publish(path)
        server = bridge.ThreadingHTTPServer(("127.0.0.1", 0), bridge.Handler)
        self.addCleanup(server.server_close)
        self.addCleanup(server.shutdown)
        threading.Thread(target=server.serve_forever, daemon=True).start()
        base = f"http://127.0.0.1:{server.server_port}"
        headers = {"X-Secret": "snapshot-test"}
        with bridge.MAINTENANCE_LOCK, \
                patch.object(bridge, "STATE_SNAPSHOTS", self.manager), \
                patch.object(bridge, "SECRET", "snapshot-test"), \
                patch.object(bridge, "JOBS_DIR", str(self.root / "jobs")), \
                patch.object(self.manager, "publish", side_effect=slow_publish):
            try:
                with urlopen(Request(base + "/state/snapshots", headers=headers, data=b"{}"), timeout=3) as response:
                    self.assertEqual(response.status, 202)
                self.assertTrue(entered.wait(3))
                data = json.dumps({"title": "Incoming", "type": "movie", "media": {"tmdbId": 9}}).encode()
                with urlopen(Request(base + "/hook/jellyseerr", headers=headers, data=data), timeout=3) as response:
                    self.assertEqual(response.status, 202)
                    job_id = json.load(response)["jobId"]
                self.assertEqual(store.read_object(self.root / "jobs" / (job_id + ".json"))["title"], "Incoming")
            finally:
                finish.set()
                self.assertTrue(self.manager.running.acquire(timeout=5))
                self.manager.running.release()
        result = self.manager.status()
        self.assertEqual(result["status"], "complete")
        manifest = store.verify_archive(result["archive"])
        self.assertNotIn("state/jobs/" + job_id + ".json", manifest["files"])

    def test_snapshot_does_not_wait_for_long_metadata_or_subtitle_work(self):
        entered, finish = threading.Event(), threading.Event()
        def network_work():
            with bridge.MAINTENANCE_LOCK, bridge.JF_METADATA_LOCK, bridge.SUBTITLES.lock:
                entered.set()
                finish.wait(5)
        thread = threading.Thread(target=network_work)
        thread.start()
        try:
            self.assertTrue(entered.wait(3))
            result = self.run_snapshot()
            self.assertEqual(result["status"], "complete")
            self.assertTrue(thread.is_alive())
            self.assertFalse(finish.is_set())
            store.verify_archive(result["archive"])
        finally:
            finish.set()
            thread.join(3)
        self.assertFalse(thread.is_alive())

    def test_snapshot_streaming_stays_within_child_128mib_address_space(self):
        for number in range(8):
            durable.atomic_json(self.root / f"large-{number}.json", {"payload": "x" * (3 * 1024 ** 2)})
        code = """
import json, resource, sys, threading
import state_store
resource.setrlimit(resource.RLIMIT_AS, (128*1024**2, 128*1024**2))
manager=state_store.SnapshotManager(sys.argv[1],sys.argv[2],capture_seconds=5,log=lambda *a:None)
manager.running.acquire()
manager.run('20260910T070000Z-'+'a'*32)
assert manager.status()['status']=='complete',manager.status()
with open('/proc/self/status') as handle:
    peak=next(int(line.split()[1]) for line in handle if line.startswith('VmHWM:'))
print(json.dumps({'peakKiB':peak,'files':manager.status()['files']}))
"""
        result = subprocess.run([sys.executable, "-c", code, str(self.root), str(self.nas)],
                                capture_output=True, text=True, timeout=60)
        self.assertEqual(result.returncode, 0, result.stderr + result.stdout)
        metrics = json.loads(result.stdout)
        self.assertLess(metrics["peakKiB"], 96 * 1024)
        self.assertGreaterEqual(metrics["files"], 10)


if __name__ == "__main__":
    unittest.main()
