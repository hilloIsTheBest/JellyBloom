import hashlib
from concurrent.futures import ThreadPoolExecutor
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
from pathlib import Path
import tempfile
import threading
import unittest
from urllib.parse import parse_qs, urlsplit

from strm_subtitles import (
    SubtitleCompanion, language_code, matching_sidecars, release_language_bonus,
    source_identity, validate_text,
)


HASH = "a" * 40
SRT = b"1\n00:00:01,000 --> 00:00:02,000\nA matching subtitle.\n"
FILES = [
    {"id": 1, "path": "Show/Show.S01E01.mkv", "length": 900000000},
    {"id": 2, "path": "Show/Subs/Show.S01E01.eng.srt", "length": len(SRT)},
    {"id": 3, "path": "Show/Show.S01E02.mkv", "length": 900000000},
    {"id": 4, "path": "Show/Subs/Show.S01E02.eng.srt", "length": len(SRT)},
]


class MatchingTests(unittest.TestCase):
    def test_exact_episode_only(self):
        self.assertEqual([f["id"] for f in matching_sidecars(FILES, 1)], [2])

    def test_movie_subdirectory_languages(self):
        files = [
            {"id": 1, "path": "Movie/Movie.2025.mkv", "length": 1000000},
            {"id": 2, "path": "Movie/Subs/2_English.srt", "length": 100},
            {"id": 3, "path": "Movie/Subs/Hebrew.forced.srt", "length": 100},
            {"id": 4, "path": "Other Movie/Subs/English.srt", "length": 100},
        ]
        found = matching_sidecars(files, 1, ["he"])
        self.assertEqual([f["language"] for f in found], ["heb", "eng"])
        self.assertTrue(found[0]["forced"])

    def test_ambiguous_generic_season_subs_rejected(self):
        files = FILES + [{"id": 5, "path": "Show/Subs/English.srt", "length": 100}]
        self.assertEqual([f["id"] for f in matching_sidecars(files, 1)], [2])

    def test_duplicate_episode_editions_not_cross_matched(self):
        files = [
            {"id": 1, "path": "Show/Show.S01E01.cut1.mkv", "length": 1000},
            {"id": 2, "path": "Show/Show.S01E01.cut2.mkv", "length": 1000},
            {"id": 3, "path": "Show/Subs/Show.S01E01.eng.srt", "length": 100},
        ]
        self.assertEqual(matching_sidecars(files, 1), [])

    def test_no_inference_from_title_or_unknown_language(self):
        files = [
            {"id": 1, "path": "English/English.mkv", "length": 1000},
            {"id": 2, "path": "English/English.srt", "length": 100},
        ]
        self.assertEqual(matching_sidecars(files, 1)[0]["language"], "und")
        self.assertEqual(language_code("Hebrew"), "heb")
        self.assertEqual(language_code("nonsense"), "und")

    def test_unsafe_and_binary_formats_rejected(self):
        files = FILES + [
            {"id": 5, "path": "../Show.S01E01.eng.srt", "length": 100},
            {"id": 6, "path": "Show/Show.S01E01.eng.sub", "length": 100},
            {"id": 7, "path": "/Show.S01E01.eng.srt", "length": 100},
        ]
        self.assertEqual([f["id"] for f in matching_sidecars(files, 1)], [2])

    def test_parse_hash_and_index_not_arbitrary_url(self):
        self.assertEqual(source_identity(f"http://host/stream?link={HASH}&index=1&play"),
                         (HASH, 1))
        for url in ("http://host/video.mp4", "http://host/?link=unsafe&index=1",
                    f"http://host/?link={HASH}&index=0"):
            with self.assertRaises(ValueError):
                source_identity(url)

    def test_text_validation(self):
        self.assertEqual(validate_text(SRT, ".srt"), SRT)
        self.assertEqual(validate_text(SRT.decode().encode("utf-16"), ".srt"), SRT)
        validate_text(b"WEBVTT\n\n00:01.000 --> 00:02.000\nhi\n", ".vtt")
        validate_text(b"[Events]\nDialogue: 0,0:00:01.00,0:00:02.00,hi\n", ".ass")
        for payload in (b"<html>error</html>", b"\x00\x00video", b"\xffbad-encoding"):
            with self.assertRaises(ValueError):
                validate_text(payload, ".srt")

    def test_release_hints_are_soft_bonus_only(self):
        self.assertEqual(release_language_bonus("Show.Dual.Audio.English.Subs"), 160)
        self.assertEqual(release_language_bonus("Show.MULTI.1080p"), 100)
        self.assertEqual(release_language_bonus("Show.Multi.Subs"), 60)
        self.assertEqual(release_language_bonus("Show.Dubbed"), 30)
        self.assertEqual(release_language_bonus("Show.x265"), 0)
        self.assertEqual(release_language_bonus("Show.NoDubs.Submarine"), 0)

    def test_invalid_metadata_is_explicit(self):
        for files in (None, [None], [{"path": "a.mkv", "id": "1", "length": 2}],
                      FILES + [FILES[0]]):
            with self.assertRaises(ValueError):
                matching_sidecars(files, 1)


class CompanionTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.root = Path(self.temp.name)
        self.path = self.root / "Show S01E01.strm"
        self.path.write_text(f"http://public/stream?link={HASH}&index=1&play\n")
        self.refreshes = []
        self.messages = []
        self.helper = SubtitleCompanion(
            self.root, "http://torrserver", self.refresh,
            log=lambda *args: self.messages.append(args),
        )
        self.helper._files = lambda _: FILES
        self.downloads = []
        self.helper._download = self.download

    def tearDown(self):
        self.temp.cleanup()

    def refresh(self, paths):
        self.refreshes.extend(paths)
        return True

    def download(self, source, candidate):
        self.downloads.append((source, candidate["id"]))
        return SRT

    def run_job(self):
        self.helper.enqueue(self.path)
        self.helper.tick()
        return self.helper._read()[self.path.name]

    def test_install_idempotence_and_durable_state(self):
        state = self.run_job()
        self.assertEqual(state["status"], "ready")
        self.assertEqual(self.downloads, [(HASH, 2)])
        self.assertEqual(self.refreshes, [str(self.path)])
        name = state["files"][0]["name"]
        self.assertTrue(name.endswith(".eng.srt"))
        self.assertEqual((self.root / name).read_bytes(), SRT)
        self.helper.enqueue(self.path)
        self.assertFalse(self.helper.tick())
        other = SubtitleCompanion(self.root, "http://torrserver", self.refresh)
        self.assertEqual(other.availability(self.path)["externalTextReady"], ["eng"])

    def test_source_change_removes_only_owned_unchanged_files(self):
        state = self.run_job()
        manual = self.root / "Show S01E01.heb.srt"
        manual.write_bytes(SRT)
        self.path.write_text(f"http://public/stream?link={'b' * 40}&index=1&play\n")
        self.assertEqual(self.helper.availability(self.path)["externalTextReady"], [])
        self.helper.enqueue(self.path)
        self.assertFalse((self.root / state["files"][0]["name"]).exists())
        self.assertTrue(manual.exists())
        self.helper.tick()
        self.assertEqual(self.downloads[-1], ("b" * 40, 2))

    def test_modified_managed_file_is_not_deleted_or_overwritten(self):
        state = self.run_job()
        target = self.root / state["files"][0]["name"]
        target.write_bytes(SRT + b"manual edit")
        self.path.write_text(f"http://public/stream?link={'b' * 40}&index=1&play\n")
        self.helper.enqueue(self.path)
        self.helper.tick()
        self.assertEqual(target.read_bytes(), SRT + b"manual edit")
        self.assertEqual(self.helper._read()[self.path.name]["status"], "retry")

    def test_bounded_retry_persisted_and_no_playback_failure(self):
        self.helper._files = lambda _: []
        state = self.run_job()
        self.assertEqual(state["status"], "retry")
        self.assertEqual(state["attempts"], 1)
        self.assertTrue(self.messages)
        self.assertFalse(self.helper.tick())

    def test_budget_never_downloads_video_or_oversized_subtitle(self):
        self.helper.max_file_bytes = len(SRT) - 1
        self.assertEqual(self.run_job()["status"], "sidecars_exceed_limits")
        self.assertEqual(self.downloads, [])

    def test_total_budget_and_file_count(self):
        files = FILES + [
            {"id": 5, "path": "Show/Show.S01E01.heb.srt", "length": len(SRT)},
            {"id": 6, "path": "Show/Show.S01E01.spa.srt", "length": len(SRT)},
        ]
        self.helper._files = lambda _: files
        self.helper.max_total_bytes = len(SRT) * 2
        state = self.run_job()
        self.assertEqual(state["matchingSidecars"], 3)
        self.assertEqual(state["selectedSidecars"], 2)
        self.assertEqual(len(self.downloads), 2)
        self.assertLessEqual(sum(path.stat().st_size for path in self.root.glob("*.srt")),
                             self.helper.max_total_bytes)

    def test_truncated_network_subtitle_is_not_published(self):
        self.helper._download = SubtitleCompanion._download.__get__(self.helper)
        self.helper._request = lambda request, limit: SRT[:10]
        self.assertEqual(self.run_job()["status"], "retry")
        self.assertEqual(list(self.root.glob("*.srt")), [])

    def test_refresh_retry_does_not_redownload(self):
        self.helper.on_change = lambda _: False
        state = self.run_job()
        self.assertTrue(state["refreshPending"])
        self.assertEqual(state["status"], "retry")
        state["nextAttempt"] = 0
        self.helper._save({self.path.name: state})
        self.helper.on_change = self.refresh
        self.helper.tick()
        self.assertEqual(len(self.downloads), 1)
        self.assertEqual(self.helper._read()[self.path.name]["status"], "ready")

    def test_embedded_requires_full_cache_and_is_never_claimed_extracted(self):
        self.run_job()
        streams = [{"Type": "Subtitle", "IsExternal": False}]
        self.assertEqual(self.helper.availability(self.path, streams)["embedded"],
                         "requires_full_cache")
        result = self.helper.availability(self.path, streams, full_cache=True)
        self.assertEqual(result["embedded"], "eligible_after_full_cache")
        self.assertFalse(result["embeddedReady"])

    def test_source_changes_during_download_not_published(self):
        def change_source(source, candidate):
            self.path.write_text(f"http://public/stream?link={'b' * 40}&index=1&play\n")
            return SRT
        self.helper._download = change_source
        self.run_job()
        self.assertEqual(list(self.root.glob("*.srt")), [])
        self.assertIn("b" * 40, self.helper._read()[self.path.name]["source"])

    def _during_blocked_tick(self, hook, change, result, *, error=None):
        entered = threading.Event()
        release = threading.Event()

        def slow_operation(*args):
            entered.set()
            if not release.wait(5):
                raise TimeoutError("Test did not release the blocked operation")
            if error is not None:
                raise error
            return result

        setattr(self.helper, hook, slow_operation)
        with ThreadPoolExecutor(max_workers=2) as pool:
            worker = pool.submit(self.helper.tick)
            try:
                self.assertTrue(entered.wait(2), "Maintenance did not reach the blocked operation")
                foreground = pool.submit(change)
                # Completion while the download/callback is still held proves
                # foreground enqueue does not wait for network work.
                foreground.result(timeout=1)
                self.assertFalse(release.is_set())
                self.assertFalse(self.helper.tick(), "A second tick must not start another job")
            finally:
                release.set()
            self.assertTrue(worker.result(timeout=3))

    def _replace_source(self, source="b" * 40):
        self.path.write_text(f"http://public/stream?link={source}&index=1&play\n")
        self.assertTrue(self.helper.enqueue(self.path))

    def test_concurrent_enqueue_during_slow_download_discards_old_payload(self):
        self.helper.enqueue(self.path)
        revision = self.helper._read()[self.path.name]["revision"]
        self._during_blocked_tick("_download", self._replace_source, SRT)
        job = self.helper._read()[self.path.name]
        self.assertNotEqual(job["revision"], revision)
        self.assertEqual(job["status"], "pending")
        self.assertEqual(job["files"], [])
        self.assertEqual(list(self.root.glob("*.srt")), [])
        self.assertEqual(self.refreshes, [])
        self.helper._download = self.download
        self.helper.tick()
        self.assertEqual(self.helper._read()[self.path.name]["status"], "ready")
        self.assertEqual(self.downloads, [("b" * 40, 2)])

    def test_concurrent_unrelated_enqueue_survives_snapshot_commit(self):
        self.helper.enqueue(self.path)
        other = self.root / "Other.strm"
        other.write_text(self.path.read_text())
        self._during_blocked_tick("_download", lambda: self.helper.enqueue(other), SRT)
        state = self.helper._read()
        self.assertEqual(state[self.path.name]["status"], "ready")
        self.assertEqual(state[other.name]["status"], "pending")

    def test_source_revision_rejects_a_b_a_change_during_download(self):
        self.helper.enqueue(self.path)
        original = self.helper._read()[self.path.name]

        def change_back():
            self._replace_source()
            self._replace_source(HASH)

        self._during_blocked_tick("_download", change_back, SRT)
        job = self.helper._read()[self.path.name]
        self.assertEqual(job["source"], original["source"])
        self.assertNotEqual(job["revision"], original["revision"])
        self.assertEqual(job["status"], "pending")
        self.assertEqual(list(self.root.glob("*.srt")), [])

    def test_failed_obsolete_download_does_not_backoff_new_source(self):
        self.helper.enqueue(self.path)
        self._during_blocked_tick(
            "_download", self._replace_source, None, error=OSError("Old source timed out"))
        job = self.helper._read()[self.path.name]
        self.assertEqual(job["status"], "pending")
        self.assertEqual(job["attempts"], 0)
        self.assertEqual(job["nextAttempt"], 0)
        self.assertNotIn("error", job)

    def test_enqueue_during_metadata_fetch_prevents_old_sidecar_download(self):
        self.helper.enqueue(self.path)
        self._during_blocked_tick("_files", self._replace_source, FILES)
        self.assertEqual(self.downloads, [])
        self.assertEqual(self.helper._read()[self.path.name]["status"], "pending")

    def test_enqueue_during_slow_refresh_invalidates_already_published_sidecar(self):
        self.helper.enqueue(self.path)

        def replace_after_publication():
            self.assertEqual(len(list(self.root.glob("*.srt"))), 1)
            self._replace_source()
            self.assertEqual(list(self.root.glob("*.srt")), [])

        self._during_blocked_tick("on_change", replace_after_publication, True)
        job = self.helper._read()[self.path.name]
        self.assertEqual(job["status"], "pending")
        self.assertTrue(job["refreshPending"])
        self.assertEqual(job["files"], [])

    def test_deleted_strm_during_download_does_not_publish(self):
        self.helper.enqueue(self.path)
        self._during_blocked_tick("_download", self.path.unlink, SRT)
        self.assertEqual(list(self.root.glob("*.srt")), [])
        self.helper.tick()
        self.assertEqual(self.helper._read(), {})

    def test_recreated_strm_during_removal_refresh_is_not_dequeued(self):
        job = self.run_job()
        job["nextAttempt"] = 0
        self.helper._save({self.path.name: job})
        self.path.unlink()
        self._during_blocked_tick("on_change", lambda: self._replace_source(HASH), True)
        self.assertIn(self.path.name, self.helper._read())
        self.assertEqual(list(self.root.glob("*.srt")), [])

    def test_outside_path_rejected(self):
        with self.assertRaises(ValueError):
            self.helper.enqueue(self.root.parent / "outside.strm")

    def test_unsupported_replacement_still_invalidates_previous_subtitle(self):
        self.run_job()
        self.path.write_text("http://other-host/direct-video.mkv\n")
        self.helper.enqueue(self.path)
        self.assertEqual(list(self.root.glob("*.srt")), [])
        self.helper.tick()
        self.assertEqual(self.helper._read()[self.path.name]["status"], "retry")

    def test_removed_strm_cleans_owned_sidecars(self):
        state = self.run_job()
        state["nextAttempt"] = 0
        self.helper._save({self.path.name: state})
        self.path.unlink()
        self.helper.tick()
        self.assertEqual(self.helper._read(), {})
        self.assertEqual(list(self.root.glob("*.srt")), [])

    def test_http_end_to_end_only_downloads_matching_small_sidecar(self):
        requests = []

        class Handler(BaseHTTPRequestHandler):
            def log_message(self, *args):
                pass

            def do_POST(self):
                data = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
                requests.append(data)
                # A sleeping torrent has no file_stats, only the list saved earlier.
                payload = json.dumps({"hash": HASH, "file_stats": None, "data": json.dumps(
                    {"TorrServer": {"Files": FILES}})}).encode()
                self.send_response(200)
                self.send_header("Content-Length", str(len(payload)))
                self.end_headers()
                self.wfile.write(payload)

            def do_GET(self):
                query = parse_qs(urlsplit(self.path).query)
                requests.append({"index": query["index"][0], "range": self.headers["Range"]})
                self.send_response(206)
                self.send_header("Content-Length", str(len(SRT)))
                self.send_header("Content-Range", f"bytes 0-{len(SRT) - 1}/{len(SRT)}")
                self.end_headers()
                self.wfile.write(SRT)

        server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
        thread = threading.Thread(target=server.serve_forever, daemon=True)
        thread.start()
        try:
            helper = SubtitleCompanion(
                self.root, f"http://127.0.0.1:{server.server_port}", self.refresh)
            helper.enqueue(self.path)
            helper.tick()
            self.assertEqual(requests, [
                {"action": "get", "hash": HASH},
                {"index": "2", "range": f"bytes=0-{len(SRT) - 1}"},
            ])
            self.assertEqual(helper.availability(self.path)["externalTextReady"], ["eng"])
            state = helper._read()[self.path.name]
            target = self.root / state["files"][0]["name"]
            self.assertEqual(target.read_bytes(), SRT)
            self.assertEqual(state["files"][0]["sha256"], hashlib.sha256(SRT).hexdigest())
        finally:
            server.shutdown()
            server.server_close()
            thread.join()


if __name__ == "__main__":
    unittest.main()
