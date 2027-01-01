import copy
import json
import os
import re
import shutil
import tempfile
import time
import tarfile
import threading
import unittest
from urllib.error import HTTPError
from urllib.parse import parse_qs, urlparse
from urllib.request import Request, urlopen
from types import SimpleNamespace
from unittest.mock import patch

import strict_pipeline as strict
import webhook as bridge
ORIGINAL_TORRSERVER_FILES = bridge.torrserver_files
ORIGINAL_TORRSERVER_ADD = bridge.torrserver_add
ORIGINAL_TMDB_GET = bridge.tmdb_get
ORIGINAL_PROWLARR_SEARCH = bridge.search_prowlarr_candidates


class Clock:
    now = 0

    def __call__(self):
        return self.now


class Response:
    def __init__(self, code=200, headers=None, length=0, clock=None, delay=.02, chunk_size=65536):
        self.code, self.headers, self.remaining = code, headers or {}, length
        self.clock, self.delay = clock, delay
        self.chunk_size = chunk_size

    def __enter__(self):
        return self

    def __exit__(self, *args):
        return False

    def getcode(self):
        return self.code

    def read1(self, size):
        size = min(size, self.remaining, self.chunk_size)
        self.remaining -= size
        if self.clock:
            self.clock.now += self.delay
        return b"x" * size


class FirstTitleTests(unittest.TestCase):
    def test_only_the_first_title_of_a_library_asks_for_a_full_scan(self):
        with tempfile.TemporaryDirectory() as root, \
                patch.object(bridge, "STRMROOT", root), \
                patch.object(bridge, "JF_URL", "http://jf"), patch.object(bridge, "JF_KEY", "k"), \
                patch.object(bridge, "_jf_invalidate_strm_targets"), \
                patch.object(bridge, "enqueue_jf_metadata"), \
                patch.object(bridge, "http_post", return_value=(b"", 204)) as post:
            show = os.path.join(root, "TV", "Show", "Season 01")
            os.makedirs(show)
            os.makedirs(os.path.join(root, "TV", ".hidden"))
            self.assertTrue(bridge.jf_refresh([show]))
            self.assertEqual("http://jf/Library/Refresh", post.call_args.args[0])
            post.reset_mock()
            os.makedirs(os.path.join(root, "TV", "Second"))
            self.assertTrue(bridge.jf_refresh([show]))
            post.assert_called_once()


class PipelineTests(unittest.TestCase):
    def setUp(self):
        strict.SHARED_INDEX = (None, 0.0, {})
        os.makedirs(".test-work", exist_ok=True)
        self.directory = tempfile.TemporaryDirectory(dir=".test-work")
        self.addCleanup(self.directory.cleanup)
        self.root = os.path.abspath(self.directory.name)
        self.library = os.path.join(self.root, "stream-files")
        self.stage = os.path.join(self.library, "_staging")
        os.makedirs(self.library)
        os.makedirs(self.stage)
        self.clock = Clock()
        self.patches = []
        self.patch(bridge, "STRMROOT", self.library)
        self.patch(bridge, "SPOOF_ROOT_TV", os.path.join(self.library, "TV"))
        self.patch(bridge, "JOBS_DIR", os.path.join(self.library, ".strmbridge", "jobs"))
        self.patch(bridge, "STRICT_STAGING_ROOT", self.stage)
        self.patch(bridge, "STRICT_TV_MODE", "strict")
        self.patch(bridge, "STRICT_TV_CANARY_IDS", set())
        self.patch(bridge, "JF_STRM_ROOT", "/media/stream-files")
        self.patch(bridge, "JF_STAGING_ROOT", "/media/stream-files/_staging")
        self.patch(bridge, "SECRET", "operator-test-secret")
        self.patch(bridge, "SEERR_URL", "http://seerr")
        self.patch(bridge, "SEERR_KEY", "test")
        self.patch(bridge, "TORR", "http://origin")
        self.patch(bridge, "PUB_TORR", "http://cache")
        self.patch(bridge, "TORR_STREAM_MIN_MIBPS", .01)
        self.patch(bridge, "TORR_STREAM_SPEED_FACTOR", 1.5)
        self.patch(bridge, "JF_METADATA_MIN_FREE_BYTES", 0)
        self.patch(bridge, "STRICT_SETTINGS", {
            **bridge.STRICT_SETTINGS, "bytes": 1024 ** 2, "sampleBytes": 128 * 1024,
            "minSampleBytes": 64 * 1024, "minSampleSeconds": .015, "windowSeconds": .005,
        })
        self.patch(strict.time, "monotonic", self.clock)
        self.playing = self.patch(bridge, "playback_active", return_value=False)
        self.patch(bridge, "gateway_metadata_available", return_value=True)
        self.patch(bridge, "enqueue_strm_subtitles")
        self.refresh = self.patch(bridge, "jf_refresh", return_value=True)
        self.patch(bridge, "torrserver_release")
        self.add = self.patch(bridge, "torrserver_add", side_effect=lambda link: link.split("urn:btih:", 1)[-1])
        self.links = ["a" * 40]
        # Rotation tests count one query per attempt; see the multi-query tests.
        self.patch(strict, "SEARCHES_PER_ATTEMPT", 1)
        self.search = self.patch(bridge, "search_prowlarr_candidates",
                                 side_effect=lambda *a, **kw: self.links)
        self.files = [
            {"id": n, "path": f"Show S01E{n:02d}.1080p.mkv", "length": 1024 ** 2}
            for n in (1, 2)
        ]
        self.file_sets = {}
        self.patch(bridge, "torrserver_files",
                   side_effect=lambda h, **kw: self.file_sets.get(h, self.files))
        self.details = {"id": 7, "name": "Show", "first_air_date": "2020-01-01",
                        "status": "Ended", "in_production": False,
                        "seasons": [{"season_number": 1, "episode_count": 2, "air_date": "2020-01-01"}]}
        self.episodes = {"season_number": 1, "episodes": [
            {"id": 100 + n, "season_number": 1, "episode_number": n,
             "air_date": "2020-01-01", "runtime": 45} for n in (1, 2)
        ]}
        self.patch(bridge, "tmdb_get", side_effect=self.tmdb)
        self.watches = ["/media/stream-files/TV", "/media/stream-files/Movies",
                        "/media/stream-files/Anime"]
        self.patch(bridge, "http_get", side_effect=self.http_get)
        self.posts = self.patch(bridge, "http_post", return_value=(b"", 204))
        self.patch(bridge, "_jf_media_page", side_effect=self.index)
        self.opened = self.patch(bridge, "urlopen", side_effect=self.open)
        self.fail_sources, self.cold, self.full = set(), set(), set()
        self.cache_unknown, self.index_missing, self.index_wrong, self.index_duplicates = set(), set(), set(), False
        self.probes, self.warms = [], []
        self.delays = {}
        self.requests = []

    def patch(self, owner, name, value=None, **kwargs):
        p = patch.object(owner, name, **kwargs) if value is None else patch.object(owner, name, value)
        result = p.start()
        self.addCleanup(p.stop)
        return result

    def tmdb(self, path, **kwargs):
        if path.startswith("/find/"):
            return {"tv_results": [{"id": 7}]}
        if path == "/search/tv":
            return {"results": [{"id": 7, "name": "Show", "first_air_date": "2020-01-01"}]}
        if path == "/tv/7":
            return copy.deepcopy(self.details)
        if path == "/tv/7/season/1":
            return copy.deepcopy(self.episodes)
        return None

    def test_guard_rereads_the_job_only_after_it_was_replaced(self):
        job = {"id": "guarded", "status": "running", "revision": 1}
        path = bridge._job_path("guarded")
        for change, reason in (({"status": "cancelled"}, "cancelled"), ({"revision": 2}, "revision changed"),
                               (None, "cancelled")):
            with self.subTest(reason=reason, change=change):
                bridge._write_job(job)
                pipeline = strict.Pipeline(bridge, dict(job))
                with patch.object(bridge, "_read_job", wraps=bridge._read_job) as read:
                    for _ in range(5):
                        pipeline.budget.check()
                    self.assertEqual(read.call_count, 1)
                if change is None:
                    os.unlink(path)
                else:
                    bridge._write_job({**job, **change})
                with self.assertRaisesRegex(strict.BudgetStopped, reason):
                    pipeline.budget.check()

    def http_get(self, url, **kwargs):
        if url.endswith("/Library/VirtualFolders"):
            return json.dumps([{"Locations": self.watches}]).encode(), 200
        if "/api/v1/request?" in url:
            return json.dumps({"results": self.requests}).encode(), 200
        if "/api/v1/tv/" in url or "/api/v1/movie/" in url:
            return json.dumps({"mediaInfo": {"id": 55}}).encode(), 200
        if "/Items?" in url:
            return json.dumps({"Items": [{
                "Id": "series", "Type": "Series", "ProviderIds": {"Tmdb": "7"},
                "Path": "/media/stream-files/TV/Show",
            }]}).encode(), 200
        raise AssertionError(f"unmocked URL {url}")

    def index(self, *args, **kwargs):
        items = []
        for root, _, files in os.walk(os.path.join(self.library, "TV")):
            for name in files:
                if not name.endswith(".strm"):
                    continue
                season, number = strict.identity(name)
                if number in self.index_missing:
                    continue
                path = os.path.join(root, name)
                with open(path) as handle:
                    source = handle.read().strip()
                items.append({
                    "Id": f"item-{number}", "Path": "/media/stream-files/" + os.path.relpath(path, self.library),
                    "ParentIndexNumber": season, "IndexNumber": number,
                    "ProviderIds": {"Tmdb": str(100 + number if number not in self.index_wrong else 999)},
                    "MediaSources": [{"Path": source}],
                })
        if self.index_duplicates:
            items.append(min(items, key=lambda item: (item["ParentIndexNumber"], item["IndexNumber"])))
        return {"Items": items, "TotalRecordCount": len(items)}

    def open(self, request, timeout):
        self.assertLessEqual(timeout, 30)
        url = urlparse(request.full_url)
        query = parse_qs(url.query)
        key = ((query.get("link") or [""])[0], int((query.get("index") or [0])[0]))
        if request.get_method() == "HEAD":
            if request.get_header("X-strm-warm") == "maintenance":
                self.warms.append(key)
                return Response(202)
            self.assertEqual(request.get_header("X-strm-cache-only"), "true")
            if key in self.cache_unknown:
                return Response(202, {"Content-Length": "0"})
            return Response(headers={
                "Content-Length": str(1024 ** 2),
                "X-STRM-Prefix-Bytes": str(1024 ** 2 if key in self.full else
                                          0 if key in self.cold else 65536),
                "X-STRM-Hot-Bytes": "0", "X-STRM-Tail-Bytes": "65536",
                "X-STRM-Metadata-Ready": "false" if key in self.cold else "true",
            })
        self.assertEqual(url.netloc, "origin")
        self.assertEqual(request.get_header("X-strm-no-read-ahead"), "true")
        bounds = request.get_header("Range").removeprefix("bytes=").split("-")
        start, end = map(int, bounds)
        self.probes.append((key, start, end))
        if key in self.fail_sources:
            raise OSError("dead peer")
        # Four arrivals in a tiny 128KiB fixture give real post-start windows,
        # with the same total duration/rate as the old two-arrival fixture.
        return Response(206, {"Content-Range": f"bytes {start}-{end}/{1024 ** 2}"},
                        end - start + 1, self.clock, self.delays.get(key[0], .02) / 2,
                        chunk_size=32768)

    def enqueue(self, **kwargs):
        return bridge.enqueue_job("tv", "Show", seasons=[1], external_id=77, **kwargs)

    def read(self, job):
        return bridge._read_job(bridge._job_path(job["id"]))

    def state(self, job):
        return strict.read_json(os.path.join(self.library, ".strmbridge", "pipeline", job["id"] + ".json"))

    def retry(self, job):
        current = self.read(job)
        current.update(nextAttempt=0, status="queued")
        bridge._write_job(current)

    def visible(self):
        return [item["Path"] for item in self.index()["Items"]]

    def test_nonfirst_failure_publishes_nothing_and_restart_resumes_evidence(self):
        job = self.enqueue()
        self.fail_sources.add((self.links[0], 2))
        self.assertTrue(bridge.job_tick())
        self.assertEqual(self.visible(), [])
        state = self.state(job)
        self.assertEqual(len(state["evidence"]), 1)
        self.assertEqual(self.read(job)["missingEpisodeIds"], ["7:1:1:101", "7:1:2:102"])
        self.assertIn("dead peer", self.read(job)["lastError"])
        self.fail_sources.clear()
        self.retry(job)
        self.probes.clear()
        bridge.job_tick()
        self.assertEqual(self.read(job)["status"], "fulfilled")
        self.assertEqual(len(self.visible()), 2)
        self.assertEqual(sum(p[0][1] == 1 for p in self.probes), 1)

    def test_alias_order_change_preserves_current_admission_without_new_probes(self):
        self.details["alternative_titles"] = {"results": [
            {"title": "Alias One"}, {"title": "Alias Two"}]}
        job = self.enqueue()
        bridge.job_tick()
        before = self.state(job)
        self.assertEqual(self.read(job)["status"], "fulfilled")
        self.details["alternative_titles"]["results"].reverse()
        self.retry(job)
        self.probes.clear()
        bridge.job_tick()
        self.assertEqual(self.read(job)["status"], "fulfilled")
        self.assertEqual(self.probes, [])
        self.assertEqual(self.state(job)["evidence"], before["evidence"])
        self.assertEqual(self.state(job)["admitted"], before["admitted"])

    def test_alias_order_change_resumes_the_original_pending_source_receipt(self):
        self.details["alternative_titles"] = {"results": [
            {"title": "Alias One"}, {"title": "Alias Two"}]}
        self.cache_unknown.add((self.links[0], 2))
        job = self.enqueue()
        bridge.job_tick()
        before = next(iter(self.state(job)["evidence"].values()))
        self.assertEqual(before["checks"], 1)
        self.details["alternative_titles"]["results"].reverse()
        self.cache_unknown.clear()
        self.retry(job)
        self.probes.clear()
        bridge.job_tick()
        self.assertEqual(self.read(job)["status"], "fulfilled")
        self.assertEqual(sum(probe[0][1] == 1 for probe in self.probes), 1)
        after = self.state(job)["evidence"][before["revision"]]
        self.assertEqual(after["checks"], 2)
        self.assertEqual(after["batches"][0], before["batches"][0])

    def test_removed_authoritative_alias_still_invalidates_prior_admission(self):
        self.details["alternative_titles"] = {"results": [
            {"title": "Alias One"}, {"title": "Alias Two"}]}
        self.files = [{**source, "path": source["path"].replace("Show", "Alias One")}
                      for source in self.files]
        job = self.enqueue()
        bridge.job_tick()
        self.assertEqual(self.read(job)["status"], "fulfilled")
        self.details["alternative_titles"]["results"] = [{"title": "Alias Two"}]
        self.retry(job)
        bridge.job_tick()
        self.assertNotEqual(self.read(job)["status"], "fulfilled")

    def test_alias_order_preservation_does_not_hide_real_metadata_changes(self):
        self.details["alternative_titles"] = {"results": [
            {"title": "Alias One"}, {"title": "Alias Two"}]}
        job = self.enqueue()
        bridge.job_tick()
        self.assertEqual(self.read(job)["status"], "fulfilled")
        for change in ("canonical-name", "year", "runtime"):
            with self.subTest(change=change):
                self.details["alternative_titles"]["results"].reverse()
                if change == "canonical-name":
                    self.details["name"] = "Alias One"
                    self.details["alternative_titles"]["results"].append({"title": "Show"})
                elif change == "year":
                    self.details["first_air_date"] = "2021-01-01"
                else:
                    self.episodes["episodes"][0]["runtime"] = 46
                self.retry(job)
                self.probes.clear()
                bridge.job_tick()
                self.assertEqual(self.read(job)["status"], "fulfilled")
                self.assertTrue(self.probes)

    def test_wrong_duplicate_combined_and_incomplete_sources_never_publish(self):
        original = copy.deepcopy(self.files)
        cases = [
            [original[0]],
            [original[0], {**original[1], "path": "Show S02E02.mkv"}],
            [original[0], {**original[1], "path": "Show S01E01.mkv"}],
            [{**original[0], "path": "Show S01E01-E03.mkv"}, original[1]],
            [{**original[0], "path": "Show S01E01E02E03.mkv"}, original[1]],
            [{**original[0], "path": "Show S01E01 & 02.mkv"}, original[1]],
            [{**original[0], "path": "Show 001.mkv"}, original[1]],
        ]
        for files in cases:
            with self.subTest(files=files):
                # A shared job would legitimately combine good episodes across cases.
                self.doCleanups()
                self.setUp()
                self.files = files
                job = self.enqueue()
                bridge.job_tick()
                self.assertEqual(self.visible(), [])
                self.assertNotEqual(self.read(job)["status"], "fulfilled")
                self.assertEqual(self.probes, [])

    def test_joined_file_publishes_each_stated_episode_as_its_own_entry(self):
        self.files = [{**self.files[0], "path": "Show S01E01E02.1080p.mkv"}]
        job = self.enqueue()
        bridge.job_tick()
        self.assertEqual(self.read(job)["status"], "fulfilled")
        self.assertEqual(len(self.visible()), 2)
        admitted = self.state(job)["admitted"].values()
        self.assertEqual({entry["source"]["index"] for entry in admitted}, {self.files[0]["id"]})

    def test_joined_files_only_fill_episodes_without_their_own_file(self):
        expected = {str(n): {"season": 1, "number": n} for n in range(1, 6)}
        def mapped(*names):
            files = [{"id": n, "path": name, "length": 10} for n, name in enumerate(names, 1)]
            return {key: file["id"] for key, file in
                    strict.map_files(files, expected, (".mkv",), partial=True).items()}
        self.assertEqual(mapped("Show S01E01-E02.mkv", "Show S01E02.mkv", "Show S01E03-04-05 A + B.mkv"),
                         {"1": 1, "2": 2, "3": 3, "4": 3, "5": 3})
        # Two joined copies of an episode, or a number past the season, prove nothing.
        self.assertEqual(mapped("Show S01E01E02.mkv", "Show S01E02E03.mkv"), {"1": 1, "3": 2})
        self.assertEqual(mapped("Show S01E01.mkv", "Show S01E02E03.mkv", "Show S01E05E06.mkv"), {"1": 1})
        for name in ("Show S01E01-E03.mkv", "Show S01E01-2 Fast.mkv", "Show S01E01-02 S02.mkv",
                     "Show S01E01E02E03E04.mkv", "Show S01E02E01.mkv", "Show 1x01x02.mkv",
                     "Show S01E01 S01E02.mkv"):
            with self.subTest(name=name):
                self.assertIsNone(strict.joined_episodes(name))

    def test_separate_episode_releases_publish_only_a_complete_verified_season(self):
        self.links = ["a" * 40, "b" * 40]
        self.file_sets = {h: [self.files[n]] for n, h in enumerate(self.links)}
        job = self.enqueue()
        bridge.job_tick()
        state = self.state(job)
        self.assertEqual(self.read(job)["status"], "fulfilled")
        self.assertEqual(len(self.visible()), 2)
        self.assertEqual({e["source"]["hash"] for e in state["admitted"].values()}, set(self.links))
        self.assertTrue(all(r["checks"] == 2 for r in state["evidence"].values()))
        self.assertEqual(state["seasons"]["1"]["journal"]["phase"], "committed")

    def test_audio_policy_chooses_actual_english_independently_for_each_episode(self):
        import audio_policy
        self.patch(strict, "checked_sleep", side_effect=lambda seconds: setattr(self.clock, "now", self.clock.now + seconds))
        self.patch(bridge, "PREFER_ENGLISH_AUDIO", True)
        self.details["original_language"] = "ja"
        first, second = "a" * 40, "b" * 40
        self.links = [first, second]
        self.delays[second] = .08

        def observed(source, **kwargs):
            code = "eng" if (source["hash"], source["index"]) in ((first, 1), (second, 2)) else "jpn"
            return audio_policy.evidence([{"codec_type": "audio", "tags": {"language": code}}])

        self.patch(bridge, "inspect_source_audio", side_effect=observed)
        job = self.enqueue()
        bridge.job_tick()
        self.assertEqual(self.read(job)["status"], "fulfilled")
        state = self.state(job)
        self.assertEqual({entry["episode"]["number"]: entry["source"]["hash"]
                          for entry in state["admitted"].values()}, {1: first, 2: second})
        self.assertTrue(all("eng" in state["evidence"][entry["source"]["revision"]]["audio"]["languages"]
                            for entry in state["admitted"].values()))

    def test_audio_policy_does_not_replace_original_with_later_unknown_audio(self):
        import audio_policy
        self.patch(strict, "checked_sleep", side_effect=lambda seconds: setattr(self.clock, "now", self.clock.now + seconds))
        self.patch(bridge, "PREFER_ENGLISH_AUDIO", True)
        self.details["original_language"] = "ja"
        first, second = "a" * 40, "b" * 40
        self.links = [first, second]
        self.patch(bridge, "inspect_source_audio", side_effect=lambda source, **kwargs: audio_policy.evidence([
            {"codec_type": "audio", "tags": {"language": "jpn" if source["hash"] == first else "und"}}]))
        job = self.enqueue()
        bridge.job_tick()
        self.assertEqual(self.read(job)["status"], "fulfilled")
        self.assertEqual({entry["source"]["hash"] for entry in self.state(job)["admitted"].values()}, {first})

    def test_audio_policy_rejects_english_commentary_as_only_english_option(self):
        import audio_policy
        self.patch(strict, "checked_sleep", side_effect=lambda seconds: setattr(self.clock, "now", self.clock.now + seconds))
        self.patch(bridge, "PREFER_ENGLISH_AUDIO", True)
        self.details["original_language"] = "ja"
        self.patch(bridge, "inspect_source_audio", return_value=audio_policy.evidence([
            {"codec_type": "audio", "tags": {"language": "eng", "title": "Commentary"}},
            {"codec_type": "audio", "tags": {"language": "deu"}}]))
        job = self.enqueue()
        bridge.job_tick()
        self.assertNotEqual(self.read(job)["status"], "fulfilled")
        self.assertEqual(self.visible(), [])
        self.assertIn("neither English nor", self.read(job)["lastError"])

    def audio_upgrade_job(self, english_first=False):
        import audio_policy
        self.patch(strict, "checked_sleep", side_effect=lambda seconds: setattr(self.clock, "now", self.clock.now + seconds))
        self.patch(bridge, "PREFER_ENGLISH_AUDIO", True)
        self.details["original_language"] = "ja"
        first, second = "a" * 40, "b" * 40
        self.audio_languages = {(first, 1): "eng"} if english_first else {}
        self.patch(bridge, "inspect_source_audio", side_effect=lambda source, **kwargs: audio_policy.evidence([
            {"codec_type": "audio", "tags": {"language": self.audio_languages.get((source["hash"], source["index"]), "jpn")}}]))
        self.links = [first]
        job = self.enqueue()
        bridge.job_tick()
        self.assertEqual(self.read(job)["status"], "fulfilled")
        state = self.state(job)
        state["seasons"]["1"]["discovered"] = 0
        strict.atomic_json(os.path.join(self.library, ".strmbridge", "pipeline", job["id"] + ".json"), state)
        self.links = [second]
        return job, first, second

    def test_existing_audio_upgrade_replaces_only_episode_with_proven_english(self):
        job, first, second = self.audio_upgrade_job()
        before = {}
        for key, entry in self.state(job)["admitted"].items():
            with open(entry["path"]) as handle:
                before[key] = (entry["path"], handle.read())
        self.audio_languages[(second, 1)] = "eng"
        self.retry(job)
        bridge.job_tick()
        state = self.state(job)
        self.assertEqual(self.read(job)["status"], "fulfilled")
        self.assertEqual({e["episode"]["number"]: e["source"]["hash"] for e in state["admitted"].values()},
                         {1: second, 2: first})
        for key, entry in state["admitted"].items():
            self.assertEqual(entry["path"], before[key][0])
            if entry["episode"]["number"] == 2:
                with open(entry["path"]) as handle:
                    self.assertEqual(handle.read(), before[key][1])
        self.assertNotIn("until", state["audioUpgrades"]["1"])

    def test_existing_audio_upgrade_preserves_english_when_improving_another_episode(self):
        job, first, second = self.audio_upgrade_job(english_first=True)
        self.audio_languages[(second, 2)] = "eng"
        self.retry(job)
        bridge.job_tick()
        self.assertEqual({e["episode"]["number"]: e["source"]["hash"]
                          for e in self.state(job)["admitted"].values()}, {1: first, 2: second})

    def test_audio_upgrade_does_not_require_alternatives_for_unchanged_episodes(self):
        job, first, second = self.audio_upgrade_job()
        self.file_sets[second] = [self.files[0]]
        self.audio_languages[(second, 1)] = "eng"
        self.retry(job)
        bridge.job_tick()
        state = self.state(job)
        self.assertEqual(self.read(job)["status"], "fulfilled")
        self.assertEqual({e["episode"]["number"]: e["source"]["hash"]
                          for e in state["admitted"].values()}, {1: second, 2: first})
        self.assertEqual(state["audioUpgrades"]["1"]["next"], 0)

    def test_audio_upgrade_rotates_past_an_episode_without_an_alternative(self):
        job, first, second = self.audio_upgrade_job()
        self.file_sets[second] = [self.files[1]]
        self.audio_languages[(second, 2)] = "eng"
        self.retry(job)
        bridge.job_tick()
        self.assertEqual({e["source"]["hash"] for e in self.state(job)["admitted"].values()}, {first})
        self.retry(job)
        bridge.job_tick()
        self.assertEqual(self.read(job)["status"], "fulfilled")
        self.assertEqual({e["episode"]["number"]: e["source"]["hash"]
                          for e in self.state(job)["admitted"].values()}, {1: first, 2: second})

    def test_missing_dub_retains_working_sources_and_retries_after_bounded_window(self):
        job, first, second = self.audio_upgrade_job()
        self.retry(job)
        bridge.job_tick()
        state = self.state(job)
        self.assertEqual(self.read(job)["status"], "fulfilled")
        self.assertEqual({e["source"]["hash"] for e in state["admitted"].values()}, {first})
        self.assertIn("no verified English", state["audioUpgrades"]["1"]["lastError"])
        state["audioUpgrades"]["1"]["until"] = 0
        strict.atomic_json(os.path.join(self.library, ".strmbridge", "pipeline", job["id"] + ".json"), state)
        self.retry(job)
        bridge.job_tick()
        self.assertGreater(self.state(job)["audioUpgrades"]["1"]["next"], time.time() + 86400)
        self.assertEqual(self.state(job)["seasons"]["1"]["candidateOwnership"], "retired")
        searches = self.search.call_count
        self.retry(job)
        bridge.job_tick()
        self.assertEqual(self.search.call_count, searches)

    def test_existing_audio_upgrades_remain_disabled_by_default(self):
        job, first, second = self.audio_upgrade_job()
        bridge.PREFER_ENGLISH_AUDIO = False
        self.audio_languages[(second, 1)] = "eng"
        self.retry(job)
        bridge.job_tick()
        self.assertEqual({e["source"]["hash"] for e in self.state(job)["admitted"].values()}, {first})

    def test_quality_upgrade_cannot_replace_verified_english_with_original_audio(self):
        import audio_policy
        self.patch(bridge, "PREFER_ENGLISH_AUDIO", True)
        self.details["original_language"] = "ja"
        self.patch(strict, "checked_sleep", side_effect=lambda seconds: setattr(self.clock, "now", self.clock.now + seconds))
        self.patch(bridge, "inspect_source_audio", side_effect=lambda source, **kwargs: audio_policy.evidence([
            {"codec_type": "audio", "tags": {"language": "eng" if source["hash"] == "c" * 40 else "jpn"}}]))
        job, sd, hd = self.fallback_job()
        self.hd_available = True
        for _ in range(3):
            self.due_upgrade(job)
            bridge.job_tick()
        state = self.state(job)
        self.assertEqual({e["source"]["hash"] for e in state["admitted"].values()}, {sd})
        self.assertIn("downgrade verified audio", state["seasons"]["1"]["qualityUpgrade"]["lastError"])

    def test_complete_packs_with_different_failed_files_assemble_verified_season(self):
        first, second = "a" * 40, "b" * 40
        self.links = [first, second]
        self.fail_sources.update({(first, 1), (second, 2)})
        job = self.enqueue()
        bridge.job_tick()
        state = self.state(job)
        self.assertEqual(self.read(job)["status"], "fulfilled")
        self.assertEqual(len(self.visible()), 2)
        self.assertEqual(
            {entry["episode"]["number"]: entry["source"]["hash"]
             for entry in state["admitted"].values()},
            {1: second, 2: first},
        )
        self.assertTrue(all(
            state["evidence"][entry["source"]["revision"]]["checks"] == 2
            for entry in state["admitted"].values()
        ))
        self.assertLessEqual(state["probeBytesReserved"], bridge.STRICT_SETTINGS["bytes"])

    def test_failed_complete_pack_retains_other_files_for_missing_episode_discovery(self):
        first, replacement = "a" * 40, "b" * 40
        self.fail_sources.add((first, 1))
        job = self.enqueue()
        bridge.job_tick()
        self.assertEqual(self.visible(), [])
        retained = self.state(job)["seasons"]["1"]["candidates"]
        self.assertEqual(
            {source["episode"]["number"] for candidate in retained
             for source in candidate["sources"].values()},
            {2},
        )
        self.assertIn("dead peer", self.read(job)["lastError"])
        self.links = [replacement]
        self.file_sets[replacement] = [self.files[0]]
        self.retry(job)
        self.probes.clear()
        bridge.job_tick()
        state = self.state(job)
        self.assertEqual(self.search.call_args.args[0], "Show S01E01")
        self.assertEqual(self.read(job)["status"], "fulfilled")
        self.assertEqual(len(self.visible()), 2)
        self.assertEqual(
            {entry["episode"]["number"]: entry["source"]["hash"]
             for entry in state["admitted"].values()},
            {1: replacement, 2: first},
        )
        self.assertNotIn((first, 1), [probe[0] for probe in self.probes])
        self.assertTrue(all(receipt["checks"] == 2 for receipt in state["evidence"].values()))
        self.assertLessEqual(state["probeBytesReserved"], bridge.STRICT_SETTINGS["bytes"])

    def test_failed_pack_without_replacement_keeps_other_files_unpublished(self):
        first = self.links[0]
        self.fail_sources.add((first, 1))
        job = self.enqueue()
        bridge.job_tick()
        self.links = []
        self.retry(job)
        bridge.job_tick()
        self.assertEqual(self.search.call_args.args[0], "Show S01E01")
        self.assertEqual(self.visible(), [])
        self.assertNotEqual(self.read(job)["status"], "fulfilled")
        self.assertEqual(self.state(job)["admitted"], {})
        self.assertEqual(
            {source["episode"]["number"]
             for candidate in self.state(job)["seasons"]["1"]["candidates"]
             for source in candidate["sources"].values()},
            {2},
        )

    def test_incomplete_assembly_discovers_missing_episode_after_restart(self):
        first, second = "a" * 40, "b" * 40
        self.file_sets = {first: [self.files[0]], second: [self.files[1]]}
        job = self.enqueue()
        bridge.job_tick()
        self.assertEqual(self.visible(), [])
        self.assertEqual(self.probes, [])
        self.assertEqual(self.read(job)["failureClass"], "discovery")
        self.links = [second]
        self.retry(job)
        bridge.job_tick()
        self.assertEqual(self.search.call_args.args[0], "Show S01E02")
        self.assertEqual(self.read(job)["status"], "fulfilled")
        self.assertEqual({e["source"]["hash"] for e in self.state(job)["admitted"].values()},
                         {first, second})

    def test_season_gap_warms_found_episodes_without_proving_or_publishing(self):
        first = "a" * 40
        self.links, self.file_sets = [first], {first: [self.files[0]]}
        self.cold = {(first, 1)}
        job = self.enqueue()
        bridge.job_tick()
        self.assertEqual(self.warms, [(first, 1)])
        self.assertEqual(self.probes, [])
        self.assertEqual(self.visible(), [])
        current = self.read(job)
        self.assertEqual(current["failureClass"], "discovery")
        self.assertIn("missing", current["lastError"])

    def three_episodes(self):
        self.episodes["episodes"].append({"id": 103, "season_number": 1, "episode_number": 3,
                                          "air_date": "2020-01-01", "runtime": 45})
        self.details["seasons"][0]["episode_count"] = 3

    def gapped_job(self, numbers, age=0):
        self.three_episodes()
        first = "a" * 40
        self.links = [first]
        self.file_sets = {first: [{"id": n, "path": f"Show S01E{n:02d}.1080p.mkv", "length": 1024 ** 2}
                                  for n in numbers]}
        job = self.enqueue()
        self.attempts(job, 4)
        self.assertEqual(self.names(), [])
        self.age(job, age)
        return job

    def age(self, job, seconds):
        path = os.path.join(self.library, ".strmbridge", "pipeline", job["id"] + ".json")
        state = strict.read_json(path)
        state["seasonSince"]["1"] = time.time() - seconds - 1
        strict.atomic_json(path, state)

    def attempts(self, job, count):
        for _ in range(count):
            bridge._write_job({**self.read(job), "nextAttempt": 0})
            bridge.job_tick()

    def names(self):
        return sorted(os.path.basename(path)[-10:-5] for path in self.visible() if path.endswith(".strm"))

    def test_season_without_its_last_episode_is_shown_and_completed_later(self):
        job = self.gapped_job((1, 2), age=strict.GAP_LAST_SEARCH_SECONDS)
        self.attempts(job, 4)
        self.assertEqual(self.names(), ["01E01", "01E02"])
        current = self.read(job)
        self.assertEqual((current["status"], current["failureClass"]), ("deferred", "season-gap"))
        self.assertEqual(current["missingEpisodeIds"], ["7:1:3:103"])
        probes = {key for key, *_ in self.probes}
        second = "b" * 40
        self.links = [second]
        self.file_sets[second] = [{"id": 9, "path": "Show S01E03.1080p.mkv", "length": 1024 ** 2}]
        self.attempts(job, 4)
        self.assertEqual(self.names(), ["01E01", "01E02", "01E03"])
        self.assertEqual({key for key, *_ in self.probes} - probes, {(second, 9)})
        self.assertEqual(self.read(job)["status"], "fulfilled")

    def test_missing_early_episode_holds_the_season_for_a_week(self):
        job = self.gapped_job((1, 3), age=strict.GAP_LAST_CHECK_SECONDS)
        self.attempts(job, 4)
        self.assertEqual(self.names(), [])
        self.age(job, strict.GAP_WAIT_SECONDS)
        self.attempts(job, 4)
        self.assertEqual(self.names(), ["01E01", "01E03"])

    def test_season_missing_most_episodes_stays_hidden_however_old(self):
        job = self.gapped_job((1,), age=strict.GAP_WAIT_SECONDS * 5)
        self.attempts(job, 4)
        self.assertEqual(self.names(), [])

    def test_stream_finder_supplies_only_matching_files_for_the_missing_episode(self):
        job = self.gapped_job((1, 2), age=strict.GAP_LAST_SEARCH_SECONDS)
        wrong, right = "c" * 40, "d" * 40
        self.file_sets[right] = [{"id": 4, "path": "Show S01E03.1080p.mkv", "length": 1024 ** 2}]
        original = self.tmdb
        self.patch(bridge, "STREAM_FINDERS", ["http://finder"])
        finder = self.patch(bridge, "find_episode_streams", return_value=[
            {"hash": wrong, "name": "Other S01E03 1080p", "path": "Other S01E03 1080p.mkv",
             "seeders": 900, "link": "magnet:?xt=urn:btih:" + wrong},
            {"hash": right, "name": "Show S01E03 1080p", "path": "Show S01E03 1080p.mkv",
             "seeders": 20, "link": "magnet:?xt=urn:btih:" + right}])
        with patch.object(bridge, "tmdb_get", side_effect=lambda path, **kwargs:
                          {"imdb_id": "tt1234567"} if path.endswith("/external_ids") else original(path, **kwargs)):
            self.attempts(job, 6)
        self.assertEqual(self.names(), ["01E01", "01E02", "01E03"])
        self.assertNotIn(wrong, [call.args[0].split("urn:btih:")[-1] for call in self.add.call_args_list])
        self.assertEqual(finder.call_args.args, ("tt1234567", 1, 3))

    def test_stream_finder_marks_only_what_one_attempt_can_open(self):
        def streams(imdb, season, number):
            return [{"hash": f"{number}{n}" * 20, "name": f"Show S01E{number:02d} 1080p",
                     "path": f"Show S01E{number:02d} 1080p.mkv", "seeders": 20,
                     "link": f"magnet:?xt=urn:btih:{number}{n}"} for n in (1, 2)]

        self.patch(bridge, "STREAM_FINDERS", ["http://finder"])
        self.patch(bridge, "find_episode_streams", side_effect=streams)
        expected = {str(n): {"season": 1, "number": n, "series": {"tmdbId": "7", "year": 2020, "names": ["Show"]}} for n in range(1, 7)}
        season = {}
        pipeline = SimpleNamespace(
            b=bridge, shortlisted=3, budget=SimpleNamespace(check=lambda: None), job={"id": "job"},
            state={"seasons": {"1": season}}, imdb_id=lambda: "tt1234567")
        links = strict.Pipeline.finder_links(pipeline, "1", expected, sorted(expected), 0, [])
        self.assertEqual(len(links), 5)
        self.assertEqual(len(season["finderTried"]), 5)
        self.assertEqual(sorted(season["finderAsked"]), ["1", "2"])

    def test_stream_finder_outage_leaves_the_normal_search_running(self):
        job = self.gapped_job((1, 2), age=strict.GAP_LAST_SEARCH_SECONDS)
        original = self.tmdb
        self.patch(bridge, "STREAM_FINDERS", ["http://finder/private-key"])
        self.patch(bridge, "STREAM_FINDER_INTERVAL", 0)
        bridge.STREAM_FINDER_PAUSED.clear()
        self.addCleanup(bridge.STREAM_FINDER_PAUSED.clear)
        requests = []

        def fetch(url, **kwargs):
            if url.startswith("http://finder"):
                requests.append(url)
                raise HTTPError(url, 403, "blocked", {}, None)
            return self.http_get(url, **kwargs)

        with patch.object(bridge, "http_get", side_effect=fetch), patch.object(
                bridge, "tmdb_get", side_effect=lambda path, **kwargs:
                {"imdb_id": "tt1234567"} if path.endswith("/external_ids") else original(path, **kwargs)):
            self.attempts(job, 4)
        self.assertEqual(len(requests), 1)
        self.assertEqual(self.names(), ["01E01", "01E02"])

    def test_stream_finder_answer_is_reduced_to_checked_fields(self):
        self.assertEqual(bridge._finder_streams({"streams": [
            {"infoHash": "A" * 40, "title": "Show S01 1080p\n\U0001F464 12 \U0001F4BE 1 GB",
             "behaviorHints": {"filename": "Show S01E03.mkv"},
             "sources": ["tracker:udp://t.example:80/announce", "dht:x"]},
            {"infoHash": "b" * 40, "title": "Dead\n\U0001F464 0"},
            {"url": "http://elsewhere/file.mkv", "title": "No hash\n\U0001F464 5"}]}), [{
                "hash": "a" * 40, "name": "Show S01 1080p", "seeders": 12,
                "path": "Show S01 1080p/Show S01E03.mkv",
                "link": "magnet:?xt=urn:btih:" + "a" * 40
                        + "&dn=Show+S01+1080p&tr=udp%3A%2F%2Ft.example%3A80%2Fannounce"}])

    def test_stream_finder_accepts_single_files_named_without_extension(self):
        def paths(name):
            return [stream["path"] for stream in bridge._finder_streams({"streams": [
                {"infoHash": "a" * 40, "title": name + "\n\U0001F464 5"}]})]

        expected = {"k": {"season": 5, "number": 8}}
        for name in ("Show.S05E08.720p.HDTV.x264-2HD", "Show S05E08 720p WEB.x264", "Show.S05E08.720p.mkv"):
            self.assertIn("k", strict.map_files(
                [{"id": 1, "length": 1, "path": paths(name)[0]}], expected, bridge.MEDIA_EXT))
        with self.assertRaises(strict.Deferred):
            strict.map_files([{"id": 1, "length": 1, "path": paths("Show.S05E08.720p.rar")[0]}],
                             expected, bridge.MEDIA_EXT)

    def test_mostly_missing_season_does_not_claim_warm_budget(self):
        self.episodes["episodes"].append({"id": 103, "season_number": 1, "episode_number": 3,
                                          "air_date": "2020-01-01", "runtime": 45})
        self.details["seasons"][0]["episode_count"] = 3
        first = "a" * 40
        self.links, self.file_sets = [first], {first: [self.files[0]]}
        self.cold = {(first, 1)}
        self.enqueue()
        bridge.job_tick()
        self.assertEqual(self.warms, [])

    def test_gapped_season_does_not_block_a_complete_season_or_outbid_it(self):
        bridge.STRICT_SETTINGS["seasonOrder"] = "rotating"
        second = copy.deepcopy(self.episodes)
        second["season_number"] = 2
        for episode in second["episodes"]:
            episode["season_number"] = 2
            episode["id"] += 100
        self.details["seasons"].append({"season_number": 2, "episode_count": 2})
        gap, full = "a" * 40, "b" * 40
        self.search.side_effect = lambda query, *a, **kw: [gap] if "S01" in query else [full]
        self.file_sets = {gap: [self.files[0]], full: [
            {**file, "path": file["path"].replace("S01", "S02")} for file in self.files]}
        self.cold = {(gap, 1), (full, 1), (full, 2)}
        original = self.tmdb
        with patch.object(bridge, "tmdb_get", side_effect=lambda path, **kwargs:
                          second if path.endswith("/season/2") else original(path, **kwargs)):
            bridge.enqueue_job("tv", "Show", seasons=[1, 2], external_id=77)
            bridge.job_tick()
        self.assertEqual(self.warms, [(full, 1), (full, 2), (gap, 1)])
        self.assertEqual(self.visible(), [])

    def test_assembly_byte_budget_keeps_per_file_proofs_without_partial_publication(self):
        self.links = ["a" * 40, "b" * 40]
        self.file_sets = {h: [self.files[n]] for n, h in enumerate(self.links)}
        bridge.STRICT_SETTINGS["bytes"] = 128 * 1024
        job = self.enqueue()
        for n in range(4):
            self.retry(job)
            bridge.job_tick()
            self.assertLessEqual(self.state(job)["probeBytesReserved"], 128 * 1024)
            if n < 3:
                self.assertEqual(self.visible(), [])
        self.assertEqual(self.read(job)["status"], "fulfilled")
        self.assertEqual(len(self.probes), 4)

    def test_eight_torrent_assembly_resumes_without_recharging_verified_finalists(self):
        for n in range(3, 9):
            self.episodes["episodes"].append(
                {"id": 100+n, "season_number": 1, "episode_number": n,
                 "air_date": "2020-01-01", "runtime": 45})
        self.details["seasons"][0]["episode_count"] = 8
        self.links = [f"{n:040x}" for n in range(1, 9)]
        self.file_sets = {h: [{"id": n, "path": f"Show S01E{n:02d}.1080p.mkv",
                              "length": 1024 ** 2}] for n, h in enumerate(self.links, 1)}
        job = self.enqueue()
        attempts = 0
        for _ in range(3):
            attempts += 1
            self.retry(job)
            bridge.job_tick()
            state = self.state(job)
            self.assertLessEqual(len(state["attemptFinalists"]), 6)
            self.assertLessEqual(len(state["attemptStabilityFinalists"]), 6)
            if self.read(job)["status"] == "fulfilled":
                break
            self.assertEqual(self.visible(), [])
        self.assertEqual(self.read(job)["status"], "fulfilled")
        self.assertEqual(len(self.probes), 16)
        self.assertEqual(attempts, 2)

    def test_assembly_one_dead_episode_never_publishes_other_passing_episodes(self):
        self.links = ["a" * 40, "b" * 40]
        self.file_sets = {h: [self.files[n]] for n, h in enumerate(self.links)}
        self.fail_sources.add((self.links[1], 2))
        job = self.enqueue()
        bridge.job_tick()
        self.assertEqual(self.visible(), [])
        self.assertNotEqual(self.read(job)["status"], "fulfilled")
        self.assertEqual(len(self.state(job)["evidence"]), 1)
        self.assertEqual(self.state(job)["evidence"].popitem()[1]["checks"], 2)

    def test_rediscovery_restores_failed_episode_in_a_retained_multi_episode_torrent(self):
        self.details["seasons"][0]["episode_count"] = 3
        self.episodes["episodes"].append({"id": 103, "season_number": 1, "episode_number": 3,
                                         "air_date": "2020-01-01", "runtime": 45})
        self.links = ["a" * 40, "b" * 40]
        self.file_sets = {self.links[0]: self.files,
                          self.links[1]: [{"id": 3, "path": "Show S01E03.1080p.mkv", "length": 1024**2}]}
        self.fail_sources.add((self.links[0], 2))
        job = self.enqueue()
        bridge.job_tick()
        self.assertEqual(self.visible(), [])
        self.fail_sources.clear()
        self.retry(job)
        bridge.job_tick()
        self.assertEqual(self.read(job)["status"], "fulfilled")
        self.assertEqual(len(self.visible()), 3)

    def test_absolute_discovery_visits_canonical_broad_query_before_rotating_alias(self):
        self.details.update(genres=[{"id": 16}], original_name="Original Title")
        self.files = [{**f, "path": f"Show - {f['id']:02d} [1080p].mkv"} for f in self.files]
        self.search.side_effect = lambda query, *a, **kw: self.links if query == "Show" else []
        job = self.enqueue()
        bridge.job_tick()
        self.assertEqual(self.visible(), [])
        self.retry(job)
        bridge.job_tick()
        self.assertEqual([c.args[0] for c in self.search.call_args_list], ["Show S01", "Show"])
        self.assertEqual(self.read(job)["status"], "fulfilled")

    def assert_missing_episode_revisits_season_pack(self, animated):
        if animated:
            self.details["genres"] = [{"id": 16}]
        self.details["seasons"][0]["episode_count"] = 3
        self.episodes["episodes"].append({"id": 103, "season_number": 1, "episode_number": 3,
                                         "air_date": "2020-01-01", "runtime": 45})
        self.files.append({"id": 3, "path": "Show S01E03.1080p.mkv", "length": 1024**2})
        self.fail_sources.add((self.links[0], 2))
        job = self.enqueue()
        bridge.job_tick()
        self.assertEqual(self.visible(), [])
        replacement = "b" * 40
        self.search.side_effect = lambda query, *a, **kw: (
            [replacement] if query == "Show S01" else [])
        for _ in range(3 if animated else 2):
            self.retry(job)
            bridge.job_tick()
        self.assertEqual(self.read(job)["status"], "fulfilled")
        self.assertEqual(self.search.call_args.args[0], "Show S01")
        self.assertEqual(self.search.call_count, 4 if animated else 3)
        self.assertEqual(len(self.visible()), 3)

    def test_accented_series_searches_folded_title_and_accepts_unaccented_release(self):
        self.details["name"] = "Pokémon"
        for file in self.files:
            file["path"] = file["path"].replace("Show", "Pokemon")
        job = self.enqueue()
        bridge.job_tick()
        self.assertEqual(self.search.call_args_list[0].args[0], "Pokemon S01")
        self.assertEqual(self.read(job)["status"], "fulfilled")
        self.assertEqual(len(self.visible()), 2)

    def test_missing_episode_search_revisits_replacement_season_packs(self):
        self.assert_missing_episode_revisits_season_pack(animated=False)

    def test_absolute_episode_search_revisits_replacement_season_packs(self):
        self.assert_missing_episode_revisits_season_pack(animated=True)

    def assert_incomplete_queries_revisit_productive_season_pack(self, animated):
        if animated:
            self.details["genres"] = [{"id": 16}]
        self.details["alternative_titles"] = {"results": [
            {"title": "Alias One"}, {"title": "Alias Two"}, {"title": "Portuguese Alias"}]}
        complete_files = self.files
        self.files = complete_files[:1]
        job = self.enqueue()
        _, expected, _ = strict.expected_metadata(bridge, job)
        pipeline = strict.Pipeline(bridge, job)
        pipeline.discover("1", expected["1"])
        modes = 4 if animated else 3
        pipeline.state["seasons"]["1"]["searchCursor"] = 5 * modes
        series = next(iter(expected["1"].values()))["series"]
        names = series["names"]
        search_names = [name for alias in names[1:] for name in (names[0], alias)]
        pipeline.state["seasons"]["1"]["searchFocus"] = strict.digest(
            ["7:1:2:102", modes, search_names])
        pipeline.save()
        self.search.reset_mock()
        self.file_sets["b" * 40] = complete_files

        def search(query, *args, **kwargs):
            if query == "Show S01":
                return ["b" * 40]
            raise strict.DependencyUnavailable("Prowlarr search incomplete; retry without rejecting sources")

        self.search.side_effect = search
        turns = 2 * modes - 1
        for turn in range(turns):
            pipeline = strict.Pipeline(bridge, job)
            if turn < turns - 1:
                with self.assertRaises(strict.DependencyUnavailable):
                    pipeline.discover("1", expected["1"])
                season = self.state(job)["seasons"]["1"]
                self.assertEqual(len(season["pendingSearches"]["queries"]), turn + 1)
                self.assertEqual(season["searchCursor"], (5 * modes + turn + 1) % (6 * modes))
                self.assertEqual(len(season["candidates"][0]["sources"]), 1)
            else:
                candidates = pipeline.discover("1", expected["1"])
                self.assertEqual({key for c in candidates for key in c["sources"]}, set(expected["1"]))
            self.assertEqual(self.search.call_count, turn + 1)
            self.assertEqual(self.state(job)["evidence"], {})
            self.assertEqual(self.visible(), [])
        self.assertEqual(self.search.call_args_list[0].args[0], "Portuguese Alias S01E02")
        self.assertEqual(self.search.call_args.args[0], "Show S01")
        pipeline = strict.Pipeline(bridge, job)
        pipeline.discover("1", expected["1"])
        self.assertNotIn("pendingSearches", self.state(job)["seasons"]["1"])
        self.assertEqual(self.search.call_count, turns)

    def test_incomplete_episode_queries_rotate_to_productive_season_pack(self):
        self.assert_incomplete_queries_revisit_productive_season_pack(animated=False)

    def test_incomplete_absolute_queries_rotate_to_productive_season_pack(self):
        self.assert_incomplete_queries_revisit_productive_season_pack(animated=True)

    def test_pending_queries_remain_bounded_and_prevent_false_exhaustion_backoff(self):
        self.details["alternative_titles"] = {"results": [{"title": "Alternate Title"}]}

        def search(query, *args, **kwargs):
            if query == "Show S01":
                raise strict.DependencyUnavailable("Prowlarr search incomplete")
            return []

        self.search.side_effect = search
        job = self.enqueue()
        job.update(attempts=100, failureStreak=100)
        bridge._write_job(job)
        for turn in range(8):
            if turn:
                self.retry(job)
            bridge.job_tick()
            current = self.read(job)
            season = self.state(job)["seasons"]["1"]
            self.assertEqual(current["failureClass"], "dependency-unavailable")
            self.assertLess(current["nextAttempt"] - strict.time.time(), 331)
            self.assertEqual(len(season["pendingSearches"]["queries"]), 1)
            self.assertEqual(season["searchCursor"], (turn + 1) % 4)
            self.assertEqual(self.search.call_count, turn + 1)
        self.search.side_effect = lambda *a, **kw: []
        # Each empty rotation steps the quality tier down; exhaustion backoff
        # applies only after the final (SD) tier rotation also finds nothing.
        for _ in range(4 * strict.QUALITY_TIERS):
            self.retry(job)
            bridge.job_tick()
            if self.read(job)["failureClass"] is None:
                break
        self.assertNotIn("pendingSearches", self.state(job)["seasons"]["1"])
        self.assertEqual(self.state(job)["seasons"]["1"]["qualityTier"], strict.QUALITY_TIERS - 1)
        tiers = [kw["quality_tier"] for _, kw in self.search.call_args_list]
        # Tier 0 also counted the successful queries made during the outage.
        self.assertEqual(tiers, sorted(tiers))
        self.assertEqual(tiers.count(1), 4)
        self.assertIsNone(self.read(job)["failureClass"])
        self.assertGreater(self.read(job)["nextAttempt"] - strict.time.time(), 70000)
        self.assertEqual(self.add.call_count, 0)
        self.assertEqual(self.visible(), [])

    def test_empty_searches_continue_within_one_attempt(self):
        self.details["alternative_titles"] = {"results": [{"title": "Alternate Title"}]}
        self.search.side_effect = lambda query, *a, **kw: (
            self.links if query == "Alternate Title S01" else [])
        job = self.enqueue()
        with patch.object(strict, "SEARCHES_PER_ATTEMPT", 3):
            bridge.job_tick()
        self.assertEqual([c.args[0] for c in self.search.call_args_list],
                         ["Show S01", "Show Season 01", "Alternate Title S01"])
        self.assertEqual(self.read(job)["status"], "fulfilled")

    def test_incomplete_searches_continue_within_one_attempt_and_stay_pending(self):
        self.details["alternative_titles"] = {"results": [{"title": "Alternate Title"}]}
        self.search.side_effect = strict.DependencyUnavailable("Prowlarr search incomplete")
        job = self.enqueue()
        with patch.object(strict, "SEARCHES_PER_ATTEMPT", 3):
            bridge.job_tick()
            season = self.state(job)["seasons"]["1"]
            self.assertEqual(sorted(season["pendingSearches"]["queries"]), ["0", "1", "2"])
            self.assertEqual(season["searchCursor"], 3)
            self.assertNotIn("tierSearch", season)
            self.search.reset_mock()

            def search(query, *args, **kwargs):
                if query == "Alternate Title Season 01":
                    raise strict.DependencyUnavailable("Prowlarr search incomplete")
                return self.links

            self.search.side_effect = search
            self.retry(job)
            bridge.job_tick()
        self.assertEqual([c.args[0] for c in self.search.call_args_list],
                         ["Alternate Title Season 01", "Show S01"])
        self.assertEqual(self.read(job)["status"], "fulfilled")

    def test_empty_searches_stop_at_the_limit_and_resume_after_it(self):
        self.details["alternative_titles"] = {"results": [{"title": "Alternate Title"}]}
        self.search.side_effect = lambda *a, **kw: []
        job = self.enqueue()
        with patch.object(strict, "SEARCHES_PER_ATTEMPT", 3):
            bridge.job_tick()
        season = self.state(job)["seasons"]["1"]
        self.assertEqual(self.search.call_count, 3)
        self.assertEqual(season["tierSearch"]["done"], [0, 1, 2])
        self.assertEqual(season["searchCursor"], 3)

    def test_focused_search_skips_only_releases_without_the_missing_episode(self):
        series = {"absoluteNumbering": False}
        expected = {str(n): {"number": n, "series": series} for n in (1, 2, 3)}
        held, usable, legacy = "a" * 40, "b" * 40, "c" * 40
        candidates = [
            {"hash": held, "sources": {"1": {}}, "torrentEpisodeIds": ["1", "2"],
             "mappingVersion": strict.MAPPING_VERSION},
            {"hash": usable, "sources": {"1": {}}, "torrentEpisodeIds": ["1", "3"],
             "mappingVersion": strict.MAPPING_VERSION},
            {"hash": legacy, "sources": {"1": {}}, "mappedEpisodeIds": ["1"]},
        ]
        focus = strict.SearchFocus("1", expected, candidates, ["3"])
        skipped = lambda title, hash_="d" * 40: focus.skips({"title": title, "infoHash": hash_.upper()})
        self.assertTrue(skipped("Show S01 1080p", held))
        # A torrent read by an older mapping may hold more than was recorded.
        stale = [{**candidates[0], "mappingVersion": 1}, *candidates[1:]]
        reread = strict.SearchFocus("1", expected, stale, ["3"])
        self.assertFalse(reread.skips({"title": "Show S01 1080p", "infoHash": held}))
        self.assertEqual(reread.key, focus.key)
        self.assertTrue(focus.skips({"title": "Show S01", "guid": "magnet:?xt=urn:btih:" + held}))
        self.assertTrue(skipped("Show S01E02 1080p"))
        for title, hash_ in (("Show S01 1080p", usable), ("Show S01 1080p", legacy),
                             ("Show S01 1080p", "d" * 40), ("Show S01E03 1080p", "d" * 40),
                             ("Show S01E01-E03 1080p", "d" * 40), ("Show S01E01E02E03", "d" * 40),
                             ("Show S02E02 1080p", "d" * 40)):
            self.assertFalse(skipped(title, hash_), title)
        series["absoluteNumbering"] = True
        self.assertFalse(strict.SearchFocus("1", expected, candidates, ["3"]).skips(
            {"title": "Show S01E02 1080p"}))

    def test_search_budget_stop_does_not_consume_or_mark_query_incomplete(self):
        self.search.side_effect = strict.BudgetStopped("yielding to playback")
        job = self.enqueue()
        bridge.job_tick()
        season = self.state(job)["seasons"]["1"]
        self.assertEqual(season.get("searchCursor", 0), 0)
        self.assertNotIn("pendingSearches", season)
        self.assertEqual(self.read(job)["failureClass"], "attempt-yield")
        self.assertEqual(self.search.call_count, 1)

    def test_retained_rechecks_distinguish_legacy_packs_from_known_fragments(self):
        current = {"mappingVersion": strict.MAPPING_VERSION}
        season = {"candidates": [
            {"hash": "a" * 40, "sources": {"one": {}, "two": {}}, **current},
            {"hash": "b" * 40, "sources": {"one": {}}, **current},
            {"hash": "c" * 40, "sources": {"one": {}, "two": {}},
             "mappedEpisodeIds": ["one", "two"], **current},
        ]}
        self.assertEqual(strict.retained_metadata_hashes(season, {"one", "two", "three"}),
                         ["a" * 40])

    def test_only_missing_episodes_bring_a_held_torrent_back(self):
        current = {"mappingVersion": strict.MAPPING_VERSION}
        old = [{"hash": f"{n:040x}", "sources": {"one": {}}, "mappedEpisodeIds": ["one"]}
               for n in range(1, 7)]
        lost = {"hash": "a" * 40, "sources": {"one": {}}, "mappedEpisodeIds": ["one", "three"], **current}
        spare = {"hash": "b" * 40, "sources": {"two": {}}, "mappedEpisodeIds": ["one", "two"], **current}
        season = {"candidates": [*old, lost, spare]}
        # Lost episodes come first; torrents read by an older mapping are limited.
        self.assertEqual(strict.retained_metadata_hashes(season, {"one", "two", "three"}),
                         ["a" * 40, *(entry["hash"] for entry in old[:4])])
        season["retainedMetadataResumed"] = ["a" * 40, *(entry["hash"] for entry in old)]
        self.assertEqual(strict.retained_metadata_hashes(season, {"one", "two", "three"}), [])

    def assert_retained_recovery(self, incomplete_search=False, recover_source=True):
        self.details["seasons"][0]["episode_count"] = 3
        self.episodes["episodes"].append({"id": 103, "season_number": 1, "episode_number": 3,
                                         "air_date": "2020-01-01", "runtime": 45})
        self.files.append({"id": 3, "path": "Show S01E03.1080p.mkv", "length": 1024**2})
        retained = self.links[0]
        self.fail_sources.add((retained, 2))
        job = self.enqueue()
        bridge.job_tick()
        self.assertEqual(len(self.state(job)["seasons"]["1"]["candidates"][0]["sources"]), 2)
        self.assertEqual(self.visible(), [])
        surviving_evidence = self.state(job)["evidence"]

        self.links = []
        if incomplete_search:
            self.search.side_effect = strict.DependencyUnavailable("Prowlarr search incomplete")
        if recover_source:
            self.fail_sources.clear()
        self.retry(job)
        bridge.job_tick()
        if recover_source:
            self.assertEqual(self.read(job)["status"], "fulfilled")
            self.assertEqual(len(self.visible()), 3)
        else:
            self.assertNotEqual(self.read(job)["status"], "fulfilled")
            self.assertEqual(self.visible(), [])
        self.assertEqual(self.state(job)["seasons"]["1"]["retainedMetadataResumed"], [retained])
        if recover_source:
            self.assertTrue(all(entry["checks"] >= 2 for entry in self.state(job)["evidence"].values()))
        else:
            self.assertEqual(self.state(job)["evidence"], surviving_evidence)
        if incomplete_search:
            pending = self.state(job)["seasons"]["1"]["pendingSearches"]["queries"]
            self.assertEqual(len(pending), 1)
            self.assertIn("Prowlarr search incomplete", next(iter(pending.values()))["error"])

    def test_retained_pack_restores_lost_mappings_without_indexer_rediscovery(self):
        self.assert_retained_recovery()

    def test_retained_recovery_survives_incomplete_fresh_search(self):
        self.assert_retained_recovery(incomplete_search=True)

    def test_incomplete_search_retained_recovery_still_requires_real_source_proof(self):
        self.assert_retained_recovery(incomplete_search=True, recover_source=False)

    def retained_fragment_job(self):
        first, second = "a" * 40, "b" * 40
        self.links = [first, second]
        self.file_sets = {first: self.files[:1], second: self.files[1:]}
        job = self.enqueue()
        _, expected, _ = strict.expected_metadata(bridge, job)
        pipeline = strict.Pipeline(bridge, job)
        pipeline.discover("1", expected["1"])
        pipeline.state["seasons"]["1"]["discovered"] = 0
        pipeline.save()
        self.search.reset_mock()
        self.search.side_effect = strict.DependencyUnavailable("Prowlarr search incomplete")
        return job

    def test_complete_retained_fragments_verify_despite_unavailable_fresh_search(self):
        job = self.retained_fragment_job()
        bridge.job_tick()
        self.assertEqual(self.read(job)["status"], "fulfilled")
        self.assertEqual(len(self.visible()), 2)
        self.assertTrue(self.probes)
        self.assertTrue(all(entry["checks"] >= 2 for entry in self.state(job)["evidence"].values()))
        self.assertEqual(self.search.call_count, 1)
        self.assertEqual(len(self.state(job)["seasons"]["1"]["pendingSearches"]["queries"]), 1)

    def test_retained_fragment_search_fallback_still_requires_real_source_proof(self):
        job = self.retained_fragment_job()
        self.fail_sources.add(("b" * 40, 2))
        bridge.job_tick()
        self.assertNotEqual(self.read(job)["status"], "fulfilled")
        self.assertEqual(self.visible(), [])
        self.assertTrue(self.probes)
        self.assertIn("dead peer", self.read(job)["lastError"])

    def assert_retained_fragment_search_rejected(self, invalid):
        job = self.retained_fragment_job()
        path = os.path.join(self.library, ".strmbridge", "pipeline", job["id"] + ".json")
        state = self.state(job)
        season = state["seasons"]["1"]
        if invalid == "missing-episode":
            season["candidates"].pop()
        else:
            source = next(iter(season["candidates"][0]["sources"].values()))
            if invalid == "changed-episode":
                source["episode"]["runtime"] += 1
            else:
                source.pop("filePath")
        strict.atomic_json(path, state)
        bridge.job_tick()
        self.assertEqual(self.read(job)["failureClass"], "dependency-unavailable")
        self.assertEqual(self.visible(), [])
        self.assertEqual(self.probes, [])
        self.assertEqual(self.warms, [])

    def test_retained_fragment_search_fallback_rejects_missing_episode(self):
        self.assert_retained_fragment_search_rejected("missing-episode")

    def test_retained_fragment_search_fallback_rejects_changed_episode(self):
        self.assert_retained_fragment_search_rejected("changed-episode")

    def test_retained_fragment_search_fallback_rejects_missing_file_path(self):
        self.assert_retained_fragment_search_rejected("missing-file-path")

    def test_retained_pack_metadata_recheck_does_not_repeat_or_displace_alternatives(self):
        self.details["seasons"][0]["episode_count"] = 3
        self.episodes["episodes"].append({"id": 103, "season_number": 1, "episode_number": 3,
                                         "air_date": "2020-01-01", "runtime": 45})
        self.files.append({"id": 3, "path": "Show S01E03.1080p.mkv", "length": 1024**2})
        retained = self.links[0]
        self.fail_sources.add((retained, 2))
        job = self.enqueue()
        bridge.job_tick()
        self.links = []
        self.retry(job)
        bridge.job_tick()
        self.assertEqual(self.visible(), [])
        self.assertEqual(self.state(job)["seasons"]["1"]["retainedMetadataResumed"], [retained])
        adds = self.add.call_count
        self.retry(job)
        bridge.job_tick()
        self.assertEqual(self.add.call_count, adds)
        # A slow or silent source may work hours later, so a new window asks once more.
        with patch.object(strict, "RETAINED_RESUME_SECONDS", 0):
            self.retry(job)
            bridge.job_tick()
        self.assertEqual(self.add.call_count, adds + 1)

        replacement = "b" * 40
        self.links = [replacement]
        self.file_sets[replacement] = [self.files[1]]
        self.retry(job)
        bridge.job_tick()
        self.assertEqual(self.read(job)["status"], "fulfilled")
        self.assertEqual(len(self.visible()), 3)
        self.assertEqual(sum(call.args[0].endswith(retained) for call in self.add.call_args_list), 3)

    def test_retained_metadata_rechecks_share_the_aggregate_shortlist(self):
        self.details["original_name"] = "Programme"
        self.details["seasons"][0]["episode_count"] = 3
        self.episodes["episodes"].append({"id": 103, "season_number": 1, "episode_number": 3,
                                         "air_date": "2020-01-01", "runtime": 45})
        self.files.append({"id": 3, "path": "Show S01E03.1080p.mkv", "length": 1024**2})
        self.links = ["a" * 40, "b" * 40]
        self.fail_sources.update((hash_, 3) for hash_ in self.links)
        job = self.enqueue()
        bridge.job_tick()
        hashes = self.links[:]
        self.links = ["c" * 40]
        pipeline = strict.Pipeline(bridge, self.read(job))
        pipeline.shortlisted = 7
        pipeline.discover("1", pipeline.state["expected"]["1"])
        self.assertEqual(pipeline.shortlisted, 8)
        season = self.state(job)["seasons"]["1"]
        self.assertEqual(season["retainedMetadataResumed"], [hashes[0]])
        self.assertEqual(self.search.call_args.args[0], "Show S01E03")
        self.assertEqual(season["searchCursor"], 0,
                         "the new focused query must remain unconsumed when only retained metadata fits")
        self.assertEqual(strict.retained_metadata_hashes(season, pipeline.state["expected"]["1"]),
                         [hashes[1]])
        self.assertIn(hashes[1], bridge.referenced_torrent_hashes())

    def test_ninth_absolute_release_is_targeted_beyond_the_first_eight_results(self):
        self.details.update(genres=[{"id": 16}])
        self.details["seasons"][0]["episode_count"] = 9
        self.episodes["episodes"] = [{"id": 100+n, "season_number": 1, "episode_number": n,
                                      "air_date": "2020-01-01", "runtime": 45} for n in range(1, 10)]
        items = []
        for n in range(1, 10):
            hash_ = f"{n:040x}"
            title = f"Show - {n:02d} [1080p]"
            items.append({"title": title, "seeders": 100-n, "magnetUrl": "magnet:?xt=urn:btih:" + hash_})
            self.file_sets[hash_] = [{"id": n, "path": title + ".mkv", "length": 1024**2}]
        self.add.side_effect = lambda link: link.rsplit(":", 1)[-1]
        self.search.side_effect = ORIGINAL_PROWLARR_SEARCH
        job = self.enqueue()
        with patch.object(bridge, "PROWLARR_RESULT_CACHE", {}), \
                patch.object(bridge, "PROWLARR_SEARCH_INTERVAL", 0), \
                patch.object(bridge, "_available_prowlarr_indexers", return_value=[4]), \
                patch.object(bridge, "_search_prowlarr_indexers", return_value=items):
            for _ in range(12):
                self.retry(job)
                bridge.job_tick()
                state = self.state(job)
                self.assertLessEqual(state["attemptShortlisted"], 8)
                self.assertLessEqual(len(state["attemptFinalists"]), 6)
                self.assertLessEqual(len(state["attemptStabilityFinalists"]), 6)
                if self.read(job)["status"] == "fulfilled":
                    break
                self.assertEqual(self.visible(), [])
        self.assertIn("Show - 09", [c.args[0] for c in self.search.call_args_list])
        self.assertEqual(self.read(job)["status"], "fulfilled")
        self.assertEqual(len(self.visible()), 9)

    def test_explicit_x_numbering_receives_normal_identity_and_receipt_checks(self):
        self.files = [{**f, "path": f"Show 1x{f['id']:02d}.1080p.mkv"} for f in self.files]
        job = self.enqueue()
        bridge.job_tick()
        self.assertEqual(self.read(job)["status"], "fulfilled")
        self.assertEqual(len(self.visible()), 2)

    def test_single_canonical_anime_season_absolute_mapping_is_bound_into_receipts(self):
        self.details["genres"] = [{"id": 16}]
        self.files = [{**f, "path": f"[Group] Show - {f['id']:02d} [1080p].mkv"} for f in self.files]
        job = self.enqueue()
        bridge.job_tick()
        self.assertEqual(self.read(job)["status"], "fulfilled")
        state = self.state(job)
        entry = state["admitted"]["7:1:1:101"]
        self.assertEqual(entry["episode"]["absoluteNumber"], 1)
        forged = copy.deepcopy(entry["source"])
        forged["episode"]["absoluteNumber"] = 2
        self.assertFalse(strict.valid_receipt(forged, state["evidence"][forged["revision"]], bridge))

    def test_authoritative_alias_and_absolute_search_are_not_blocked_by_canonical_words(self):
        series = {"tmdbId": "7", "names": ["Show", "Alternate Title"], "year": 2020,
                  "absoluteNumbering": True}
        link = "magnet:?xt=urn:btih:" + "a" * 40
        items = [{"title": "[Group] Alternate Title - 01 [1080p]", "seeders": 10, "magnetUrl": link}]
        with patch.object(bridge, "PROWLARR_RESULT_CACHE", {}), \
                patch.object(bridge, "PROWLARR_SEARCH_INTERVAL", 0), \
                patch.object(bridge, "_available_prowlarr_indexers", return_value=[4]), \
                patch.object(bridge, "_search_prowlarr_indexers", return_value=items):
            self.assertEqual(ORIGINAL_PROWLARR_SEARCH("Alternate Title", "tv", series=series), [link])
            self.assertEqual(ORIGINAL_PROWLARR_SEARCH("Show S01", "tv", series=series), [])

    def test_canonical_search_recurs_between_aliases_without_extra_searches(self):
        self.details["alternative_titles"] = {"results": [
            {"title": "Alternate One"}, {"title": "Alternate Two"},
            {"title": "Alternate Three"}]}
        self.links = []
        job = self.enqueue()
        for attempt in range(5):
            if attempt:
                self.retry(job)
            bridge.job_tick()
            self.assertEqual(self.read(job)["status"], "deferred")
        self.assertEqual([call.args[0] for call in self.search.call_args_list],
                         ["Show S01", "Show Season 01", "Alternate One S01",
                          "Alternate One Season 01", "Show S01"])
        self.links = ["a" * 40]
        self.retry(job)
        bridge.job_tick()
        self.assertEqual(self.read(job)["status"], "fulfilled")

    def test_empty_alias_search_resumes_rotation_before_daily_backoff(self):
        self.details["alternative_titles"] = {"results": [{"title": "Alternate Title"}]}
        self.links = []
        job = self.enqueue()
        job.update(attempts=100, failureStreak=100)
        bridge._write_job(job)
        bridge.job_tick()
        current = self.read(job)
        self.assertEqual(current["failureClass"], "discovery")
        self.assertLess(current["nextAttempt"] - strict.time.time(), 331)
        self.assertEqual(self.state(job)["seasons"]["1"]["searchCursor"], 1)
        self.assertEqual(self.visible(), [])
        self.search.side_effect = lambda query, *a, **kw: ["a" * 40] if query == "Alternate Title S01" else []
        for _ in range(2):
            self.retry(job)
            bridge.job_tick()
        self.assertEqual(self.read(job)["status"], "fulfilled")
        self.assertEqual([call.args[0] for call in self.search.call_args_list],
                         ["Show S01", "Show Season 01", "Alternate Title S01"])

    def test_exhausted_empty_alias_rotation_retains_source_backoff(self):
        self.details["alternative_titles"] = {"results": [{"title": "Alternate Title"}]}
        self.links = []
        job = self.enqueue()
        job.update(attempts=100, failureStreak=100)
        bridge._write_job(job)
        # One four-query rotation per quality tier before the source backoff.
        for attempt in range(4 * strict.QUALITY_TIERS):
            if attempt:
                self.retry(job)
            bridge.job_tick()
            if attempt < 4 * strict.QUALITY_TIERS - 1:
                self.assertEqual(self.read(job)["failureClass"], "discovery")
        current = self.read(job)
        self.assertIsNone(current["failureClass"])
        self.assertGreater(current["nextAttempt"] - strict.time.time(), 70000)
        self.assertEqual(self.state(job)["seasons"]["1"]["searchCursor"], 0)
        self.assertEqual(self.state(job)["seasons"]["1"]["qualityTier"], strict.QUALITY_TIERS - 1)
        self.assertEqual(self.visible(), [])

    def test_worded_season_search_keeps_only_requested_episode_and_season_pack(self):
        series = strict.series_identity(self.details)
        tags = ("Season 2 - 01", "Season 2 - 02", "Season 2",
                "Season 2 - 01-02", "Season 3 - 01")
        items = [{"title": f"Show {tag} [1080p]", "seeders": 10,
                  "magnetUrl": f"magnet:?xt=urn:btih:{n:040x}"}
                 for n, tag in enumerate(tags, 1)]
        with patch.object(bridge, "PROWLARR_RESULT_CACHE", {}), \
                patch.object(bridge, "PROWLARR_SEARCH_INTERVAL", 0), \
                patch.object(bridge, "_available_prowlarr_indexers", return_value=[4]), \
                patch.object(bridge, "_search_prowlarr_indexers", return_value=items):
            links = ORIGINAL_PROWLARR_SEARCH("Show S02E01", "tv", series=series)
        self.assertCountEqual(links, [items[0]["magnetUrl"], items[2]["magnetUrl"]])

    def test_episode_targeted_search_keeps_matching_episode_and_season_packs_only(self):
        series = strict.series_identity(self.details)
        items = [{"title": f"Show {tag} 1080p", "seeders": 10,
                  "magnetUrl": f"magnet:?xt=urn:btih:{n:040x}"}
                 for n, tag in enumerate(("S01E02", "S01E01", "S01", "1x02", "S01E02E03", "S01E01-02",
                                          "S01E03E04", "S01E02-E05"), 1)]
        with patch.object(bridge, "PROWLARR_RESULT_CACHE", {}), \
                patch.object(bridge, "PROWLARR_SEARCH_INTERVAL", 0), \
                patch.object(bridge, "_available_prowlarr_indexers", return_value=[1]), \
                patch.object(bridge, "_search_prowlarr_indexers", return_value=items):
            found = ORIGINAL_PROWLARR_SEARCH("Show S01E02", "tv", series=series)
            self.assertEqual(set(found), {items[n]["magnetUrl"] for n in (0, 2, 3, 4, 5)})
            self.assertEqual(found[-1], items[2]["magnetUrl"])

    def test_unseeded_preferred_shape_cannot_fill_the_shortlist(self):
        series = strict.series_identity(self.details)
        for query, preferred, alternate in (("Show S01", "S01", "S01E02"),
                                             ("Show S01E02", "S01E02", "S01")):
            items = [{"title": f"Show {preferred} 1080p", "seeders": 0,
                      "magnetUrl": f"magnet:?xt=urn:btih:{n:040x}"} for n in range(1, 9)]
            items.append({"title": f"Show {alternate} 720p", "seeders": 3,
                          "magnetUrl": "magnet:?xt=urn:btih:" + "a" * 40})
            with self.subTest(query=query), patch.object(bridge, "PROWLARR_RESULT_CACHE", {}), \
                    patch.object(bridge, "PROWLARR_SEARCH_INTERVAL", 0), \
                    patch.object(bridge, "_available_prowlarr_indexers", return_value=[1]), \
                    patch.object(bridge, "_search_prowlarr_indexers", return_value=items):
                found = ORIGINAL_PROWLARR_SEARCH(query, "tv", series=series)
                self.assertEqual(found, [items[-1]["magnetUrl"]] + [i["magnetUrl"] for i in items[:7]])

    def test_absolute_order_requires_unique_regular_episode_ids_and_contiguous_order(self):
        self.details["seasons"].append({"season_number": 2, "episode_count": 1})
        group = {"id": "group", "type": 2, "groups": [{"episodes": [
            {"id": 101, "show_id": 7, "season_number": 1, "episode_number": 1, "order": 0},
            {"id": 102, "show_id": 7, "season_number": 1, "episode_number": 2, "order": 1},
            {"id": 201, "show_id": 7, "season_number": 2, "episode_number": 1, "order": 2},
        ]}]}
        with patch.object(bridge, "tmdb_get", side_effect=[
                {"results": [{"id": "group", "type": 2}]}, group]):
            self.assertEqual(strict.absolute_order(bridge, 7, self.details),
                             {101: (1, 1, 1), 102: (1, 2, 2), 201: (2, 1, 3)})
        for field, value in (("id", 101), ("order", 0), ("show_id", 8), ("season_number", 0)):
            bad = copy.deepcopy(group)
            bad["groups"][0]["episodes"][2][field] = value
            with self.subTest(field=field), patch.object(bridge, "tmdb_get", side_effect=[
                    {"results": [{"id": "group", "type": 2}]}, bad]):
                self.assertEqual(strict.absolute_order(bridge, 7, self.details), {})
        alternative = copy.deepcopy(group)
        alternative["id"] = "other"
        alternative["groups"][0]["episodes"][0]["order"] = 1
        alternative["groups"][0]["episodes"][1]["order"] = 0
        with patch.object(bridge, "tmdb_get", side_effect=[
                {"results": [{"id": "group", "type": 2}, {"id": "other", "type": 2}]},
                group, alternative]):
            self.assertEqual(strict.absolute_order(bridge, 7, self.details), {})

    def test_absolute_mapping_rejects_combined_conflicting_and_unbound_numbers(self):
        ep = {"season": 1, "number": 1, "absoluteNumber": 1}
        self.assertEqual(strict.source_identity("Show - 01 [1080p].mkv", ep), (1, 1))
        for path in ("Show - 01-02 [1080p].mkv", "Show - 02 [1080p].mkv",
                     "Show S02/Show - 01 [1080p].mkv", "Show - 01 - 02 [1080p].mkv"):
            with self.subTest(path=path), self.assertRaises(strict.Deferred):
                strict.source_identity(path, ep)
        with self.assertRaises(strict.Deferred):
            strict.source_identity("Show - 01 [1080p].mkv", {"season": 1, "number": 1})


    def test_series_identity_rejects_substrings_remakes_and_conflicting_directories(self):
        series = {"tmdbId": "42589", "names": ["Another", "\u30a2\u30ca\u30b6\u30fc"], "year": 2012}
        good = (
            "Another.S01E10.mkv",
            "[Group] Another (2012) S01E10.mkv",
            "Another [Season 1 + Extras] [1080p]/[Group] S01E10.mkv",
            "Another (2012)/Season 01/EP S01E10.mkv",
            "Another (2012) [1080p] [HEVC]/S01E10.mkv",
            "\u30a2\u30ca\u30b6\u30fc.S01E10.mkv",
            "www.Tracker.org    -    Another S01E10 1080p/Another S01E10 1080p.mkv",
            "www.Tracker.co.uk - [Group] Another.S01/www.Tracker.co.uk - Another.S01E10.mkv",
        )
        bad = (
            "www.Tracker.org - Other Show S01E10/Another S01E10.mkv",
            "www.Tracker.org - Another World S01E10.mkv",
            "www.Tracker.org - S01E10.mkv",
            "www.Another.S01E10.mkv",
            "Saving 80,000 Gold in Another World [Season 1]/"
            "[DiabloTripelA] Saving 80,000 Gold in Another World - S01E10.mkv",
            "Another.World.S01E10.mkv",
            "Another.Life.S01E10.mkv",
            "Another (2023) S01E10.mkv",
            "Another (2023) [1080p]/Another S01E10.mkv",
            "Another/Other Show S01E10.mkv",
            "Other Show S01/Another S01E10.mkv",
            "Unknown/Season 01/S01E10.mkv",
            "S01E10.mkv",
            "\u30a2\u30ca\u30b5\u30fc.S01E10.mkv",
        )
        for path in good:
            with self.subTest(path=path):
                strict.require_series_match(path, series)
        for path in bad:
            with self.subTest(path=path), self.assertRaises(strict.Deferred):
                strict.require_series_match(path, series)
        numeric_title = {"tmdbId": "1", "names": ["1923"], "year": 2022}
        strict.require_series_match("1923 (2022) S01E01.mkv", numeric_title)
        with self.assertRaises(strict.Deferred):
            strict.require_series_match("1923 (2023) S01E01.mkv", numeric_title)

    def test_parenthesized_series_aliases_require_both_authoritative_names(self):
        series = {"tmdbId": "7", "names": ["Show: Subtitle", "Alternate Show"], "year": 2020}
        self.assertTrue(strict.matches_series_release(
            "[Group] Alternate Show (Show Subtitle) (Season 01) [1080p]", series))
        for title in ("Other Show (Show Subtitle)", "Alternate Show (Other Show)",
                      "Alternate Show (Show Subtitle Extra)", "Alternate Show ((Show Subtitle))",
                      "Alternate Show (Show Subtitle) (2023)"):
            with self.subTest(title=title):
                self.assertFalse(strict.matches_series_release(title + " Season 01 [1080p]", series))

    def test_shortened_colon_title_requires_matching_season_scoped_parent(self):
        series = {"tmdbId": "7", "names": ["Show: Subtitle"], "year": 2020}
        strict.require_series_match("Show Subtitle (Season 01) [1080p]/[Group] Show - S01E01v2.mkv", series)
        for path in ("Show - S01E01.mkv", "Show Subtitle/Show S01E01.mkv",
                     "Show Subtitle Season 02/Show S01E01.mkv",
                     "Show Subtitle Season 01/Show Extra S01E01.mkv",
                     "Other Show Season 01/Show S01E01.mkv",
                     "Show Subtitle (2023) Season 01/Show S01E01.mkv",
                     "Show Subtitle Season 01/Show - 01.mkv",
                     "Show Subtitle Season 01/Show S01E01E02.mkv",
                     "Show Subtitle Season 01 Season 02/Show S01E01.mkv",
                     "Show Subtitle Season 02/Show Subtitle Season 01/Show S01E01.mkv"):
            with self.subTest(path=path), self.assertRaises(strict.Deferred):
                strict.require_series_match(path, series)

    def test_season_word_query_preserves_numbered_title_and_ranks_only_matching_season(self):
        series = {"tmdbId": "7", "names": ["Show 2"], "year": 2020}
        items = [{"title": title, "seeders": seeds, "magnetUrl": f"magnet:?xt=urn:btih:{n:040x}"}
                 for n, (title, seeds) in enumerate((
                     ("Show 2 Season 01 1080p", 1), ("Show 2 S01E01 1080p", 100),
                     ("Show 2 Season 02 1080p", 100), ("Show 1 Season 01 1080p", 100)), 1)]
        with patch.object(bridge, "PROWLARR_RESULT_CACHE", {}), \
                patch.object(bridge, "PROWLARR_SEARCH_INTERVAL", 0), \
                patch.object(bridge, "_available_prowlarr_indexers", return_value=[1]), \
                patch.object(bridge, "_search_prowlarr_indexers", return_value=items):
            self.assertEqual(ORIGINAL_PROWLARR_SEARCH("Show 2 Season 01", "tv", series=series),
                             [item["magnetUrl"] for item in items[:2]])

    def test_season_word_query_completes_parent_scoped_sources_with_real_proofs(self):
        self.details.update(name="Show: Subtitle", alternative_titles={"results": [{"title": "Alternate Show"}]})
        parent = "[Group] Alternate Show (Show Subtitle) (Season 01) [1080p]"
        self.files = [{**file, "path": f"{parent}/[Group] Show - S01E{file['id']:02d}v2.mkv"}
                      for file in self.files]
        self.search.side_effect = lambda query, *a, **kw: self.links if query == "Show: Subtitle Season 01" else []
        job = self.enqueue()
        bridge.job_tick()
        self.assertEqual(self.visible(), [])
        self.retry(job)
        bridge.job_tick()
        self.assertEqual([call.args[0] for call in self.search.call_args_list],
                         ["Show: Subtitle S01", "Show: Subtitle Season 01"])
        self.assertEqual(self.read(job)["status"], "fulfilled")
        self.assertEqual(len(self.visible()), 2)
        state = self.state(job)
        self.assertTrue(all(state["evidence"][entry["source"]["revision"]]["checks"] == 2
                            for entry in state["admitted"].values()))
        self.assertTrue(self.probes)

    def test_missing_episode_query_reaches_season_word_pack_without_extra_queries_per_turn(self):
        complete_files = self.files
        self.files = self.files[:1]
        job = self.enqueue()
        _, expected, _ = strict.expected_metadata(bridge, job)
        pipeline = strict.Pipeline(bridge, job)
        pipeline.discover("1", expected["1"])
        self.file_sets["b" * 40] = complete_files
        self.search.side_effect = lambda query, *a, **kw: ["b" * 40] if query == "Show Season 01" else []
        for turn in range(3):
            pipeline = strict.Pipeline(bridge, job)
            candidates = pipeline.discover("1", expected["1"])
            self.assertEqual(self.search.call_count, turn + 2)
        self.assertEqual({key for candidate in candidates for key in candidate["sources"]}, set(expected["1"]))
        self.assertEqual(self.state(job)["evidence"], {})
        self.assertEqual(self.visible(), [])

    def test_wrong_series_never_reaches_cache_warming_or_origin_even_with_full_cache(self):
        self.details.update(name="Another", first_air_date="2012-01-10")
        self.files = [{**file, "path": f"Saving 80,000 Gold in Another World S01E{file['id']:02d}.mkv"}
                      for file in self.files]
        self.full.update((self.links[0], n) for n in (1, 2))
        job = bridge.enqueue_job("tv", "Another", seasons=[1], external_id=77)
        bridge.job_tick()
        self.assertIn("series identity mismatch", self.read(job)["lastError"])
        self.assertEqual(self.visible(), [])
        self.opened.assert_not_called()
        self.assertEqual(self.probes, [])
        self.assertEqual(self.warms, [])

    def test_series_name_and_first_air_date_are_required_from_authoritative_metadata(self):
        for field, value in (("name", ""), ("first_air_date", None), ("first_air_date", "bad")):
            with self.subTest(field=field, value=value), patch.dict(self.details, {field: value}):
                with self.assertRaises(strict.Deferred):
                    strict.expected_metadata(bridge, {"tmdbId": 7, "title": "Show", "year": 2020, "seasons": [1]})
        self.search.assert_not_called()
        self.opened.assert_not_called()

    def test_series_filter_precedes_shortlist_and_does_not_reuse_title_blind_search_cache(self):
        wrong = [{"title": "Saving 80,000 Gold in Another World S01 1080p", "seeders": 1000,
                  "magnetUrl": "magnet:?xt=urn:btih:" + str(n) * 40} for n in range(1, 9)]
        link = "magnet:?xt=urn:btih:" + "a" * 40
        items = wrong + [{"title": "Another (2012) S01 1080p", "seeders": 1, "magnetUrl": link}]
        series = {"tmdbId": "42589", "names": ["Another"], "year": 2012}
        with patch.object(bridge, "PROWLARR_RESULT_CACHE", {}), \
                patch.object(bridge, "PROWLARR_SEARCH_INTERVAL", 0), \
                patch.object(bridge, "_available_prowlarr_indexers", return_value=[1]), \
                patch.object(bridge, "_search_prowlarr_indexers", return_value=items) as search:
            self.assertNotIn(link, ORIGINAL_PROWLARR_SEARCH("Another S01", "tv"))
            self.assertEqual(ORIGINAL_PROWLARR_SEARCH("Another S01", "tv", series=series), [link])
            self.assertEqual(search.call_count, 2)

    def test_resolution_filter_precedes_shortlist_even_for_high_seeded_low_quality(self):
        series = strict.series_identity(self.details)
        items = [{"title": f"Show S01 {quality}", "seeders": 1000,
                  "magnetUrl": f"magnet:?xt=urn:btih:{n:040x}"}
                 for n, quality in enumerate(["360p"] * 8 + ["480p", "unlabelled"], 1)]
        eligible = "magnet:?xt=urn:btih:" + "f" * 40
        items.append({"title": "Show S01 720p", "seeders": 1, "magnetUrl": eligible})
        with patch.object(bridge, "PROWLARR_RESULT_CACHE", {}), \
                patch.object(bridge, "PROWLARR_SEARCH_INTERVAL", 0), \
                patch.object(bridge, "_available_prowlarr_indexers", return_value=[1]), \
                patch.object(bridge, "_search_prowlarr_indexers", return_value=items):
            self.assertEqual(ORIGINAL_PROWLARR_SEARCH("Show S01", "tv", series=series), [eligible])

    def test_resolution_policy_rejects_low_unknown_and_conflicting_labels(self):
        for path in ("Show S01 360p/Show S01E01.mkv", "Show.S01E01.480p.mkv",
                     "Show S01 1080p/Show S01E01.360p.mkv", "Show.S01E01.mkv"):
            with self.subTest(path=path), self.assertRaises(strict.Deferred):
                strict.require_release_quality(path)
        for path in ("Show.S01E01.720p.mkv", "Show S01 (1080p)/S01E01.mkv",
                     "Show.S01E01.2160p.mkv"):
            strict.require_release_quality(path)

    def test_quality_tiers_are_cumulative_with_a_480p_floor(self):
        cases = {"Show.S01E01.1080p.mkv": 0, "Show.S01E01.mkv": 1, "Show.S01E01.480p.mkv": 2,
                 "Show S01 DVDRip/Show.S01E01.mkv": 2, "Show.S01E01.576i.mkv": 2,
                 "Show.S01E01.360p.mkv": None, "Show S01 VHSRip/Show.S01E01.mkv": None,
                 "Show S01 1080p/Show.S01E01.360p.mkv": None, "Show.S01E01.VHSRip.480p.mkv": None,
                 "Show.S01E01.HDCAM.720p.mkv": None, "Show.S01E01.DVDScr.mkv": None,
                 "Scrubs.S01E01.720p.mkv": 0, "Camp.S01E01.1080p.mkv": 0}
        for path, quality in cases.items():
            self.assertEqual(strict.release_quality_class(path), quality, path)
            for tier in range(strict.QUALITY_TIERS):
                with self.subTest(path=path, tier=tier):
                    if quality is not None and quality <= tier:
                        self.assertEqual(strict.require_release_quality(path, tier), quality)
                    else:
                        with self.assertRaises(strict.Deferred):
                            strict.require_release_quality(path, tier)
        for tier in (-1, 3, True, "2"):
            with self.assertRaises(strict.Deferred):
                strict.require_release_quality("Show.S01E01.1080p.mkv", tier)

    def test_prowlarr_fallback_tier_admits_sd_but_ranks_labelled_hd_first(self):
        series = {"tmdbId": "7", "names": ["Show"], "year": 2020}
        def release(label, seeders):
            return {"title": f"Show S01 {label}".strip(), "seeders": seeders,
                    "magnetUrl": "magnet:?xt=urn:btih:" + f"{len(label) * 7 + seeders:040x}"}
        items = [release("480p", 900), release("", 800), release("DVDRip", 700),
                 release("360p", 5000), release("720p", 1)]
        with patch.object(bridge, "PROWLARR_RESULT_CACHE", {}), \
                patch.object(bridge, "PROWLARR_SEARCH_INTERVAL", 0), \
                patch.object(bridge, "_available_prowlarr_indexers", return_value=[1]), \
                patch.object(bridge, "_search_prowlarr_indexers", return_value=items):
            self.assertEqual(ORIGINAL_PROWLARR_SEARCH("Show S01", "tv", series=series),
                             [items[4]["magnetUrl"]])
            self.assertEqual(ORIGINAL_PROWLARR_SEARCH("Show S01", "tv", series=series, quality_tier=1),
                             [items[4]["magnetUrl"], items[1]["magnetUrl"]])
            self.assertEqual(ORIGINAL_PROWLARR_SEARCH("Show S01", "tv", series=series, quality_tier=2),
                             [items[4]["magnetUrl"], items[1]["magnetUrl"],
                              items[0]["magnetUrl"], items[2]["magnetUrl"]])

    def fallback_job(self):
        sd, hd = "c" * 40, "d" * 40
        self.file_sets[sd] = [{**file, "path": file["path"].replace("1080p", "480p")} for file in self.files]
        self.hd_available = False
        self.search.side_effect = lambda query, *a, quality_tier=0, **kw: (
            [hd] if self.hd_available else [sd] if quality_tier == 2 else [])
        job = self.enqueue()
        for _ in range(12):
            bridge.job_tick()
            if self.read(job)["status"] == "fulfilled":
                break
            self.retry(job)
        return job, sd, hd

    def due_upgrade(self, job):
        state = self.state(job)
        state["seasons"]["1"]["qualityUpgrade"]["next"] = 0
        strict.atomic_json(os.path.join(self.library, ".strmbridge", "pipeline", job["id"] + ".json"), state)
        current = self.read(job)
        current["nextAttempt"] = 0
        bridge._write_job(current)

    def test_sd_fallback_publishes_after_empty_hd_rotations_then_upgrades(self):
        bridge.STRICT_TV_MODE = "strict"
        job, sd, hd = self.fallback_job()
        self.assertEqual(self.read(job)["status"], "fulfilled")
        state = self.state(job)
        season = state["seasons"]["1"]
        self.assertEqual(season["qualityTier"], 2)
        self.assertEqual({e["source"]["hash"] for e in state["admitted"].values()}, {sd})
        self.assertEqual({e["source"]["qualityTier"] for e in state["admitted"].values()}, {2})
        self.assertGreater(season["qualityUpgrade"]["next"], strict.time.time() + 86400)
        paths = {key: entry["path"] for key, entry in state["admitted"].items()}
        self.hd_available = True
        self.retry(job)
        bridge.job_tick()
        self.assertEqual({e["source"]["hash"] for e in self.state(job)["admitted"].values()}, {sd})
        for _ in range(6):
            self.due_upgrade(job)
            bridge.job_tick()
            if {e["source"]["hash"] for e in self.state(job)["admitted"].values()} == {hd}:
                break
        state = self.state(job)
        self.assertEqual({e["source"]["hash"] for e in state["admitted"].values()}, {hd})
        self.assertEqual({key: entry["path"] for key, entry in state["admitted"].items()}, paths)
        self.assertNotIn("qualityTier", next(iter(state["admitted"].values()))["source"])
        self.assertNotIn("qualityUpgrade", state["seasons"]["1"])
        self.assertEqual(state["seasons"]["1"]["qualityTier"], 0)
        self.assertEqual(self.read(job)["status"], "fulfilled")
        self.assertEqual(len(self.visible()), 2)
        for path in paths.values():
            with open(path) as handle:
                self.assertIn(hd, handle.read())

    def test_partial_hd_coverage_steps_down_only_after_a_day_at_the_tier(self):
        partial = "e" * 40
        self.file_sets[partial] = self.files[:1]
        self.search.side_effect = lambda *a, **kw: [partial]
        job = self.enqueue()
        path = os.path.join(self.library, ".strmbridge", "pipeline", job["id"] + ".json")
        for _ in range(8):
            bridge.job_tick()
            self.retry(job)
        season = self.state(job)["seasons"]["1"]
        self.assertEqual(season.get("qualityTier", 0), 0)
        self.assertGreaterEqual(len(season["tierSearch"]["done"]), season["tierSearch"]["total"])
        state = self.state(job)
        state["seasons"]["1"]["tierSearch"]["since"] -= strict.QUALITY_FALLBACK_SECONDS + 1
        strict.atomic_json(path, state)
        bridge.job_tick()
        self.assertEqual(self.state(job)["seasons"]["1"]["qualityTier"], 1)
        self.assertEqual(self.visible(), [])

    def test_tournament_prefers_labelled_hd_over_faster_fallback(self):
        hd = {"sources": {"k": {"revision": "hd", "length": 1}}, "language": 0, "size": 1}
        sd = {"sources": {"k": {"revision": "sd", "length": 1, "qualityTier": 2}}, "language": 0, "size": 1}
        receipts = {"hd": {"headroom": 1, "speed": 1, "startup": 9, "checks": 2},
                    "sd": {"headroom": 9, "speed": 9, "startup": 1, "checks": 2}}
        fake = type("P", (), {"receipt": lambda self, s: receipts[s["revision"]],
                              "audio_rank": lambda self, receipt: 0, "state": {}})()
        ordered = strict.Pipeline.preparation_candidates(fake, "k", [sd, hd])
        self.assertIs(ordered[0], hd)

    def test_untested_copies_follow_the_track_record_of_their_torrent(self):
        def copy(hash_, length, language=0):
            return {"hash": hash_, "language": language, "sources": {
                "k": {"revision": hash_ + "k", "length": length},
                "other": {"revision": hash_ + "o", "length": 1}}}
        failed, unknown, proven = copy("failed", 1), copy("unknown", 2), copy("proven", 3)
        fake = type("P", (), {"receipt": lambda self, s: {}, "audio_rank": lambda self, receipt: 0, "state": {
            "evidence": {"proveno": {"checks": 1}},
            "preparationStrikes": {"failed:4": {"count": 1}, "proven:4": {"count": 1}}}})()
        order = strict.Pipeline.preparation_candidates(fake, "k", [failed, unknown, proven])
        self.assertEqual([c["hash"] for c in order], ["proven", "unknown", "failed"])
        preferred = copy("failed", 1, language=5)
        self.assertIs(strict.Pipeline.preparation_candidates(fake, "k", [proven, preferred])[0], preferred)

    def test_unavailable_upgrade_keeps_fallback_published_and_reschedules(self):
        bridge.STRICT_TV_MODE = "strict"
        job, sd, _ = self.fallback_job()
        self.assertEqual(self.read(job)["status"], "fulfilled")
        for _ in range(4):
            self.due_upgrade(job)
            bridge.job_tick()
            self.assertEqual(self.read(job)["status"], "fulfilled")
            upgrade = self.state(job)["seasons"]["1"]["qualityUpgrade"]
            if "until" not in upgrade:
                break
        state = self.state(job)
        self.assertGreater(upgrade["next"], strict.time.time() + 86400)
        self.assertEqual(state["seasons"]["1"]["candidateOwnership"], "retired")
        self.assertEqual({e["source"]["hash"] for e in state["admitted"].values()}, {sd})
        self.assertEqual(len(self.visible()), 2)

    def test_pre_quality_prepared_candidate_is_rediscovered_not_published(self):
        bridge.STRICT_TV_MODE = "shadow"
        job = self.enqueue()
        bridge.job_tick()
        state = self.state(job)
        self.assertEqual(state["seasons"]["1"]["journal"]["phase"], "prepared")
        state["seasons"]["1"].pop("minimumReleaseHeight")
        for source in state["seasons"]["1"]["candidates"][0]["sources"].values():
            source["filePath"] = source["filePath"].replace("1080p", "360p")
        strict.atomic_json(os.path.join(self.library, ".strmbridge", "pipeline", job["id"] + ".json"), state)
        self.links = ["b" * 40]
        self.retry(job)
        bridge.job_tick()
        current = self.state(job)["seasons"]["1"]
        self.assertEqual(self.search.call_count, 2)
        self.assertEqual(current["minimumReleaseHeight"], 720)
        self.assertTrue(all(e["source"]["hash"] == self.links[0]
                            for e in current["journal"]["entries"].values()))
        self.assertEqual(self.visible(), [])

    def test_metadata_revision_rebinds_known_hd_torrent_without_losing_cached_work(self):
        bridge.STRICT_TV_MODE = "shadow"
        job = self.enqueue()
        bridge.job_tick()
        self.assertEqual(self.state(job)["seasons"]["1"]["journal"]["phase"], "prepared")
        self.details["alternative_titles"] = {"results": [{"title": "Alternate Show"}]}
        self.search.reset_mock()
        self.retry(job)
        bridge.STRICT_TV_CANARY_IDS.add(job["id"])
        bridge.job_tick()
        self.search.assert_not_called()
        self.assertEqual(self.read(job)["status"], "fulfilled")
        entries = self.state(job)["admitted"].values()
        self.assertTrue(all("Alternate Show" in e["source"]["episode"]["series"]["names"] for e in entries))

    def test_low_resolution_cannot_authorize_any_receipt_consumer_or_full_cache(self):
        job = self.enqueue()
        bridge.job_tick()
        state = self.state(job)
        key = "7:1:1:101"
        original = state["admitted"][key]["source"]
        source = {**original, "filePath": original["filePath"].replace("1080p", "360p")}
        source["revision"] = strict.digest([
            source["hash"], source["index"], source["filePath"], source["length"], source["episode"]])
        proof = {**state["evidence"][original["revision"]], "revision": source["revision"],
                 "fullCache": True, "coverage": source["length"]}
        state["evidence"][source["revision"]] = proof
        state["admitted"][key]["source"] = source
        self.assertFalse(strict.valid_receipt(source, proof, bridge, checks=2))
        self.assertFalse(strict.admission_current(state["admitted"][key], state, bridge))
        pipeline = strict.Pipeline(bridge, self.read(job))
        expected = state["expected"]["1"]
        sources = {k: e["source"] for k, e in state["admitted"].items()}
        self.opened.reset_mock()
        for action in (lambda: pipeline.warm(source),
                       lambda: pipeline.verify(source, expected[key]),
                       lambda: pipeline.publish("1", expected, {"sources": sources})):
            with self.assertRaisesRegex(strict.Deferred, "below required 720p"):
                action()
        self.opened.assert_not_called()
        self.assertEqual(len(self.visible()), 2)

    def test_legacy_number_only_candidate_is_rediscovered_instead_of_resumed(self):
        self.cold.add((self.links[0], 2))
        job = self.enqueue()
        bridge.job_tick()
        state = self.state(job)
        old_expected = copy.deepcopy(state["expected"]["1"])
        for episode in old_expected.values():
            episode.pop("series")
        old_sources = {}
        for key, episode in old_expected.items():
            file = {"id": episode["number"], "length": 1024 ** 2,
                    "path": f"Other Show S01E{episode['number']:02d}.mkv"}
            old_sources[key] = strict.source_record(bridge, self.links[0], file, episode)
        state["seasons"]["1"].update(metadataRevision=strict.digest(old_expected),
                                     candidates=[{"hash": self.links[0], "sources": old_sources}])
        path = os.path.join(self.library, ".strmbridge", "pipeline", job["id"] + ".json")
        strict.atomic_json(path, state)
        self.links = ["b" * 40]
        self.probes.clear()
        self.retry(job)
        bridge.job_tick()
        self.assertEqual(self.read(job)["status"], "fulfilled")
        self.assertEqual(self.search.call_count, 2)
        self.assertTrue(all(probe[0][0] == self.links[0] for probe in self.probes))
        self.assertTrue(all(entry["source"]["hash"] == self.links[0]
                            for entry in self.state(job)["admitted"].values()))

    def test_wrong_series_source_cannot_authorize_any_proof_consumer(self):
        job = self.enqueue()
        bridge.job_tick()
        state = self.state(job)
        key = "7:1:1:101"
        original = state["admitted"][key]["source"]
        source = {**original, "filePath": "Other Show S01E01.mkv"}
        source["revision"] = strict.digest([
            source["hash"], source["index"], source["filePath"], source["length"], source["episode"]])
        proof = {**state["evidence"][original["revision"]], "revision": source["revision"]}
        state["evidence"][source["revision"]] = proof
        state["admitted"][key]["source"] = source
        self.assertFalse(strict.valid_receipt(source, proof, bridge, checks=2))
        self.assertFalse(strict.admission_current(state["admitted"][key], state, bridge))
        pipeline = strict.Pipeline(bridge, self.read(job))
        expected = state["expected"]["1"]
        sources = {key: entry["source"] for key, entry in state["admitted"].items()}
        self.opened.reset_mock()
        for action in (lambda: pipeline.warm(source),
                       lambda: pipeline.verify(source, expected[key]),
                       lambda: pipeline.publish("1", expected, {"sources": sources})):
            with self.assertRaisesRegex(strict.Deferred, "series identity mismatch"):
                action()
        self.opened.assert_not_called()
        self.assertEqual(len(self.visible()), 2)

    def test_publication_rejects_a_different_series_even_with_matching_episode_numbers(self):
        job = self.enqueue()
        bridge.job_tick()
        pipeline = strict.Pipeline(bridge, self.read(job))
        sources = {key: entry["source"] for key, entry in pipeline.state["admitted"].items()}
        expected = copy.deepcopy(pipeline.state["expected"]["1"])
        for episode in expected.values():
            episode["series"]["tmdbId"] = "8"
        with self.assertRaisesRegex(strict.Deferred, "requested series/episode revision"):
            pipeline.publish("1", expected, {"sources": sources})

    def test_attempt_warms_several_episode_sources_once_each(self):
        job = self.enqueue()
        bridge.job_tick()
        sources = [entry["source"] for entry in self.state(job)["admitted"].values()]
        self.assertEqual(len(sources), 2)
        self.warms.clear()
        pipeline = strict.Pipeline(bridge, self.read(job))
        for source in sources + sources:
            pipeline.warm(source)
        self.assertEqual(len(self.warms), 2)
        strict.Pipeline(bridge, self.read(job)).warm(sources[0])
        self.assertEqual(len(self.warms), 2)
        state = self.state(job)
        state.pop("warmCooldowns")
        strict.atomic_json(os.path.join(os.path.dirname(bridge.JOBS_DIR), "pipeline",
                                        job["id"] + ".json"), state)
        with patch.dict(bridge.STRICT_SETTINGS, warmSources=1):
            pipeline = strict.Pipeline(bridge, self.read(job))
            for source in sources:
                pipeline.warm(source)
        self.assertEqual(len(self.warms), 3)

    def test_metadata_empty_season_defers(self):
        job = self.enqueue()
        self.episodes["episodes"] = []
        self.details["seasons"][0]["episode_count"] = 0
        bridge.job_tick()
        self.assertIn("empty aired season", self.read(job)["lastError"])
        self.assertEqual(self.visible(), [])

    def season_metadata(self, episodes, status="Ended", series_runtime=None, last_runtime=None):
        details = {"status": status, "episode_run_time": series_runtime or []}
        if last_runtime is not None:
            details["last_episode_to_air"] = {"runtime": last_runtime}
        summaries = {1: {"episode_count": len(episodes), "air_date": "2020-01-01"}}
        source = type("TMDB", (), {"tmdb_get": staticmethod(
            lambda path, **kw: {"season_number": 1, "episodes": episodes})})
        return strict.season_metadata(source, 7, 1, summaries, details, strict.date(2024, 1, 1))

    def test_undated_episode_never_blocks_aired_episodes(self):
        episodes = [{"id": 100 + n, "season_number": 1, "episode_number": n,
                     "air_date": "2020-01-01", "runtime": 45} for n in (1, 2)]
        episodes[1]["air_date"] = None
        aired, pending = self.season_metadata(episodes)
        self.assertEqual(sorted(aired), ["7:1:1:101"])
        self.assertFalse(pending)
        aired, pending = self.season_metadata(episodes, status="Returning Series")
        self.assertEqual(sorted(aired), ["7:1:1:101"])
        self.assertTrue(pending)
        episodes[0]["air_date"] = ""
        with self.assertRaisesRegex(strict.Deferred, "air dates unknown for every listed episode"):
            self.season_metadata(episodes)
        aired, pending = self.season_metadata(episodes, status="Returning Series")
        self.assertEqual(aired, {})
        self.assertTrue(pending)

    def test_missing_runtime_falls_back_to_series_then_last_episode_then_default(self):
        episodes = [{"id": 100 + n, "season_number": 1, "episode_number": n,
                     "air_date": "2020-01-01", "runtime": runtime}
                    for n, runtime in ((1, 20), (2, None), (3, 24), (4, 30))]
        aired, _ = self.season_metadata(episodes)
        self.assertEqual(aired["7:1:2:102"]["runtime"], 24 * 60)
        for episode in episodes:
            episode["runtime"] = None
        aired, _ = self.season_metadata(episodes, series_runtime=[0, 22])
        self.assertEqual(aired["7:1:1:101"]["runtime"], 22 * 60)
        aired, _ = self.season_metadata(episodes, last_runtime=50)
        self.assertEqual(aired["7:1:1:101"]["runtime"], 50 * 60)
        # Runtime only sizes bitrate headroom; a total TMDB gap must not block.
        aired, _ = self.season_metadata(episodes)
        self.assertEqual(sorted(aired), ["7:1:1:101", "7:1:2:102", "7:1:3:103", "7:1:4:104"])
        self.assertEqual(aired["7:1:1:101"]["runtime"], strict.DEFAULT_EPISODE_RUNTIME_MINUTES * 60)

    def test_empty_torrent_metadata_is_not_reported_as_a_known_incomplete_pack(self):
        self.files = []
        job = self.enqueue()
        bridge.job_tick()
        self.assertEqual(self.visible(), [])
        self.assertEqual(self.probes, [])
        self.assertIn("metadata unavailable", self.read(job)["lastError"])
        self.assertNotIn("incomplete pack", self.read(job)["lastError"])
        attempt = self.state(job)["seasons"]["1"]["discoveryAttempts"][0]
        self.assertEqual(attempt["phase"], "metadata-deferred")
        self.assertEqual(attempt["hash"], self.links[0])
        self.assertEqual(attempt["fileCount"], 0)
        self.assertEqual(attempt["videoCount"], 0)
        self.assertEqual(attempt["samplePaths"], [])

    def test_pending_torrent_metadata_resumes_without_losing_its_discovered_hash(self):
        pending = self.links[0]
        self.file_sets[pending] = []
        job = self.enqueue()
        bridge.job_tick()
        self.assertIn(pending, bridge.referenced_torrent_hashes())
        self.assertEqual(self.visible(), [])
        self.assertEqual(self.probes, [])
        with patch.object(bridge, "list_jobs", return_value=[{**self.read(job), "status": "cancelled"}]):
            self.assertNotIn(pending, bridge.referenced_torrent_hashes())

        self.links = ["b" * 40]
        self.file_sets.pop(pending)
        self.retry(job)
        bridge.job_tick()
        self.assertEqual(self.search.call_count, 1)
        self.assertEqual(len(self.visible()), 2)
        self.assertEqual({entry["source"]["hash"] for entry in self.state(job)["admitted"].values()},
                         {pending})
        self.assertTrue(self.probes)

    def test_pending_metadata_gets_one_bounded_retry_then_releases_ownership(self):
        self.details["original_name"] = "Programme"
        pending = self.links[0]
        self.file_sets[pending] = []
        job = self.enqueue()
        bridge.job_tick()
        self.assertIn(pending, bridge.referenced_torrent_hashes())

        self.links = ["b" * 40]
        self.retry(job)
        bridge.job_tick()
        self.assertEqual(self.search.call_count, 1)
        self.assertEqual(self.visible(), [])
        self.assertNotIn(pending, bridge.referenced_torrent_hashes())
        attempt = self.state(job)["seasons"]["1"]["discoveryAttempts"][0]
        self.assertTrue(attempt["metadataResumed"])
        self.assertEqual(attempt["phase"], "metadata-deferred")

        self.retry(job)
        bridge.job_tick()
        self.assertEqual(self.search.call_count, 2)
        self.assertEqual(self.search.call_args.args[0], "Show Season 01")
        self.assertEqual(len(self.visible()), 2)
        self.assertEqual({entry["source"]["hash"] for entry in self.state(job)["admitted"].values()},
                         {self.links[0]})

    def test_unattempted_metadata_continuations_survive_a_shared_shortlist_limit(self):
        self.links = ["a" * 40, "b" * 40]
        self.file_sets.update({hash_: [] for hash_ in self.links})
        job = self.enqueue()
        bridge.job_tick()
        pipeline = strict.Pipeline(bridge, self.read(job))
        pipeline.shortlisted = 7
        with self.assertRaises(strict.Deferred):
            pipeline.discover("1", pipeline.state["expected"]["1"])
        self.assertEqual(pipeline.shortlisted, 8)
        self.assertEqual(strict.pending_metadata_hashes(self.state(job)["seasons"]["1"]),
                         [self.links[1]])
        self.assertIn(self.links[1], bridge.referenced_torrent_hashes())
        self.assertNotIn(self.links[0], bridge.referenced_torrent_hashes())
        self.assertEqual(self.probes, [])

    def test_saved_same_hash_metadata_passes_mapping_but_cannot_replace_origin_proof(self):
        # Exercise the actual HTTP adapter inside the actual job worker, rather
        # than mocking torrserver_files as a successful mapper.
        raw = json.dumps({"hash": self.links[0], "stat": 5,
                          "torrent_size": sum(file["length"] for file in self.files),
                          "data": json.dumps({"TorrServer": {"Files": self.files}})}).encode()
        self.posts.return_value = (raw, 200)
        self.fail_sources.add((self.links[0], 2))
        job = self.enqueue()
        with patch.object(bridge, "torrserver_files", ORIGINAL_TORRSERVER_FILES):
            bridge.job_tick()
        self.assertEqual(self.visible(), [])
        self.assertEqual(len(self.state(job)["seasons"]["1"]["candidates"]), 1)
        self.assertEqual(len(self.state(job)["evidence"]), 1)
        self.assertIn("dead peer", self.read(job)["lastError"])
        self.assertEqual(len(self.probes), 2)

    def test_saved_metadata_with_unknown_cache_only_queues_bounded_warm_without_proof(self):
        raw = json.dumps({"hash": self.links[0], "stat": 5,
                          "data": json.dumps({"TorrServer": {"Files": self.files}})}).encode()
        self.posts.return_value = (raw, 200)
        self.cache_unknown.update((self.links[0], number) for number in (1, 2))
        job = self.enqueue()
        with patch.object(bridge, "torrserver_files", ORIGINAL_TORRSERVER_FILES):
            bridge.job_tick()
        self.assertEqual(self.visible(), [])
        self.assertEqual(self.probes, [])
        self.assertEqual(self.state(job)["evidence"], {})
        self.assertEqual(sorted(self.warms), sorted(self.cache_unknown))
        self.assertIn("cache metadata unknown", self.read(job)["lastError"])

    def test_pending_file_keeps_collecting_ready_episode_evidence_without_publishing(self):
        original = self.links[0]
        self.cache_unknown.add((original, 1))
        job = self.enqueue()
        bridge.job_tick()
        state = self.state(job)
        sources = state["seasons"]["1"]["candidates"][0]["sources"]
        ready = next(source for source in sources.values() if source["index"] == 2)
        self.assertEqual(state["evidence"][ready["revision"]]["checks"], 1)
        self.assertEqual({probe[0] for probe in self.probes}, {(original, 2)})
        self.assertEqual(self.warms, [(original, 1)])
        self.assertEqual(self.read(job)["failureClass"], "cache-preparation")
        self.assertEqual(self.visible(), [])
        self.assertLessEqual(state["probeBytesReserved"], bridge.STRICT_SETTINGS["bytes"])
        self.cache_unknown.clear()
        self.full = {(original, 1), (original, 2)}
        self.retry(job)
        bridge.job_tick()
        self.assertEqual(self.read(job)["status"], "fulfilled")
        self.assertEqual(len(self.visible()), 2)
        self.assertTrue(all(receipt["checks"] == 2 for receipt in self.state(job)["evidence"].values()))

    def test_pending_pack_does_not_restore_a_later_failed_file(self):
        original = self.links[0]
        self.cache_unknown.add((original, 1))
        self.fail_sources.add((original, 2))
        job = self.enqueue()
        bridge.job_tick()
        state = self.state(job)
        retained = state["seasons"]["1"]["candidates"]
        self.assertEqual(
            {source["index"] for candidate in retained for source in candidate["sources"].values()},
            {1},
        )
        self.assertIn("dead peer", self.read(job)["lastError"])
        self.assertEqual(state["evidence"], {})
        self.assertEqual(self.visible(), [])

    def test_pending_cache_resumes_exact_candidate_without_research_or_daily_backoff(self):
        job = self.enqueue()
        job.update(attempts=100, failureStreak=100)
        bridge._write_job(job)
        original = self.links[0]
        self.cache_unknown.update((original, number) for number in (1, 2))
        bridge.job_tick()
        state = self.state(job)
        discovered = state["seasons"]["1"]["discovered"]
        self.assertGreater(discovered, 0)
        self.assertEqual(self.read(job)["failureClass"], "cache-preparation")
        self.assertLess(self.read(job)["nextAttempt"] - strict.time.time(), 331)
        self.assertGreater(self.read(job)["nextAttempt"] - strict.time.time(), 260)
        self.links = ["b" * 40]
        self.cache_unknown.clear()
        self.full = {(original, 1), (original, 2)}
        self.retry(job)
        bridge.job_tick()
        self.assertEqual(self.read(job)["status"], "fulfilled")
        self.assertEqual(self.search.call_count, 1)
        self.assertEqual({e["source"]["hash"] for e in self.state(job)["admitted"].values()},
                         {original})
        self.assertEqual(self.probes, [])
        self.assertIsNone(self.state(job)["failureClass"])
        self.assertIsNone(self.read(job)["failureClass"])

    def test_full_maintenance_queue_is_preparation_not_a_rejected_source(self):
        self.cache_unknown.update((self.links[0], number) for number in (1, 2))
        original_open = self.open
        def full_queue(request, timeout):
            if request.get_header("X-strm-warm") == "maintenance":
                raise HTTPError(request.full_url, 503, "queue full", {}, None)
            return original_open(request, timeout)
        self.opened.side_effect = full_queue
        job = self.enqueue()
        bridge.job_tick()
        self.assertIn("queue full", self.read(job)["lastError"])
        self.assertEqual(self.read(job)["failureClass"], "cache-preparation")
        self.assertGreater(self.state(job)["seasons"]["1"]["discovered"], 0)
        self.assertEqual(self.state(job)["evidence"], {})
        self.assertEqual(self.visible(), [])

    def test_cache_control_timeout_retains_candidate_and_retries_without_warming(self):
        job = self.enqueue()
        job.update(attempts=100, failureStreak=100)
        bridge._write_job(job)
        original = self.links[0]
        original_open = self.open

        def unavailable(request, timeout):
            if request.get_header("X-strm-cache-only") == "true":
                raise TimeoutError("gateway control stalled")
            return original_open(request, timeout)

        self.opened.side_effect = unavailable
        bridge.job_tick()
        self.assertEqual(self.read(job)["failureClass"], "dependency-unavailable")
        self.assertLess(self.read(job)["nextAttempt"] - strict.time.time(), 331)
        self.assertGreater(self.state(job)["seasons"]["1"]["discovered"], 0)
        self.assertEqual(self.warms, [])
        self.assertEqual(self.visible(), [])
        self.opened.side_effect = original_open
        self.full = {(original, 1), (original, 2)}
        self.links = ["b" * 40]
        self.retry(job)
        bridge.job_tick()
        self.assertEqual(self.search.call_count, 1)
        self.assertEqual(self.read(job)["status"], "fulfilled")
        self.assertIsNone(self.read(job)["failureClass"])

    def test_prowlarr_discovery_outage_remains_a_short_dependency_retry_after_season_aggregation(self):
        job = self.enqueue()
        for failure in ("health", "search", "backoff"):
            with self.subTest(failure=failure):
                current = self.read(job)
                current.update(status="queued", attempts=100, failureStreak=100, nextAttempt=0)
                bridge._write_job(current)
                with patch.object(bridge, "search_prowlarr_candidates", ORIGINAL_PROWLARR_SEARCH), \
                        patch.object(bridge, "PROWLARR_RESULT_CACHE", {}), \
                        patch.object(bridge, "PROWLARR_SEARCH_INTERVAL", 0), \
                        patch.object(bridge, "_available_prowlarr_indexers",
                                     side_effect=TimeoutError() if failure == "health" else None,
                                     return_value=[] if failure == "backoff" else [1]), \
                        patch.object(bridge, "_search_prowlarr_indexers", side_effect=TimeoutError()):
                    bridge.job_tick()
                self.assertEqual(self.read(job)["failureClass"], "dependency-unavailable")
                self.assertLess(self.read(job)["nextAttempt"] - strict.time.time(), 331)
                self.assertGreater(self.read(job)["nextAttempt"] - strict.time.time(), 260)
                self.assertEqual(self.visible(), [])
                self.assertEqual(self.probes, [])
        self.retry(job)
        bridge.job_tick()
        self.assertEqual(self.read(job)["status"], "fulfilled")

    def test_tmdb_transport_failures_retry_soon_at_each_metadata_stage(self):
        self.patch(bridge, "TMDB_KEY", "test-key")
        job = self.enqueue()
        for failed_path in ("/find/77", "/tv/7", "/tv/7/season/1"):
            with self.subTest(path=failed_path):
                current = self.read(job)
                current.update(status="queued", attempts=100, failureStreak=100, nextAttempt=0)
                bridge._write_job(current)

                def get(url, **kwargs):
                    path = url.removeprefix(bridge.TMDB_BASE).split("?")[0]
                    if path == failed_path:
                        raise TimeoutError("temporary lookup outage")
                    if url.startswith(bridge.TMDB_BASE):
                        return json.dumps(self.tmdb(path)).encode(), 200
                    return self.http_get(url, **kwargs)

                with patch.object(bridge, "tmdb_get", ORIGINAL_TMDB_GET), \
                        patch.object(bridge, "http_get", side_effect=get):
                    bridge.job_tick()
                self.assertEqual(self.read(job)["failureClass"], "dependency-unavailable")
                self.assertLess(self.read(job)["nextAttempt"] - strict.time.time(), 331)
                self.assertGreater(self.read(job)["nextAttempt"] - strict.time.time(), 260)
                self.assertEqual(self.visible(), [])
                self.assertEqual(self.probes, [])
        self.retry(job)
        bridge.job_tick()
        self.assertEqual(self.read(job)["status"], "fulfilled")
        self.assertIsNone(self.read(job)["failureClass"])
        self.assertEqual(self.state(job)["metadataDependencySeasons"], [])

    def test_required_tmdb_distinguishes_transport_errors_from_rejected_metadata(self):
        self.patch(bridge, "TMDB_KEY", "test-key")
        for code, expected in ((429, strict.DependencyUnavailable), (503, strict.DependencyUnavailable),
                               (404, strict.Deferred), (401, strict.Deferred)):
            with self.subTest(code=code), patch.object(
                    bridge, "http_get", side_effect=HTTPError("http://tmdb", code, "", {}, None)):
                with self.assertRaises(expected) as caught:
                    ORIGINAL_TMDB_GET("/tv/7", require_available=True)
                self.assertIs(type(caught.exception), expected)
                self.assertIsNone(ORIGINAL_TMDB_GET("/tv/7"))
        with patch.object(bridge, "http_get", return_value=(b"invalid JSON", 200)):
            with self.assertRaises(strict.DependencyUnavailable):
                ORIGINAL_TMDB_GET("/tv/7", require_available=True)
        with patch.object(bridge, "http_get", return_value=(b"[]", 200)):
            self.assertEqual(ORIGINAL_TMDB_GET("/configuration/languages"), [])
            with self.assertRaises(strict.DependencyUnavailable):
                ORIGINAL_TMDB_GET("/tv/7", require_available=True)
        with patch.object(bridge, "http_get", side_effect=strict.BudgetStopped("deadline")):
            with self.assertRaises(strict.BudgetStopped):
                ORIGINAL_TMDB_GET("/tv/7", require_available=True)
        with patch.object(bridge, "TMDB_KEY", ""):
            with self.assertRaises(strict.DependencyUnavailable):
                ORIGINAL_TMDB_GET("/tv/7", require_available=True)

    def test_one_temporarily_unavailable_season_keeps_valid_season_progress(self):
        self.details["seasons"].append({"season_number": 2, "episode_count": 2})

        def metadata(path, **kwargs):
            if path.endswith("/season/2"):
                raise strict.DependencyUnavailable("TMDB timeout")
            return self.tmdb(path, **kwargs)

        with patch.object(bridge, "tmdb_get", side_effect=metadata):
            job = bridge.enqueue_job("tv", "Show", seasons=[1, 2], external_id=77)
            bridge.job_tick()
        self.assertEqual(len(self.visible()), 2)
        self.assertEqual(self.read(job)["status"], "deferred")
        self.assertEqual(self.read(job)["failureClass"], "dependency-unavailable")
        self.assertEqual(self.state(job)["metadataDependencySeasons"], ["2"])
        self.assertEqual(self.state(job)["seasons"]["1"]["journal"]["phase"], "committed")

    def test_jellyfin_preflight_timeout_is_not_a_source_failure(self):
        job = self.enqueue()
        job.update(attempts=100, failureStreak=100)
        bridge._write_job(job)
        with patch.object(bridge, "http_get", side_effect=TimeoutError("Jellyfin busy")):
            bridge.job_tick()
        self.assertEqual(self.read(job)["failureClass"], "dependency-unavailable")
        self.assertLess(self.read(job)["nextAttempt"] - strict.time.time(), 331)
        self.assertIn("preflight unavailable", self.read(job)["lastError"])
        self.assertEqual(self.visible(), [])
        self.search.assert_not_called()

    def test_jellyfin_index_timeout_preserves_published_admission_for_short_retry(self):
        job = self.enqueue()
        with patch.object(bridge, "_jf_media_page", side_effect=TimeoutError("Jellyfin busy")):
            bridge.job_tick()
        self.assertEqual(self.read(job)["failureClass"], "dependency-unavailable")
        self.assertIn("exact-index API unavailable", self.read(job)["lastError"])
        self.assertEqual(len(self.visible()), 2)
        self.assertEqual(len(self.state(job)["admitted"]), 2)
        searches = self.search.call_count
        self.retry(job)
        bridge.job_tick()
        self.assertEqual(self.read(job)["status"], "fulfilled")
        self.assertEqual(self.search.call_count, searches)

    def test_current_admitted_index_repair_precedes_unrelated_discovery_yield(self):
        job = self.enqueue()
        bridge.job_tick()
        expected = copy.deepcopy(self.state(job)["expected"])
        episode = copy.deepcopy(next(iter(expected["1"].values())))
        episode.update(season=2, number=1, id=201)
        expected["2"] = {"7:2:1:201": episode}
        strict.SHARED_INDEX = (None, 0.0, {})
        self.index_missing.add(1)
        self.refresh.reset_mock()
        probes, warms = list(self.probes), list(self.warms)
        pipeline = strict.Pipeline(bridge, self.read(job))
        with patch.object(strict, "expected_metadata", return_value=("7", expected, False)), \
                patch.object(pipeline, "tournament",
                             side_effect=strict.BudgetStopped("unrelated discovery pending")):
            self.assertFalse(pipeline.run())
        missing_path = next(e["path"] for e in self.state(job)["admitted"].values()
                            if e["episode"]["number"] == 1)
        self.refresh.assert_called_once_with([missing_path])
        self.assertEqual(self.probes, probes)
        self.assertEqual(self.warms, warms)
        self.assertEqual(len(self.state(job)["admitted"]), 2)

    def test_failed_early_index_refresh_remains_pending_across_discovery_yield(self):
        job = self.enqueue()
        bridge.job_tick()
        strict.SHARED_INDEX = (None, 0.0, {})
        self.index_missing.add(1)
        self.refresh.reset_mock()
        self.refresh.return_value = False
        pipeline = strict.Pipeline(bridge, self.read(job))
        with patch.object(pipeline, "tournament",
                          side_effect=strict.BudgetStopped("discovery pending")), \
                patch.object(pipeline, "admitted_ready", return_value=False):
            self.assertFalse(pipeline.run())
        missing_path = next(e["path"] for e in self.state(job)["admitted"].values()
                            if e["episode"]["number"] == 1)
        self.refresh.assert_called_once_with([missing_path])
        self.assertEqual(self.state(job)["refreshPending"], [missing_path])

    def test_early_index_repair_excludes_noncurrent_or_already_indexed_seasons(self):
        for invalid in ("indexed", "expired-proof", "changed-file"):
            with self.subTest(invalid=invalid):
                job = self.enqueue()
                self.retry(job)
                bridge.job_tick()
                state = self.state(job)
                entry = next(iter(state["admitted"].values()))
                if invalid == "expired-proof":
                    state["evidence"][entry["source"]["revision"]]["checked"] -= (
                        bridge.STRICT_SETTINGS["evidenceTTL"] + 1)
                    strict.atomic_json(
                        os.path.join(self.library, ".strmbridge", "pipeline", job["id"] + ".json"),
                        state)
                elif invalid == "changed-file":
                    with open(entry["path"], "w") as handle:
                        handle.write("http://changed-source\n")
                self.index_missing = set() if invalid == "indexed" else {1, 2}
                self.refresh.reset_mock()
                pipeline = strict.Pipeline(bridge, self.read(job))
                with patch.object(pipeline, "tournament",
                                  side_effect=strict.BudgetStopped("discovery pending")), \
                        patch.object(pipeline, "admitted_ready", return_value=False):
                    self.assertFalse(pipeline.run())
                self.refresh.assert_not_called()
                self.index_missing.clear()

    def test_pending_cache_candidates_still_expire_and_real_source_failures_rotate(self):
        job = self.enqueue()
        original = self.links[0]
        self.cache_unknown.add((original, 1))
        bridge.job_tick()
        state = self.state(job)
        state["seasons"]["1"]["discovered"] -= bridge.STRICT_SETTINGS["evidenceTTL"] + 1
        strict.atomic_json(os.path.join(self.library, ".strmbridge", "pipeline", job["id"] + ".json"), state)
        self.links = ["b" * 40]
        self.fail_sources.add((self.links[0], 1))
        self.retry(job)
        bridge.job_tick()
        self.assertEqual(self.search.call_count, 2)
        self.assertEqual(self.state(job)["seasons"]["1"]["discovered"], 0)
        self.assertIsNone(self.read(job)["failureClass"])
        self.assertEqual(self.visible(), [])

    def test_saved_metadata_wrong_hash_defers_real_worker_without_mapping_or_proof(self):
        raw = json.dumps({"hash": "b" * 40, "stat": 5,
                          "data": json.dumps({"TorrServer": {"Files": self.files}})}).encode()
        self.posts.return_value = (raw, 200)
        job = self.enqueue()
        with patch.object(bridge, "torrserver_files", ORIGINAL_TORRSERVER_FILES):
            bridge.job_tick()
        self.assertEqual(self.visible(), [])
        self.assertEqual(self.probes, [])
        self.assertEqual(self.warms, [])
        self.assertEqual(self.state(job)["evidence"], {})
        self.assertEqual(self.state(job)["seasons"]["1"]["candidates"], [])
        self.assertIn("hash mismatch", self.read(job)["lastError"])
        self.assertEqual(self.state(job)["seasons"]["1"]["discoveryAttempts"][0]["phase"],
                         "metadata-deferred")

    def test_discovery_diagnostics_are_bounded_and_show_single_poll_mapping_rejection(self):
        self.files = [{"id": n, "path": "x" * 400 + f"/Show S02E{n:02d}.mkv", "length": 1024 ** 2}
                      for n in range(1, 6)]
        job = self.enqueue()
        bridge.job_tick()
        attempt = self.state(job)["seasons"]["1"]["discoveryAttempts"][0]
        self.assertEqual(attempt["phase"], "mapping-rejected")
        self.assertEqual(attempt["fileCount"], 5)
        self.assertEqual(attempt["videoCount"], 5)
        self.assertEqual(len(attempt["samplePaths"]), 3)
        self.assertTrue(all(len(path) <= 256 for path in attempt["samplePaths"]))
        self.assertEqual(self.visible(), [])

    def test_returning_series_publishes_complete_aired_set_and_retains_release_rechecks(self):
        job = self.enqueue()
        self.details.update(status="Returning Series", in_production=True)
        bridge.job_tick()
        self.assertEqual(self.read(job)["status"], "awaiting-release")
        self.assertEqual(len(self.visible()), 2)
        self.assertIsNone(self.read(job)["lastError"])
        self.assertGreater(self.read(job)["nextAttempt"], 0)
        self.episodes["episodes"][1]["air_date"] = "2999-01-01"
        self.details.update(status="Ended", in_production=False)
        self.retry(job)
        bridge.job_tick()
        self.assertEqual(self.read(job)["status"], "awaiting-release")
        self.assertEqual(self.state(job)["missingEpisodeIds"], [])
        self.assertEqual(len(self.visible()), 2)

    def test_future_only_season_waits_without_failure_then_publishes_only_the_aired_episode(self):
        for episode in self.episodes["episodes"]:
            episode["air_date"] = "2999-01-01"
        job = self.enqueue()
        bridge.job_tick()
        self.assertEqual(self.visible(), [])
        self.assertEqual(self.probes, [])
        self.assertEqual(self.read(job)["status"], "awaiting-release")
        self.assertIsNone(self.read(job)["lastError"])
        self.assertIn("no aired episodes", self.read(job)["statusDetail"])
        self.episodes["episodes"][0]["air_date"] = "2020-01-01"
        self.retry(job)
        bridge.job_tick()
        self.assertEqual(len(self.visible()), 1)
        self.assertEqual(set(self.state(job)["admitted"]), {"7:1:1:101"})
        self.assertEqual(self.read(job)["status"], "awaiting-release")
        self.assertIsNone(self.read(job)["lastError"])

    def test_byte_budget_is_aggregate_and_restart_progress_is_durable(self):
        bridge.STRICT_SETTINGS["bytes"] = 128 * 1024
        job = self.enqueue()
        for _ in range(4):
            self.retry(job)
            self.assertTrue(bridge.job_tick())
            self.assertLessEqual(self.state(job)["probeBytesReserved"], 128 * 1024)
        self.assertEqual(self.read(job)["status"], "fulfilled")
        self.assertEqual(len(self.probes), 4)

    def test_committed_indexing_retry_is_short_and_finishes_before_expensive_backlog(self):
        self.index_missing = {1}
        job = self.enqueue()
        bridge.job_tick()
        self.assertEqual(self.read(job)["failureClass"], "indexing")
        self.assertLess(self.read(job)["nextAttempt"] - strict.time.time(), 331)
        self.assertEqual(self.state(job)["seasons"]["1"]["journal"]["phase"], "committed")
        other = bridge.enqueue_job("tv", "Other Show", seasons=[1], external_id=88)
        other.update(lastAttempt=1, attempts=1, nextAttempt=0)
        bridge._write_job(other)
        self.index_missing.clear()
        current = self.read(job)
        current["nextAttempt"] = 0
        bridge._write_job(current)
        bridge.job_tick()
        self.assertEqual(self.read(job)["status"], "fulfilled")
        self.assertEqual(self.read(other)["lastAttempt"], 1)

    def test_progress_resets_backoff_without_resetting_attempt_history(self):
        bridge.STRICT_SETTINGS["bytes"] = 128 * 1024
        job = self.enqueue()
        job.update(attempts=100, failureStreak=100)
        bridge._write_job(job)
        bridge.job_tick()
        current = self.read(job)
        self.assertEqual(current["attempts"], 101)
        self.assertEqual(current["failureStreak"], 0)
        self.assertLess(current["nextAttempt"] - strict.time.time(), 331)

    def test_time_budget_hard_stop_in_read_loop(self):
        bridge.STRICT_SETTINGS["seconds"] = .01
        job = self.enqueue()
        bridge.job_tick()
        self.assertEqual(self.visible(), [])
        self.assertIn("deadline", self.read(job)["lastError"])
        self.assertEqual(len(self.probes), 1)
        self.assertEqual(self.state(job)["evidence"], {})

    def test_control_plane_calls_share_the_remaining_attempt_deadline(self):
        strict.LOCAL.budget = strict.Budget(seconds=1, byte_limit=0)
        try:
            self.opened.side_effect = None
            self.opened.return_value = Response()
            self.assertEqual(bridge._req("http://control", timeout=60), (b"", 200))
            self.assertLessEqual(self.opened.call_args.kwargs["timeout"], 1)
            self.clock.now = 1
            with self.assertRaises(strict.BudgetStopped):
                bridge._req("http://control", timeout=60)
            self.assertEqual(self.opened.call_count, 1)
        finally:
            strict.LOCAL.budget = None

    def test_source_switch_invalidates_receipts(self):
        job = self.enqueue()
        old_source = self.links[0]
        self.fail_sources.add((old_source, 2))
        bridge.job_tick()
        previous = set(self.state(job)["evidence"])
        self.links = ["b" * 40]
        self.fail_sources.add((old_source, 1))
        self.retry(job)
        bridge.job_tick()
        self.assertEqual(self.read(job)["status"], "fulfilled")
        state = self.state(job)
        revisions = {e["source"]["revision"] for e in state["admitted"].values()}
        self.assertTrue(previous.isdisjoint(revisions))
        self.assertTrue(all(e["source"]["hash"] == self.links[0] for e in state["admitted"].values()))

    def test_expired_receipts_require_new_origin_evidence(self):
        job = self.enqueue()
        bridge.job_tick()
        state = self.state(job)
        for receipt in state["evidence"].values():
            receipt["expires"] = 0
        strict.atomic_json(os.path.join(self.library, ".strmbridge", "pipeline", job["id"] + ".json"), state)
        self.probes.clear()
        self.retry(job)
        bridge.job_tick()
        self.assertEqual(len(self.probes), 4)
        self.assertEqual(self.read(job)["status"], "fulfilled")

    def test_tournament_uses_sustained_speed_not_first_seeded_result(self):
        self.links.append("b" * 40)
        self.delays[self.links[0]] = .04
        self.delays[self.links[1]] = .02
        job = self.enqueue()
        bridge.job_tick()
        self.assertEqual(self.read(job)["status"], "fulfilled")
        self.assertTrue(all(e["source"]["hash"] == self.links[1]
                            for e in self.state(job)["admitted"].values()))
        self.assertEqual(len(self.probes), 6)
        self.assertLessEqual(self.add.call_count, 8)

    def test_unstable_fast_winner_falls_back_to_stable_finalist(self):
        self.links.append("b" * 40)
        self.delays[self.links[0]] = .04
        self.delays[self.links[1]] = .02
        original = self.open

        def unstable(request, timeout):
            if (request.get_method() != "HEAD" and self.links[1] in request.full_url
                    and len([p for p in self.probes if p[0][0] == self.links[1]]) >= 2):
                raise OSError("winner went away")
            return original(request, timeout)
        self.opened.side_effect = unstable
        job = self.enqueue()
        bridge.job_tick()
        self.assertEqual(self.read(job)["status"], "fulfilled")
        self.assertTrue(all(e["source"]["hash"] == self.links[0]
                            for e in self.state(job)["admitted"].values()))

    def test_whole_attempt_finalist_cap_and_independent_season_publication(self):
        bridge.STRICT_SETTINGS["bytes"] = 10 * 1024 ** 2
        second = copy.deepcopy(self.episodes)
        second["season_number"] = 2
        for episode in second["episodes"]:
            episode["season_number"] = 2
            episode["id"] += 100
        self.details["seasons"].append({"season_number": 2, "episode_count": 2})
        original = self.tmdb
        with patch.object(bridge, "tmdb_get", side_effect=lambda path, **kw:
                          second if path.endswith("/season/2") else original(path, **kw)):
            self.links = ["a" * 40, "b" * 40, "c" * 40]
            files2 = [{**f, "path": f["path"].replace("S01", "S02")} for f in self.files]
            season2links = ["d" * 40, "e" * 40, "f" * 40]
            self.file_sets.update({h: files2 for h in season2links})
            self.search.side_effect = lambda query, *a, **kw: season2links if "S02" in query else self.links
            job = bridge.enqueue_job("tv", "Show", seasons=[1, 2], external_id=77)
            bridge.job_tick()
        state = self.state(job)
        self.assertEqual(len(self.visible()), 2)
        self.assertEqual(len(state["attemptFinalists"]), 3)
        self.assertLessEqual(state["attemptShortlisted"], 8)
        self.assertIn("finalists (3)", self.read(job)["lastError"])
        self.assertEqual(state["seasons"]["1"]["journal"]["phase"], "committed")
        self.assertNotIn("journal", state["seasons"]["2"])

    def test_cached_and_waiting_sources_do_not_consume_expensive_finalists(self):
        bridge.STRICT_SETTINGS["seasonOrder"] = "rotating"
        second = copy.deepcopy(self.episodes)
        second["season_number"] = 2
        for episode in second["episodes"]:
            episode["season_number"] = 2
            episode["id"] += 100
        self.details["seasons"].append({"season_number": 2, "episode_count": 2})
        original = self.tmdb
        self.links = ["a" * 40, "b" * 40, "c" * 40]
        second_links = ["d" * 40, "e" * 40, "f" * 40]
        files2 = [{**f, "path": f["path"].replace("S01", "S02")} for f in self.files]
        self.file_sets.update({h: files2 for h in second_links})
        self.search.side_effect = lambda query, *a, **kw: second_links if "S02" in query else self.links
        self.cache_unknown = {(h, number) for h in self.links for number in (1, 2)}
        self.full = {(h, n) for h in second_links for n in (1, 2)}
        def multi_season_index(*args, **kwargs):
            result = self.index(*args, **kwargs)
            for item in result["Items"]:
                number = 100 * item["ParentIndexNumber"] + item["IndexNumber"]
                item.update(Id=f"item-{number}", ProviderIds={"Tmdb": str(number)})
            return result

        self.patch(bridge, "_jf_media_page", side_effect=multi_season_index)
        with patch.object(bridge, "tmdb_get", side_effect=lambda path, **kw:
                          second if path.endswith("/season/2") else original(path, **kw)):
            job = bridge.enqueue_job("tv", "Show", seasons=[1, 2], external_id=77)
            bridge.job_tick()
            state = self.state(job)
            self.assertEqual(len(self.visible()), 2)
            self.assertEqual(state["seasons"]["2"]["journal"]["phase"], "committed")
            self.assertEqual(state["attemptFinalists"], [])
            self.assertEqual(state["attemptStabilityFinalists"], [])
            self.assertEqual(self.probes, [])
            self.assertEqual(len(self.warms), bridge.STRICT_SETTINGS["warmSources"])
            self.assertEqual(len(set(self.warms)), len(self.warms))
            self.assertLessEqual(set(self.warms), self.cache_unknown)
            self.cache_unknown.clear()
            self.full.update((h, n) for h in self.links for n in (1, 2))
            self.retry(job)
            bridge.job_tick()
        self.assertEqual(self.read(job)["status"], "fulfilled")
        self.assertEqual(len(self.visible()), 4)
        self.assertEqual(self.probes, [])

    def specials_metadata(self, runtime=45, listed=1):
        self.details["seasons"].insert(0, {"season_number": 0, "episode_count": listed,
                                           "air_date": "2020-01-01"})
        specials = {"season_number": 0, "episodes": [
            {"id": 900, "season_number": 0, "episode_number": 1,
             "air_date": "2020-01-01", "runtime": runtime}]}
        self.specials = specials
        original = self.tmdb
        self.patch(bridge, "tmdb_get", side_effect=lambda path, **kw:
                   copy.deepcopy(specials) if path == "/tv/7/season/0" else original(path, **kw))
        queries = []

        def search(query, *args, **kwargs):
            queries.append(query)
            return [] if re.search(r"(?i)S00|Season 0*0\b", query) else self.links
        self.search.side_effect = search
        return queries

    def test_unfindable_specials_never_hold_a_request_with_regular_seasons(self):
        queries = self.specials_metadata()
        specials = lambda: [q for q in queries if re.search(r"(?i)S00|Season 0*0\b", q)]
        self.fail_sources.add((self.links[0], 2))
        job = bridge.enqueue_job("tv", "Show", seasons=[0, 1], external_id=77)
        bridge.job_tick()
        self.assertEqual(self.visible(), [])
        self.assertEqual(specials(), [], "specials must not compete with an unfinished season")
        self.fail_sources.clear()
        for _ in range(2):
            self.retry(job)
            bridge.job_tick()
            self.assertEqual(len(self.visible()), 2)
            self.assertEqual(self.read(job)["status"], "deferred", "specials retry within their grace")
        self.assertEqual(self.state(job)["seasons"]["1"]["journal"]["phase"], "committed")
        attempted = len(specials())
        self.assertGreater(attempted, 0)
        self.patch(strict, "OPTIONAL_SEASON_GRACE_SECONDS", 0)
        for _ in range(2):
            self.retry(job)
            bridge.job_tick()
            self.assertEqual(self.read(job)["status"], "fulfilled")
        self.assertEqual(self.state(job)["optionalSeasonsSkipped"], ["0"])
        self.assertEqual(len(specials()), attempted, "expired specials are not searched again")

    def test_specials_only_request_stays_strict(self):
        self.specials_metadata()
        self.patch(strict, "OPTIONAL_SEASON_GRACE_SECONDS", 0)
        job = bridge.enqueue_job("tv", "Show", seasons=[0], external_id=77)
        for _ in range(3):
            self.retry(job)
            bridge.job_tick()
        self.assertEqual(self.read(job)["status"], "deferred")
        self.assertEqual(self.visible(), [])

    def test_specials_stay_strict_when_every_regular_season_is_absent(self):
        self.specials_metadata()
        self.patch(strict, "OPTIONAL_SEASON_GRACE_SECONDS", 0)
        job = bridge.enqueue_job("tv", "Show", seasons=[0, 5], external_id=77)
        for _ in range(3):
            self.retry(job)
            bridge.job_tick()
        self.assertEqual(self.read(job)["status"], "deferred")
        self.assertIn("season 0", self.read(job)["lastError"])

    def test_newly_aired_specials_get_a_fresh_window_after_an_expired_one(self):
        queries = self.specials_metadata()
        specials = lambda: [q for q in queries if re.search(r"(?i)S00|Season 0*0\b", q)]
        job = bridge.enqueue_job("tv", "Show", seasons=[0, 1], external_id=77)
        bridge.job_tick()
        self.assertEqual(self.read(job)["status"], "deferred")
        path = os.path.join(self.library, ".strmbridge", "pipeline", job["id"] + ".json")
        state = strict.read_json(path)
        state["optionalSince"]["0"]["at"] -= strict.OPTIONAL_SEASON_GRACE_SECONDS + 1
        strict.atomic_json(path, state)
        self.retry(job)
        bridge.job_tick()
        self.assertEqual(self.read(job)["status"], "fulfilled")
        attempted = len(specials())
        self.specials["episodes"].append({"id": 901, "season_number": 0, "episode_number": 2,
                                          "air_date": "2020-02-01", "runtime": 45})
        self.details["seasons"][0]["episode_count"] = 2
        self.retry(job)
        bridge.job_tick()
        self.assertGreater(len(specials()), attempted)
        self.assertEqual(self.read(job)["status"], "deferred")

    def test_specials_only_seerr_request_does_not_reopen_a_job_that_skipped_them(self):
        self.specials_metadata()
        self.patch(strict, "OPTIONAL_SEASON_GRACE_SECONDS", 0)
        job = bridge.enqueue_job("tv", "Show", seasons=[0, 1], external_id=77)
        bridge.job_tick()
        self.assertEqual(self.read(job)["status"], "fulfilled")
        self.requests = [{"status": 2, "media": {"id": 9, "tmdbId": 7, "tvdbId": 77,
                                                "mediaType": "tv", "status": 3},
                          "seasons": [{"seasonNumber": 0, "status": 2}]}]
        bridge.reconcile_seerr_availability()
        self.assertFalse(self.posts.call_args.args[0].endswith("/9/available"))
        updates = [call.kwargs["data"] for call in self.posts.call_args_list
                   if call.args[0].endswith("/9/available")]
        self.assertTrue(all(update["seasons"] == [{"seasonNumber": 1}] for update in updates))
        self.assertEqual(self.read(job)["status"], "fulfilled")

    def test_job_slots_skip_a_title_already_running_but_run_other_titles(self):
        job = bridge.enqueue_job("tv", "Show", seasons=[1], external_id=77)
        busy = {"kind": "tv", "title": "show", "tmdbId": None}
        with patch.dict(bridge.ACTIVE_JOB_KEYS, {"other": bridge.job_title_keys(busy)}):
            self.assertFalse(bridge.job_tick())
            self.assertEqual(self.read(job)["status"], "queued")
        with patch.dict(bridge.ACTIVE_JOB_KEYS, {"other": {("tv", "title", "unrelated")}}):
            bridge.job_tick()
        self.assertEqual(self.read(job)["status"], "fulfilled")
        self.assertNotIn(job["id"], bridge.ACTIVE_JOB_KEYS)
        self.assertFalse(bridge.MAINTENANCE_LOCK.locked())

    def test_job_title_keys_link_repair_and_request_with_different_names(self):
        request = {"kind": "tv", "title": "Marvel's Show", "externalId": 77}
        repair = {"kind": "tv", "title": "Show (US)", "externalId": 77}
        self.assertTrue(bridge.job_title_keys(request) & bridge.job_title_keys(repair))
        folder = {"kind": "tv", "title": "Other", "targetPath": os.path.join(
            bridge._tv_show_dir("Marvel's Show", None), "Season 01", "x.strm")}
        self.assertTrue(bridge.job_title_keys(request) & bridge.job_title_keys(folder))
        self.assertFalse(bridge.job_title_keys(request) & bridge.job_title_keys(
            {"kind": "tv", "title": "Unrelated", "externalId": 78}))

    def test_specials_metadata_gap_does_not_block_regular_seasons(self):
        self.specials_metadata(listed=2)
        job = bridge.enqueue_job("tv", "Show", seasons=[0, 1], external_id=77)
        bridge.job_tick()
        self.assertIn("episode metadata incomplete", self.state(job)["metadataErrors"]["0"])
        self.assertEqual(self.read(job)["status"], "fulfilled")
        self.assertEqual(len(self.visible()), 2)

    def test_seerr_request_completes_when_only_specials_are_missing(self):
        self.specials_metadata()
        job = self.enqueue()
        bridge.job_tick()
        self.assertEqual(self.read(job)["status"], "fulfilled")
        self.requests = [{"status": 2, "media": {"id": 9, "tmdbId": 7, "tvdbId": 77,
                                                "mediaType": "tv", "status": 3},
                          "seasons": [{"seasonNumber": 0, "status": 2},
                                      {"seasonNumber": 1, "status": 2}]}]
        bridge.reconcile_seerr_availability()
        self.assertTrue(self.posts.call_args.args[0].endswith("/9/available"))
        self.assertEqual(sorted(s["seasonNumber"] for s in self.posts.call_args.kwargs["data"]["seasons"]),
                         [0, 1])
        self.assertEqual(self.read(job)["status"], "fulfilled")

    def test_requested_seasons_absent_from_tmdb_are_ignored_not_blocking(self):
        job = bridge.enqueue_job("tv", "Show", seasons=[0, 1], external_id=77)
        bridge.job_tick()
        state = self.state(job)
        self.assertEqual(len(self.visible()), 2)
        self.assertEqual(state["seasons"]["1"]["journal"]["phase"], "committed")
        self.assertTrue(state["metadataValid"])
        self.assertEqual(state["metadataErrors"], {})
        self.assertEqual(state["ignoredSeasons"], [0])
        self.assertEqual(self.read(job)["status"], "fulfilled")
        self.assertNotIn("0", state["expected"])

    def test_request_with_only_absent_seasons_still_defers(self):
        job = bridge.enqueue_job("tv", "Show", seasons=[0, 5], external_id=77)
        bridge.job_tick()
        self.assertEqual(self.visible(), [])
        self.assertEqual(self.read(job)["status"], "deferred")
        # Specials are best-effort beside regular seasons; season 5 still blocks.
        self.assertIn("season 5 absent", self.read(job)["lastError"])

    def test_invalid_season_metadata_is_isolated_and_reported(self):
        self.details["seasons"].append({"season_number": 2, "episode_count": 1})
        bad = {"season_number": 2, "episodes": [
            {"id": 301, "season_number": 2, "episode_number": 0,
             "air_date": "2020-01-01", "runtime": 45}]}
        original = self.tmdb
        with patch.object(bridge, "tmdb_get", side_effect=lambda path, **kw:
                          bad if path.endswith("/season/2") else original(path, **kw)):
            job = bridge.enqueue_job("tv", "Show", seasons=[2, 1], external_id=77)
            bridge.job_tick()
        self.assertEqual(len(self.visible()), 2)
        self.assertIn("duplicate/ambiguous episode identities", self.state(job)["metadataErrors"]["2"])
        self.assertEqual(self.read(job)["status"], "deferred")

    def test_exhausted_first_season_shortlist_rotates_to_later_season_after_restart(self):
        bridge.STRICT_SETTINGS["seasonOrder"] = "rotating"
        second = copy.deepcopy(self.episodes)
        second["season_number"] = 2
        for episode in second["episodes"]:
            episode["season_number"] = 2
            episode["id"] += 100
        self.details["seasons"].append({"season_number": 2, "episode_count": 2})
        original_tmdb = self.tmdb
        original_index = self.index
        bad = [f"{n:040x}" for n in range(1, 9)]
        good = "b" * 40
        self.search.side_effect = lambda query, *args, **kwargs: bad if "S01" in query else [good]
        self.add.side_effect = lambda link: None if link in bad else link
        self.file_sets[good] = [{**file, "path": file["path"].replace("S01", "S02")} for file in self.files]

        def index(*args, **kwargs):
            page = original_index(*args, **kwargs)
            for item in page["Items"]:
                if item["ParentIndexNumber"] == 2:
                    item["ProviderIds"]["Tmdb"] = str(200 + item["IndexNumber"])
            return page

        with patch.object(bridge, "tmdb_get", side_effect=lambda path, **kwargs:
                          second if path.endswith("/season/2") else original_tmdb(path, **kwargs)), \
                patch.object(bridge, "_jf_media_page", side_effect=index):
            job = bridge.enqueue_job("tv", "Show", seasons=[1, 2], external_id=77)
            job.update(attempts=100, failureStreak=100)
            bridge._write_job(job)
            bridge.job_tick()
            self.assertEqual(self.state(job)["attemptShortlisted"], 8)
            self.assertEqual(self.state(job)["nextSeason"], "2")
            self.assertEqual(self.read(job)["failureClass"], "attempt-yield")
            self.assertLess(self.read(job)["nextAttempt"] - strict.time.time(), 331)
            self.assertGreater(self.read(job)["nextAttempt"] - strict.time.time(), 260)
            self.assertEqual([c.args[0] for c in self.search.call_args_list], ["Show S01"])
            self.assertEqual(self.visible(), [])
            self.retry(job)
            self.search.reset_mock()
            bridge.job_tick()
        state = self.state(job)
        self.assertEqual(self.search.call_args_list[0].args[0], "Show S02")
        self.assertEqual(state["seasons"]["2"]["journal"]["phase"], "committed")
        self.assertEqual(state["nextSeason"], "1")
        self.assertLessEqual(state["attemptShortlisted"], 8)
        self.assertLessEqual(len(state["attemptFinalists"]), 3)
        self.assertEqual(len(self.visible()), 2)
        self.assertEqual(self.read(job)["status"], "deferred")

    def ordered_seasons(self):
        bridge.STRICT_SETTINGS["seasonOrder"] = "earliest"
        second = copy.deepcopy(self.episodes)
        second["season_number"] = 2
        for episode in second["episodes"]:
            episode["season_number"] = 2
            episode["id"] += 100
        self.details["seasons"].append({"season_number": 2, "episode_count": 2})
        original_tmdb, original_index = self.tmdb, self.index
        self.patch(bridge, "tmdb_get", side_effect=lambda path, **kwargs:
                   second if path.endswith("/season/2") else original_tmdb(path, **kwargs))

        def index(*args, **kwargs):
            page = original_index(*args, **kwargs)
            for item in page["Items"]:
                if item["ParentIndexNumber"] == 2:
                    item["ProviderIds"]["Tmdb"] = str(200 + item["IndexNumber"])
            return page

        self.patch(bridge, "_jf_media_page", side_effect=index)
        good = "b" * 40
        self.file_sets[good] = [{**file, "path": file["path"].replace("S01", "S02")} for file in self.files]
        self.search.side_effect = lambda query, *args, **kwargs: [good] if "S02" in query else self.links

    def test_earliest_season_blocks_later_publication_across_retries(self):
        self.ordered_seasons()
        self.add.side_effect = lambda link: None if link == self.links[0] else link
        job = bridge.enqueue_job("tv", "Show", seasons=[2, 1], external_id=77)
        for _ in range(2):
            self.retry(job)
            bridge.job_tick()
            self.assertEqual(self.visible(), [])
            self.assertEqual(self.state(job)["attemptSeasonOrder"], ["1", "2"])
            self.assertEqual(self.state(job)["nextSeason"], "1")
        self.assertFalse(any("S02" in call.args[0] for call in self.search.call_args_list))
        self.assertEqual(self.state(job)["heldSeasons"], [2])

    def test_earliest_season_releases_later_season_after_first_is_ready(self):
        self.ordered_seasons()
        job = bridge.enqueue_job("tv", "Show", seasons=[2, 1], external_id=77)
        bridge.job_tick()
        self.assertEqual(len(self.visible()), 4)
        self.assertEqual(self.read(job)["status"], "fulfilled")
        self.assertEqual(self.state(job)["heldSeasons"], [])
        self.assertEqual([call.args[0] for call in self.search.call_args_list], ["Show S01", "Show S02"])

    def test_earliest_season_does_not_require_unrequested_seasons(self):
        self.ordered_seasons()
        job = bridge.enqueue_job("tv", "Show", seasons=[2], external_id=77)
        bridge.job_tick()
        self.assertEqual(len(self.visible()), 2)
        self.assertEqual(self.read(job)["status"], "fulfilled")
        self.assertEqual([call.args[0] for call in self.search.call_args_list], ["Show S02"])

    def test_earliest_season_metadata_failure_holds_later_seasons(self):
        self.ordered_seasons()
        original = bridge.tmdb_get.side_effect
        bridge.tmdb_get.side_effect = lambda path, **kwargs: None if path.endswith("/season/1") else original(path, **kwargs)
        job = bridge.enqueue_job("tv", "Show", seasons=[1, 2], external_id=77)
        bridge.job_tick()
        self.assertEqual(self.visible(), [])
        self.assertEqual(self.state(job)["publicationBlockedBySeason"], 1)
        self.assertEqual(self.state(job)["heldSeasons"], [2])
        self.search.assert_not_called()

    def test_earliest_season_does_not_withdraw_already_visible_later_seasons(self):
        self.ordered_seasons()
        show = os.path.join(bridge.SPOOF_ROOT_TV, "Show", "Season 02")
        os.makedirs(show)
        path = os.path.join(show, "Show S02E01.strm")
        with open(path, "w") as handle:
            handle.write("http://existing/playable\n")
        self.add.return_value = None
        self.add.side_effect = None
        job = bridge.enqueue_job("tv", "Show", seasons=[1, 2], external_id=77)
        bridge.job_tick()
        with open(path) as handle:
            self.assertEqual(handle.read(), "http://existing/playable\n")
        self.assertEqual(self.state(job)["heldSeasons"], [2])

    def test_season_rotation_keeps_genuinely_advancing_partial_proofs_in_focus(self):
        bridge.STRICT_SETTINGS["seasonOrder"] = "rotating"
        second = copy.deepcopy(self.episodes)
        second["season_number"] = 2
        for episode in second["episodes"]:
            episode["season_number"] = 2
            episode["id"] += 100
        self.details["seasons"].append({"season_number": 2, "episode_count": 2})
        bridge.STRICT_SETTINGS["bytes"] = 128 * 1024
        original = self.tmdb
        good = "b" * 40
        self.search.side_effect = lambda query, *args, **kwargs: [good] if "S02" in query else self.links
        self.file_sets[good] = [{**file, "path": file["path"].replace("S01", "S02")} for file in self.files]
        with patch.object(bridge, "tmdb_get", side_effect=lambda path, **kwargs:
                          second if path.endswith("/season/2") else original(path, **kwargs)):
            job = bridge.enqueue_job("tv", "Show", seasons=[1, 2], external_id=77)
            for _ in range(3):
                self.retry(job)
                bridge.job_tick()
                self.assertEqual(self.state(job)["nextSeason"], "1")
            self.retry(job)
            bridge.job_tick()
        self.assertEqual(self.state(job)["seasons"]["1"]["journal"]["phase"], "committed")
        self.assertEqual(self.state(job)["nextSeason"], "2")
        self.assertEqual(len(self.visible()), 2)

    def test_cache_only_full_coverage_vs_origin_required(self):
        self.full = {(self.links[0], 1), (self.links[0], 2)}
        job = self.enqueue()
        bridge.job_tick()
        self.assertEqual(self.read(job)["status"], "fulfilled")
        self.assertEqual(self.probes, [])
        self.assertTrue(all(r["fullCache"] for r in self.state(job)["evidence"].values()))

    def test_202_is_unknown_not_full_cache_and_warm_is_bounded(self):
        self.cache_unknown = {(self.links[0], number) for number in (1, 2)}
        job = self.enqueue()
        bridge.job_tick()
        self.assertEqual(self.visible(), [])
        self.assertEqual(sorted(self.warms), sorted(self.cache_unknown))
        self.assertEqual(self.probes, [])
        warms = [call.args[0] for call in self.opened.call_args_list
                 if call.args[0].get_header("X-strm-warm") == "maintenance"]
        self.assertEqual({warm.get_header("X-strm-warm-class") for warm in warms}, {"request"})
        self.retry(job)
        bridge.job_tick()
        self.assertEqual(len(self.warms), 2, "cooling sources are not resubmitted")

    def test_background_repair_does_not_claim_request_preparation_lane(self):
        self.cache_unknown = {(self.links[0], 1)}
        job = bridge.enqueue_job("tv", "Show", seasons=[1], external_id=77,
                                 target_path=os.path.join(self.library, "TV", "Show", "Season 01"),
                                 priority=100)
        bridge.job_tick(allow_repairs=True)
        warms = [call.args[0] for call in self.opened.call_args_list
                 if call.args[0].get_header("X-strm-warm") == "maintenance"]
        self.assertEqual(len(warms), 1)
        self.assertIsNone(warms[0].get_header("X-strm-warm-class"))

    def test_full_request_lane_honors_retry_after_without_blocking_repair(self):
        self.cache_unknown = {(self.links[0], number) for number in (1, 2)}
        original = self.open
        rejected = []

        def full_queue(request, timeout):
            if request.get_header("X-strm-warm-class") == "request":
                rejected.append(request)
                raise HTTPError(request.full_url, 503, "full", {"Retry-After": "30"}, None)
            return original(request, timeout)

        self.opened.side_effect = full_queue
        job = self.enqueue()
        with patch.dict(strict.WARM_RETRY_UNTIL, {}, clear=True):
            bridge.job_tick()
            self.assertEqual(len(rejected), 1)
            self.assertNotIn("nextWarm", self.state(job))
            self.assertEqual(self.visible(), [])
            self.opened.side_effect = original
            self.retry(job)
            bridge.job_tick()
            self.assertEqual(self.warms, [])
            current = self.read(job)
            current["priority"] = 100
            bridge._write_job(current)
            self.retry(current)
            bridge.job_tick()
            self.assertEqual(sorted(self.warms), sorted(self.cache_unknown))

    def test_full_warm_queue_does_not_advance_episode_or_start_cooldown(self):
        self.cache_unknown = {(self.links[0], 1)}
        original = self.open
        def full_queue(request, timeout):
            if request.get_header("X-strm-warm") == "maintenance":
                raise HTTPError(request.full_url, 503, "queue full", {}, None)
            return original(request, timeout)
        self.opened.side_effect = full_queue
        job = self.enqueue()
        bridge.job_tick()
        state = self.state(job)
        self.assertNotIn("lastWarmRevision", state)
        self.assertNotIn("nextWarm", state)
        self.assertEqual(state.get("warmRevisions", []), [])
        self.assertEqual(self.read(job)["failureClass"], "cache-preparation")
        self.opened.side_effect = original
        self.retry(job)
        bridge.job_tick()
        self.assertEqual(len(self.warms), 1)
        self.assertEqual(self.warms[0], (self.links[0], 1))

    def warm_lanes(self, finish_soon):
        self.cache_unknown = {(link, number) for link in self.links for number in (1, 2)}
        original, lanes = self.open, set()

        def record(request, timeout):
            if request.get_header("X-strm-warm") == "maintenance":
                lanes.add(request.get_header("X-strm-warm-class"))
            return original(request, timeout)

        self.opened.side_effect = record
        self.enqueue()
        with patch.object(strict, "FINISH_SOON_EPISODES", finish_soon):
            bridge.job_tick()
        return lanes

    def test_season_close_to_showing_is_prepared_in_the_request_lane(self):
        self.assertEqual(self.warm_lanes(finish_soon=2), {"request"})

    def test_season_far_from_showing_is_prepared_in_the_later_lane(self):
        self.assertEqual(self.warm_lanes(finish_soon=1), {"later"})

    def test_far_from_done_counts_missing_copies_specials_and_shown_seasons(self):
        def far(season, episodes, sourced, admitted=()):
            pipeline = strict.Pipeline.__new__(strict.Pipeline)
            pipeline.b = bridge
            pipeline.job = {"title": "Library Show", "year": 2020}
            pipeline.library_seasons = {}
            pipeline.state = {
                "expected": {season: {str(n): {"season": int(season), "number": n}
                                      for n in range(episodes)}},
                "admitted": {str(n): {} for n in admitted},
                "seasons": {season: {"candidates": [
                    {"sources": {str(n): {"revision": str(n)} for n in range(sourced)}}]}},
            }
            return pipeline.far_from_done({"season": int(season)})

        self.assertFalse(far("1", 10, 10))
        self.assertFalse(far("1", 10, 8))
        self.assertTrue(far("1", 10, 7))
        self.assertTrue(far("1", 2, 1))
        self.assertTrue(far("1", 16, 16))
        self.assertFalse(far("1", 16, 16, admitted=[0]))
        self.assertTrue(far("0", 1, 1))
        folder = os.path.join(bridge._tv_show_dir("Library Show", 2020), "Season 01")
        os.makedirs(folder)
        for number in range(2):
            self.assertFalse(far("1", 2, 2))
            with open(os.path.join(folder, f"Library Show S01E{number:02d}.strm"), "w") as file:
                file.write("http://example/stream")
        self.assertTrue(far("1", 2, 2))
        self.assertFalse(far("1", 3, 3))

    def test_resting_torrent_yields_to_other_copies_and_is_dropped_after_repeated_silence(self):
        self.links = ["a" * 40, "b" * 40]
        for silences, dropped in (("1", False), ("3", True)):
            with self.subTest(silences=silences):
                self.cache_unknown = {(link, number) for link in self.links for number in (1, 2)}
                original, asked = self.open, []

                def resting(request, timeout):
                    if (request.get_header("X-strm-warm") == "maintenance"
                            and self.links[0] in request.full_url):
                        asked.append(request)
                        return Response(202, {"X-STRM-Warm": "resting", "Retry-After": "180",
                                              "X-STRM-Source-Silences": silences})
                    return original(request, timeout)

                self.opened.side_effect = resting
                job = self.enqueue()
                self.retry(job)
                bridge.job_tick()
                state = self.state(job)
                self.assertTrue(asked)
                self.assertTrue(self.warms)
                self.assertNotIn(self.links[0], {link for link, _ in self.warms})
                failed = {item["hash"] for item in state["preparationFailures"].values()}
                self.assertEqual(failed, {self.links[0]} if dropped else set())

    def test_warming_yields_on_disk_reserve_and_incompatible_gateway(self):
        self.cold = {(self.links[0], 1)}
        job = self.enqueue()
        with patch.object(bridge, "JF_METADATA_MIN_FREE_BYTES", 10 ** 30):
            bridge.job_tick()
        self.assertEqual(self.warms, [])
        self.assertIn("disk reserve", self.read(job)["lastError"])
        self.assertEqual(self.read(job)["failureClass"], "dependency-unavailable")
        candidates = self.state(job)["seasons"]["1"]["candidates"]
        discovered = self.state(job)["seasons"]["1"]["discovered"]
        self.assertEqual(len(candidates), 1)
        self.assertGreater(discovered, 0)
        self.assertLessEqual(self.read(job)["nextAttempt"] - strict.time.time(), 330)
        self.retry(job)
        with patch.object(bridge, "gateway_metadata_available", return_value=False):
            bridge.job_tick()
        self.assertEqual(self.warms, [])
        self.assertIn("bounded maintenance", self.read(job)["lastError"])
        self.assertEqual(self.read(job)["failureClass"], "dependency-unavailable")
        self.assertEqual(self.state(job)["seasons"]["1"]["candidates"], candidates)
        self.assertEqual(self.state(job)["seasons"]["1"]["discovered"], discovered)
        self.assertEqual(self.probes, [])
        self.retry(job)
        bridge.job_tick()
        self.assertEqual(len(self.warms), 1)
        self.search.assert_called_once()

    def test_disk_pressure_preserves_partial_release_sources_until_recovery(self):
        self.links = ["a" * 40, "b" * 40]
        self.file_sets = {h: [self.files[n]] for n, h in enumerate(self.links)}
        self.cold = {(h, n) for n, h in enumerate(self.links, 1)}
        job = self.enqueue()
        with patch.object(bridge, "JF_METADATA_MIN_FREE_BYTES", 10 ** 30):
            bridge.job_tick()
        self.assertEqual(self.read(job)["failureClass"], "dependency-unavailable")
        self.assertEqual(len(self.state(job)["seasons"]["1"]["candidates"]), 2)
        self.assertEqual(self.warms, [])
        self.assertEqual(self.visible(), [])
        self.cold.clear()
        self.retry(job)
        bridge.job_tick()
        self.assertEqual(self.read(job)["status"], "fulfilled")
        self.search.assert_called_once()

    def test_fast_burst_alone_is_not_sustained_evidence(self):
        self.delays[self.links[0]] = 0
        job = self.enqueue()
        bridge.job_tick()
        self.assertEqual(self.visible(), [])
        self.assertIn("burst is not measurable", self.read(job)["lastError"])

    def test_shadow_stages_outside_watches_but_publishes_nothing(self):
        bridge.STRICT_TV_MODE = "shadow"
        job = self.enqueue()
        bridge.job_tick()
        self.assertEqual(self.visible(), [])
        self.assertEqual(self.state(job)["seasons"]["1"]["journal"]["phase"], "prepared")
        self.assertIn("shadow", self.read(job)["lastError"])
        bridge.STRICT_TV_CANARY_IDS.add(job["id"])
        self.retry(job)
        bridge.job_tick()
        self.assertEqual(self.read(job)["status"], "fulfilled")

    def test_watched_ancestor_and_cross_device_staging_are_rejected(self):
        job = self.enqueue()
        self.watches.append("/media")
        bridge.job_tick()
        self.assertIn("watches staging", self.read(job)["lastError"])
        self.assertEqual(self.probes, [])
        self.watches.remove("/media")
        actual = os.stat

        def stat(path, *args, **kwargs):
            result = actual(path, *args, **kwargs)
            if path == self.stage:
                values = list(result)
                values[2] += 1
                return os.stat_result(values)
            return result
        self.retry(job)
        with patch.object(strict.os, "stat", side_effect=stat):
            bridge.job_tick()
        self.assertIn("share a filesystem", self.read(job)["lastError"])

    def test_same_device_separate_mount_boundary_is_rejected(self):
        job = self.enqueue()
        with patch.object(strict, "mount_id", side_effect=lambda path:
                          2 if path == self.stage else 1):
            bridge.job_tick()
        self.assertEqual(self.visible(), [])
        self.assertEqual(self.probes, [])
        self.assertIn("EXDEV", self.read(job)["lastError"])

    def test_existing_mount_staging_requires_disjoint_live_watches_and_correct_translation(self):
        job = self.enqueue()
        self.assertEqual(os.stat(self.stage).st_dev, os.stat(self.library).st_dev)
        self.assertTrue(strict.contained(self.stage, self.library))
        for watched in ("/media/stream-files", "/media/stream-files/_staging/a-job"):
            with self.subTest(watched=watched):
                self.watches.append(watched)
                self.retry(job)
                bridge.job_tick()
                self.assertIn("watches staging", self.read(job)["lastError"])
                self.watches.remove(watched)
        with patch.object(bridge, "JF_STAGING_ROOT", "/media/not-the-stage"):
            self.retry(job)
            bridge.job_tick()
            self.assertIn("translation", self.read(job)["lastError"])
        self.retry(job)
        bridge.job_tick()
        self.assertEqual(self.read(job)["status"], "fulfilled")
        self.assertEqual(self.state(job)["stagingRoot"], self.stage)

    def test_unpublished_staging_is_not_a_live_torrent_reference_after_cancellation(self):
        bridge.STRICT_TV_MODE = "shadow"
        job = self.enqueue()
        bridge.job_tick()
        self.assertIn(self.links[0], bridge.referenced_torrent_hashes())
        current = self.read(job)
        current["status"] = "cancelled"
        bridge._write_job(current)
        self.assertNotIn(self.links[0], bridge.referenced_torrent_hashes())

    def cleanup_fixture(self):
        self.patch(bridge, "ACTIVE_TORRENT_HASHES", {})
        self.patch(bridge, "foreground_jobs_pending", return_value=False)
        self.patch(bridge, "http_get", return_value=(b'{"maintenanceQueued":0}', 200))
        torrent = {"hash": self.links[0], "category": bridge.TORR_MANAGED_CATEGORY,
                   "timestamp": strict.time.time() - bridge.TORR_ORPHAN_GRACE_SECONDS - 100}
        actions = []

        def post(url, data, **kwargs):
            actions.append(data["action"])
            return json.dumps([torrent] if data["action"] == "list" else torrent).encode(), 200
        self.posts.side_effect = post

        def catalog():
            raw, _ = bridge.http_post(bridge.TORR + "/torrents", data={"action": "list"},
                                     timeout=bridge.torrent_control_timeout(15))
            bridge.torrent_control_timeout(15)
            return json.loads(raw)

        self.patch(bridge, "torrserver_list", side_effect=catalog)
        return actions, post

    def test_cleanup_protects_zero_discovered_and_expired_proofs_after_restart(self):
        actions, _ = self.cleanup_fixture()
        job = self.enqueue()
        source = strict.source_record(bridge, self.links[0], self.files[0],
                                      {"id": 101, "season": 1, "number": 1, "runtime": 2700})
        state = {"updated": 1, "lastWarmRevision": source["revision"],
                 "warmRevisions": [source["revision"]], "evidence": {},
                 "seasons": {"2": {"discovered": 0,
                                   "candidates": [{"hash": self.links[0], "sources": {"episode": source}}]}}}
        path = os.path.join(os.path.dirname(bridge.JOBS_DIR), "pipeline", job["id"] + ".json")
        strict.atomic_json(path, state)
        self.assertEqual(self.visible(), [])
        bridge.cleanup_torrserver_orphans()
        self.assertNotIn("rem", actions)
        self.assertEqual(bridge.ACTIVE_TORRENT_HASHES, {})
        # Source lifetime is not a readiness receipt or validation milestone.
        self.assertEqual(strict.progress_milestones(state, bridge), [f"warm:{source['revision']}"])
        self.assertFalse(strict.state_receipt(source, state, bridge))
        # Retiring the actual candidate stops protection; history alone does not.
        state["seasons"]["2"]["candidates"] = []
        strict.atomic_json(path, state)
        bridge.cleanup_torrserver_orphans()
        self.assertEqual(actions.count("rem"), 1)

    def test_saved_torrents_are_pruned_only_when_old_unused_and_nobody_watches(self):
        actions, _ = self.cleanup_fixture()
        now = strict.time.time()
        old = now - bridge.TORR_SAVED_RETENTION_SECONDS - 100
        managed = bridge.TORR_MANAGED_CATEGORY
        items = [("a", managed, old), ("b", managed, now), ("c", "movie", old), ("d", managed, old),
                 ("e", managed, old), ("f", managed, 0)]
        bridge.torrserver_list.side_effect = lambda **_: [
            {"hash": letter * 40, "category": category, "timestamp": stamp}
            for letter, category, stamp in items]
        self.patch(bridge, "referenced_torrent_hashes", return_value={"d" * 40})
        self.patch(bridge, "ACTIVE_TORRENT_HASHES", {"e" * 40: 1})
        # Waiting requests or a gateway that is preparing files must not stop this clean-up.
        self.patch(bridge, "foreground_jobs_pending", return_value=True)
        bridge.http_get.return_value = (b'{"maintenanceQueued":9}', 200)
        with patch.object(bridge, "playback_active", return_value=True):
            self.assertIsNone(bridge.prune_saved_torrents())
        with patch.object(bridge, "playback_active", return_value=False):
            self.assertEqual(bridge.prune_saved_torrents(), 1)
            self.assertEqual(self.posts.call_args.kwargs["data"], {"action": "rem", "hash": "a" * 40})
            # An unreadable library must never look like an unused one.
            with patch.object(bridge, "referenced_torrent_hashes", return_value=set()):
                self.assertEqual(bridge.prune_saved_torrents(), 0)
            items[:] = [(letter, managed, old) for letter in "0123456789abc"]
            with patch.object(bridge, "referenced_torrent_hashes",
                              side_effect=[{"d" * 40}, {"d" * 40, "a" * 40, "b" * 40}]):
                self.assertEqual(bridge.prune_saved_torrents(), 11)
        self.assertEqual(actions, ["rem"] * 12)

    def test_cleanup_preserves_prepared_journal_until_cancelled(self):
        actions, _ = self.cleanup_fixture()
        job = self.enqueue()
        path = os.path.join(os.path.dirname(bridge.JOBS_DIR), "pipeline", job["id"] + ".json")
        strict.atomic_json(path, {"seasons": {"1": {
            "discovered": 0, "candidates": [], "journal": {
                "phase": "prepared", "entries": {"episode": {"source": {"hash": self.links[0]}}}}}}})
        bridge.cleanup_torrserver_orphans()
        self.assertNotIn("rem", actions)
        job["status"] = "cancelled"
        bridge._write_job(job)
        bridge.cleanup_torrserver_orphans()
        self.assertEqual(actions.count("rem"), 1)

    def test_cancelled_or_retired_warm_leases_expire_only_with_idle_gateway(self):
        actions, _ = self.cleanup_fixture()
        job = self.enqueue()
        job["status"] = "cancelled"
        bridge._write_job(job)
        path = os.path.join(os.path.dirname(bridge.JOBS_DIR), "pipeline", job["id"] + ".json")
        strict.atomic_json(path, {"warmLeases": {self.links[0]: strict.time.time() + 300}})
        bridge.cleanup_torrserver_orphans()
        self.assertNotIn("rem", actions)
        strict.atomic_json(path, {"warmLeases": {self.links[0]: 1}})
        for health in ({"maintenanceQueued": 1}, {"maintenanceQueued": 0, "maintenanceActive": True},
                       {}, {"maintenanceQueued": False}):
            with self.subTest(health=health), patch.object(
                    bridge, "http_get", return_value=(json.dumps(health).encode(), 200)):
                bridge.cleanup_torrserver_orphans()
                self.assertNotIn("rem", actions)
        bridge.cleanup_torrserver_orphans()
        self.assertEqual(actions.count("rem"), 1)

    def test_cache_pins_keep_only_recently_checked_or_publishing_files(self):
        job = self.enqueue()
        path = os.path.join(os.path.dirname(bridge.JOBS_DIR), "pipeline", job["id"] + ".json")
        now = strict.time.time()
        source = lambda letter, index: {"hash": letter * 40, "index": index, "revision": letter + str(index)}
        state = {
            "warmLeases": {"d" * 40: now + 300, "e" * 40: now - 1},
            "evidence": {"a1": {"expires": now - 86400}, "a2": {"expires": now - 4 * 86400}},
            "seasons": {"1": {
                "candidates": [{"sources": {"1": source("a", 1), "2": source("a", 2), "3": source("b", 1)}}],
                "journal": {"phase": "publishing", "entries": {"1": {"source": source("c", 5)}}},
            }, "2": {"candidateOwnership": "retired", "candidates": [{"sources": {"1": source("b", 2)}}]}},
        }
        state["evidence"]["b2"] = {"expires": now + 86400}
        strict.atomic_json(path, state)
        with patch.dict(bridge.ACTIVE_TORRENT_HASHES, {"f" * 40: 1}):
            hashes, keys = bridge.cache_pins()
        self.assertEqual(hashes, {"d" * 40, "f" * 40})
        self.assertEqual(keys, {"a" * 40 + "-1", "c" * 40 + "-5"})

    def test_real_worker_persists_warm_lifetime_before_retirement_and_cancellation(self):
        self.cache_unknown.update((self.links[0], number) for number in (1, 2))
        job = self.enqueue()
        bridge.job_tick()
        state = self.state(job)
        self.assertEqual(sorted(self.warms), [(self.links[0], 1), (self.links[0], 2)])
        self.assertGreater(state["warmLeases"][self.links[0]], strict.time.time())
        self.assertEqual(state["evidence"], {})
        state["seasons"] = {}
        strict.atomic_json(os.path.join(os.path.dirname(bridge.JOBS_DIR), "pipeline", job["id"] + ".json"),
                           state)
        current = self.read(job)
        current["status"] = "cancelled"
        bridge._write_job(current)
        actions, _ = self.cleanup_fixture()
        self.assertEqual(bridge.ACTIVE_TORRENT_HASHES, {})
        bridge.cleanup_torrserver_orphans()
        self.assertNotIn("rem", actions)

    def test_cleanup_rechecks_new_active_and_published_references_after_snapshot(self):
        for phase, registration in (("list", "active"), ("get", "active"), ("get", "published")):
            with self.subTest(phase=phase, registration=registration):
                actions, post = self.cleanup_fixture()
                def raced(url, data, **kwargs):
                    result = post(url, data, **kwargs)
                    if data["action"] == phase:
                        if registration == "active":
                            bridge.ACTIVE_TORRENT_HASHES[self.links[0]] = 1
                        else:
                            os.makedirs(os.path.join(self.library, "TV"), exist_ok=True)
                            with open(os.path.join(self.library, "TV", "new.strm"), "w") as handle:
                                handle.write(f"http://cache/stream?link={self.links[0]}&index=1")
                    return result
                self.posts.side_effect = raced
                bridge.cleanup_torrserver_orphans()
                self.assertNotIn("rem", actions)

    def test_cleanup_yields_shared_slot_and_rechecks_gateway_before_removal(self):
        actions, _ = self.cleanup_fixture()
        with bridge.MAINTENANCE_LOCK:
            bridge.cleanup_torrserver_orphans()
        self.assertEqual(actions, [])
        with patch.object(bridge, "http_get", side_effect=[
                (b'{"maintenanceQueued":0}', 200), (b'{"maintenanceQueued":1}', 200)]):
            bridge.cleanup_torrserver_orphans()
        self.assertIn("get", actions)
        self.assertNotIn("rem", actions)
        self.playing.return_value = True
        bridge.cleanup_torrserver_orphans()
        self.assertNotIn("rem", actions)

    def test_add_registration_is_atomic_with_orphan_removal(self):
        actions, post = self.cleanup_fixture()
        entered, finish = threading.Event(), threading.Event()
        errors = []

        def blocked_add(url, data, **kwargs):
            if data["action"] == "add":
                entered.set()
                if not finish.wait(3):
                    raise AssertionError("test add was not released")
            return post(url, data, **kwargs)
        self.posts.side_effect = blocked_add

        def add():
            try:
                self.assertEqual(ORIGINAL_TORRSERVER_ADD("test-magnet"), self.links[0])
            except BaseException as error:
                errors.append(error)
        thread = threading.Thread(target=add)
        thread.start()
        try:
            self.assertTrue(entered.wait(3))
            acquired = bridge.TORRENT_LIFECYCLE_LOCK.acquire(blocking=False)
            if acquired:
                bridge.TORRENT_LIFECYCLE_LOCK.release()
            self.assertFalse(acquired, "cleanup must not enter between HTTP add and active registration")
        finally:
            finish.set()
            thread.join(3)
        self.assertFalse(thread.is_alive())
        self.assertEqual(errors, [])
        self.assertEqual(bridge.ACTIVE_TORRENT_HASHES[self.links[0]], 1)
        bridge.cleanup_torrserver_orphans()
        self.assertNotIn("rem", actions)

    def test_committed_worker_retires_losers_even_while_monitoring_future_release(self):
        self.links.append("b" * 40)
        self.delays[self.links[0]] = .04
        self.delays[self.links[1]] = .02
        job = self.enqueue()
        bridge.job_tick()
        self.assertEqual(self.read(job)["status"], "fulfilled")
        self.assertEqual(self.state(job)["seasons"]["1"]["candidateOwnership"], "retired")
        self.assertNotIn(self.links[0], bridge.referenced_torrent_hashes())
        self.assertIn(self.links[1], bridge.referenced_torrent_hashes())
        self.details.update(status="Returning Series", in_production=True)
        self.retry(job)
        bridge.job_tick()
        self.assertEqual(self.read(job)["status"], "awaiting-release")
        self.assertNotIn(self.links[0], bridge.referenced_torrent_hashes())
        actions, _ = self.cleanup_fixture()
        bridge.cleanup_torrserver_orphans()
        self.assertEqual(actions.count("rem"), 1)
        self.assertEqual(len(self.visible()), 2)

    def test_old_committed_checkpoints_retire_losers_but_new_tournaments_reacquire_ownership(self):
        self.links.append("b" * 40)
        job = self.enqueue()
        path = os.path.join(os.path.dirname(bridge.JOBS_DIR), "pipeline", job["id"] + ".json")
        os.makedirs(os.path.join(self.library, "TV"), exist_ok=True)
        with open(os.path.join(self.library, "TV", "winner.strm"), "w") as handle:
            handle.write(f"http://cache/stream?link={self.links[1]}&index=1")
        season = {"discovered": 0, "journal": {"phase": "committed", "entries": {
            "winner": {"source": {"hash": self.links[1]}}}},
                  "candidates": [{"hash": hash_, "sources": {}} for hash_ in self.links]}
        for status in ("fulfilled", "awaiting-release"):
            with self.subTest(status=status):
                job["status"] = status
                bridge._write_job(job)
                strict.atomic_json(path, {"seasons": {"1": season}})
                self.assertNotIn(self.links[0], bridge.referenced_torrent_hashes())
                self.assertIn(self.links[1], bridge.referenced_torrent_hashes())
        # A pending tournament may coexist with the old committed journal.
        job["status"] = "deferred"
        bridge._write_job(job)
        season["candidateOwnership"] = "active"
        strict.atomic_json(path, {"seasons": {"1": season}})
        self.assertIn(self.links[0], bridge.referenced_torrent_hashes())

    def test_returning_series_initial_commit_retires_losers(self):
        self.links.append("b" * 40)
        self.delays[self.links[0]] = .04
        self.delays[self.links[1]] = .02
        self.details.update(status="Returning Series", in_production=True)
        job = self.enqueue()
        bridge.job_tick()
        self.assertEqual(self.read(job)["status"], "awaiting-release")
        self.assertEqual(self.state(job)["seasons"]["1"]["candidateOwnership"], "retired")
        self.assertEqual(len(self.visible()), 2)
        self.assertNotIn(self.links[0], bridge.referenced_torrent_hashes())
        self.assertIn(self.links[1], bridge.referenced_torrent_hashes())

    def test_old_warm_cooling_is_not_renewed_by_unrelated_checkpoint_saves(self):
        job = self.enqueue()
        job["status"] = "cancelled"
        bridge._write_job(job)
        path = os.path.join(os.path.dirname(bridge.JOBS_DIR), "pipeline", job["id"] + ".json")
        state = {"updated": strict.time.time(), "lastWarmRevision": "last",
                 "nextWarm": strict.time.time() + bridge.STARTUP_CACHE_WAIT_SECONDS,
                 "seasons": {"1": {"candidates": [{"hash": self.links[0], "sources": {
                     "episode": {"hash": self.links[0], "revision": "last"}}}]}}}
        strict.atomic_json(path, state)
        self.assertIn(self.links[0], bridge.referenced_torrent_hashes())
        state["nextWarm"] -= bridge.TORR_ORPHAN_GRACE_SECONDS + 1
        state["updated"] = strict.time.time()
        strict.atomic_json(path, state)
        self.assertNotIn(self.links[0], bridge.referenced_torrent_hashes())

    def test_cleanup_deadline_covers_slow_successful_preflight_and_all_control_calls(self):
        for slow_phase in ("first-health", "references", "list", "get", "last-health"):
            with self.subTest(slow_phase=slow_phase):
                self.clock.now = 0
                actions, post = self.cleanup_fixture()
                health_calls = 0
                timeouts = []

                def health(url, timeout, **kwargs):
                    nonlocal health_calls
                    phase = "first-health" if health_calls == 0 else "last-health"
                    health_calls += 1
                    timeouts.append((phase, timeout, self.clock.now))
                    self.clock.now += 31 if phase == slow_phase else 5
                    return b'{"maintenanceQueued":0}', 200

                def control(url, data, timeout, **kwargs):
                    phase = data["action"]
                    timeouts.append((phase, timeout, self.clock.now))
                    self.clock.now += 31 if phase == slow_phase else 5
                    return post(url, data, **kwargs)

                references = bridge.referenced_torrent_hashes
                def slow_references():
                    if slow_phase == "references":
                        self.clock.now += 31
                    return references()

                self.posts.side_effect = control
                with patch.object(bridge, "http_get", side_effect=health), \
                        patch.object(bridge, "referenced_torrent_hashes", side_effect=slow_references):
                    bridge.cleanup_torrserver_orphans()
                self.assertNotIn("rem", actions)
                for phase, timeout, started in timeouts:
                    self.assertLess(started, 30, phase)
                    self.assertLessEqual(timeout, 30 - started, phase)
                self.assertIsNone(strict.current_budget())
                self.assertTrue(bridge.MAINTENANCE_LOCK.acquire(blocking=False))
                bridge.MAINTENANCE_LOCK.release()

    def test_cleanup_clamps_final_removal_to_remaining_aggregate_time(self):
        actions, post = self.cleanup_fixture()
        starts = []
        def health(url, timeout, **kwargs):
            self.assertLessEqual(timeout, 30 - self.clock.now)
            self.clock.now += 6
            return b'{"maintenanceQueued":0}', 200
        def control(url, data, timeout, **kwargs):
            starts.append((data["action"], self.clock.now, timeout))
            self.assertLessEqual(timeout, 30 - self.clock.now)
            self.clock.now += 6 if data["action"] != "rem" else 1
            return post(url, data, **kwargs)
        self.posts.side_effect = control
        with patch.object(bridge, "http_get", side_effect=health):
            bridge.cleanup_torrserver_orphans()
        self.assertEqual(starts[-1], ("rem", 24, 6))
        self.assertEqual(actions.count("rem"), 1)

    def test_cleanup_response_read_cannot_return_success_past_deadline(self):
        budget = strict.Budget(seconds=30)
        reply = Response(200, {})
        def slow_eof(size):
            self.clock.now += 31
            return b""
        reply.read1 = slow_eof
        with patch.object(strict.LOCAL, "budget", budget, create=True), \
                patch.object(bridge, "urlopen", return_value=reply), \
                patch.object(strict, "socket_timeout") as socket:
            with self.assertRaises(strict.BudgetStopped):
                bridge._req("http://control/healthz", timeout=10)
            socket.assert_called_once_with(reply, 5)

    def test_cleanup_never_waits_for_busy_lifecycle_lock_while_holding_slot(self):
        actions, _ = self.cleanup_fixture()
        entered, finish = threading.Event(), threading.Event()
        def owner():
            with bridge.TORRENT_LIFECYCLE_LOCK:
                entered.set()
                finish.wait(3)
        thread = threading.Thread(target=owner)
        thread.start()
        try:
            self.assertTrue(entered.wait(3))
            bridge.cleanup_torrserver_orphans()
            self.assertFalse(finish.is_set())
            self.assertNotIn("get", actions)
            self.assertNotIn("rem", actions)
            self.assertTrue(bridge.MAINTENANCE_LOCK.acquire(blocking=False))
            bridge.MAINTENANCE_LOCK.release()
        finally:
            finish.set()
            thread.join(3)
        self.assertFalse(thread.is_alive())

    def test_live_watch_change_during_validation_blocks_staging_and_promotion(self):
        job = self.enqueue()
        reads = 0

        def changed_watches(url, **kwargs):
            nonlocal reads
            if url.endswith("/Library/VirtualFolders"):
                reads += 1
                if reads == 2:
                    self.watches.append("/media/stream-files")
            return self.http_get(url, **kwargs)
        with patch.object(bridge, "http_get", side_effect=changed_watches):
            bridge.job_tick()
        self.assertEqual(reads, 2)
        self.assertEqual(self.visible(), [])
        self.assertEqual(os.listdir(self.stage), [])
        self.assertFalse(self.state(job)["storageVerified"])
        self.assertIn("/media/stream-files", self.state(job)["watchedRoots"])

    def test_atomic_season_publication_crash_recovers_without_partial_visibility(self):
        job = self.enqueue()
        actual = os.replace
        interrupted = False

        def replace(src, dst):
            nonlocal interrupted
            actual(src, dst)
            if str(dst).endswith("Season 01") and not interrupted:
                interrupted = True
                raise OSError("simulated crash after atomic rename")
        with patch.object(strict.os, "replace", side_effect=replace):
            bridge.job_tick()
        self.assertEqual(len(self.visible()), 2)
        self.assertEqual(self.state(job)["admitted"], {})
        self.assertEqual(self.state(job)["seasons"]["1"]["journal"]["phase"], "publishing")
        self.retry(job)
        bridge.job_tick()
        self.assertEqual(self.read(job)["status"], "fulfilled")
        self.assertEqual(len(self.visible()), 2)

    def test_snapshot_of_inflight_publication_restores_and_recovers_from_isolated_state(self):
        job = self.enqueue()
        entered, finish = threading.Event(), threading.Event()
        actual = os.replace
        def interrupted(src, dst):
            if str(dst).endswith("Season 01"):
                entered.set()
                if not finish.wait(60):
                    raise AssertionError("test publication was not released")
                raise OSError("simulated interruption before season rename")
            return actual(src, dst)
        backup = os.path.join(self.root, "backups")
        os.makedirs(backup)
        manager = bridge.state_store.SnapshotManager(
            os.path.dirname(bridge.JOBS_DIR), backup, wait_seconds=.05, log=lambda *a: None)
        worker = threading.Thread(target=bridge.job_tick)
        with patch.object(strict.os, "replace", side_effect=interrupted):
            worker.start()
            try:
                self.assertTrue(entered.wait(30))
                self.assertTrue(bridge.MAINTENANCE_LOCK.locked())
                self.assertTrue(bridge.JOB_LOCK.locked())
                self.assertEqual(self.visible(), [])
                manager.running.acquire()
                manager.run("20260910T070800Z-" + "b" * 32)
                result = manager.status()
                self.assertEqual(result["status"], "complete")
            finally:
                finish.set()
                worker.join(30)
        self.assertFalse(worker.is_alive())
        self.assertEqual(self.visible(), [])
        manifest = bridge.state_store.verify_archive(result["archive"])
        restored = os.path.join(self.root, "isolated-restored-state")
        with tarfile.open(result["archive"]) as archive:
            for name in manifest["files"]:
                path = os.path.join(restored, *name.split("/")[1:])
                strict.atomic_json(path, json.load(archive.extractfile(name)))
        with patch.object(bridge, "JOBS_DIR", os.path.join(restored, "jobs")):
            def restored_state():
                return strict.read_json(os.path.join(restored, "pipeline", job["id"] + ".json"))
            self.assertEqual(self.read(job)["status"], "running")
            self.assertEqual(restored_state()["seasons"]["1"]["journal"]["phase"], "publishing")
            self.assertEqual(restored_state()["admitted"], {})
            bridge.job_tick()  # Normal restart recovery, no manual retry/reset.
            self.assertEqual(self.read(job)["status"], "fulfilled")
            self.assertEqual(restored_state()["seasons"]["1"]["journal"]["phase"], "committed")
            self.assertEqual(len(self.visible()), 2)

    def test_unknown_existing_season_contents_are_never_deleted_or_incrementally_published(self):
        season = os.path.join(bridge.SPOOF_ROOT_TV, "Show", "Season 01")
        os.makedirs(season)
        path = os.path.join(season, "operator-note.txt")
        with open(path, "w") as handle:
            handle.write("preserve")
        job = self.enqueue()
        bridge.job_tick()
        self.assertEqual(self.visible(), [])
        self.assertIn("resolve its unidentified contents", self.read(job)["lastError"])
        with open(path) as handle:
            self.assertEqual(handle.read(), "preserve")

    def test_empty_existing_season_is_still_a_single_atomic_rename(self):
        season = os.path.join(bridge.SPOOF_ROOT_TV, "Show", "Season 01")
        os.makedirs(season)
        job = self.enqueue()
        actual = os.replace
        with patch.object(strict.os, "replace", wraps=actual) as replace:
            bridge.job_tick()
        self.assertEqual(self.read(job)["status"], "fulfilled")
        self.assertEqual(sum(call.args[1] == season for call in replace.call_args_list), 1)

    def test_repair_keeps_old_paths_and_user_sidecars(self):
        show = os.path.join(bridge.SPOOF_ROOT_TV, "Custom legacy name")
        os.makedirs(show)
        paths = []
        for number in (1, 2):
            path = os.path.join(show, f"Old title S01E{number:02d}.strm")
            with open(path, "w") as handle:
                handle.write("http://old-source\n")
            paths.append(path)
        sidecar = paths[0].replace(".strm", ".nfo")
        with open(sidecar, "w") as handle:
            handle.write("user-owned")
        job = self.enqueue(target_path=paths[0], priority=100)
        self.fail_sources.add((self.links[0], 2))
        bridge.job_tick()
        for path in paths:
            with open(path) as handle:
                self.assertEqual(handle.read().strip(), "http://old-source")
        self.fail_sources.clear()
        self.retry(job)
        bridge.job_tick()
        self.assertEqual({e["path"] for e in self.state(job)["admitted"].values()}, set(paths))
        with open(sidecar) as handle:
            self.assertEqual(handle.read(), "user-owned")

    def test_generated_sidecars_use_episode_titles_and_safe_fallback(self):
        import xml.etree.ElementTree as ET
        self.episodes["episodes"][0]["name"] = "A & B <Together>"
        self.episodes["episodes"][1]["name"] = None
        job = self.enqueue()
        bridge.job_tick()
        self.assertEqual(self.read(job)["status"], "fulfilled")
        for entry in self.state(job)["admitted"].values():
            root = ET.parse(entry["path"].replace(".strm", ".nfo")).getroot()
            expected = "A & B <Together>" if entry["episode"]["number"] == 1 else "Show S01E02"
            self.assertEqual(root.findtext("title"), expected)

    def test_interrupted_legacy_replacement_never_deletes_old_files(self):
        show = os.path.join(bridge.SPOOF_ROOT_TV, "Show")
        os.makedirs(show)
        paths = [os.path.join(show, f"Show S01E{n:02d}.strm") for n in (1, 2)]
        for path in paths:
            with open(path, "w") as handle:
                handle.write("http://old\n")
        job = self.enqueue(target_path=paths[0], priority=100)
        actual = os.replace

        def interrupt(src, dst):
            if dst == paths[1]:
                raise OSError("interrupted second validated replacement")
            return actual(src, dst)
        with patch.object(strict.os, "replace", side_effect=interrupt):
            bridge.job_tick()
        self.assertEqual(len(self.visible()), 2)
        with open(paths[0]) as handle:
            self.assertIn(self.links[0], handle.read())
        with open(paths[1]) as handle:
            self.assertEqual(handle.read(), "http://old\n")
        self.assertEqual(self.state(job)["admitted"], {})
        self.retry(job)
        bridge.job_tick()
        self.assertEqual(self.read(job)["status"], "fulfilled")
        self.assertEqual({e["path"] for e in self.state(job)["admitted"].values()}, set(paths))

    def test_indexing_wrong_ids_duplicates_or_missing_paths_denies_fulfillment(self):
        self.index_wrong.add(2)
        job = self.enqueue()
        bridge.job_tick()
        self.assertEqual(self.read(job)["status"], "deferred")
        self.assertEqual(self.read(job)["missingEpisodeIds"], ["7:1:2:102"])
        self.index_wrong.clear()
        self.index_duplicates = True
        self.retry(job)
        bridge.job_tick()
        self.assertEqual(self.read(job)["missingEpisodeIds"], ["7:1:1:101"])
        self.index_duplicates = False
        self.retry(job)
        bridge.job_tick()
        self.assertEqual(self.read(job)["status"], "fulfilled")

    def test_jobs_share_a_recent_catalog_scan_but_never_complete_from_it(self):
        job = self.enqueue()
        bridge.job_tick()
        self.assertEqual(self.read(job)["status"], "fulfilled")
        pipe = strict.Pipeline(bridge, self.read(job))
        expected = {key: entry["episode"] for key, entry in pipe.state["admitted"].items()}
        page = bridge._jf_media_page
        with patch.object(bridge, "_jf_media_page", side_effect=page) as scan:
            self.assertEqual(pipe.indexed(expected, recent=True), [])
            scan.assert_not_called()
            self.assertEqual(pipe.indexed(expected), [])
            scan.assert_called()
            scan.reset_mock()
            gone = strict.SHARED_INDEX[2]["items"].popitem()[0]
            self.assertEqual(len(pipe.indexed(expected, recent=True)), 1, gone)
            self.assertEqual(len(pipe.indexed({**expected, "new": {}}, recent=True)), 2)
            scan.assert_not_called()
            # A scan cut short by the size limit cannot say that an episode is absent.
            strict.SHARED_INDEX[2]["complete"] = False
            self.assertEqual(pipe.indexed(expected, recent=True), [])
            scan.assert_called()
            scan.reset_mock()
            strict.SHARED_INDEX = (bridge, strict.time.monotonic() - 181, strict.SHARED_INDEX[2])
            self.assertEqual(pipe.indexed(expected, recent=True), [])
            scan.assert_called()

    def test_jobs_asking_during_a_scan_share_the_next_one(self):
        job = self.enqueue()
        bridge.job_tick()
        pipe = strict.Pipeline(bridge, self.read(job))
        expected = {key: entry["episode"] for key, entry in pipe.state["admitted"].items()}
        real, scanning, release, scans = strict.indexed_items, threading.Event(), threading.Event(), []
        def slow(*args):
            scans.append(1)
            scanning.set()
            release.wait(5)
            self.clock.now += 1
            return real(*args)
        results = []
        ask = lambda: results.append(pipe.indexed(expected))
        with patch.object(strict, "indexed_items", side_effect=slow):
            workers = [threading.Thread(target=ask) for _ in range(5)]
            workers[0].start()
            self.assertTrue(scanning.wait(5))
            for worker in workers[1:]:
                worker.start()
            strict.time.sleep(0.2)
            release.set()
            for worker in workers:
                worker.join(10)
        self.assertEqual(results, [[]] * 5)
        self.assertEqual(len(scans), 2)

    def test_retries_survive_old_caps_and_errors_are_visible_in_spoof_routes(self):
        job = self.enqueue()
        job.update(attempts=10000)
        bridge._write_job(job)
        self.search.side_effect = lambda *a, **kw: []
        bridge.job_tick()
        current = self.read(job)
        self.assertEqual(current["attempts"], 10001)
        self.assertEqual(current["status"], "deferred")
        items = bridge.spoof_get("/sonarr/api/v3/series")
        self.assertEqual(items[0]["attempts"], 10001)
        self.assertIn("no complete candidates", items[0]["lastError"])
        # Two queries per quality tier; only the last tier's empty rotation backs off.
        for _ in range(2 * strict.QUALITY_TIERS - 1):
            self.retry(job)
            bridge.job_tick()
        current = self.read(job)
        self.assertEqual(current["attempts"], 10000 + 2 * strict.QUALITY_TIERS)
        self.assertGreater(current["nextAttempt"] - strict.time.time(), 70000)

    def test_spoof_movie_release_status_is_not_a_worker_state(self):
        job = bridge.enqueue_job("movie", "Movie", 2025, external_id=99)
        for status in ("queued", "running", "deferred", "awaiting-release", "fulfilled"):
            job.update(status=status, lastError="source not ready")
            bridge._write_job(job)
            item = bridge.spoof_get("/radarr/api/v3/movie")[0]
            self.assertEqual(item["jobStatus"], status)
            self.assertEqual(item["status"], "tba")
            self.assertFalse(item["hasFile"])
            self.assertEqual(item["lastError"], "source not ready")
        path = bridge.movie_strm_path("Movie", 2025)
        os.makedirs(os.path.dirname(path), exist_ok=True)
        with open(path, "w") as handle:
            handle.write("http://cache/stream\n")
        item = bridge.spoof_get("/radarr/api/v3/movie")[0]
        self.assertTrue(item["hasFile"])
        self.assertEqual(item["status"], "released")
        self.assertEqual(item["tmdbId"], 99)
        job["status"] = "cancelled"
        bridge._write_job(job)
        self.assertEqual(bridge.spoof_get("/radarr/api/v3/movie"), [])

    def test_corrupt_pipeline_state_is_preserved_and_backs_off(self):
        job = self.enqueue()
        path = os.path.join(self.library, ".strmbridge", "pipeline", job["id"] + ".json")
        os.makedirs(os.path.dirname(path))
        with open(path, "w") as handle:
            handle.write("corrupt")
        bridge.job_tick()
        self.assertEqual(self.read(job)["status"], "deferred")
        self.assertIn("unreadable", self.read(job)["lastError"])
        self.assertGreater(self.read(job)["nextAttempt"], 0)
        with open(path) as handle:
            self.assertEqual(handle.read(), "corrupt")

    def test_failed_state_flush_cannot_leak_attempt_deadline_into_next_job(self):
        job = self.enqueue()
        pipeline = strict.Pipeline(bridge, job)
        with patch.object(pipeline, "save", side_effect=OSError("state disk unavailable")):
            with self.assertRaises(OSError):
                pipeline.run()
        self.assertIsNone(strict.current_budget())

    def test_single_slot_and_playback_yield_leave_jobs_queued(self):
        job = self.enqueue()
        with bridge.MAINTENANCE_LOCK:
            self.assertFalse(bridge.job_tick())
        self.playing.return_value = True
        self.assertFalse(bridge.job_tick())
        self.assertEqual(self.read(job)["status"], "queued")
        self.assertEqual(self.probes, [])

    def test_real_viewer_arrival_mid_attempt_stops_without_publication(self):
        self.playing.side_effect = lambda: bool(self.probes)
        job = self.enqueue()
        bridge.job_tick()
        self.assertEqual(self.visible(), [])
        self.assertIn("yielding", self.read(job)["lastError"])

    def test_persistent_scheduler_rotates_new_and_stale_foreground_before_repairs(self):
        old = self.enqueue()
        old.update(attempts=100, lastAttempt=1)
        bridge._write_job(old)
        new = bridge.enqueue_job("tv", "New", seasons=[1])
        repair = bridge.enqueue_job("tv", "Repair", seasons=[1], priority=100)
        with patch.object(bridge, "_job_result", return_value=False) as run:
            bridge.job_tick()
            self.assertEqual(run.call_args.args[0]["id"], new["id"])
            self.retry(new)
            bridge.job_tick()
            self.assertEqual(run.call_args.args[0]["id"], old["id"])
        self.assertEqual(self.read(repair)["status"], "queued")

    def test_advancing_requests_alternate_with_oldest_retry_without_skipping_cooldown(self):
        jobs = [bridge.enqueue_job("tv", f"Show {n}", seasons=[1]) for n in range(4)]
        for n, job in enumerate(jobs):
            job.update(status="deferred", attempts=5, lastAttempt=n + 1,
                       failureClass="attempt-yield", failureStreak=int(n == 0),
                       progressMilestones=["proof:" + "a" * 64 + ":1"],
                       nextAttempt=10**12 if n == 1 else 0)
            bridge._write_job(job)
        with patch.object(bridge, "_job_result", return_value=False) as run:
            for n in (2, 0, 3):
                self.assertTrue(bridge.job_tick())
                self.assertEqual(run.call_args.args[0]["id"], jobs[n]["id"])
        self.assertEqual(self.read(jobs[1])["attempts"], 5)

    def test_short_proven_request_gets_one_extra_turn_but_not_the_oldest_slot(self):
        jobs = [bridge.enqueue_job("tv", f"Show {n}", seasons=[1]) for n in range(6)]
        for n, job in enumerate(jobs):
            job.update(status="deferred", attempts=5, lastAttempt=n + 1, nextAttempt=0,
                       failureClass="cache-preparation", failureStreak=[2, 1, 1, 1, 1, 0][n],
                       progressMilestones=[] if n == 2 else ["proof:" + "a" * 64 + ":1"],
                       missingEpisodeIds=list(range([1, 13, 2, 8, 3, 24][n])))
            bridge._write_job(job)
        with patch.object(bridge, "_job_result", return_value=False) as run:
            for n in (5, 0, 4, 1, 3):
                self.assertTrue(bridge.job_tick())
                self.assertEqual(run.call_args.args[0]["id"], jobs[n]["id"])

    def test_stalled_short_seasons_take_progress_turns_by_age_and_leave_the_oldest_slot(self):
        jobs = [bridge.enqueue_job("tv", f"Show {n}", seasons=[1]) for n in range(5)]
        for n, job in enumerate(jobs):
            job.update(status="deferred", attempts=9, lastAttempt=n + 1, nextAttempt=0,
                       failureClass="cache-preparation", failureStreak=9,
                       progressMilestones=["proof:" + "a" * 64 + ":1"],
                       missingEpisodeIds=list(range([40, 50, 60, 10, 2][n])))
            bridge._write_job(job)
        with patch.object(bridge, "_job_result", return_value=False) as run:
            for n in (3, 0, 4, 1):
                self.assertTrue(bridge.job_tick())
                self.assertEqual(run.call_args.args[0]["id"], jobs[n]["id"])

    def test_long_season_with_one_unproven_episode_gets_a_progress_turn(self):
        jobs = [bridge.enqueue_job("tv", f"Show {n}", seasons=[1]) for n in range(3)]
        for n, job in enumerate(jobs):
            job.update(status="deferred", attempts=9, lastAttempt=n + 1, nextAttempt=0,
                       failureClass="source-rotation", failureStreak=0,
                       progressMilestones=["proof:" + "a" * 64 + ":1"],
                       missingEpisodeIds=list(range(49)), nearestGap=[None, 4, 1][n])
            bridge._write_job(job)
        with patch.object(bridge, "_job_result", return_value=False) as run:
            for n in (2, 0):
                self.assertTrue(bridge.job_tick())
                self.assertEqual(run.call_args.args[0]["id"], jobs[n]["id"])

    def test_variable_source_speed_retries_hourly_but_missing_sources_stay_daily(self):
        for error, longest in (("season 3: abc 1:3:4:5: origin lacks sustained headroom: 0.49 < 0.50 MiB/s", 3960),
                               ("season 1: no complete candidates discovered", 95040)):
            with self.subTest(error=error):
                job = bridge.enqueue_job("tv", error[:8], seasons=[1])
                job.update(status="deferred", attempts=20, failureStreak=20, nextAttempt=0)
                bridge._write_job(job)
                path = os.path.join(os.path.dirname(bridge.JOBS_DIR), "pipeline", job["id"] + ".json")

                def fail(_):
                    os.makedirs(os.path.dirname(path), exist_ok=True)
                    strict.atomic_json(path, {"status": "deferred", "failureClass": None, "lastError": error})
                    return False

                with patch.object(bridge, "_job_result", side_effect=fail):
                    self.assertTrue(bridge.job_tick())
                wait = self.read(job)["nextAttempt"] - time.time()
                self.assertLess(wait, longest)
                self.assertGreater(wait, longest * .8)

    def test_restart_recovers_only_interrupted_jobs_and_keeps_retry_deadline(self):
        job = self.enqueue()
        job.update(status="running", nextAttempt=10**12, attempts=7)
        bridge._write_job(job)
        other = bridge.enqueue_job("tv", "Other", seasons=[1])
        other.update(status="cancelled")
        bridge._write_job(other)
        with patch.object(bridge, "STATE_GUARD", None), self.assertRaises(RuntimeError):
            bridge.recover_interrupted_jobs()
        self.assertEqual(self.read(job)["status"], "running")
        with patch.object(bridge, "STATE_GUARD", object()):
            bridge.recover_interrupted_jobs()
        recovered = self.read(job)
        self.assertEqual(recovered["status"], "deferred")
        self.assertEqual(recovered["nextAttempt"], 10**12)
        self.assertEqual(recovered["attempts"], 7)
        self.assertEqual(self.read(other), other)
        self.assertFalse(bridge.job_tick())

    def test_worker_does_not_overwrite_retry_scheduled_during_selection(self):
        job = self.enqueue()
        original = bridge.list_jobs

        def racing_list():
            jobs = original()
            bridge._write_job(dict(self.read(job), nextAttempt=10**12, status="deferred"))
            return jobs

        with patch.object(bridge, "list_jobs", side_effect=racing_list):
            self.assertFalse(bridge.job_tick())
        self.assertEqual(self.read(job)["nextAttempt"], 10**12)

    def test_repair_gets_a_fairness_turn_despite_a_permanent_foreground_backlog(self):
        foreground = [bridge.enqueue_job("tv", f"Show {n}", seasons=[1]) for n in range(4)]
        repair = bridge.enqueue_job("tv", "Repair", seasons=[1], priority=100)
        picked = []
        with patch.object(bridge, "_job_result", return_value=False) as run:
            for _ in range(bridge.REPAIR_FAIRNESS_TURNS + 1):
                for job in foreground + [repair]:
                    self.retry(job)
                self.assertTrue(bridge.job_tick(allow_repairs=True))
                picked.append(run.call_args.args[0]["id"])
            self.assertEqual(picked[-1], repair["id"])
            self.assertNotIn(repair["id"], picked[:-1])
            for job in foreground + [repair]:
                self.retry(job)
            bridge.job_tick(allow_repairs=True)
            self.assertNotEqual(run.call_args.args[0]["id"], repair["id"])
            for job in foreground + [repair]:
                self.retry(job)
            bridge.job_tick(allow_repairs=False)
            self.assertNotEqual(run.call_args.args[0]["id"], repair["id"])

    def test_cancellation_during_scheduler_selection_cannot_be_overwritten(self):
        job = self.enqueue()
        original = bridge.list_jobs

        def racing_list(*args):
            jobs = original(*args)
            cancelled = self.read(job)
            cancelled.update(status="cancelled", revision=cancelled["revision"] + 1)
            bridge._write_job(cancelled)
            return jobs
        with patch.object(bridge, "list_jobs", side_effect=racing_list):
            self.assertFalse(bridge.job_tick())
        self.assertEqual(self.read(job)["status"], "cancelled")

    def test_actual_reconciliation_requires_exact_admitted_indexed_sets(self):
        job = self.enqueue()
        bridge.job_tick()
        request = {"status": 2, "media": {"id": 9, "tmdbId": 7, "tvdbId": 77,
                                         "mediaType": "tv", "status": 4},
                   "seasons": [{"seasonNumber": 1, "status": 2}]}
        self.requests = [request]
        bridge.reconcile_seerr_availability()
        self.assertTrue(self.posts.call_args.args[0].endswith("/9/available"))
        request["media"]["status"] = 5
        self.index_wrong.add(2)
        bridge.reconcile_seerr_availability()
        self.assertTrue(self.posts.call_args.args[0].endswith("/9/partial"))
        self.assertEqual(self.read(job)["status"], "deferred")

    def test_alias_order_change_does_not_demote_exact_seerr_availability(self):
        self.details["alternative_titles"] = {"results": [
            {"title": "Alias One"}, {"title": "Alias Two"}]}
        job = self.enqueue()
        bridge.job_tick()
        self.assertEqual(self.read(job)["status"], "fulfilled")
        self.details["alternative_titles"]["results"].reverse()
        self.requests = [{
            "status": 2, "media": {"id": 9, "tmdbId": 7, "tvdbId": 77,
                                  "mediaType": "tv", "status": 4},
            "seasons": [{"seasonNumber": 1, "status": 2}],
        }]
        bridge.reconcile_seerr_availability()
        self.posts.assert_called()
        self.assertTrue(self.posts.call_args.args[0].endswith("/9/available"))

    def test_partial_request_updates_only_verified_complete_season_flags(self):
        self.ordered_seasons()
        self.add.side_effect = lambda link: None if link == "b" * 40 else link
        job = bridge.enqueue_job("tv", "Show", seasons=[1, 2], external_id=77)
        bridge.job_tick()
        self.assertEqual(len(self.visible()), 2)
        request = {"status": 2, "media": {"id": 9, "tmdbId": 7, "tvdbId": 77,
                                         "mediaType": "tv", "status": 4, "seasons": []},
                   "seasons": [{"seasonNumber": 1, "status": 2}, {"seasonNumber": 2, "status": 2}]}
        self.posts.reset_mock()
        self.assertTrue(strict.reconcile_request(bridge, request, []))
        self.assertEqual([c.args[0].rsplit("/", 1)[-1] for c in self.posts.call_args_list],
                         ["available", "partial"])
        self.assertEqual(self.posts.call_args_list[0].kwargs["data"]["seasons"], [{"seasonNumber": 1}])
        self.assertEqual(self.read(job)["status"], "deferred")
        request["media"]["seasons"] = [{"seasonNumber": 1, "status": 5}]
        self.posts.reset_mock()
        strict.reconcile_request(bridge, request, [])
        self.posts.assert_not_called()
        # A later narrow request must not claim the shared media is complete.
        request["seasons"] = [{"seasonNumber": 1, "status": 5}]
        strict.reconcile_request(bridge, request, [])
        self.posts.assert_not_called()
        request["media"]["seasons"] = []
        self.posts.side_effect = [TimeoutError("season update failed"), (b"", 200)]
        with self.assertRaises(TimeoutError):
            strict.reconcile_request(bridge, request, [])
        self.assertTrue(self.posts.call_args.args[0].endswith("/partial"))

    def test_replacement_archives_original_pointer_and_refuses_prepublication_drift(self):
        show = os.path.join(bridge.SPOOF_ROOT_TV, "Show")
        os.makedirs(show)
        old = os.path.join(show, "Custom S01E01.strm")
        original = "http://old/source\n"
        with open(old, "w") as handle:
            handle.write(original)
        job = self.enqueue()
        bridge.job_tick()
        archive = os.path.join(self.library, ".retired-sources", job["id"])
        files = os.listdir(archive)
        self.assertEqual(len(files), 1)
        self.assertEqual(strict.read_json(os.path.join(archive, files[0]))["replaced"],
                         {os.path.relpath(old, self.library): original})
        pipeline = strict.Pipeline(bridge, self.read(job))
        expected = pipeline.state["expected"]["1"]
        winner = {"sources": {key: entry["source"] for key, entry in pipeline.state["admitted"].items()}}
        actual = pipeline.pointer_snapshot
        calls = 0

        def changed(path):
            nonlocal calls
            calls += 1
            if calls == 3:
                with open(old, "w") as handle:
                    handle.write("http://operator/change\n")
            return actual(path)

        with patch.object(pipeline, "pointer_snapshot", side_effect=changed), self.assertRaisesRegex(
                strict.Deferred, "existing source changed"):
            pipeline.publish("1", expected, winner)
        with open(old) as handle:
            self.assertEqual(handle.read(), "http://operator/change\n")
        self.assertEqual(os.listdir(archive), files)

    def test_unpublished_request_is_processing_not_partially_available(self):
        job = self.enqueue()
        self.requests = [{
            "status": 2, "media": {"id": 9, "tmdbId": 7, "tvdbId": 77,
                                  "mediaType": "tv", "status": 4},
            "seasons": [{"seasonNumber": 1, "status": 2}],
        }]
        with patch.object(bridge, "jellyfin_request_media", return_value=[]), \
                patch.object(bridge, "_jf_media_page",
                             side_effect=AssertionError("unpublished request needs no episode scan")):
            bridge.reconcile_seerr_availability()
        self.assertTrue(self.posts.call_args.args[0].endswith("/9/processing"))
        self.assertEqual(self.read(job)["status"], "queued")
        self.posts.reset_mock()
        self.requests[0]["media"]["status"] = 3
        bridge.reconcile_seerr_availability()
        self.posts.assert_not_called()

    def test_no_exact_indexed_episodes_demotes_partial_to_processing(self):
        self.enqueue()
        bridge.job_tick()
        self.requests = [{
            "status": 2, "media": {"id": 9, "tmdbId": 7, "tvdbId": 77,
                                  "mediaType": "tv", "status": 4},
            "seasons": [{"seasonNumber": 1, "status": 2}],
        }]
        self.index_missing = {1, 2}
        bridge.reconcile_seerr_availability()
        self.assertTrue(self.posts.call_args.args[0].endswith("/9/processing"))

    def test_changed_source_and_unknown_metadata_deny_reconciliation(self):
        job = self.enqueue()
        bridge.job_tick()
        request = {"status": 2, "media": {"id": 9, "tmdbId": 7, "tvdbId": 77,
                                         "mediaType": "tv", "status": 5},
                   "seasons": [{"seasonNumber": 1, "status": 5}]}
        self.requests = [request]
        path = next(iter(self.state(job)["admitted"].values()))["path"]
        with open(path, "w") as handle:
            handle.write("http://changed-source")
        bridge.reconcile_seerr_availability()
        self.assertTrue(self.posts.call_args.args[0].endswith("/9/partial"))
        self.episodes["episodes"][0]["air_date"] = None
        bridge.reconcile_seerr_availability()
        self.assertTrue(self.posts.call_args.args[0].endswith("/9/partial"))

    def test_transient_metadata_failure_does_not_demote_confirmed_seerr_availability(self):
        job = self.enqueue()
        bridge.job_tick()
        self.requests = [{
            "status": 2, "media": {"id": 9, "tmdbId": 7, "mediaType": "tv", "status": 5},
            "seasons": [{"seasonNumber": 1, "status": 5}],
        }]
        for failed_path in ("/tv/7", "/tv/7/season/1"):
            def metadata(path, **kwargs):
                if path == failed_path:
                    raise strict.DependencyUnavailable("TMDB unavailable")
                return self.tmdb(path, **kwargs)

            with self.subTest(path=failed_path), \
                    patch.object(bridge, "tmdb_get", side_effect=metadata):
                self.posts.reset_mock()
                bridge.reconcile_seerr_availability()
                self.posts.assert_not_called()
                self.assertEqual(self.read(job)["status"], "fulfilled")

    def test_broader_or_disjoint_requests_do_not_reopen_a_complete_season(self):
        job = self.enqueue()
        bridge.job_tick()
        self.details["seasons"].append(
            {"season_number": 2, "episode_count": 2, "air_date": "2020-01-01"})
        second = {"season_number": 2, "episodes": [
            {**ep, "season_number": 2, "id": ep["id"] + 100}
            for ep in self.episodes["episodes"]
        ]}
        with patch.object(bridge, "tmdb_get", side_effect=lambda path, **kw:
                          copy.deepcopy(second) if path == "/tv/7/season/2" else self.tmdb(path, **kw)):
            for wanted in ((1, 2), (2,)):
                with self.subTest(wanted=wanted):
                    self.requests = [{
                        "status": 2,
                        "media": {"id": 9, "tmdbId": 7, "mediaType": "tv", "status": 5},
                        "seasons": [{"seasonNumber": season, "status": 5} for season in wanted],
                    }]
                    bridge.reconcile_seerr_availability()
                    self.assertEqual(self.read(job)["status"], "fulfilled")
                    self.assertTrue(self.posts.call_args.args[0].endswith("/9/partial"))

    def test_request_season_absent_from_tmdb_does_not_block_completed_job(self):
        job = self.enqueue()
        bridge.job_tick()
        self.requests = [{
            "status": 2,
            "media": {"id": 9, "tmdbId": 7, "mediaType": "tv", "status": 5},
            "seasons": [{"seasonNumber": 1}, {"seasonNumber": 2}],
        }]
        bridge.reconcile_seerr_availability()
        self.assertEqual(self.read(job)["status"], "fulfilled")
        self.assertTrue(self.read(job)["monitor"])
        self.assertGreater(self.read(job)["nextAttempt"], 0)
        self.assertTrue(self.posts.call_args.args[0].endswith("/9/available"))
        self.assertEqual(self.posts.call_args.kwargs["data"]["seasons"], [{"seasonNumber": 1}])

    def deletion_library(self):
        self.patch(bridge, "SPOOF_ROOT_MOVIE", os.path.join(self.library, "Movies"))
        for name in ("Other A", "Other B", "Other C"):
            os.makedirs(os.path.join(self.library, "TV", name), exist_ok=True)
        self.seerr_deletes = self.patch(bridge, "http_delete", return_value=(b"", 204))
        self.released = self.patch(bridge, "torrserver_remove_if_orphan", return_value=True)
        self.show = os.path.join(self.library, "TV", "Show")

    def published_then_deleted(self):
        self.deletion_library()
        job = self.enqueue(tmdb_id=7)
        bridge.job_tick()
        self.assertEqual(self.read(job)["status"], "fulfilled")
        self.assertTrue(os.path.isdir(self.show))
        bridge.strm_deletion_sweep(now=1000)
        shutil.rmtree(self.show)
        return job

    def test_user_deleted_series_requires_two_spaced_sweeps_then_tombstones(self):
        job = self.published_then_deleted()
        bridge.strm_deletion_sweep(now=1300)
        bridge.strm_deletion_sweep(now=1400)
        self.assertEqual(self.read(job)["status"], "fulfilled")
        self.seerr_deletes.assert_not_called()
        bridge.strm_deletion_sweep(now=1600)
        current = self.read(job)
        self.assertEqual(current["status"], "cancelled")
        self.assertEqual(current["deletedByUser"], 1600)
        self.assertEqual(current["lastError"], "deleted by user in Jellyfin")
        self.assertEqual(current["publishedPath"], self.show)
        self.released.assert_called_once_with("a" * 40, "deleted by user in Jellyfin")
        self.seerr_deletes.assert_called_once_with(
            "http://seerr/api/v1/media/55", headers={"X-Api-Key": "test"}, timeout=15)
        self.assertNotIn("seerrDeletePending", self.read(job))
        bridge.strm_deletion_sweep(now=2000)
        self.assertEqual(self.seerr_deletes.call_count, 1)

    def test_tombstone_blocks_republication_redeferral_and_seerr_processing(self):
        job = self.published_then_deleted()
        bridge.strm_deletion_sweep(now=1300)
        bridge.strm_deletion_sweep(now=1600)
        self.assertFalse(bridge.job_tick())
        self.assertFalse(os.path.exists(self.show))
        self.requests = [{"status": 2, "seasons": [{"seasonNumber": 1, "status": 3}],
                          "media": {"id": 9, "tmdbId": 7, "tvdbId": 77, "mediaType": "tv", "status": 5}}]
        self.posts.reset_mock()
        bridge.reconcile_seerr_availability()
        self.assertFalse([c for c in self.posts.call_args_list if "/api/v1/media/" in c.args[0]])
        self.assertEqual(self.read(job)["status"], "cancelled")
        self.assertFalse(os.path.exists(self.show))

    def test_seerr_delete_failure_is_retried_without_republishing(self):
        job = self.published_then_deleted()
        self.seerr_deletes.side_effect = [OSError("seerr down"), (b"", 204)]
        bridge.strm_deletion_sweep(now=1300)
        bridge.strm_deletion_sweep(now=1600)
        self.assertTrue(self.read(job)["seerrDeletePending"])
        bridge.strm_deletion_sweep(now=1900)
        self.assertNotIn("seerrDeletePending", self.read(job))
        self.assertIn("seerrMediaDeleted", self.read(job))
        bridge.strm_deletion_sweep(now=2200)
        self.assertEqual(self.seerr_deletes.call_count, 2)
        self.assertFalse(os.path.exists(self.show))

    def test_missing_or_empty_library_root_never_infers_deletion(self):
        job = self.published_then_deleted()
        tv_root = os.path.join(self.library, "TV")
        bridge.strm_deletion_sweep(now=1300)
        shutil.rmtree(tv_root)
        bridge.strm_deletion_sweep(now=1600)
        os.makedirs(tv_root)
        bridge.strm_deletion_sweep(now=1900)
        self.assertEqual(self.read(job)["status"], "fulfilled")
        for name in ("Other A", "Other B", "Other C"):
            os.makedirs(os.path.join(tv_root, name))
        # The unhealthy sweeps broke the consecutive-absence chain.
        bridge.strm_deletion_sweep(now=2200)
        self.assertEqual(self.read(job)["status"], "fulfilled")
        bridge.strm_deletion_sweep(now=2500)
        self.assertEqual(self.read(job)["status"], "cancelled")
        self.assertFalse(bridge._deletion_target_allowed("tv", os.path.join(tv_root, "_staging", "x")))
        self.assertFalse(bridge._deletion_target_allowed("tv", os.path.join(tv_root, ".strmbridge")))

    def test_new_request_clears_tombstone_but_operator_cancel_is_kept(self):
        job = self.published_then_deleted()
        bridge.strm_deletion_sweep(now=1300)
        bridge.strm_deletion_sweep(now=1600)
        reopened = self.enqueue(tmdb_id=7)
        self.assertEqual(reopened["status"], "queued")
        self.assertNotIn("deletedByUser", reopened)
        self.assertIsNone(reopened["lastError"])
        bridge.job_tick()
        self.assertEqual(self.read(job)["status"], "fulfilled")
        self.assertTrue(os.path.isdir(self.show))
        current = self.read(job)
        current.update(status="cancelled")
        bridge._write_job(current)
        self.assertEqual(self.enqueue(tmdb_id=7)["status"], "cancelled")

    def test_user_deleted_movie_file_is_tombstoned(self):
        self.deletion_library()
        movies = os.path.join(self.library, "Movies")
        os.makedirs(movies)
        for name in ("A (2001).strm", "B (2002).strm", "C (2003).strm", "Film (2020).strm"):
            with open(os.path.join(movies, name), "w") as handle:
                handle.write(f"http://cache/stream/x.mkv?link={'b' * 40}&index=1&play\n")
        job = bridge.enqueue_job("movie", "Film", 2020, external_id=603)
        current = self.read(job)
        current["status"] = "fulfilled"
        bridge._write_job(current)
        bridge.strm_deletion_sweep(now=1000)
        os.unlink(os.path.join(movies, "Film (2020).strm"))
        bridge.strm_deletion_sweep(now=1300)
        bridge.strm_deletion_sweep(now=1600)
        self.assertEqual(self.read(job)["status"], "cancelled")
        self.released.assert_called_once_with("b" * 40, "deleted by user in Jellyfin")
        self.seerr_deletes.assert_called_once()
        self.assertEqual(bridge.queued_spoof_items("movie"), [])

    def test_download_lane_and_legacy_files_are_not_claimed_as_admitted(self):
        request = {"media": {"id": 9, "tmdbId": 7, "mediaType": "tv", "status": 5},
                   "seasons": [{"seasonNumber": 1, "status": 5}]}
        downloaded = [{"Type": "Series", "ProviderIds": {"Tmdb": "7"}, "Path": "/media/TV/Show"}]
        self.assertFalse(strict.reconcile_request(bridge, request, downloaded))
        legacy = [{**downloaded[0], "Path": "/media/stream-files/TV/Show"}]
        self.assertTrue(strict.reconcile_request(bridge, request, legacy))
        self.assertTrue(self.posts.call_args.args[0].endswith("/9/processing"))
        self.assertFalse(strict.reconcile_request(bridge, {**request, "is4k": True}, legacy))

    def test_shadow_availability_audit_does_not_mutate_legacy_seerr_status(self):
        bridge.STRICT_TV_MODE = "shadow"
        request = {"media": {"id": 9, "tmdbId": 7, "mediaType": "tv", "status": 5},
                   "seasons": [{"seasonNumber": 1, "status": 5}]}
        legacy = [{"Type": "Series", "ProviderIds": {"Tmdb": "7"},
                   "Path": "/media/stream-files/TV/Show"}]
        self.assertTrue(strict.reconcile_request(bridge, request, legacy))
        self.posts.assert_not_called()

    def test_unadmitted_shadow_reconciliation_never_loads_the_episode_catalog(self):
        bridge.STRICT_TV_MODE = "shadow"
        request = {"media": {"id": 9, "tmdbId": 7, "mediaType": "tv", "status": 5},
                   "seasons": [{"seasonNumber": 1, "status": 5}]}
        legacy = [{"Type": "Series", "ProviderIds": {"Tmdb": "7"},
                   "Path": "/media/stream-files/TV/Show"}]
        with patch.object(bridge, "_jf_media_page", side_effect=AssertionError("unnecessary catalog scan")) as page:
            self.assertTrue(strict.reconcile_request(bridge, request, legacy))
        page.assert_not_called()

    def test_mismatched_and_malformed_receipts_cannot_authorize_real_reconciliation(self):
        job = self.enqueue()
        bridge.job_tick()
        good = self.state(job)
        entries = list(good["admitted"].values())
        revision = entries[0]["source"]["revision"]
        other = good["evidence"][entries[1]["source"]["revision"]]
        mutations = [
            other, {}, {"checks": 2, "expires": strict.time.time() + 10000},
            {**good["evidence"][revision], "speed": float("nan")},
            {**good["evidence"][revision], "headroom": float("inf")},
            {**good["evidence"][revision], "batches": []},
            {**good["evidence"][revision], "fullCache": True, "coverage": 1},
            {**good["evidence"][revision], "version": 2},
        ]
        self.requests = [{"status": 2, "media": {"id": 9, "tmdbId": 7, "tvdbId": 77,
                                               "mediaType": "tv", "status": 5},
                          "seasons": [{"seasonNumber": 1, "status": 5}]}]
        path = os.path.join(self.library, ".strmbridge", "pipeline", job["id"] + ".json")
        for mutation in mutations:
            with self.subTest(mutation=mutation):
                state = copy.deepcopy(good)
                state["evidence"][revision] = mutation
                # Deliberately inject corrupt legacy data: the durable writer
                # now rejects non-finite JSON before replacing valid state.
                with open(path, "w", encoding="utf-8") as handle:
                    json.dump(state, handle)
                self.posts.reset_mock()
                bridge.reconcile_seerr_availability()
                self.assertTrue(self.posts.call_args.args[0].endswith("/9/partial"))
                self.assertFalse(strict.admission_current(entries[0], state, bridge))
                self.assertNotIn(revision, state["evidence"])
                pipeline = strict.Pipeline(bridge, self.read(job))
                self.assertEqual(pipeline.receipt(entries[0]["source"]), {})

    def test_missing_legacy_episode_group_is_atomic_under_real_fault_injection(self):
        self.details["seasons"][0]["episode_count"] = 3
        self.episodes["episodes"].append({**self.episodes["episodes"][1], "id": 103, "episode_number": 3})
        self.files.append({**self.files[1], "id": 3, "path": "Show S01E03.1080p.mkv"})
        show = os.path.join(bridge.SPOOF_ROOT_TV, "Show")
        os.makedirs(show)
        old = os.path.join(show, "Custom S01E01.strm")
        with open(old, "w") as handle:
            handle.write("http://old\n")
        job = self.enqueue()
        actual = os.replace

        def interrupt(src, dst):
            if dst == os.path.join(show, "Season 01"):
                raise OSError("interrupt before atomic missing E02/E03 group")
            return actual(src, dst)
        with patch.object(strict.os, "replace", side_effect=interrupt):
            bridge.job_tick()
        self.assertEqual(len(self.visible()), 1)
        self.assertEqual(self.state(job)["admitted"], {})
        self.assertTrue(os.path.exists(old))
        self.retry(job)
        bridge.job_tick()
        self.assertEqual(len(self.visible()), 3)
        self.assertEqual(self.state(job)["admitted"]["7:1:1:101"]["path"], old)
        added = [self.state(job)["admitted"][f"7:1:{n}:{100+n}"]["path"] for n in (2, 3)]
        self.assertEqual(os.path.dirname(added[0]), os.path.dirname(added[1]))
        self.assertEqual(self.read(job)["status"], "fulfilled")

    def test_confirmed_health_failure_reopens_completed_tv_repair_and_revokes_old_proofs(self):
        original = self.enqueue()
        bridge.job_tick()
        old_state = self.state(original)
        target = next(iter(old_state["admitted"].values()))["path"]
        repair = self.enqueue(target_path=target, priority=100)
        bridge.job_tick()
        self.assertEqual(self.read(repair)["status"], "fulfilled")
        prior = self.read(repair)["revision"]
        reopened = self.enqueue(target_path=target, priority=100)
        self.assertEqual(reopened["status"], "queued")
        self.assertEqual(reopened["nextAttempt"], 0)
        self.assertNotEqual(reopened["revision"], prior)
        self.assertEqual(self.state(repair)["admitted"], {})
        self.assertFalse(strict.admission_current(next(iter(old_state["admitted"].values())), old_state, bridge))
        self.assertEqual(self.enqueue(target_path=target, priority=100)["revision"], reopened["revision"])
        self.probes.clear()
        bridge.job_tick()
        self.assertEqual(self.read(repair)["status"], "fulfilled")
        self.assertEqual(len(self.probes), 4)

    def test_idle_release_monitor_repair_reopens_on_confirmed_failure_and_revokes_proofs(self):
        self.details.update(status="Returning Series", in_production=True)
        show = os.path.join(bridge.SPOOF_ROOT_TV, "Show")
        os.makedirs(show)
        target = os.path.join(show, "Show S01E01.strm")
        with open(target, "w") as handle:
            handle.write("http://old\n")
        repair = self.enqueue(target_path=target, priority=100)
        bridge.job_tick()
        previous = self.read(repair)
        state = self.state(repair)
        entry = state["admitted"]["7:1:1:101"]
        self.assertEqual(previous["status"], "awaiting-release")
        self.assertGreater(previous["nextAttempt"], strict.time.time())
        self.assertTrue(strict.admission_current(entry, state, bridge))
        bridge.ACTIVE_JOB_IDS.add(repair["id"])
        try:
            active = self.enqueue(target_path=target, priority=100)
            self.assertEqual(active["revision"], previous["revision"])
            self.assertTrue(strict.admission_current(entry, state, bridge))
        finally:
            bridge.ACTIVE_JOB_IDS.discard(repair["id"])
        reopened = self.enqueue(target_path=target, priority=100)
        self.assertEqual(reopened["status"], "queued")
        self.assertEqual(reopened["nextAttempt"], 0)
        self.assertNotEqual(reopened["revision"], previous["revision"])
        self.assertEqual(self.state(repair)["admitted"], {})
        self.assertEqual(self.state(repair)["evidence"], {})
        self.assertFalse(strict.admission_current(entry, state, bridge))
        revocation_path = os.path.join(self.library, ".strmbridge", "source-revocations.json")
        revoked = strict.read_json(revocation_path)
        self.assertIn(f"{entry['source']['hash']}:{entry['source']['index']}", revoked)
        self.assertEqual(self.enqueue(target_path=target, priority=100)["revision"], reopened["revision"])
        self.assertEqual(strict.read_json(revocation_path), revoked)
        reopened["status"] = "cancelled"
        bridge._write_job(reopened)
        self.assertEqual(self.enqueue(target_path=target, priority=100)["status"], "cancelled")
        self.assertTrue(os.path.isfile(target))

    def test_unchanged_files_are_decoded_once_and_replaced_files_again(self):
        path = os.path.join(self.library, "remembered.json")
        self.assertIsNone(strict.read_unchanged(path, strict.state_tmdb_id))
        strict.atomic_json(path, {"tmdbId": "1"})
        with patch.object(strict, "read_json", wraps=strict.read_json) as read:
            for _ in range(3):
                self.assertEqual(strict.read_unchanged(path, strict.state_tmdb_id), "1")
            self.assertEqual(read.call_count, 1)
            strict.atomic_json(path, {"tmdbId": "2"})
            self.assertEqual(strict.read_unchanged(path, strict.state_tmdb_id), "2")
        os.unlink(path)
        self.assertIsNone(strict.read_unchanged(path, strict.state_tmdb_id))

    def test_repair_closes_when_every_reported_file_plays_and_reopens_on_a_new_failure(self):
        show = os.path.join(bridge.SPOOF_ROOT_TV, "Show")
        os.makedirs(show)
        paths = [os.path.join(show, f"Show S01E{n:02d}.strm") for n in (1, 2)]
        for path in paths:
            with open(path, "w") as handle:
                handle.write("http://old\n")
        repair = self.enqueue(target_path=paths[0], priority=100)
        self.enqueue(target_path=paths[1], priority=100)
        delivers = {paths[0]: True, paths[1]: False}
        with patch.object(bridge, "_existing_stream_healthy", side_effect=delivers.get), \
                patch.object(bridge, "_job_result", return_value=False) as replace:
            bridge.job_tick()
            self.assertEqual(replace.call_count, 1)
            self.assertEqual(self.read(repair)["status"], "deferred")
            delivers[paths[1]] = "cached"
            self.retry(repair)
            bridge.job_tick()
            self.assertEqual(replace.call_count, 1)
            self.assertEqual(self.read(repair)["status"], "fulfilled")
            self.assertFalse(bridge.job_eligible(self.read(repair)))
            with patch.object(strict, "invalidate_repair") as revoke:
                reopened = self.enqueue(target_path=paths[1], priority=100)
            revoke.assert_not_called()
            self.assertEqual(reopened["status"], "queued")
            self.assertEqual(reopened["repairPaths"], [paths[1]])
            self.assertTrue(bridge.job_eligible(reopened))
            delivers[paths[1]] = None
            bridge.job_tick()
            self.assertEqual(replace.call_count, 2)
        for path in paths:
            with open(path) as handle:
                self.assertEqual(handle.read(), "http://old\n")

    def test_confirmed_health_failure_reopens_movie_repair_but_never_cancellation(self):
        args = dict(target_path=os.path.join(self.library, "Movies", "Film.strm"), priority=100)
        with patch.object(bridge, "stream_movie_job", return_value=True) as fulfill:
            job = bridge.enqueue_job("movie", "Film", external_id=8, **args)
            bridge.job_tick()
            self.assertEqual(self.read(job)["status"], "fulfilled")
            prior = self.read(job)["revision"]
            reopened = bridge.enqueue_job("movie", "Film", external_id=8, **args)
            self.assertEqual(reopened["status"], "queued")
            self.assertNotEqual(reopened["revision"], prior)
            bridge.job_tick()
            self.assertEqual(fulfill.call_count, 2)
        current = self.read(job)
        current["status"] = "cancelled"
        bridge._write_job(current)
        self.assertEqual(bridge.enqueue_job("movie", "Film", external_id=8, **args)["status"], "cancelled")

    def test_movie_attempts_record_why_they_failed_and_when_to_retry(self):
        job = bridge.enqueue_job("movie", "Film", external_id=8)
        cases = (
            (None, None, "movie search unavailable", "dependency-unavailable", 400),
            ([], None, "no suitable release found yet", None, 96000),
            (["magnet:a"], None, bridge.MOVIE_SOURCES_SLOW, None, 4000),
        )
        for candidates, stream, reason, failure, longest in cases:
            current = self.read(job)
            current.update(nextAttempt=0, attempts=9, failureStreak=9)
            bridge._write_job(current)
            with patch.object(bridge, "search_prowlarr_candidates", return_value=candidates), \
                    patch.object(bridge, "torrserver_stream", return_value=stream):
                self.assertTrue(bridge.job_tick())
            current = self.read(job)
            self.assertEqual((current["status"], current["lastError"], current["failureClass"]),
                             ("deferred", reason, failure))
            self.assertLess(current["nextAttempt"] - time.time(), longest)

    def test_published_movie_without_a_seerr_request_is_finished(self):
        job = bridge.enqueue_job("movie", "Film", external_id=8)
        with patch.object(bridge, "search_prowlarr_candidates", return_value=["magnet:a"]), \
                patch.object(bridge, "torrserver_stream", return_value="http://stream/film"), \
                patch.object(bridge, "make_strm", return_value="film.strm"), \
                patch.object(bridge, "seerr_scan_recently_added"), \
                patch.object(bridge, "SEERR_URL", "http://seerr"), \
                patch.object(bridge, "SEERR_KEY", "test"), \
                patch.object(bridge, "tmdb_get", side_effect=AssertionError("known id must be used")), \
                patch.object(bridge, "http_get", return_value=(b'{"id": 8}', 200)) as get:
            self.assertTrue(bridge.job_tick())
        self.assertTrue(get.call_args[0][0].endswith("/movie/8"))
        self.assertEqual(self.read(job)["status"], "fulfilled")

    def test_stability_lowered_score_reranks_before_selecting_winner(self):
        self.links.append("b" * 40)
        bridge.STRICT_SETTINGS["minSampleSeconds"] = .005
        bridge.STRICT_SETTINGS["windowSeconds"] = .001
        original = self.open

        def variable_rate(request, timeout):
            if request.get_method() != "HEAD":
                count = sum(p[0][0] == self.links[0] for p in self.probes)
                self.delays[self.links[0]] = .0625 / (10 if count < 2 else 2)
                self.delays[self.links[1]] = .0625 / 8
            return original(request, timeout)
        self.opened.side_effect = variable_rate
        job = self.enqueue()
        bridge.job_tick()
        self.assertEqual(self.read(job)["status"], "fulfilled")
        self.assertTrue(all(e["source"]["hash"] == self.links[1] for e in self.state(job)["admitted"].values()))
        self.assertEqual(len(self.state(job)["attemptStabilityFinalists"]), 2)

    def test_third_unstable_leader_defers_then_resumes_within_two_stability_finalists(self):
        self.links = ["a" * 40, "b" * 40, "c" * 40]
        self.details["seasons"][0]["episode_count"] = 1
        self.episodes["episodes"] = self.episodes["episodes"][:1]
        self.files = self.files[:1]
        bridge.STRICT_SETTINGS["minSampleSeconds"] = .005
        bridge.STRICT_SETTINGS["windowSeconds"] = .001
        original = self.open

        def changing(request, timeout):
            for hash_, initial, stable in zip(self.links, (10, 8, 7), (2, 1, 6)):
                calls = sum(p[0][0] == hash_ for p in self.probes)
                self.delays[hash_] = .0625 / (initial if calls == 0 else stable)
            return original(request, timeout)
        self.opened.side_effect = changing
        job = self.enqueue()
        bridge.job_tick()
        self.assertEqual(self.visible(), [])
        self.assertIn("stability finalists (2)", self.read(job)["lastError"])
        self.assertEqual(len(self.state(job)["attemptStabilityFinalists"]), 2)
        self.retry(job)
        bridge.job_tick()
        self.assertEqual(self.read(job)["status"], "fulfilled")
        self.assertEqual(self.state(job)["admitted"]["7:1:1:101"]["source"]["hash"], self.links[2])

    def test_discarded_stability_proofs_do_not_reset_backoff(self):
        original = self.open

        def unstable(request, timeout):
            if request.get_method() != "HEAD" and len(self.probes) >= 2:
                raise OSError("repeated instability")
            return original(request, timeout)
        self.opened.side_effect = unstable
        job = self.enqueue()
        for streak in range(1, 5):
            self.probes.clear()
            self.retry(job)
            bridge.job_tick()
            state = self.state(job)
            self.assertEqual(state["evidence"], {})
            self.assertEqual(state["progressCounter"], 0)
            self.assertEqual(self.read(job)["failureStreak"], streak)

    def test_production_probe_boundary_does_not_recredit_recreated_first_pass_after_restart(self):
        bridge.STRICT_SETTINGS.update(
            seconds=480, bytes=256 * 1024 ** 2, sampleBytes=32 * 1024 ** 2,
            minSampleBytes=8 * 1024 ** 2, minSampleSeconds=2, windowSeconds=1,
        )
        length = 2 * 1024 ** 3
        self.details["seasons"][0]["episode_count"] = 8
        self.episodes["episodes"] = [
            {"id": 100 + n, "season_number": 1, "episode_number": n,
             "air_date": "2020-01-01", "runtime": 45} for n in range(1, 9)
        ]
        self.files = [{"id": n, "path": f"Show S01E{n:02d}.1080p.mkv", "length": length}
                      for n in range(1, 9)]
        fail_stability = False

        def origin(request, timeout):
            if request.get_method() == "HEAD":
                return Response(headers={
                    "Content-Length": str(length), "X-STRM-Prefix-Bytes": str(128 * 1024 ** 2),
                    "X-STRM-Hot-Bytes": "0", "X-STRM-Tail-Bytes": str(8 * 1024 ** 2),
                    "X-STRM-Metadata-Ready": "true",
                })
            left, right = map(int, request.get_header("Range").removeprefix("bytes=").split("-"))
            if fail_stability:
                raise OSError("stability fails after the previous attempt filled its byte budget")
            return Response(206, {"Content-Range": f"bytes {left}-{right}/{length}"},
                            right - left + 1, self.clock, 65536 / (8 * 1024 ** 2))

        self.opened.side_effect = origin
        job = self.enqueue()
        receipts, streaks, retries = [], [], []
        with patch.object(strict.random, "uniform", return_value=1):
            for attempt in range(6):
                fail_stability = bool(attempt % 2)
                self.retry(job)
                bridge.job_tick()
                state, current = self.state(job), self.read(job)
                receipts.append(len(state["evidence"]))
                streaks.append(current["failureStreak"])
                retries.append(round(current["nextAttempt"] - strict.time.time()))
                self.assertEqual(len(current["progressHighWater"]), 8)
                self.assertEqual(set(current["progressHighWater"].values()), {2})
                self.assertLessEqual(state["probeBytesReserved"], 256 * 1024 ** 2)
                if not fail_stability:
                    self.assertEqual(state["probeBytesReserved"], 8 * 32 * 1024 ** 2)
                    self.assertIn("budget", current["lastError"])
                    self.assertEqual(current["failureClass"], "attempt-yield")
                else:
                    self.assertIsNone(current["failureClass"])
                # Each tick constructs a fresh Pipeline. Also round-trip the job
                # checkpoint so no in-memory history can satisfy this assertion.
                bridge._write_job(json.loads(json.dumps(current)))
        self.assertEqual(receipts, [8, 0, 8, 0, 8, 0])
        self.assertEqual(streaks, [0, 1, 2, 3, 4, 5])
        # Budget yields resume quickly without recrediting old proofs; actual
        # instability still follows the increasing source-failure backoff.
        self.assertEqual(retries, [300, 300, 300, 3600, 300, 86400])
        fail_stability = False
        self.retry(job)
        bridge.job_tick()  # Recreating the eight initial proofs is still not progress.
        self.assertEqual(self.read(job)["failureStreak"], 6)
        self.retry(job)
        bridge.job_tick()  # The first successful stability stage genuinely advances.
        self.assertEqual(self.read(job)["status"], "fulfilled")
        self.assertEqual(self.read(job)["failureStreak"], 0)
        self.assertEqual(set(self.read(job)["progressHighWater"].values()), {6})
        self.assertEqual(len(self.visible()), 8)

    def test_ongoing_and_previously_fulfilled_tv_jobs_publish_new_aired_sets_without_moving_old_paths(self):
        job = self.enqueue()
        bridge.job_tick()
        self.assertEqual(self.read(job)["status"], "fulfilled")
        self.assertTrue(self.read(job)["monitor"])
        old_paths = {key: entry["path"] for key, entry in self.state(job)["admitted"].items()}
        self.details.update(status="Returning Series", in_production=True)
        self.details["seasons"][0]["episode_count"] = 3
        new = {**self.episodes["episodes"][1], "id": 103, "episode_number": 3, "air_date": "2999-01-01"}
        self.episodes["episodes"].append(new)
        current = self.read(job)
        current["nextAttempt"] = 0  # A scheduled monitor tick, not manual status reactivation.
        bridge._write_job(current)
        bridge.job_tick()
        self.assertEqual(self.read(job)["status"], "awaiting-release")
        self.assertEqual(self.state(job)["missingEpisodeIds"], [])
        self.assertEqual(len(self.visible()), 2)
        new["air_date"] = "2020-01-01"
        self.files.append({**self.files[1], "id": 3, "path": "Show S01E03.1080p.mkv"})
        self.retry(job)
        bridge.job_tick()
        self.assertEqual(self.read(job)["status"], "awaiting-release")
        self.assertEqual(len(self.visible()), 3)
        state = self.state(job)
        for key, path in old_paths.items():
            self.assertEqual(state["admitted"][key]["path"], path)
        self.assertIn("Season 01 - Added", state["admitted"]["7:1:3:103"]["path"])
        self.requests = [{"status": 2, "media": {"id": 9, "tmdbId": 7, "tvdbId": 77,
                                               "mediaType": "tv", "status": 4},
                          "seasons": [{"seasonNumber": 1, "status": 2}]}]
        bridge.reconcile_seerr_availability()
        self.assertTrue(self.posts.call_args.args[0].endswith("/9/available"))

    def test_fast_origin_rates_use_independent_observations_without_fictitious_flow(self):
        settings = {**bridge.STRICT_SETTINGS, "sampleBytes": 32 * 1024 ** 2,
                    "minSampleBytes": 8 * 1024 ** 2, "minSampleSeconds": 2, "windowSeconds": 1}
        episode = {"id": 101, "season": 1, "number": 1, "runtime": 7200,
                   "series": strict.series_identity(self.details)}
        source = strict.source_record(bridge, self.links[0],
                                      {"id": 1, "path": "Show S01E01.1080p.mkv", "length": 2 * 1024 ** 3}, episode)
        cache = {"start": 128 * 1024 ** 2, "end": source["length"] - 8 * 1024 ** 2}
        for rate in (8, 32, 128):
            with self.subTest(rate=rate):
                self.clock.now = 0
                budget = strict.Budget(seconds=480, byte_limit=256 * 1024 ** 2)

                def response(request, timeout):
                    left, right = map(int, request.get_header("Range").removeprefix("bytes=").split("-"))
                    return Response(206, {"Content-Range": f"bytes {left}-{right}/{source['length']}"},
                                    right - left + 1, self.clock, 65536 / (rate * 1024 ** 2))

                def wait(seconds):
                    self.clock.now += seconds

                with patch.object(bridge, "urlopen", side_effect=response), \
                        patch.object(strict, "checked_sleep", side_effect=wait), \
                        patch.object(bridge, "STRICT_SETTINGS", settings):
                    sample = strict.origin_sample(bridge, source, cache, episode, budget, settings)
                    sample = strict.origin_sample(bridge, source, cache, episode, budget, settings,
                                                  ordinal=1, previous=sample["batches"])
                    sample.update(version=strict.PROOF_VERSION, revision=source["revision"], checked=strict.time.time(),
                                  expires=strict.time.time() + 1000, checks=2)
                    self.assertTrue(strict.valid_receipt(source, sample, bridge, checks=2))
                    self.assertAlmostEqual(sample["speed"], rate, places=3)
                    self.assertLessEqual(budget.used, 256 * 1024 ** 2)
                    if rate >= 32:
                        batch = sample["batches"][0]
                        self.assertEqual(len(batch["observations"]), 2)
                        self.assertLess(sum(obs["seconds"] for obs in batch["observations"]), 2)
                        self.assertGreaterEqual(batch["spanSeconds"], 2)

    def test_new_speed_proofs_expire_sooner_without_invalidating_old_or_full_cache(self):
        bridge.STRICT_SETTINGS["speedEvidenceTTL"] = 3600
        job = self.enqueue()
        bridge.job_tick()
        state = self.state(job)
        for proof in state["evidence"].values():
            self.assertAlmostEqual(proof["expires"] - proof["checked"], 3600, delta=1)
            proof["expires"] = proof["checked"] + bridge.STRICT_SETTINGS["evidenceTTL"]
        for entry in state["admitted"].values():
            self.assertTrue(strict.admission_current(entry, state, bridge))

        self.full.update((self.links[0], index) for index in (1, 2))
        self.fail_sources.clear()
        state["evidence"] = {}
        strict.atomic_json(os.path.join(self.library, ".strmbridge", "pipeline", job["id"] + ".json"), state)
        self.retry(job)
        bridge.job_tick()
        for proof in self.state(job)["evidence"].values():
            self.assertTrue(proof["fullCache"])
            self.assertAlmostEqual(proof["expires"] - proof["checked"],
                                   bridge.STRICT_SETTINGS["evidenceTTL"], delta=1)

    def test_origin_observations_reject_short_malformed_and_stalled_responses(self):
        source = strict.source_record(bridge, self.links[0], self.files[0],
                                      {"id": 101, "season": 1, "number": 1, "runtime": 2700})
        cache = {"start": 65536, "end": source["length"] - 65536}
        for failure in ("short", "range", "stall"):
            with self.subTest(failure=failure):
                self.clock.now = 0
                budget = strict.Budget(seconds=.5, byte_limit=1024 ** 2)

                def response(request, timeout):
                    self.assertLessEqual(timeout, .5)
                    left, right = map(int, request.get_header("Range").removeprefix("bytes=").split("-"))
                    headers = {"Content-Range": f"bytes {left}-{right}/{source['length']}"}
                    if failure == "range":
                        headers["Content-Range"] = "bytes 0-1/2"
                    return Response(206, headers, 0 if failure == "short" else right - left + 1,
                                    self.clock, 1 if failure == "stall" else .02)
                with patch.object(bridge, "urlopen", side_effect=response):
                    with self.assertRaises(strict.Deferred):
                        strict.origin_sample(bridge, source, cache, source["episode"],
                                             budget, bridge.STRICT_SETTINGS)
                self.assertLessEqual(budget.used, budget.limit)

    def test_origin_startup_latency_does_not_pollute_body_windows_or_progress(self):
        settings = {**bridge.STRICT_SETTINGS, "sampleBytes": 32 * 1024 ** 2,
                    "minSampleBytes": 8 * 1024 ** 2, "minSampleSeconds": 2, "windowSeconds": 1}
        episode = {"id": 101, "season": 1, "number": 1, "runtime": 7200,
                   "series": strict.series_identity(self.details)}
        source = strict.source_record(bridge, self.links[0],
                                      {"id": 1, "path": "Show S01E01.1080p.mkv", "length": 2 * 1024 ** 3}, episode)
        cache = {"start": 128 * 1024 ** 2, "end": source["length"] - 8 * 1024 ** 2}
        for header_delay, body_delay, rate in ((2, 0, 8), (0, 2, 8), (1, 1, 128)):
            with self.subTest(headers=header_delay, first_body=body_delay, rate=rate):
                self.clock.now = 0
                budget = strict.Budget(seconds=480, byte_limit=256 * 1024 ** 2)

                def response(request, timeout):
                    self.clock.now += header_delay
                    left, right = map(int, request.get_header("Range").removeprefix("bytes=").split("-"))
                    reply = Response(206, {"Content-Range": f"bytes {left}-{right}/{source['length']}"},
                                     right - left + 1, self.clock, 65536 / (rate * 1024 ** 2))
                    read = reply.read1

                    def read1(size):
                        if reply.remaining == right - left + 1:
                            self.clock.now += body_delay
                        return read(size)
                    reply.read1 = read1
                    return reply

                with patch.object(bridge, "urlopen", side_effect=response), \
                        patch.object(bridge, "STRICT_SETTINGS", settings), \
                        patch.object(bridge, "TORR_STREAM_MAX_START_SECONDS", 3), \
                        patch.object(bridge, "TORR_STREAM_MIN_MIBPS", 1):
                    sample = strict.origin_sample(bridge, source, cache, episode, budget, settings)
                    sample = strict.origin_sample(bridge, source, cache, episode, budget, settings,
                                                  ordinal=1, previous=sample["batches"])
                    sample.update(version=strict.PROOF_VERSION, revision=source["revision"], checked=strict.time.time(),
                                  expires=strict.time.time() + 1000, checks=2)
                    self.assertTrue(strict.valid_receipt(source, sample, bridge, checks=2))
                    for batch in sample["batches"]:
                        for obs in batch["observations"]:
                            self.assertAlmostEqual(obs["startup"], 2 + 65536 / (rate * 1024 ** 2))
                            self.assertAlmostEqual(obs["speed"], obs["bytes"] / 1048576 / obs["seconds"])
                            for window in obs["windows"]:
                                self.assertAlmostEqual(window, rate)
                        if rate == 128:
                            # Header waiting alone is not two sustained body windows.
                            self.assertEqual(len(batch["observations"]), 2)
                            self.assertTrue(all(not obs["windows"] for obs in batch["observations"]))
                    state = {"evidence": {source["revision"]: sample},
                             "seasons": {"1": {"candidates": [{"sources": {"episode": source}}]}}}
                    self.assertEqual(strict.progress_milestones(state, bridge),
                                     [f"proof:{source['revision']}:1", f"proof:{source['revision']}:2"])
                    self.assertLessEqual(budget.used, budget.limit)

    def test_slow_session_guard_is_not_counted_as_origin_startup_or_removed_from_average(self):
        source = strict.source_record(bridge, self.links[0], self.files[0],
                                      {"id": 101, "season": 1, "number": 1, "runtime": 2700})
        calls = 0

        def guard():
            nonlocal calls
            calls += 1
            if calls == 3:
                self.clock.now += 20

        budget = strict.Budget(seconds=100, check=guard)
        response = Response(206, {"Content-Range": f"bytes 65536-196607/{source['length']}"},
                            131072, self.clock, .02)
        with patch.object(bridge, "urlopen", return_value=response):
            result = strict.origin_observation(
                bridge, source, 65536, 131072, budget, bridge.STRICT_SETTINGS)
        self.assertAlmostEqual(result["startup"], .02)
        self.assertGreaterEqual(result["seconds"], 20)
        self.assertAlmostEqual(result["speed"], result["bytes"] / 1048576 / result["seconds"])
        self.assertEqual(budget.deadline, 100)
        self.assertEqual(budget.used, 131072)
        self.assertGreaterEqual(calls, 3)

    def test_viewer_guard_after_first_byte_still_aborts_without_reading_the_rest(self):
        source = strict.source_record(bridge, self.links[0], self.files[0],
                                      {"id": 101, "season": 1, "number": 1, "runtime": 2700})
        calls = 0

        def guard():
            nonlocal calls
            calls += 1
            if calls == 3:
                raise strict.BudgetStopped("viewer arrived")

        response = Response(206, {"Content-Range": f"bytes 65536-196607/{source['length']}"},
                            131072, self.clock, .02)
        with patch.object(bridge, "urlopen", return_value=response):
            with self.assertRaisesRegex(strict.BudgetStopped, "viewer arrived"):
                strict.origin_observation(bridge, source, 65536, 131072,
                                          strict.Budget(check=guard), bridge.STRICT_SETTINGS)
        self.assertEqual(response.remaining, 65536)

    def test_cold_start_failure_reports_startup_and_stops_reading_at_once(self):
        source = strict.source_record(bridge, self.links[0], self.files[0],
                                      {"id": 101, "season": 1, "number": 1, "runtime": 2700})
        replies = []

        def response(request, timeout):
            self.assertLessEqual(timeout, 16)
            self.clock.now += 20
            left, right = map(int, request.get_header("Range").removeprefix("bytes=").split("-"))
            replies.append(Response(206, {"Content-Range": f"bytes {left}-{right}/{source['length']}"},
                                    right - left + 1, self.clock, .02, chunk_size=1024))
            return replies[-1]

        with patch.object(bridge, "urlopen", side_effect=response), \
                patch.object(bridge, "TORR_STREAM_MIN_MIBPS", .001):
            with self.assertRaisesRegex(strict.Deferred, "cold startup too slow: .*15.00s"):
                strict.origin_sample(bridge, source, {"start": 65536, "end": source["length"] - 65536},
                                     source["episode"], strict.Budget(), bridge.STRICT_SETTINGS)
        self.assertEqual(len(replies), 1)
        self.assertGreater(replies[0].remaining, 0)

    def test_origin_post_start_slow_windows_still_fail_despite_fast_overall_average(self):
        settings = {**bridge.STRICT_SETTINGS, "sampleBytes": 32 * 1024 ** 2,
                    "minSampleBytes": 8 * 1024 ** 2, "minSampleSeconds": 2, "windowSeconds": 1}
        episode = {"id": 101, "season": 1, "number": 1, "runtime": 7200}
        source = strict.source_record(bridge, self.links[0],
                                      {"id": 1, "path": "Show S01E01.mkv", "length": 2 * 1024 ** 3}, episode)
        cache = {"start": 128 * 1024 ** 2, "end": source["length"] - 8 * 1024 ** 2}
        for stall in (False, True):
            with self.subTest(stall=stall):
                self.clock.now = 0
                budget = strict.Budget(seconds=480, byte_limit=256 * 1024 ** 2)

                def response(request, timeout):
                    left, right = map(int, request.get_header("Range").removeprefix("bytes=").split("-"))
                    reply = Response(206, {"Content-Range": f"bytes {left}-{right}/{source['length']}"},
                                     right - left + 1, self.clock, 65536 / (8 * 1024 ** 2))
                    read, calls = reply.read1, 0

                    def read1(size):
                        nonlocal calls
                        calls += 1
                        if (stall and calls == 2) or (not stall and 2 <= calls <= 17):
                            self.clock.now += 2 if stall else .125
                        return read(size)
                    reply.read1 = read1
                    return reply

                with patch.object(bridge, "urlopen", side_effect=response), \
                        patch.object(bridge, "TORR_STREAM_MIN_MIBPS", 1):
                    obs = strict.origin_observation(bridge, source, cache["start"],
                                                    settings["sampleBytes"], budget, settings)
                    self.assertGreater(obs["bytes"] / 1048576 / obs["seconds"], 4)
                    self.assertLess(obs["speed"], 1)
                    with self.assertRaisesRegex(strict.Deferred, "sustained headroom"):
                        strict.origin_sample(bridge, source, cache, episode, budget, settings)

    def test_irreversibly_failed_body_window_stops_before_consuming_the_range(self):
        for floor, runtime, delays in (
                (1, 2700, [.1, .1, .1, .1]),
                (1, 2700, [.01, .01, .1, .01]),
                (.01, .1, [.01, .01, .01, .01])):
            with self.subTest(floor=floor, runtime=runtime, delays=delays):
                self.clock.now = 0
                source = strict.source_record(bridge, self.links[0], self.files[0],
                                              {"id": 101, "season": 1, "number": 1, "runtime": runtime})
                responses = []

                def response(request, timeout):
                    left, right = map(int, request.get_header("Range").removeprefix("bytes=").split("-"))
                    reply = Response(206, {"Content-Range": f"bytes {left}-{right}/{source['length']}"},
                                     right - left + 1, self.clock, chunk_size=32768)
                    read = reply.read1
                    remaining_delays = iter(delays)

                    def read1(size):
                        reply.delay = next(remaining_delays)
                        return read(size)
                    reply.read1 = read1
                    responses.append(reply)
                    return reply

                budget = strict.Budget(byte_limit=1024 ** 2)
                with patch.object(bridge, "urlopen", side_effect=response), \
                        patch.object(bridge, "TORR_STREAM_MIN_MIBPS", floor), \
                        patch.object(Response, "__exit__", autospec=True, return_value=False) as closed:
                    with self.assertRaisesRegex(strict.Deferred, "origin lacks sustained headroom"):
                        strict.origin_sample(bridge, source, {"start": 65536, "end": source["length"] - 65536},
                                             source["episode"], budget, bridge.STRICT_SETTINGS)
                self.assertEqual(len(responses), 1)
                self.assertGreater(responses[0].remaining, 0)
                self.assertEqual(budget.used, bridge.STRICT_SETTINGS["sampleBytes"],
                                 "the original full-range reservation must not be refunded")
                closed.assert_called_once()
                self.assertIs(closed.call_args.args[0], responses[0])

    def test_bad_startup_ends_the_sample_before_a_second_observation(self):
        settings = {**bridge.STRICT_SETTINGS, "sampleBytes": 32 * 1024 ** 2,
                    "minSampleBytes": 8 * 1024 ** 2, "minSampleSeconds": 2, "windowSeconds": 1}
        episode = {"id": 101, "season": 1, "number": 1, "runtime": 7200}
        source = strict.source_record(
            bridge, self.links[0], {"id": 1, "path": "Show S01E01.mkv", "length": 2 * 1024 ** 3}, episode)
        responses = []

        def response(request, timeout):
            first = not responses
            if first:
                self.clock.now += 20
            left, right = map(int, request.get_header("Range").removeprefix("bytes=").split("-"))
            reply = Response(206, {"Content-Range": f"bytes {left}-{right}/{source['length']}"},
                             right - left + 1, self.clock, 65536 / (128 * 1024 ** 2) if first else .125)
            responses.append(reply)
            return reply

        with patch.object(bridge, "urlopen", side_effect=response), \
                patch.object(bridge, "TORR_STREAM_MIN_MIBPS", 1):
            with self.assertRaisesRegex(strict.Deferred, "cold startup too slow: .*15.00s"):
                strict.origin_sample(bridge, source,
                                     {"start": 128 * 1024 ** 2, "end": source["length"] - 8 * 1024 ** 2},
                                     episode, strict.Budget(), settings)
        self.assertEqual(len(responses), 1)

    def test_viewer_arrival_at_failed_window_takes_precedence_over_source_rejection(self):
        source = strict.source_record(bridge, self.links[0], self.files[0],
                                      {"id": 101, "season": 1, "number": 1, "runtime": 2700})
        response = Response(206, {"Content-Range": f"bytes 65536-196607/{source['length']}"},
                            131072, self.clock, .1, chunk_size=32768)

        def guard():
            if response.remaining <= 65536:
                raise strict.BudgetStopped("viewer arrived at failed body window")

        with patch.object(bridge, "urlopen", return_value=response), \
                patch.object(bridge, "TORR_STREAM_MIN_MIBPS", 1):
            with self.assertRaisesRegex(strict.BudgetStopped, "viewer arrived at failed body window"):
                strict.origin_sample(bridge, source, {"start": 65536, "end": source["length"] - 65536},
                                     source["episode"], strict.Budget(check=guard), bridge.STRICT_SETTINGS)
        self.assertEqual(response.remaining, 65536)

    def test_lost_full_cache_cannot_reconcile_as_available(self):
        self.full = {(self.links[0], 1), (self.links[0], 2)}
        job = self.enqueue()
        bridge.job_tick()
        self.full.clear()
        request = {"status": 2, "media": {"id": 9, "tmdbId": 7, "tvdbId": 77,
                                         "mediaType": "tv", "status": 5},
                   "seasons": [{"seasonNumber": 1, "status": 5}]}
        self.requests = [request]
        bridge.reconcile_seerr_availability()
        self.assertTrue(self.posts.call_args.args[0].endswith("/9/processing"))
        self.retry(job)
        bridge.job_tick()
        self.assertEqual(self.read(job)["status"], "fulfilled")
        self.assertEqual(len(self.probes), 4)

    def test_reconciliation_leaves_a_repair_closed_when_its_files_play(self):
        self.full = {(self.links[0], 1), (self.links[0], 2)}
        job = self.enqueue()
        bridge.job_tick()
        self.full.clear()
        self.requests = [{"status": 2, "media": {"id": 9, "tmdbId": 7, "tvdbId": 77,
                                                 "mediaType": "tv", "status": 5},
                          "seasons": [{"seasonNumber": 1, "status": 5}]}]
        for closed, status in ((True, "fulfilled"), (False, "deferred")):
            bridge._write_job({**self.read(job), "repairUnneeded": closed})
            bridge.reconcile_seerr_availability()
            self.assertEqual(self.read(job)["status"], status)

    def test_arr_routes_need_the_key_only_when_one_is_set(self):
        import urllib.error, urllib.request
        server = bridge.ThreadingHTTPServer(("127.0.0.1", 0), bridge.Handler)
        threading.Thread(target=server.serve_forever, daemon=True).start()
        base = f"http://127.0.0.1:{server.server_port}"

        def status(path, headers={}, body=None):
            try:
                return urllib.request.urlopen(
                    urllib.request.Request(base + path, body, headers), timeout=5).status
            except urllib.error.HTTPError as error:
                return error.code

        route = "/radarr/api/v3/system/status"
        try:
            self.assertEqual(200, status(route))
            with patch.object(bridge, "SPOOF_API_KEY", "k"), patch.object(bridge, "enqueue_job") as add:
                self.assertEqual(401, status(route))
                self.assertEqual(401, status("/api/v3/system/status?apikey=no"))
                self.assertEqual(401, status("/radarr/api/v3/movie", body=b'{"title":"x"}'))
                add.assert_not_called()
                self.assertEqual(200, status(route + "?apikey=k"))
                self.assertEqual(200, status(route, {"X-Api-Key": "k"}))
                self.assertEqual(200, status("/healthz"))
        finally:
            server.shutdown()
            server.server_close()

    def test_authenticated_status_retry_cancel_and_durable_webhook_over_http(self):
        server = bridge.ThreadingHTTPServer(("127.0.0.1", 0), bridge.Handler)
        thread = threading.Thread(target=server.serve_forever, daemon=True)
        thread.start()
        self.addCleanup(server.server_close)
        self.addCleanup(server.shutdown)
        base = f"http://127.0.0.1:{server.server_port}"

        def request(path, data=None, auth=True):
            headers = {"X-Secret": "operator-test-secret"} if auth else {}
            req = Request(base + path, data=json.dumps(data).encode() if data is not None else None,
                          headers=headers)
            with urlopen(req, timeout=5) as response:
                return response.status, json.load(response)

        with patch.object(bridge, "referenced_torrent_hashes", return_value={"b" * 40}), \
                patch.dict(bridge.ACTIVE_TORRENT_HASHES, {"a" * 40: 1}):
            self.assertEqual(request("/cache-pins", auth=False)[1], {"hashes": ["a" * 40, "b" * 40]})
        with patch.object(bridge, "referenced_torrent_hashes", side_effect=OSError("nfs")):
            with self.assertRaises(HTTPError) as failed:
                request("/cache-pins", auth=False)
        self.assertEqual(failed.exception.code, 503)
        with patch.object(bridge, "cache_pins", return_value=({"b" * 40}, {"c" * 40 + "-2"})):
            self.assertEqual(request("/cache-pins?scope=ready", auth=False)[1],
                             {"hashes": ["b" * 40], "keys": ["c" * 40 + "-2"]})
        with self.assertRaises(HTTPError) as denied:
            request("/playback/active", auth=False)
        self.assertEqual(denied.exception.code, 403)
        self.assertEqual(request("/playback/active")[1], {"active": False})
        self.playing.return_value = True
        self.assertEqual(request("/playback/active")[1], {"active": True})
        self.playing.return_value = False
        code, result = request("/hook/jellyseerr", {
            "title": "Show", "type": "tv", "season": 1,
            "media": {"tvdbId": 77, "tmdbId": 7},
        })
        self.assertEqual(code, 202)
        job_id = result["jobId"]
        with self.assertRaises(HTTPError) as error:
            request("/jobs", auth=False)
        self.assertEqual(error.exception.code, 403)
        self.assertEqual(request("/jobs")[1][0]["id"], job_id)
        with self.assertRaises(HTTPError):
            request(f"/jobs/{job_id}/cancel", {}, auth=False)
        self.assertEqual(request(f"/jobs/{job_id}/cancel", {})[1]["status"], "cancelled")
        self.assertFalse(bridge.job_tick())
        old = self.read({"id": job_id})
        old["priority"] = 100
        bridge._write_job(old)
        retried = request(f"/jobs/{job_id}/retry", {})[1]
        self.assertEqual(retried["status"], "queued")
        self.assertEqual(retried["priority"], 50)
        self.assertGreater(retried["operatorRetryAt"], 0)
        bridge.job_tick()
        status = request(f"/jobs/{job_id}")[1]
        self.assertNotIn("operatorRetryAt", status["job"])
        self.assertEqual(status["job"]["status"], "fulfilled")
        self.assertEqual(len(status["pipeline"]["admitted"]), 2)
        with self.assertRaises(HTTPError) as invalid:
            request(f"/jobs/{job_id}/retry", {"requalify": True})
        self.assertEqual(invalid.exception.code, 400)
        target = next(iter(self.state({"id": job_id})["admitted"].values()))["path"]
        repair = self.enqueue(target_path=target, priority=100)
        with self.assertRaises(HTTPError) as invalid:
            request(f"/jobs/{repair['id']}/retry", {"requalify": "true"})
        self.assertEqual(invalid.exception.code, 400)
        bridge.ACTIVE_JOB_IDS.add(repair["id"])
        try:
            with self.assertRaises(HTTPError) as busy:
                request(f"/jobs/{repair['id']}/retry", {"requalify": True})
            self.assertEqual(busy.exception.code, 409)
        finally:
            bridge.ACTIVE_JOB_IDS.discard(repair["id"])
        result = request(f"/jobs/{repair['id']}/retry", {"requalify": True})[1]
        self.assertEqual(result["priority"], 100)
        self.assertTrue(result["requalifyLegacy"])
        self.probes.clear()
        with patch.object(bridge, "_existing_stream_healthy", return_value=True):
            bridge.job_tick()
        self.assertEqual(self.read(repair)["status"], "fulfilled")
        self.assertFalse(self.read(repair).get("repairUnneeded"))
        self.assertEqual(len(self.probes), 4)


class IdentityAndBudgetTests(unittest.TestCase):
    def test_saved_file_contract_validates_hash_shape_indexes_sizes_and_live_precedence(self):
        hash_ = "a" * 40
        files = [{"id": 1, "path": "Pack/Show S01E01.mkv", "length": 100},
                 {"id": 2, "path": "Pack/Show S01E02.mkv", "length": 200}]
        good = {"hash": hash_, "stat": 5, "torrent_size": 300,
                "data": json.dumps({"TorrServer": {"Files": files}})}
        self.assertEqual(strict.torrent_file_metadata(good, hash_), (files, "stored"))
        live = [{**files[0], "path": "Live/Show S01E01.mkv"}, files[1]]
        self.assertEqual(strict.torrent_file_metadata({**good, "file_stats": live}, hash_), (live, "live"))
        malformed = [
            {**good, "hash": "b" * 40},
            {**good, "data": "not-json"},
            {**good, "data": "{}"},
            {**good, "data": json.dumps({"TorrServer": {"Files": "bad"}})},
            {**good, "data": " " * (1024 ** 2 + 1)},
            {**good, "file_stats": "invalid-live-do-not-fallback"},
            {**good, "torrent_size": 299},
        ]
        for altered in (
                [files[0], files[0]],
                [{**files[0], "id": 0}, files[1]],
                [{**files[0], "id": True}, files[1]],
                [{**files[0], "id": 3}, files[1]],
                [{**files[0], "length": -1}, files[1]],
                [{**files[0], "path": "../Show S01E01.mkv"}, files[1]],
                [{**files[0], "path": files[1]["path"]}, files[1]]):
            malformed.append({**good, "data": json.dumps({"TorrServer": {"Files": altered}})})
        for row in malformed:
            with self.subTest(row=str(row)[:100]), self.assertRaises(strict.Deferred):
                strict.torrent_file_metadata(row, hash_)

    def test_metadata_poll_contract_is_single_get_for_saved_files_and_never_sleeps_after_final_try(self):
        hash_ = "a" * 40
        files = [{"id": 1, "path": "Show S01E01.mkv", "length": 100}]
        row = {"hash": hash_, "stat": 5, "data": json.dumps({"TorrServer": {"Files": files}})}
        with patch.object(bridge, "http_post", return_value=(json.dumps(row).encode(), 200)) as post, \
                patch.object(strict, "checked_sleep") as sleep:
            self.assertEqual(bridge.torrserver_files(hash_, tries=1, delay=3), files)
            self.assertEqual(post.call_count, 1)
            self.assertEqual(post.call_args.kwargs["data"], {"action": "get", "hash": hash_})
            sleep.assert_not_called()
        pending = {"hash": hash_, "stat": 1}
        with patch.object(bridge, "http_post", return_value=(json.dumps(pending).encode(), 200)), \
                patch.object(strict, "checked_sleep") as sleep:
            self.assertEqual(bridge.torrserver_files(hash_, tries=1, delay=3), [])
            sleep.assert_not_called()

    def test_metadata_poll_budget_stop_is_not_swallowed_or_retried(self):
        with patch.object(bridge, "http_post", side_effect=strict.BudgetStopped("deadline")) as post, \
                patch.object(strict, "checked_sleep") as sleep:
            with self.assertRaises(strict.BudgetStopped):
                bridge.torrserver_files("a" * 40, tries=20, delay=4)
            self.assertEqual(post.call_count, 1)
            sleep.assert_not_called()

    def test_transient_add_errors_do_not_poison_candidate_retries_after_recovery(self):
        link = "magnet:?xt=urn:btih:" + "a" * 40
        for error in (HTTPError("http://origin/torrents", 500, "server error", {}, None),
                      TimeoutError("control timeout")):
            with self.subTest(error=error), \
                    patch.object(bridge, "FAILED_TORRENT_LINKS", {}), \
                    patch.object(bridge, "ACTIVE_TORRENT_HASHES", {}), \
                    patch.object(bridge, "http_post", side_effect=[error, (
                        json.dumps({"hash": "a" * 40}).encode(), 200)]) as post:
                self.assertIsNone(bridge.torrserver_add(link))
                self.assertEqual(bridge.FAILED_TORRENT_LINKS, {})
                self.assertEqual(bridge.torrserver_add(link), "a" * 40)
                self.assertEqual(post.call_count, 2)

    def test_invalid_add_input_still_uses_candidate_backoff(self):
        link = "magnet:?xt=urn:btih:" + "a" * 40
        with patch.object(bridge, "FAILED_TORRENT_LINKS", {}), \
                patch.object(bridge, "http_post", side_effect=HTTPError(
                    "http://origin/torrents", 400, "invalid magnet", {}, None)) as post:
            self.assertIsNone(bridge.torrserver_add(link))
            self.assertIsNone(bridge.torrserver_add(link))
            self.assertEqual(post.call_count, 1)

    def test_stage_history_ignores_checked_timestamp_deletion_and_renewal(self):
        revision = "a" * 64
        job = {"progressMilestones": [f"proof:{revision}:1:1000.0"]}
        self.assertFalse(strict.advance_progress(job, [f"proof:{revision}:1:2000.0"]))
        self.assertFalse(strict.advance_progress(job, []))
        self.assertFalse(strict.advance_progress(job, [f"proof:{revision}:1"]))
        self.assertTrue(strict.advance_progress(job, [f"proof:{revision}:2"]))
        self.assertFalse(strict.advance_progress(job, [f"proof:{revision}:2:3000.0"]))
        self.assertTrue(strict.advance_progress(job, [f"warm:{revision}"]))
        self.assertFalse(strict.advance_progress(job, [f"warm:{revision}"]))
        self.assertEqual(job["progressHighWater"][revision], 7)

    def test_bounded_history_never_evicts_and_recredits_unknown_identities(self):
        first, second, third = ("a" * 64, "b" * 64, "c" * 64)
        job = {}
        with patch.object(strict, "PROGRESS_HISTORY_LIMIT", 2):
            self.assertTrue(strict.advance_progress(job, [f"proof:{first}:1", f"proof:{second}:1"]))
            for _ in range(3):
                self.assertFalse(strict.advance_progress(job, [f"proof:{third}:1"]))
                self.assertEqual(len(job["progressHighWater"]), 2)
            self.assertTrue(job["progressHistorySaturated"])
            self.assertTrue(strict.advance_progress(job, [f"proof:{first}:2"]))
            self.assertEqual(job["progressHighWater"][first], 6)

    def test_a_season_token_before_a_dashed_or_worded_number_names_the_episode(self):
        for name, pair in (("[SubsPlease] Show S2 - 06 (1080p) [AB12CD34].mkv", (2, 6)),
                           ("[EMBER] Show S2 - 06v2.mkv", (2, 6)),
                           ("Show S4, Ep1-The First.mkv", (4, 1)),
                           ("Show (2020) Season 5 Episode 2- Episode 2 - Site.mp4", (5, 2))):
            self.assertEqual(strict.identity(name), pair, name)
        for name in ("Show S2 - 720p.mkv", "Show S2 - 10bit.mkv", "Show S2 - 10 bit.mkv",
                     "Show S2 - 01 ~ 12.mkv", "Show S1-5.mkv", "Show S2 - 01-02.mkv",
                     "Show S2 - 01 S2 - 02.mkv", "Show S2.mkv"):
            with self.subTest(name=name), self.assertRaises(strict.Deferred):
                strict.identity(name)

    def test_a_dashed_number_may_still_continue_from_the_season_before(self):
        def expected(season, first):
            return {str(n): {"season": season, "number": n, "absoluteNumber": first + n - 1}
                    for n in range(1, 13)}
        files = [{"id": 1, "path": "Show S2 - 32.mkv", "length": 9}]
        mapped = strict.map_files(files, expected(2, 25), (".mkv",), partial=True)
        self.assertEqual(list(mapped), ["8"])
        self.assertEqual(strict.source_identity(files[0]["path"], expected(2, 25)["8"]), (2, 8))
        files[0]["path"] = "Show S2 - 06.mkv"
        self.assertEqual(list(strict.map_files(files, expected(2, 25), (".mkv",), partial=True)), ["6"])

    def test_worded_season_maps_relative_episode_without_absolute_number_confusion(self):
        name = ("[Erai-raws] Sasaki to P-chan Season 2 - 01 "
                "[1080p CR WEBRip HEVC AAC][MultiSub][9FF8867B].mkv")
        episode = {"season": 2, "number": 1, "absoluteNumber": 13}
        file = {"id": 1, "path": name, "length": 10}
        self.assertEqual(strict.source_identity(name, episode), (2, 1))
        self.assertEqual(strict.map_files([file], {"first": episode}, (".mkv",)),
                         {"first": file})
        with self.assertRaises(strict.Deferred):
            strict.source_identity("Show - 01 [1080p].mkv", episode)
        with self.assertRaises(strict.Deferred):
            strict.map_files([file], {"first": {"season": 3, "number": 1}}, (".mkv",))
        with self.assertRaises(strict.Deferred):
            strict.map_files(
                [file, {"id": 2, "path": "Show Season 3 - 02 Season 2.mkv", "length": 10}],
                {"first": episode}, (".mkv",))

    def test_worded_season_rejects_combined_or_conflicting_episode_labels(self):
        for name in ("Show Season 2 - 01-02.mkv", "Show Season 2 - 01 & 02.mkv",
                     "Show Season 2 - 01 Season 2 - 02.mkv",
                     "Show Season 2 - 01 S03E02.mkv",
                     "Show Season 2 - 01 Season 3.mkv"):
            with self.subTest(name=name), self.assertRaises(strict.Deferred):
                strict.identity(name)

    def test_specials_are_explicit_and_metadata_ids_are_required(self):
        self.assertEqual(strict.identity("Show.S00E01.1080p.mkv"), (0, 1))
        self.assertEqual(strict.identity("Show S100E123.mkv"), (100, 123))
        self.assertEqual(strict.identity("Show 1x01.mkv"), (1, 1))
        for name in ("S01E01E02.mkv", "S01E01-02.mkv", "S01E01_02.mkv",
                     "S01E01 & 02.mkv", "S01E01 S01E02.mkv",
                     "Show 1x01x02.mkv", "Show 1x01-02.mkv", "Show Episode 1.mkv"):
            with self.subTest(name=name), self.assertRaises(strict.Deferred):
                strict.identity(name)
        self.assertEqual(bridge.parse_payload({"type": "tv", "season": 0})["season"], 0)

    def test_other_seasons_do_not_invalidate_requested_pack_mapping(self):
        expected = {"first": {"season": 1, "number": 1},
                    "second": {"season": 1, "number": 2}}
        requested = [{"id": 1, "path": "Pack S01-S04/Show S01E01.mp4", "length": 10},
                     {"id": 2, "path": "Pack S01-S04/Show S01E02.mp4", "length": 20}]
        other = [{"id": 3, "path": "Show S03E27 20,000 Leagues Over My Head.mp4",
                  "length": 30},
                 {"id": 4, "path": "Show S02E04-E05.mp4", "length": 40},
                 {"id": 5, "path": "Show S04M01 Goes to Bollywood (2011).mp4", "length": 50}]
        self.assertEqual(strict.map_files(requested + other, expected, (".mp4",)),
                         {"first": requested[0], "second": requested[1]})

    def test_requested_or_mixed_season_ambiguity_remains_rejected(self):
        expected = {"first": {"season": 1, "number": 1}}
        valid = {"id": 1, "path": "Show S01E01.mp4", "length": 10}
        for name in ("Show S01E02 20,000 Leagues.mp4",
                     "Show S03E27S01E02.mp4",
                     "Show S03E27-S01.mp4",
                     "Show S01M01.mp4",
                     "Show S04M01S01E02.mp4",
                     "Show S04M01 S01E02.mp4",
                     "Show S04M01-S01.mp4",
                     "Bonus2.mp4"):
            with self.subTest(name=name), self.assertRaises(strict.Deferred):
                strict.map_files([valid, {"id": 2, "path": name, "length": 20}],
                                 expected, (".mp4",))

    def test_unclear_files_do_not_hide_numbered_episodes_of_a_partial_mapping(self):
        expected = {"first": {"season": 1, "number": 1},
                    "second": {"season": 1, "number": 2},
                    "third": {"season": 1, "number": 3}}
        valid = {"id": 1, "path": "Show S01E01.mp4", "length": 10}
        for name in ("Sample/sample.mp4", "Other/Show - NCED2.mp4", "Show S01E02-E04.mp4",
                     "Show S01E02 - 46 Long.mp4", "Show S01M01.mp4"):
            extra = {"id": 2, "path": name, "length": 20}
            with self.subTest(name=name):
                self.assertEqual(
                    strict.map_files([valid, extra], expected, (".mp4",), partial=True),
                    {"first": valid})
                with self.assertRaisesRegex(strict.Deferred, "ambiguous"):
                    strict.map_files([extra], expected, (".mp4",), partial=True)
        segments = [{"id": number, "path": f"Show 1x02{letter}.mp4", "length": 20}
                    for number, letter in ((2, "a"), (3, "b"), (4, "c"))]
        self.assertEqual(
            strict.map_files([valid, *segments], expected, (".mp4",), partial=True),
            {"first": valid})

    def test_years_titles_and_codecs_are_not_second_episode_numbers(self):
        for name in ("Show S02E06 - 2831 (1080p).mkv", "Show S02E06 2008 1080p NF.mkv",
                     "Show_S02E06_x265_720p.mkv", "Show.S02E06.x264-GRP.mkv"):
            with self.subTest(name=name):
                self.assertEqual(strict.identity(name), (2, 6))
        for name in ("Show S01E999-1000.mkv", "Show S01E1000-1001.mkv", "Show 1x01x26.mkv"):
            with self.subTest(name=name), self.assertRaises(strict.Deferred):
                strict.identity(name)

    def test_unrequested_files_cannot_satisfy_missing_requested_episodes(self):
        with self.assertRaisesRegex(strict.Deferred, "incomplete pack"):
            strict.map_files(
                [{"id": 1, "path": "Show S03E27 20,000 Leagues.mp4", "length": 10}],
                {"first": {"season": 1, "number": 1}}, (".mp4",))

    def test_season_movie_cannot_supply_an_episode_identity(self):
        for name in ("Show S04M01.mp4", "Show S01M01 S01E01.mp4"):
            with self.subTest(name=name), self.assertRaises(strict.Deferred):
                strict.map_files([{"id": 1, "path": name, "length": 10}],
                                 {"first": {"season": 1, "number": 1}}, (".mp4",))

    def test_explicit_extra_directories_do_not_supply_or_hide_episode_identities(self):
        expected = {"first": {"season": 1, "number": 1}}
        episode = {"id": 1, "path": "Show S01E01.mp4", "length": 10}
        for directory in ("Extras", "Xtras", "xTrAs", "Featurettes", "fEaTuReTtEs"):
            extra = {"id": 2, "path": f"Pack/{directory}/Music video.mp4", "length": 20}
            with self.subTest(directory=directory):
                self.assertEqual(strict.map_files([episode, extra], expected, (".mp4",)),
                                 {"first": episode})
                with self.assertRaisesRegex(strict.Deferred, "incomplete pack"):
                    strict.map_files([extra], expected, (".mp4",))
                for name in ("Show S01E01.mp4", "Show S01E02-E03.mp4", "Show S01M01.mp4"):
                    with self.subTest(name=name), self.assertRaises(strict.Deferred):
                        strict.map_files([episode, {**extra, "path": f"{directory}/{name}"}],
                                         expected, (".mp4",))

    def test_season_labelled_unnumbered_extras_do_not_invalidate_episode_pack(self):
        expected = {"first": {"season": 1, "number": 1, "absoluteNumber": 1}}
        episode = {"id": 1, "path": "Show S01E01.mp4", "length": 10}
        for name in ("Show - S01 NCED.mp4", "Show - S01 NCOP.mp4",
                     "Show Season 1 Interview.mp4"):
            extra = {"id": 2, "path": f"Pack/Extras/{name}", "length": 20}
            with self.subTest(name=name):
                self.assertEqual(strict.map_files([episode, extra], expected, (".mp4",)),
                                 {"first": episode})
                with self.assertRaisesRegex(strict.Deferred, "incomplete pack"):
                    strict.map_files([extra], expected, (".mp4",))
                with self.assertRaises(strict.Deferred):
                    strict.map_files([episode, {**extra, "path": name}],
                                     expected, (".mp4",))

    def test_source_revision_includes_index_length_and_episode_metadata(self):
        file = {"id": 1, "path": "S01E01.mkv", "length": 10}
        source = strict.source_record(bridge, "hash", file, {"id": 1})
        for changed in ({**file, "id": 2}, {**file, "length": 20}):
            self.assertNotEqual(source["revision"],
                                strict.source_record(bridge, "hash", changed, {"id": 1})["revision"])
        self.assertNotEqual(source["revision"],
                            strict.source_record(bridge, "hash", file, {"id": 2})["revision"])

    def test_hard_reservation_and_deadline_not_per_request(self):
        clock = Clock()
        budget = strict.Budget(seconds=8, byte_limit=256, clock=clock)
        budget.reserve(100)
        budget.reserve(100)
        with self.assertRaises(strict.BudgetStopped):
            budget.reserve(57)
        self.assertEqual(budget.used, 200)
        clock.now = 7
        self.assertEqual(budget.timeout(30), 1)
        clock.now = 8
        with self.assertRaises(strict.BudgetStopped):
            budget.timeout()

    def test_slow_guard_cannot_authorize_work_after_attempt_deadline(self):
        for operation in ("check", "timeout", "reserve"):
            for elapsed in (8, 9):
                with self.subTest(operation=operation, elapsed=elapsed):
                    clock = Clock()

                    def guard():
                        clock.now = elapsed

                    budget = strict.Budget(seconds=8, byte_limit=256,
                                           check=guard, clock=clock)
                    with self.assertRaisesRegex(strict.BudgetStopped, "attempt deadline"):
                        if operation == "reserve":
                            budget.reserve(100)
                        else:
                            getattr(budget, operation)()
                    self.assertEqual(budget.used, 0)
                    self.assertFalse(budget.guarding)

    def test_retry_backoff_has_no_terminal_cap(self):
        with patch.object(strict.random, "uniform", return_value=1):
            self.assertEqual([strict.retry_delay(n) for n in (1, 2, 3, 4, 5, 1000000)],
                             [300, 900, 3600, 21600, 86400, 86400])


if __name__ == "__main__":
    unittest.main()
