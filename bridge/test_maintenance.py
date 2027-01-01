import gc
import json
import os
import tempfile
import time
import unittest
import weakref
from datetime import datetime, timedelta, timezone
from unittest.mock import Mock, patch

import webhook as bridge


class MaintenanceTests(unittest.TestCase):
    def test_gate_allows_concurrent_jobs_and_auxiliary_but_excludes_cleanup(self):
        gate = bridge.MaintenanceGate(2)
        self.assertTrue(gate.try_job())
        self.assertTrue(gate.try_job())
        self.assertFalse(gate.try_job())
        with gate.auxiliary(blocking=False) as aux:
            self.assertTrue(aux)
            with gate.auxiliary(blocking=False) as second:
                self.assertFalse(second)
        self.assertFalse(gate.acquire(blocking=False))
        self.assertFalse(gate.acquire(timeout=0.01))
        gate.release_job()
        gate.release_job()
        self.assertFalse(gate.locked())
        with gate:
            self.assertFalse(gate.try_job())
            with gate.auxiliary(blocking=False) as aux:
                self.assertFalse(aux)
        self.assertTrue(gate.try_job())
        gate.release_job()
        with self.assertRaises(RuntimeError):
            gate.release_job()

    def test_stationary_pause_releases_worker_after_grace_and_resume_yields(self):
        item = {"Id": "session", "NowPlayingItem": {"Id": "episode"},
                "PlayState": {"IsPaused": True, "PositionTicks": 100}}
        with patch.object(bridge, "PLAYBACK_STATE", {"expires": 0, "active": True}), \
                patch.object(bridge.time, "monotonic", return_value=100) as clock, \
                patch.object(bridge, "http_get", side_effect=lambda *a, **kw: (json.dumps([item]).encode(), 200)):
            self.assertTrue(bridge.playback_active())
            clock.return_value = 150
            self.assertTrue(bridge.playback_active())
            clock.return_value = 161
            self.assertFalse(bridge.playback_active())
            item["PlayState"]["IsPaused"] = False
            clock.return_value = 172
            self.assertTrue(bridge.playback_active())

    def test_paused_seek_and_dependency_failure_reset_grace(self):
        item = {"Id": "session", "NowPlayingItem": {"Id": "episode"},
                "PlayState": {"IsPaused": True, "PositionTicks": 100}}
        with patch.object(bridge, "PLAYBACK_STATE", {"expires": 0, "active": True}), \
                patch.object(bridge.time, "monotonic", return_value=100) as clock, \
                patch.object(bridge, "http_get", side_effect=lambda *a, **kw: (json.dumps([item]).encode(), 200)) as get:
            self.assertTrue(bridge.playback_active())
            clock.return_value = 161
            item["PlayState"]["PositionTicks"] = 200
            self.assertTrue(bridge.playback_active())
            clock.return_value = 222
            get.side_effect = TimeoutError("offline")
            self.assertTrue(bridge.playback_active())
            self.assertEqual(bridge.PLAYBACK_STATE["paused"], {})
            clock.return_value = 233
            get.side_effect = lambda *a, **kw: (json.dumps([item]).encode(), 200)
            self.assertTrue(bridge.playback_active())

    def test_automatic_tv_indexers_include_enabled_anime_and_honor_backoff(self):
        indexers = [
            {"id": 1, "enable": True, "capabilities": {"categories": [{"id": 5000}]}},
            {"id": 4, "enable": True, "capabilities": {"categories": [{"id": 5070}]}},
            {"id": 5, "enable": True, "capabilities": {"categories": [{"id": 5070}]}},
            {"id": 6, "enable": False, "capabilities": {"categories": [{"id": 5070}]}},
            {"id": 7, "enable": True, "capabilities": {"categories": [{"id": 2000}]}},
        ]
        status = [{"indexerId": 5, "disabledTill": "2999-01-01T00:00:00Z"}]
        with patch.object(bridge, "PROWLARR_INDEXERS_TV", []), \
                patch.object(bridge, "PROWLARR_INDEXER_CACHE", {"expires": 0, "tv": [], "movie": []}), \
                patch.object(bridge, "http_get", side_effect=[
                    (json.dumps(indexers).encode(), 200), (json.dumps(status).encode(), 200)]):
            self.assertEqual(bridge._available_prowlarr_indexers("tv"), [1, 4])

    def test_configured_prowlarr_indexers_honor_backoff_and_rejoin_after_expiry(self):
        now = datetime.now(timezone.utc)
        indexers = [{"id": n, "enable": True,
                     "capabilities": {"categories": [{"id": 5000}, {"id": 2000}]}}
                    for n in (1, 3, 15, 48, 99)]
        statuses = [{"indexerId": 15, "disabledTill": (now + timedelta(seconds=60)).isoformat()}]
        cache = {"expires": 0, "tv": [], "movie": []}
        with patch.object(bridge, "PROWLARR_INDEXER_CACHE", cache), \
                patch.object(bridge, "PROWLARR_INDEXERS_TV", [1, 3, 15, 48]), \
                patch.object(bridge, "PROWLARR_INDEXERS_MOVIE", [15, 48]), \
                patch.object(bridge, "http_get", side_effect=[
                    (json.dumps(indexers).encode(), 200), (json.dumps(statuses).encode(), 200),
                    (json.dumps(indexers).encode(), 200), (b"[]", 200)]) as get:
            self.assertEqual(bridge._available_prowlarr_indexers("tv"), [1, 3, 48])
            self.assertEqual(bridge._available_prowlarr_indexers("movie"), [48])
            self.assertEqual(get.call_count, 2)
            self.assertLessEqual(cache["expires"], now.timestamp() + 60)
            with patch.object(bridge.time, "time", return_value=now.timestamp() + 61):
                self.assertEqual(bridge._available_prowlarr_indexers("tv"), [1, 3, 15, 48])
            self.assertNotIn(99, bridge._available_prowlarr_indexers("tv"))

    def test_prowlarr_disabled_and_wrong_category_never_enter_explicit_allowlist(self):
        indexers = [
            {"id": 1, "enable": False, "capabilities": {"categories": [{"id": 5000}]}},
            {"id": 3, "enable": True, "capabilities": {"categories": [{"id": 2000}]}},
            {"id": 15, "enable": True, "capabilities": {"categories": [{"id": 5000}]}},
        ]
        for status in ([], [{"indexerId": 15, "disabledTill": "malformed"}]):
            with self.subTest(status=status), \
                    patch.object(bridge, "PROWLARR_INDEXER_CACHE", {"expires": 0, "tv": [], "movie": []}), \
                    patch.object(bridge, "PROWLARR_INDEXERS_TV", [1, 3, 15]), \
                    patch.object(bridge, "http_get", side_effect=[
                        (json.dumps(indexers).encode(), 200), (json.dumps(status).encode(), 200)]):
                self.assertEqual(bridge._available_prowlarr_indexers("tv"), [] if status else [15])

    def test_strict_prowlarr_dependency_failures_retry_instead_of_empty_source_results(self):
        strict = bridge.strict_pipeline
        series = {"tmdbId": "1", "names": ["Show"], "year": 2020}
        for stage, failure in (("health", TimeoutError("health unavailable")),
                               ("health", ValueError("bad JSON")),
                               ("search", TimeoutError("search unavailable")),
                               ("search", ValueError("bad releases")),
                               ("none", None)):
            with self.subTest(stage=stage, failure=failure), \
                    patch.object(bridge, "PROWLARR_RESULT_CACHE", {}), \
                    patch.object(bridge, "PROWLARR_SEARCH_INTERVAL", 0), \
                    patch.object(bridge, "_available_prowlarr_indexers",
                                 side_effect=failure if stage == "health" else None,
                                 return_value=[] if stage == "none" else [1]), \
                    patch.object(bridge, "_search_prowlarr_indexers",
                                 side_effect=failure if stage == "search" else None,
                                 return_value=[]):
                with self.assertRaises(strict.DependencyUnavailable):
                    bridge.search_prowlarr_candidates("Show S01", "tv", series=series)

    def test_prowlarr_budget_cancellation_is_not_swallowed(self):
        strict = bridge.strict_pipeline
        for stage in ("_available_prowlarr_indexers", "_search_prowlarr_indexers"):
            with self.subTest(stage=stage), \
                    patch.object(bridge, "PROWLARR_RESULT_CACHE", {}), \
                    patch.object(bridge, "PROWLARR_SEARCH_INTERVAL", 0), \
                    patch.object(bridge, "_available_prowlarr_indexers", return_value=[1]), \
                    patch.object(bridge, stage, side_effect=strict.BudgetStopped("viewer arrived")):
                with self.assertRaises(strict.BudgetStopped):
                    bridge.search_prowlarr_candidates("Show S01", "tv", series={})

    def test_provider_http_error_refreshes_backoff_before_next_query(self):
        cache = {"expires": time.time() + 300, "movie": [5, 15], "tv": []}
        definitions = [{"id": n, "enable": True, "capabilities": {"categories": [{"id": 2000}]}}
                       for n in (5, 15)]
        until = (datetime.now(timezone.utc) + timedelta(minutes=1)).isoformat()
        status = [{"indexerId": 5, "disabledTill": until}]
        link = "magnet:?xt=urn:btih:" + "a" * 40

        def search(query, kind, ids, **kwargs):
            if ids == [5]:
                raise bridge.HTTPError("provider", 429, "busy", {}, None)
            return [{"title": query + " 1080p", "seeders": 4, "magnetUrl": link}]

        with patch.object(bridge, "PROWLARR_INDEXER_CACHE", cache), \
                patch.object(bridge, "PROWLARR_INDEXERS_MOVIE", [5, 15]), \
                patch.object(bridge, "PROWLARR_RESULT_CACHE", {}), \
                patch.object(bridge, "PROWLARR_SEARCH_INTERVAL", 0), \
                patch.object(bridge, "http_get", side_effect=[(json.dumps(v), {}) for v in (definitions, status)]), \
                patch.object(bridge, "_search_prowlarr_indexers", side_effect=search) as provider:
            self.assertEqual(bridge.search_prowlarr_candidates("Ocean", "movie"), [link])
            provider.reset_mock()
            self.assertEqual(bridge.search_prowlarr_candidates("River", "movie"), [link])
            self.assertEqual([call.args[2] for call in provider.call_args_list], [[15]])

    def test_prowlarr_slow_provider_cannot_discard_healthy_filtered_results(self):
        link = "magnet:?xt=urn:btih:" + "a" * 40
        series = {"tmdbId": "1", "names": ["Show"], "year": 2020}

        def search(query, media_type, indexers, **kwargs):
            if indexers != [4]:
                raise TimeoutError("slow provider")
            return [{"title": "Wrong S01 1080p", "seeders": 1000}] * 8 + [
                {"title": "Show S01 1080p", "seeders": 1, "magnetUrl": link}]

        with patch.object(bridge, "PROWLARR_RESULT_CACHE", {}) as cache, \
                patch.object(bridge, "PROWLARR_SEARCH_STATE", {"last": 0}), \
                patch.object(bridge, "PROWLARR_SEARCH_INTERVAL", 0), \
                patch.object(bridge, "PROWLARR_SEARCH_TIMEOUT", 30), \
                patch.object(bridge, "_available_prowlarr_indexers", return_value=[1, 4]), \
                patch.object(bridge, "_search_prowlarr_indexers", side_effect=search) as get:
            self.assertEqual(bridge.search_prowlarr_candidates("Show S01", "tv", series=series), [link])
            self.assertEqual(sorted(call.args[2] for call in get.call_args_list), [[1], [4]])
            self.assertFalse(cache)

    def test_prowlarr_incomplete_no_match_is_not_cached_and_every_provider_is_queried(self):
        series = {"tmdbId": "1", "names": ["Show"], "year": 2020}

        def search(query, media_type, indexers, **kwargs):
            if 1 in indexers:
                raise TimeoutError("slow provider")
            return [{"title": "Wrong S01 1080p", "magnetUrl": "magnet:wrong"}]

        with patch.object(bridge, "PROWLARR_RESULT_CACHE", {}) as cache, \
                patch.object(bridge, "PROWLARR_SEARCH_STATE", {"last": 0}), \
                patch.object(bridge, "PROWLARR_SEARCH_INTERVAL", 0), \
                patch.object(bridge, "_available_prowlarr_indexers", return_value=[1, 4]), \
                patch.object(bridge, "_search_prowlarr_indexers", side_effect=search) as get:
            for _ in range(2):
                with self.assertRaises(bridge.strict_pipeline.DependencyUnavailable):
                    bridge.search_prowlarr_candidates("Show S01", "tv", series=series)
                self.assertFalse(cache)
            self.assertEqual(sorted(call.args[2] for call in get.call_args_list), [[1], [1], [4], [4]])

    def test_focused_search_fills_the_shortlist_with_useful_releases(self):
        series = {"tmdbId": "1", "names": ["Show"], "year": 2020}
        magnet = lambda n: "magnet:?xt=urn:btih:" + f"{n:040x}"
        items = [{"title": f"Show S01E{n:02d} 1080p", "seeders": 100 - n, "magnetUrl": magnet(n)}
                 for n in range(1, 13)]
        expected = {str(n): {"number": n, "series": series} for n in range(1, 13)}
        make = lambda: bridge.strict_pipeline.SearchFocus("1", expected, [], ["12"])
        with patch.object(bridge, "PROWLARR_RESULT_CACHE", {}), \
                patch.object(bridge, "PROWLARR_SEARCH_STATE", {"last": 0}), \
                patch.object(bridge, "PROWLARR_SEARCH_INTERVAL", 0), \
                patch.object(bridge, "_available_prowlarr_indexers", return_value=[1]), \
                patch.object(bridge, "_search_prowlarr_indexers", return_value=items) as get:
            for _ in range(2):
                focus = make()
                self.assertEqual(bridge.search_prowlarr_candidates(
                    "Show S01", "tv", series=series, focus=focus), [magnet(12)])
                self.assertEqual(focus.skipped, 11)
            self.assertEqual(get.call_count, 1)
            self.assertNotIn(magnet(12), bridge.search_prowlarr_candidates("Show S01", "tv", series=series))

    def test_prowlarr_providers_search_concurrently_with_the_whole_deadline(self):
        link = "magnet:?xt=urn:btih:" + "a" * 40
        timeouts = []

        def search(query, media_type, indexers, **kwargs):
            # Healthy but slower than an equal serial share (0.6 s / 3 providers).
            timeouts.append(kwargs["timeout"])
            if kwargs["timeout"] < .4:
                time.sleep(kwargs["timeout"])
                raise TimeoutError("provider budget too small")
            time.sleep(.4)
            return [{"title": "Show S01 1080p", "seeders": 1, "magnetUrl": link}] if indexers == [3] else []

        with patch.object(bridge, "PROWLARR_RESULT_CACHE", {}), \
                patch.object(bridge, "PROWLARR_SEARCH_STATE", {"last": 0}), \
                patch.object(bridge, "PROWLARR_SEARCH_INTERVAL", 0), \
                patch.object(bridge, "PROWLARR_SEARCH_TIMEOUT", .6), \
                patch.object(bridge, "_available_prowlarr_indexers", return_value=[1, 2, 3]), \
                patch.object(bridge, "_search_prowlarr_indexers", side_effect=search):
            started = time.monotonic()
            self.assertEqual(bridge.search_prowlarr_candidates(
                "Show S01", "tv", series={"tmdbId": "1", "names": ["Show"], "year": 2020}), [link])
            self.assertLess(time.monotonic() - started, 1.0)
            self.assertEqual(len(timeouts), 3)

    def test_stalled_first_provider_does_not_hide_ready_english_and_subbed_results(self):
        from concurrent.futures import Future
        stalled, ready = Future(), Future()
        links = ["magnet:?xt=urn:btih:" + c * 40 for c in "ab"]
        ready.set_result((2, [
            {"title": "Show S01 1080p English Subs", "seeders": 10, "magnetUrl": links[1]},
            {"title": "Show S01 1080p English Dub", "seeders": 10, "magnetUrl": links[0]},
        ]))
        with patch.object(bridge, "ThreadPoolExecutor") as pool, \
                patch.object(bridge, "PROWLARR_RESULT_CACHE", {}) as cache, \
                patch.object(bridge, "PROWLARR_SEARCH_INTERVAL", 0), \
                patch.object(bridge, "PROWLARR_SEARCH_TIMEOUT", 0), \
                patch.object(bridge, "_available_prowlarr_indexers", return_value=[1, 2]):
            pool.return_value.submit.side_effect = [stalled, ready]
            self.assertEqual(bridge.search_prowlarr_candidates("Show S01", "tv"), links)
            self.assertFalse(cache)

    def test_prowlarr_slow_providers_share_one_search_deadline(self):
        def search(query, media_type, indexers, **kwargs):
            time.sleep(min(kwargs["timeout"], 5))
            raise TimeoutError("slow provider")

        with patch.object(bridge, "PROWLARR_RESULT_CACHE", {}), \
                patch.object(bridge, "PROWLARR_SEARCH_STATE", {"last": 0}), \
                patch.object(bridge, "PROWLARR_SEARCH_INTERVAL", 0), \
                patch.object(bridge, "PROWLARR_SEARCH_TIMEOUT", .3), \
                patch.object(bridge, "_available_prowlarr_indexers", return_value=[1, 4, 5]), \
                patch.object(bridge, "_search_prowlarr_indexers", side_effect=search) as get:
            started = time.monotonic()
            with self.assertRaises(bridge.strict_pipeline.DependencyUnavailable):
                bridge.search_prowlarr_candidates(
                    "Show S01", "tv", series={"tmdbId": "1", "names": ["Show"], "year": 2020})
            self.assertLess(time.monotonic() - started, .9)
            self.assertEqual(sorted(call.args[2] for call in get.call_args_list), [[1], [4], [5]])

    def test_prowlarr_accented_titles_match_unaccented_releases(self):
        link = "magnet:?xt=urn:btih:" + "b" * 40
        with patch.object(bridge, "PROWLARR_RESULT_CACHE", {}), \
                patch.object(bridge, "PROWLARR_SEARCH_STATE", {"last": 0}), \
                patch.object(bridge, "PROWLARR_SEARCH_INTERVAL", 0), \
                patch.object(bridge, "_available_prowlarr_indexers", return_value=[1]), \
                patch.object(bridge, "_search_prowlarr_indexers", return_value=[
                    {"title": "Pokemon.S02.1080p.WEB-DL", "seeders": 3, "magnetUrl": link},
                    {"title": "Pokemon.Origins.S02.1080p", "seeders": 9, "magnetUrl": "magnet:other"}]):
            self.assertEqual(bridge.search_prowlarr_candidates(
                "Pokémon S02", "tv", series={"tmdbId": "60572", "names": ["Pokémon"], "year": 1997}), [link])

    def test_prowlarr_drops_provider_payloads_and_bounds_aggregate_metadata(self):
        class Release(dict):
            pass

        previous = []
        links = ["magnet:?xt=urn:btih:" + value * 40 for value in ("a", "b", "c")]

        def search(query, media_type, indexers, **kwargs):
            release = Release(title="Show S01 1080p", seeders=1,
                              magnetUrl=links[indexers[0] - 1], description="x" * 10000)
            previous.append(weakref.ref(release))
            return [release]

        with patch.object(bridge, "PROWLARR_RESULT_CACHE", {}) as cache, \
                patch.object(bridge, "PROWLARR_SEARCH_STATE", {"last": 0}), \
                patch.object(bridge, "PROWLARR_SEARCH_INTERVAL", 0), \
                patch.object(bridge, "CONTROL_RESPONSE_MAX_BYTES", 250), \
                patch.object(bridge, "_available_prowlarr_indexers", return_value=[1, 2, 3]), \
                patch.object(bridge, "_search_prowlarr_indexers", side_effect=search):
            result = bridge.search_prowlarr_candidates(
                "Show S01", "tv", series={"tmdbId": "1", "names": ["Show"], "year": 2020})
            self.assertEqual(result, links[:2])
            self.assertFalse(cache)
        gc.collect()
        self.assertTrue(previous and all(reference() is None for reference in previous))

    def test_prowlarr_empty_search_is_valid_but_malformed_payload_is_not(self):
        for raw, valid in ((b"[]", True), (b"{}", False), (b"", False), (b"[null]", False)):
            with self.subTest(raw=raw), patch.object(bridge, "http_get", return_value=(raw, 200)):
                if valid:
                    self.assertEqual(bridge._search_prowlarr_indexers("Show S01", "tv", [1]), [])
                else:
                    with self.assertRaises(ValueError):
                        bridge._search_prowlarr_indexers("Show S01", "tv", [1])

    def test_prowlarr_invalid_status_ids_fail_explicitly(self):
        for status in ({}, {"indexerId": None}, {"indexerId": "oops"}, {"indexerId": True}):
            with self.subTest(status=status), \
                    patch.object(bridge, "PROWLARR_INDEXER_CACHE", {"expires": 0, "tv": [], "movie": []}), \
                    patch.object(bridge, "http_get", side_effect=[(b"[]", 200),
                                                               (json.dumps([status]).encode(), 200)]):
                with self.assertRaisesRegex(ValueError, "invalid indexer ID"):
                    bridge._available_prowlarr_indexers("tv")

    def test_prowlarr_legacy_errors_and_successful_strict_empty_search_remain_distinct(self):
        with patch.object(bridge, "PROWLARR_RESULT_CACHE", {}), \
                patch.object(bridge, "PROWLARR_SEARCH_INTERVAL", 0), \
                patch.object(bridge, "_available_prowlarr_indexers", return_value=[1]), \
                patch.object(bridge, "_search_prowlarr_indexers", return_value=[]) as search:
            self.assertEqual(bridge.search_prowlarr_candidates(
                "Show S01", "tv", series={"tmdbId": "1", "names": ["Show"], "year": 2020}), [])
            search.side_effect = TimeoutError("unavailable")
            self.assertIsNone(bridge.search_prowlarr_candidates("Movie", "movie"))

    def test_jellyfin_uses_modern_authorization(self):
        with patch.object(bridge, "JF_KEY", "test-token"):
            self.assertEqual(bridge.jellyfin_headers(),
                             {"Authorization": 'MediaBrowser Token="test-token"'})

    def setUp(self):
        self.directory = tempfile.TemporaryDirectory()
        self.addCleanup(self.directory.cleanup)
        self.root = self.directory.name
        self.patch("STRMROOT", self.root)
        self.patch("JF_STRM_ROOT", "/media/stream-files")
        self.patch("JF_METADATA_PATH", os.path.join(self.root, "jobs.json"))
        self.patch("JF_METADATA_STATE_PATH", os.path.join(self.root, "state.json"))
        self.patch("PLAYBACK_STATE", {"expires": 0, "active": True})
        self.patch("JF_METADATA_MIN_FREE_BYTES", 0)
        self.patch("SUBTITLES", Mock())
        self.patch("gateway_metadata_available", Mock(return_value=True))

    def patch(self, name, value):
        patcher = patch.object(bridge, name, value)
        patcher.start()
        self.addCleanup(patcher.stop)

    def stream(self, name="TV/Test/Test S01E01.strm", source="a"):
        path = os.path.join(self.root, name)
        os.makedirs(os.path.dirname(path), exist_ok=True)
        with open(path, "w") as handle:
            handle.write(f"http://cache:8090/stream/video.mkv?link={source}&index=1&play\n")
        return path

    def item(self, path, **extra):
        with open(path) as handle:
            source = handle.readline().strip()
        return {
            "Id": "item-id",
            "Path": "/media/stream-files/" + os.path.relpath(path, self.root),
            "MediaSources": [{"Path": source}],
            **extra,
        }

    def response(self, headers=None, data=b""):
        response = Mock()
        response.headers = headers or {}
        response.read.return_value = data
        response.__enter__ = Mock(return_value=response)
        response.__exit__ = Mock(return_value=False)
        return response

    def test_metadata_requires_streams_as_well_as_runtime(self):
        self.assertFalse(bridge._jf_metadata_complete({"RunTimeTicks": 100}))
        self.assertFalse(bridge._jf_metadata_complete({
            "RunTimeTicks": 100, "MediaStreams": [{"Type": "Subtitle"}],
        }))
        self.assertTrue(bridge._jf_metadata_complete({
            "RunTimeTicks": 100, "MediaStreams": [{"Type": "Video"}],
        }))

    def test_enqueue_preserves_retry_and_revision_for_same_source(self):
        path = self.stream()
        bridge.enqueue_jf_metadata([path], priority=100)
        jobs = bridge._read_jf_metadata_jobs()
        key, job = next(iter(jobs.items()))
        job.update(attempts=15, nextAttempt=12345)
        bridge._write_jf_metadata_jobs(jobs)
        bridge.enqueue_jf_metadata([path], items={path: self.item(path)}, priority=10)
        current = bridge._read_jf_metadata_jobs()[key]
        self.assertEqual(current["attempts"], 15)
        self.assertEqual(current["revision"], job["revision"])
        self.assertEqual(current["priority"], 10)
        self.assertEqual(current["itemId"], "item-id")

    def test_replaced_source_resets_metadata_job(self):
        path = self.stream()
        bridge.enqueue_jf_metadata([path])
        revision = next(iter(bridge._read_jf_metadata_jobs().values()))["revision"]
        self.stream(source="b")
        bridge.enqueue_jf_metadata([path])
        job = next(iter(bridge._read_jf_metadata_jobs().values()))
        self.assertNotEqual(job["revision"], revision)
        self.assertIn("link=b", job["streamUrl"])

    def test_corrupt_queue_is_not_silently_overwritten(self):
        with open(bridge.JF_METADATA_PATH, "w") as handle:
            handle.write("not json")
        with self.assertRaises(ValueError):
            bridge.enqueue_jf_metadata([self.stream()])
        with open(bridge.JF_METADATA_PATH) as handle:
            self.assertEqual(handle.read(), "not json")

    def test_readiness_is_cache_only(self):
        response = self.response({
            "X-STRM-Cache": "prefix", "X-STRM-Prefix-Bytes": "128",
            "X-STRM-Tail-Bytes": "8", "X-STRM-Metadata-Ready": "true",
        })
        with patch.object(bridge, "urlopen", return_value=response) as opened:
            self.assertTrue(bridge._jf_cache_ready("http://cache/stream/x?link=a"))
        request = opened.call_args.args[0]
        self.assertEqual(request.get_method(), "HEAD")
        self.assertEqual(request.get_header("X-strm-cache-only"), "true")

    def test_full_small_file_does_not_require_a_separate_tail(self):
        with patch.object(bridge, "urlopen", return_value=self.response({
                "X-STRM-Metadata-Ready": "true", "X-STRM-Tail-Bytes": "0"})):
            self.assertTrue(bridge._jf_cache_ready("http://cache/stream/x?link=a"))

    def test_analysis_lease_is_released_even_when_jellyfin_times_out(self):
        prepared = self.response({
            "X-STRM-Analysis-Token": "lease-id", "X-STRM-Analysis-TTL": "240",
        })
        with patch.object(bridge, "urlopen", side_effect=[prepared, self.response()]) as opened, \
                patch.object(bridge, "http_post", side_effect=TimeoutError):
            with self.assertRaises(TimeoutError):
                bridge._jf_analyze_item({"Id": "item"}, "http://cache/stream/x?link=a")
        request = opened.call_args.args[0]
        self.assertEqual(request.get_header("X-strm-analysis"), "complete")
        self.assertEqual(request.get_header("X-strm-analysis-token"), "lease-id")

    def test_metadata_discovery_progresses_during_playback_without_remote_work(self):
        path = self.stream()
        item = self.item(path)
        with patch.object(bridge, "maintenance_deferred", return_value=True), \
                patch.object(bridge, "_jf_media_page", return_value={
                    "Items": [item], "TotalRecordCount": 1}), \
                patch.object(bridge, "_jf_recent_media", return_value=[]), \
                patch.object(bridge, "_jf_cache_ready") as ready, \
                patch.object(bridge, "_jf_analyze_item") as analyze, \
                patch.object(bridge, "urlopen") as opened:
            bridge.jf_metadata_tick()
        self.assertEqual(len(bridge._read_jf_metadata_jobs()), 1)
        self.assertIn("lastDiscovery", bridge._read_jf_metadata_state())
        ready.assert_not_called()
        analyze.assert_not_called()
        opened.assert_not_called()

    def test_metadata_discovery_does_not_wait_for_an_occupied_expensive_slot(self):
        with bridge.MAINTENANCE_LOCK, \
                patch.object(bridge, "discover_jf_metadata") as discover:
            bridge.jf_metadata_tick()
        discover.assert_not_called()

    def test_old_gateway_cannot_start_new_metadata_work(self):
        with patch.object(bridge, "maintenance_deferred", return_value=False), \
                patch.object(bridge, "gateway_metadata_available", return_value=False), \
                patch.object(bridge, "discover_jf_metadata") as discover, \
                patch.object(bridge, "_read_jf_metadata_jobs") as read:
            bridge.jf_metadata_tick()
        discover.assert_called_once()
        read.assert_not_called()

    def foreground_metadata_fixture(self):
        self.patch("JOBS_DIR", os.path.join(self.root, "requests"))
        os.makedirs(bridge.JOBS_DIR)
        job = bridge.enqueue_job("movie", "Test", priority=50)
        job["nextAttempt"] = 0
        bridge._write_job(job)
        path = self.stream()
        bridge.enqueue_jf_metadata([path], items={path: self.item(path)})
        jobs = bridge._read_jf_metadata_jobs()
        for metadata in jobs.values():
            metadata["nextAttempt"] = 0
        bridge._write_jf_metadata_jobs(jobs)
        scheduler_path = os.path.join(self.root, "scheduler.json")
        return job, path, scheduler_path

    def test_three_foreground_attempts_then_one_serialized_metadata_turn(self):
        job, path, scheduler_path = self.foreground_metadata_fixture()

        def analyze(*args):
            self.assertFalse(bridge.MAINTENANCE_LOCK.acquire(blocking=False))
            return True

        with patch.object(bridge, "playback_active", return_value=False), \
                patch.object(bridge, "maintenance_deferred", return_value=True), \
                patch.object(bridge, "_job_result", return_value=False) as work, \
                patch.object(bridge, "_jf_media_page", return_value={
                    "Items": [], "TotalRecordCount": 0}), \
                patch.object(bridge, "_jf_recent_media", return_value=[]), \
                patch.object(bridge, "_jf_item_for_path", return_value=self.item(path)), \
                patch.object(bridge, "_jf_cache_ready", return_value=True), \
                patch.object(bridge, "_jf_analyze_item", side_effect=analyze) as analyzed:
            for n in range(3):
                self.assertTrue(bridge.job_tick())
                self.assertEqual(work.call_count, n + 1)
                analyzed.assert_not_called()
                current = bridge._read_job(bridge._job_path(job["id"]))
                current["nextAttempt"] = 0
                bridge._write_job(current)
            self.assertTrue(bridge.job_tick())
            self.assertEqual(work.call_count, 3)
            analyzed.assert_called_once()
            self.assertEqual(bridge._read_jf_metadata_jobs(), {})
            self.assertEqual(bridge.strict_pipeline.read_json(scheduler_path)["foregroundTurns"], 0)
            self.assertIn("lastDiscovery", bridge._read_jf_metadata_state())
            self.assertTrue(bridge.job_tick())
            self.assertEqual(work.call_count, 4)

    def test_playback_or_session_failure_blocks_fairness_without_consuming_turn(self):
        _, _, scheduler_path = self.foreground_metadata_fixture()
        bridge.strict_pipeline.atomic_json(scheduler_path, {"foregroundTurns": 3})
        with patch.object(bridge, "playback_active", return_value=True), \
                patch.object(bridge, "_jf_metadata_work") as metadata, \
                patch.object(bridge, "_job_result") as work:
            self.assertFalse(bridge.job_tick())
        metadata.assert_not_called()
        work.assert_not_called()
        self.assertEqual(bridge.strict_pipeline.read_json(scheduler_path)["foregroundTurns"], 3)

    def test_viewer_arriving_before_fairness_analysis_prevents_remote_work(self):
        _, path, scheduler_path = self.foreground_metadata_fixture()
        bridge.strict_pipeline.atomic_json(scheduler_path, {"foregroundTurns": 3})
        with patch.object(bridge, "playback_active", side_effect=[False, True]), \
                patch.object(bridge, "_jf_media_page", return_value={
                    "Items": [], "TotalRecordCount": 0}), \
                patch.object(bridge, "_jf_recent_media", return_value=[]), \
                patch.object(bridge, "_jf_item_for_path", return_value=self.item(path)) as lookup, \
                patch.object(bridge, "_jf_analyze_item") as analyze, \
                patch.object(bridge, "urlopen") as opened:
            self.assertTrue(bridge.job_tick())
        lookup.assert_not_called()
        analyze.assert_not_called()
        opened.assert_not_called()

    def test_fairness_keeps_gateway_capability_gate_and_returns_slot_on_error(self):
        _, _, scheduler_path = self.foreground_metadata_fixture()
        bridge.strict_pipeline.atomic_json(scheduler_path, {"foregroundTurns": 3})
        with patch.object(bridge, "playback_active", return_value=False), \
                patch.object(bridge, "gateway_metadata_available", return_value=False), \
                patch.object(bridge, "_jf_metadata_work") as metadata, \
                patch.object(bridge, "_job_result", return_value=False) as work:
            self.assertTrue(bridge.job_tick())
        metadata.assert_not_called()
        work.assert_called_once()
        bridge.strict_pipeline.atomic_json(scheduler_path, {"foregroundTurns": 3})
        current = bridge.list_jobs()[0]
        current["nextAttempt"] = 0
        bridge._write_job(current)
        with patch.object(bridge, "playback_active", return_value=False), \
                patch.object(bridge, "_jf_discover_due_metadata", return_value={}), \
                patch.object(bridge, "_jf_metadata_work", side_effect=OSError("metadata offline")):
            with self.assertRaisesRegex(OSError, "metadata offline"):
                bridge.job_tick()
        self.assertTrue(bridge.MAINTENANCE_LOCK.acquire(blocking=False))
        bridge.MAINTENANCE_LOCK.release()
        self.assertEqual(bridge.strict_pipeline.read_json(scheduler_path)["foregroundTurns"], 0)

    def test_preparation_continues_only_while_a_viewer_needs_no_data(self):
        session = [{"NowPlayingItem": {"Id": "playing"}, "PlayState": {"IsPaused": False}}]
        gateway = {"viewerIdleSeconds": 119}
        clock = [100.0]

        def get(url, **_):
            answer = gateway if url.endswith("/healthz") else session
            if isinstance(answer, Exception):
                raise answer
            return json.dumps(answer).encode(), 200

        with patch.object(bridge, "PLAYBACK_STATE", {"expires": 0, "active": True}), \
                patch.object(bridge, "VIEWER_STATE", {"expires": 0, "needsData": True}), \
                patch.object(bridge.time, "monotonic", side_effect=lambda: clock[0]), \
                patch.object(bridge, "http_get", side_effect=get):
            self.assertTrue(bridge.viewer_needs_data())
            for answer, expected in (({"viewerIdleSeconds": 120}, False), ({"ok": True}, True),
                                     ({"viewerIdleSeconds": 500}, False), (OSError("down"), True)):
                clock[0] += 20
                gateway = answer
                self.assertEqual(bridge.viewer_needs_data(), expected, answer)
            clock[0] += 20
            gateway, session = {"viewerIdleSeconds": 500}, OSError("offline")
            self.assertTrue(bridge.viewer_needs_data())
            clock[0] += 20
            gateway, session = OSError("down"), []
            self.assertFalse(bridge.viewer_needs_data())

    def test_session_failure_defers_maintenance(self):
        with patch.object(bridge, "http_get", side_effect=OSError("offline")):
            self.assertTrue(bridge.playback_active())

    def test_paused_viewer_still_blocks_maintenance(self):
        with patch.object(bridge, "http_get", return_value=(
                json.dumps([{"NowPlayingItem": {"Id": "playing"},
                             "PlayState": {"IsPaused": True}}]).encode(), 200)):
            self.assertTrue(bridge.playback_active())

    def test_item_lookup_uses_supported_id_filter(self):
        path = self.stream()
        item = self.item(path)
        with patch.object(bridge, "http_get", return_value=(
                json.dumps({"Items": [item]}).encode(), 200)) as get:
            self.assertEqual(bridge._jf_item_for_path(item["Path"], item["Id"]), item)
        self.assertIn("/Items?Ids=item-id", get.call_args.args[0])

    def test_discovery_persists_cursor_and_includes_anime(self):
        path = self.stream("Anime/Example/Example S01E01.strm")
        item = self.item(path)
        state = {"cursor": 100}
        with patch.object(bridge, "_jf_media_page", return_value={
                "Items": [item], "TotalRecordCount": 500}), \
                patch.object(bridge, "_jf_recent_media", return_value=[]):
            bridge.discover_jf_metadata(state)
        self.assertEqual(state["cursor"], 101)
        self.assertEqual(bridge._read_jf_metadata_state()["cursor"], 101)
        job = next(iter(bridge._read_jf_metadata_jobs().values()))
        self.assertEqual(job["itemId"], item["Id"])

    def test_discovery_does_not_queue_complete_items(self):
        path = self.stream()
        item = self.item(path, RunTimeTicks=100, MediaStreams=[{"Type": "Video"}])
        with patch.object(bridge, "_jf_media_page", return_value={
                "Items": [item], "TotalRecordCount": 1}), \
                patch.object(bridge, "_jf_recent_media", return_value=[]):
            bridge.discover_jf_metadata({})
        self.assertEqual(bridge._read_jf_metadata_jobs(), {})

    def test_full_metadata_queue_still_enrolls_movies_without_adding_metadata_work(self):
        path = self.stream("Movies/Example.strm")
        item = self.item(path, Type="Movie")
        bridge.enqueue_jf_metadata([path])
        before = bridge._read_jf_metadata_jobs()
        state = {"cursor": 100, "movieAudioCursor": 2}
        with patch.object(bridge, "JF_METADATA_QUEUE_LIMIT", 1), \
                patch.object(bridge, "PREFER_ENGLISH_AUDIO", True), \
                patch.object(bridge, "HLS", Mock()), \
                patch.object(bridge, "_jf_media_page", return_value={
                    "Items": [item], "TotalRecordCount": 4}) as page, \
                patch.object(bridge, "_jf_recent_media") as recent, \
                patch.object(bridge, "enqueue_movie_audio_upgrade") as upgrade, \
                patch.object(bridge, "enqueue_strm_subtitles") as subtitles, \
                patch.object(bridge, "_jf_needs_audio_reprobe") as analyze:
            bridge.discover_jf_metadata(state)
        page.assert_called_once_with(2, bridge.JF_METADATA_PAGE_SIZE, item_types="Movie")
        upgrade.assert_called_once_with(item, path)
        recent.assert_not_called()
        subtitles.assert_not_called()
        analyze.assert_not_called()
        self.assertEqual(bridge._read_jf_metadata_jobs(), before)
        self.assertEqual(state["cursor"], 100)
        self.assertEqual(state["movieAudioCursor"], 3)
        self.assertIn("lastDiscovery", bridge._read_jf_metadata_state())

    def test_full_queue_movie_scan_rejects_stale_sources_and_wraps_its_own_cursor(self):
        path = self.stream("Movies/Example.strm")
        item = self.item(path, Type="Movie", MediaSources=[{"Path": "http://wrong/source"}])
        bridge.enqueue_jf_metadata([path])
        state = {"cursor": 100, "movieAudioCursor": 3}
        with patch.object(bridge, "JF_METADATA_QUEUE_LIMIT", 1), \
                patch.object(bridge, "PREFER_ENGLISH_AUDIO", True), \
                patch.object(bridge, "HLS", Mock()), \
                patch.object(bridge, "_jf_media_page", return_value={"Items": [item], "TotalRecordCount": 4}), \
                patch.object(bridge, "enqueue_movie_audio_upgrade") as upgrade:
            bridge.discover_jf_metadata(state)
        upgrade.assert_not_called()
        self.assertEqual(state["cursor"], 100)
        self.assertEqual(state["movieAudioCursor"], 0)
        for enabled, hls in ((False, Mock()), (True, None)):
            with self.subTest(enabled=enabled, hls=hls), \
                    patch.object(bridge, "JF_METADATA_QUEUE_LIMIT", 1), \
                    patch.object(bridge, "PREFER_ENGLISH_AUDIO", enabled), \
                    patch.object(bridge, "HLS", hls), \
                    patch.object(bridge, "_jf_media_page") as page:
                bridge.discover_jf_metadata(state)
            page.assert_not_called()

    def test_only_one_item_analyzed_per_tick(self):
        paths = [self.stream(f"TV/Test/Test S01E0{n}.strm") for n in range(1, 4)]
        bridge.enqueue_jf_metadata(paths)
        jobs = bridge._read_jf_metadata_jobs()
        for job in jobs.values():
            job["nextAttempt"] = 0
        bridge._write_jf_metadata_jobs(jobs)
        with patch.object(bridge, "maintenance_deferred", return_value=False), \
                patch.object(bridge, "discover_jf_metadata"), \
                patch.object(bridge, "_jf_item_for_path", return_value={"Id": "one"}), \
                patch.object(bridge, "_jf_cache_ready", return_value=True), \
                patch.object(bridge, "_jf_analyze_item", return_value=True) as analyze:
            bridge.jf_metadata_tick()
        self.assertEqual(analyze.call_count, 1)
        self.assertEqual(len(bridge._read_jf_metadata_jobs()), 2)

    def due_metadata(self, paths, priority=0):
        bridge.enqueue_jf_metadata(paths, priority=priority)
        jobs = bridge._read_jf_metadata_jobs()
        order = {path: position for position, path in enumerate(paths)}
        for job in jobs.values():
            if job["localPath"] in order:
                job["nextAttempt"] = order[job["localPath"]]
        bridge._write_jf_metadata_jobs(jobs)

    def test_metadata_groups_rotate_between_analysis_turns(self):
        paths = [self.stream(f"TV/Large/Large S01E{n:02}.strm") for n in range(1, 14)]
        later = self.stream("TV/Later/Later S01E01.strm")
        self.due_metadata(paths + [later])
        with patch.object(bridge, "playback_active", return_value=False), \
                patch.object(bridge, "_jf_item_for_path", side_effect=lambda path, _: {"Id": path}), \
                patch.object(bridge, "_jf_cache_ready", return_value=True), \
                patch.object(bridge, "_jf_analyze_item", return_value=True) as analyze:
            bridge._jf_metadata_work({}, foreground_turn=True)
            bridge._jf_metadata_work(bridge._read_jf_metadata_state(), foreground_turn=True)
        self.assertEqual(analyze.call_count, 2)
        self.assertIn("/Large/", analyze.call_args_list[0].args[0]["Id"])
        self.assertIn("/Later/", analyze.call_args_list[1].args[0]["Id"])

    def test_metadata_groups_share_bounded_readiness_shortlist(self):
        paths = [self.stream(f"TV/Cold/Cold S01E{n:02}.strm", source="cold")
                 for n in range(1, 14)]
        paths.append(self.stream("TV/Ready/Ready S01E01.strm", source="ready"))
        self.due_metadata(paths)
        with patch.object(bridge, "playback_active", return_value=False), \
                patch.object(bridge, "_jf_item_for_path", side_effect=lambda path, _: {"Id": path}), \
                patch.object(bridge, "_jf_cache_ready",
                             side_effect=lambda url: "link=ready" in url) as ready, \
                patch.object(bridge, "_jf_analyze_item", return_value=True) as analyze:
            bridge._jf_metadata_work({"nextWarm": bridge.time.time() + 1000}, foreground_turn=True)
        analyze.assert_called_once()
        self.assertIn("/Ready/", analyze.call_args.args[0]["Id"])
        self.assertLessEqual(ready.call_count, 12)

    def test_metadata_groups_rotate_after_unready_turn(self):
        paths = [self.stream(f"TV/Show{group:02}/Episode{episode}.strm",
                             source="ready" if group == 12 else "cold")
                 for group in range(13) for episode in range(2)]
        self.due_metadata(paths)
        with patch.object(bridge, "playback_active", return_value=False), \
                patch.object(bridge, "_jf_item_for_path", side_effect=lambda path, _: {"Id": path}), \
                patch.object(bridge, "_jf_cache_ready",
                             side_effect=lambda url: "link=ready" in url) as ready, \
                patch.object(bridge, "_jf_analyze_item", return_value=True) as analyze:
            state = {"nextWarm": bridge.time.time() + 1000}
            bridge._jf_metadata_work(state, foreground_turn=True)
            self.assertEqual(ready.call_count, 12)
            analyze.assert_not_called()
            bridge._jf_metadata_work({**state, **bridge._read_jf_metadata_state()},
                                     foreground_turn=True)
        analyze.assert_called_once()
        self.assertIn("/Show12/", analyze.call_args.args[0]["Id"])

    def test_metadata_groups_preserve_priority_after_cursor_group_finishes(self):
        self.due_metadata([self.stream("TV/First/First.strm")])
        self.due_metadata([self.stream("TV/Legacy/Legacy.strm")], priority=100)
        with patch.object(bridge, "playback_active", return_value=False), \
                patch.object(bridge, "_jf_item_for_path", side_effect=lambda path, _: {"Id": path}), \
                patch.object(bridge, "_jf_cache_ready", return_value=True), \
                patch.object(bridge, "_jf_analyze_item", return_value=True) as analyze:
            bridge._jf_metadata_work({}, foreground_turn=True)
            self.due_metadata([self.stream("TV/New/New.strm")])
            bridge._jf_metadata_work(bridge._read_jf_metadata_state(), foreground_turn=True)
        self.assertIn("/First/", analyze.call_args_list[0].args[0]["Id"])
        self.assertIn("/New/", analyze.call_args_list[1].args[0]["Id"])

    def test_cold_jobs_warm_only_once_per_budget(self):
        paths = [self.stream(f"TV/Test/Test S01E0{n}.strm") for n in range(1, 4)]
        bridge.enqueue_jf_metadata(paths)
        jobs = bridge._read_jf_metadata_jobs()
        for job in jobs.values():
            job["nextAttempt"] = 0
        bridge._write_jf_metadata_jobs(jobs)
        with patch.object(bridge, "maintenance_deferred", return_value=False), \
                patch.object(bridge, "discover_jf_metadata"), \
                patch.object(bridge, "_jf_item_for_path", return_value={"Id": "one"}), \
                patch.object(bridge, "_jf_cache_ready", return_value=False), \
                patch.object(bridge, "urlopen", return_value=self.response()) as opened:
            bridge.jf_metadata_tick()
        self.assertEqual(opened.call_count, 1)
        self.assertEqual(opened.call_args.args[0].get_header("X-strm-warm"), "maintenance")

    def test_health_retries_failures_without_starving_new_sources(self):
        self.patch("STRM_HEALTH_BATCH_SIZE", 4)
        media = [(str(n), {"Id": str(n)}) for n in range(20)]
        state = {"cursor": 10, "failures": {"1": 1, "2": 1, "3": 1},
                 "lastProbe": {"1": 50, "2": 10, "3": 20}}
        self.assertEqual(
            [path for path, _, _ in bridge._health_batch(media, state)],
            ["2", "3", "10", "11"],
        )

    def health_rounds(self, outcomes, rounds=3, watching=False):
        self.patch("HEALTH_STATE_PATH", os.path.join(self.root, "health-state"))
        self.patch("STRM_HEALTH_FAILURE_THRESHOLD", 3)
        media = [(name, {"Type": "Movie", "Name": name}) for name in sorted(outcomes)]
        with patch.object(bridge, "_jellyfin_strm_media", return_value=media), \
                patch.object(bridge, "foreground_jobs_pending", return_value=True), \
                patch.object(bridge, "playback_active", return_value=watching), \
                patch.object(bridge, "_existing_stream_healthy", side_effect=lambda path, **kw: outcomes.get(path)) as probe, \
                patch.object(bridge, "enqueue_job") as enqueue:
            for _ in range(rounds):
                bridge.strm_health_tick()
        return probe, [call.kwargs["target_path"] for call in enqueue.call_args_list]

    def test_dead_source_is_replaced_while_requests_wait(self):
        self.assertEqual(self.health_rounds({"dead": False, "good": True}, rounds=2)[1], [])
        self.assertEqual(self.health_rounds({"dead": False, "good": True}, rounds=1)[1], ["dead"])

    def test_outage_or_busy_origin_condemns_nothing(self):
        for outcomes in ({"a": False, "b": False, "c": False, "d": "cached"},
                         {"a": None, "b": True}):
            with self.subTest(outcomes=outcomes):
                self.assertEqual(self.health_rounds(outcomes, rounds=6)[1], [])

    def test_health_checks_stop_when_someone_is_watching(self):
        probe, queued = self.health_rounds({"dead": False, "good": True}, watching=True)
        probe.assert_not_called()
        self.assertEqual(queued, [])

    def test_tv_health_repair_preserves_authoritative_tmdb_identity(self):
        self.patch("HEALTH_STATE_PATH", os.path.join(self.root, "health-state"))
        self.patch("STRM_HEALTH_FAILURE_THRESHOLD", 1)
        media = [("dead", {"Type": "Episode", "SeriesId": "series", "ParentIndexNumber": 2}),
                 ("good", {"Type": "Movie"})]
        with patch.object(bridge, "_jellyfin_strm_media", return_value=media), \
                patch.object(bridge, "playback_active", return_value=False), \
                patch.object(bridge, "_existing_stream_healthy", side_effect=[False, True]), \
                patch.object(bridge, "_jellyfin_series_details", return_value={
                    "Name": "Show", "ProviderIds": {"Tmdb": "7", "Tvdb": "77"}}), \
                patch.object(bridge, "enqueue_job") as enqueue:
            bridge.strm_health_tick()
        self.assertEqual(enqueue.call_args.kwargs["tmdb_id"], 7)
        self.assertEqual(enqueue.call_args.kwargs["external_id"], 77)
        self.assertEqual(enqueue.call_args.kwargs["seasons"], [2])

    def speed_round(self, outcomes, *, watching=False, mutate=None):
        self.patch("HEALTH_STATE_PATH", os.path.join(self.root, "health-state"))
        paths = {name: self.stream("Movies/" + name + ".strm", source=name) for name in outcomes}
        media = [(path, {"Type": "Movie", "Name": name, "RunTimeTicks": 18000000000})
                 for name, path in paths.items()]

        def probe(path, **kwargs):
            name = os.path.basename(path).removesuffix(".strm")
            proof = kwargs["observation"]
            with open(path) as handle:
                proof["source"] = bridge.hashlib.sha256(handle.readline().strip().encode()).hexdigest()
            if kwargs["check_speed"] and outcomes[name] is not None:
                proof.update(speedProbe=True, speedOK=outcomes[name],
                             speedMiBps=0.5 if not outcomes[name] else 2, requiredMiBps=1)
            if mutate:
                mutate(path)
            return True

        with patch.object(bridge, "_jellyfin_strm_media", return_value=media), \
                patch.object(bridge, "playback_active", return_value=watching), \
                patch.object(bridge, "_existing_stream_healthy", side_effect=probe), \
                patch.object(bridge, "enqueue_job") as enqueue:
            bridge.strm_health_tick()
        return enqueue, paths

    def test_slow_responding_source_needs_repeated_corroborated_checks(self):
        for attempt in range(3):
            enqueue, paths = self.speed_round({"slow": False, "fast": True})
            self.assertEqual(enqueue.call_count, int(attempt == 2))
        self.assertEqual(enqueue.call_args.kwargs["target_path"], paths["slow"])
        self.assertTrue(enqueue.call_args.kwargs["speed_repair"])

    def test_slow_speed_without_another_fast_origin_never_condemns(self):
        for _ in range(4):
            enqueue, _ = self.speed_round({"slow": False, "also-slow": False})
            enqueue.assert_not_called()
        self.assertEqual(bridge._read_health_state()["slowFailures"], {})

    def test_recovered_speed_and_changed_pointer_reset_slow_strikes(self):
        for _ in range(2):
            self.speed_round({"slow": False, "fast": True})
        self.speed_round({"slow": True, "fast": True})
        enqueue, _ = self.speed_round({"slow": False, "fast": True})
        enqueue.assert_not_called()
        self.assertEqual(list(bridge._read_health_state()["slowFailures"].values()), [1])
        self.speed_round({"slow": False, "fast": True},
                         mutate=lambda path: self.stream(os.path.relpath(path, self.root), source="new"))
        self.assertEqual(list(bridge._read_health_state()["slowFailures"].values()), [1])

    def test_uncorroborated_and_stale_speed_strikes_cannot_trigger_repair(self):
        self.speed_round({"slow": False, "fast": True})
        self.speed_round({"slow": False, "fast": True})
        enqueue, _ = self.speed_round({"slow": False, "fast": None})
        enqueue.assert_not_called()
        state = bridge._read_health_state()
        state["slowChecked"] = {path: 0 for path in state["slowChecked"]}
        bridge._write_health_state(state)
        enqueue, _ = self.speed_round({"slow": False, "fast": True})
        enqueue.assert_not_called()
        self.assertEqual(list(bridge._read_health_state()["slowFailures"].values()), [1])

    def test_slow_checks_stop_for_viewers_and_have_an_attempt_cap(self):
        enqueue, _ = self.speed_round({"slow": False, "fast": True}, watching=True)
        enqueue.assert_not_called()
        media = [(str(n), {"Type": "Movie", "RunTimeTicks": 1}) for n in range(6)]
        attempts = []

        def probe(path, **kwargs):
            attempts.append(kwargs["check_speed"])
            kwargs["observation"]["speedProbe"] = kwargs["check_speed"]
            return False

        with patch.object(bridge, "_jellyfin_strm_media", return_value=media), \
                patch.object(bridge, "playback_active", return_value=False), \
                patch.object(bridge, "_existing_stream_healthy", side_effect=probe):
            bridge.strm_health_tick()
        self.assertEqual(attempts, [True, True, False, False, False, False])

    def test_slow_repair_cannot_close_just_because_source_delivers_bytes(self):
        self.patch("JOBS_DIR", os.path.join(self.root, "requests"))
        os.makedirs(bridge.JOBS_DIR)
        path = self.stream()
        job = bridge.enqueue_job("tv", "Test", seasons=[1], external_id=7,
                                 target_path=path, priority=100, speed_repair=True)
        with patch.object(bridge, "_existing_stream_healthy", return_value=True) as probe:
            self.assertFalse(bridge.repair_unneeded(job))
        probe.assert_not_called()

    def test_speed_probe_excludes_cold_start_and_yields_mid_read(self):
        path = self.stream()
        total, start = 1024 ** 3, bridge.STRM_HEALTH_PROBE_OFFSET
        size = min(bridge.STRM_HEALTH_SPEED_PROBE_BYTES,
                   bridge.math.ceil(total / 1800 * bridge.STRM_HEALTH_SPEED_FACTOR
                                    * bridge.STRM_HEALTH_SPEED_MIN_SECONDS * 2))
        cache = self.response({"Content-Length": str(total), "X-STRM-Prefix-Bytes": str(start)})
        for rate, expected in ((0.5, False), (2, True)):
            with self.subTest(rate=rate):
                clock = [0]
                response = self.response({"Content-Range": f"bytes {start}-{start + size - 1}/{total}"})
                response.getcode.return_value = 206
                first = [True]

                def read(amount):
                    if first[0]:
                        clock[0] += 10
                        first[0] = False
                    clock[0] += amount / (rate * 1048576)
                    return b"x" * amount

                response.read1.side_effect = read
                observation = {}
                with patch.object(bridge, "foreground_jobs_pending", return_value=False), \
                        patch.object(bridge, "playback_active", return_value=False), \
                        patch.object(bridge.time, "monotonic", side_effect=lambda: clock[0]), \
                        patch.object(bridge, "urlopen", side_effect=[cache, response]):
                    self.assertTrue(bridge._existing_stream_healthy(
                        path, observation=observation, runtime_ticks=18000000000, check_speed=True))
                self.assertIs(observation["speedOK"], expected)
                self.assertAlmostEqual(observation["speedMiBps"], rate)
        with patch.object(bridge, "foreground_jobs_pending", return_value=False), \
                patch.object(bridge, "playback_active", return_value=True), \
                patch.object(bridge, "urlopen", side_effect=[cache, response]):
            self.assertIsNone(bridge._existing_stream_healthy(
                path, observation={}, runtime_ticks=18000000000, check_speed=True))

    def test_foreground_requests_and_unknown_runtime_keep_probe_small(self):
        for pending, runtime in ((True, 18000000000), (False, None), (False, float("nan"))):
            with self.subTest(pending=pending, runtime=runtime):
                size, start = bridge.STRM_HEALTH_PROBE_BYTES, bridge.STRM_HEALTH_PROBE_OFFSET
                cache = self.response({"Content-Length": str(1024 ** 3)})
                response = self.response({"Content-Range": f"bytes {start}-{start + size - 1}/{1024 ** 3}"})
                response.getcode.return_value = 206
                response.read1.side_effect = lambda amount: b"x" * amount
                observation = {}
                with patch.object(bridge, "foreground_jobs_pending", return_value=pending), \
                        patch.object(bridge, "playback_active", return_value=False), \
                        patch.object(bridge, "urlopen", side_effect=[cache, response]) as opened:
                    self.assertTrue(bridge._existing_stream_healthy(
                        self.stream(), observation=observation, runtime_ticks=runtime, check_speed=True))
                self.assertNotIn("speedOK", observation)
                self.assertEqual(opened.call_args.args[0].get_header("Range"), f"bytes={start}-{start + size - 1}")

    def test_speed_checks_use_distinct_ranges_and_ignore_short_partial_samples(self):
        path = self.stream()
        total = 1024 ** 3
        start = bridge.STRM_HEALTH_PROBE_OFFSET + 16 * 1024 ** 2
        size = min(bridge.STRM_HEALTH_SPEED_PROBE_BYTES,
                   bridge.math.ceil(total / 1800 * bridge.STRM_HEALTH_SPEED_FACTOR
                                    * bridge.STRM_HEALTH_SPEED_MIN_SECONDS * 2))
        with open(path) as handle:
            source = bridge.hashlib.sha256(handle.readline().strip().encode()).hexdigest()
        cache = self.response({"Content-Length": str(total)})
        response = self.response({"Content-Range": f"bytes {start}-{start + size - 1}/{total}"})
        response.getcode.return_value = 206
        response.read1.side_effect = lambda amount: b"x" * amount
        observation = {}
        with patch.object(bridge, "foreground_jobs_pending", return_value=False), \
                patch.object(bridge, "playback_active", return_value=False), \
                patch.object(bridge, "urlopen", side_effect=[cache, response]) as opened:
            self.assertTrue(bridge._existing_stream_healthy(
                path, observation=observation, runtime_ticks=18000000000, check_speed=True,
                next_speed_offset=start, expected_source=source))
        self.assertEqual(opened.call_args.args[0].get_header("Range"), f"bytes={start}-{start + size - 1}")
        self.assertEqual(observation["rangeEnd"], start + size)

        remaining = [bridge.STRM_HEALTH_PROBE_BYTES]

        def read(amount):
            if remaining[0] <= 0:
                raise TimeoutError("speed sample stalled after liveness bytes")
            remaining[0] -= amount
            return b"x" * amount

        response.read1.side_effect = read
        with patch.object(bridge, "foreground_jobs_pending", return_value=False), \
                patch.object(bridge, "playback_active", return_value=False), \
                patch.object(bridge, "urlopen", side_effect=[cache, response]):
            observation = {}
            self.assertIsNone(bridge._existing_stream_healthy(
                path, observation=observation, runtime_ticks=18000000000, check_speed=True,
                next_speed_offset=start, expected_source=source))
        self.assertNotIn("speedOK", observation)

    def test_busy_origin_is_not_a_dead_source(self):
        cache = self.response({"Content-Length": "999999999"})
        for code, expected in ((503, None), (500, False)):
            error = bridge.HTTPError("http://origin", code, "", {}, None)
            with self.subTest(code=code), \
                    patch.object(bridge, "gateway_metadata_available", return_value=True), \
                    patch.object(bridge, "urlopen", side_effect=[cache, error]):
                self.assertIs(bridge._existing_stream_healthy(self.stream()), expected)

    def test_repairs_do_not_merge_with_all_season_requests(self):
        self.patch("JOBS_DIR", os.path.join(self.root, "requests"))
        os.makedirs(bridge.JOBS_DIR)
        request = bridge.enqueue_job("tv", "Test", seasons=[1, 2, 3], external_id=7)
        repair = bridge.enqueue_job("tv", "Test", seasons=[2], external_id=7,
                                    target_path=self.stream(), priority=100)
        self.assertNotEqual(request["id"], repair["id"])
        self.assertEqual(repair["seasons"], [2])
        self.assertEqual(bridge._read_job(bridge._job_path(request["id"]))["seasons"], [1, 2, 3])
        duplicate = bridge.enqueue_job("tv", "Test", seasons=[2], external_id=7,
                                       target_path=self.stream(), priority=100)
        self.assertEqual(duplicate["revision"], repair["revision"])

    def test_series_lookup_uses_supported_items_route(self):
        with patch.object(bridge, "http_get", return_value=(
                b'{"Items":[{"Id":"series","ProviderIds":{"Tvdb":"7"}}]}', 200)) as get:
            self.assertEqual(bridge._jellyfin_series_details("series")["ProviderIds"], {"Tvdb": "7"})
        self.assertIn("/Items?Ids=series", get.call_args.args[0])

    def test_health_does_not_accept_a_server_ignoring_ranges(self):
        self.patch("STRM_HEALTH_PROBE_BYTES", 16)
        response = self.response()
        response.getcode.return_value = 200
        response.read1.return_value = b"x" * 16
        with patch.object(bridge, "urlopen", return_value=response):
            self.assertFalse(bridge._existing_stream_healthy(self.stream()))

    def test_health_requires_the_requested_content_range(self):
        self.patch("STRM_HEALTH_PROBE_BYTES", 16)
        response = self.response({"Content-Range": "bytes 0-15/999999999"})
        response.getcode.return_value = 206
        response.read1.return_value = b"x" * 16
        with patch.object(bridge, "urlopen", return_value=response):
            self.assertFalse(bridge._existing_stream_healthy(self.stream()))
        response.headers["Content-Range"] = f"bytes {bridge.STRM_HEALTH_PROBE_OFFSET}-134217743/999999999"
        with patch.object(bridge, "urlopen", return_value=response):
            self.assertTrue(bridge._existing_stream_healthy(self.stream()))

    def test_retry_batch_cursor_never_skips_discovery_items(self):
        self.patch("STRM_HEALTH_BATCH_SIZE", 6)
        media = [(str(n), {"Id": str(n)}) for n in range(24)]
        state = {"cursor": 0, "failures": {"0": 1}}
        seen = set()
        for _ in range(12):
            for path, _, cursor_after in bridge._health_batch(media, state):
                seen.add(path)
                if cursor_after is not None:
                    state["cursor"] = cursor_after
        self.assertEqual(seen, {str(n) for n in range(24)})

    def test_expensive_timeouts_still_consume_tick_budget(self):
        paths = [self.stream(f"TV/Test/Test S01E0{n}.strm") for n in range(1, 4)]
        bridge.enqueue_jf_metadata(paths)
        jobs = bridge._read_jf_metadata_jobs()
        for job in jobs.values():
            job["nextAttempt"] = 0
        for ready in (False, True):
            bridge._write_jf_metadata_jobs(jobs)
            with patch.object(bridge, "maintenance_deferred", return_value=False), \
                    patch.object(bridge, "discover_jf_metadata"), \
                    patch.object(bridge, "_jf_item_for_path", return_value={"Id": "one"}), \
                    patch.object(bridge, "_jf_cache_ready", return_value=ready), \
                    patch.object(bridge, "_jf_analyze_item", side_effect=TimeoutError) as analyze, \
                    patch.object(bridge, "urlopen", side_effect=TimeoutError) as opened:
                bridge.jf_metadata_tick()
            if ready:
                self.assertEqual(analyze.call_count, 1)
            else:
                self.assertEqual(opened.call_count, 1)

    def test_anime_repairs_preserve_actual_destination_and_filename(self):
        path = self.stream("Anime/Example/Alternate Title S01E01.strm")
        files = [{"path": "Release S01E01.mkv", "id": 1, "length": 1000000}]
        with patch.object(bridge, "probe_stream", return_value=True), \
                patch.object(bridge, "wait_for_startup_cache", return_value=True):
            made = bridge._write_tv_episodes("Example", None, files, "b", 1,
                                             os.path.dirname(path))
        self.assertEqual(made, [path])
        with open(path) as handle:
            self.assertIn("link=b", handle.read())
        self.assertFalse(os.path.exists(os.path.join(self.root, "TV")))

    def test_subtitle_publication_refreshes_the_item_not_just_library_event(self):
        path = self.stream()
        with patch.object(bridge, "_jf_item_for_path", return_value=self.item(path)), \
                patch.object(bridge, "http_post", return_value=(b"", 204)) as post, \
                patch.object(bridge, "enqueue_jf_metadata") as metadata:
            self.assertTrue(bridge.jf_subtitle_refresh([path]))
        self.assertIn("/Items/item-id/Refresh?", post.call_args.args[0])
        self.assertIn("MetadataRefreshMode=ValidationOnly", post.call_args.args[0])
        metadata.assert_not_called()

    def test_fully_cached_media_does_not_need_a_healthy_origin(self):
        cache = self.response({
            "Content-Length": "1000", "X-STRM-Prefix-Bytes": "100",
            "X-STRM-Hot-Bytes": "800", "X-STRM-Tail-Bytes": "100",
        })
        with patch.object(bridge, "urlopen", return_value=cache) as opened:
            self.assertTrue(bridge._existing_stream_healthy(self.stream()))
        self.assertEqual(opened.call_count, 1)
        self.assertEqual(opened.call_args.args[0].get_method(), "HEAD")

    def test_health_probes_after_hot_cache_not_cached_opening(self):
        self.patch("STRM_HEALTH_PROBE_BYTES", 16)
        prefix, hot = 134217728, 67108864
        start = prefix + hot
        cache = self.response({
            "Content-Length": "999999999", "X-STRM-Prefix-Bytes": str(prefix),
            "X-STRM-Hot-Bytes": str(hot), "X-STRM-Tail-Bytes": "8388608",
        })
        stream = self.response({"Content-Range": f"bytes {start}-{start + 15}/999999999"})
        stream.getcode.return_value = 206
        stream.read1.return_value = b"x" * 16
        with patch.object(bridge, "urlopen", side_effect=[cache, stream]) as opened:
            self.assertTrue(bridge._existing_stream_healthy(self.stream()))
        self.assertEqual(opened.call_args.args[0].get_header("Range"),
                         f"bytes={start}-{start + 15}")
        self.assertTrue(opened.call_args.args[0].full_url.startswith(bridge.TORR + "/stream/"))

    def test_complete_metadata_with_old_source_is_backfilled(self):
        path = self.stream(source="new")
        item = self.item(path, RunTimeTicks=100, MediaStreams=[{"Type": "Video"}],
                         MediaSources=[{"Path": "http://cache/stream/video.mkv?link=old&index=1"}])
        with patch.object(bridge, "_jf_media_page", return_value={
                "Items": [item], "TotalRecordCount": 1}), \
                patch.object(bridge, "_jf_recent_media", return_value=[]):
            bridge.discover_jf_metadata({})
        self.assertEqual(len(bridge._read_jf_metadata_jobs()), 1)

    def test_source_pointer_refresh_precedes_remote_media_analysis(self):
        path = self.stream(source="new")
        item = self.item(path)
        source_url = item["MediaSources"][0]["Path"]
        item["MediaSources"] = [{"Path": "http://cache/stream/video?link=old&index=1"}]
        source = {"Path": source_url, "RunTimeTicks": 100,
                  "MediaStreams": [{"Type": "Video", "Width": 1280}]}
        prepared = self.response({
            "X-STRM-Analysis-Token": "lease", "X-STRM-Analysis-TTL": "240",
        })
        leased = False

        def lease(request, **kwargs):
            nonlocal leased
            if request.get_header("X-strm-analysis") == "prepare":
                leased = True
                return prepared
            self.assertTrue(leased)
            leased = False
            return self.response()

        def post_item(url, **kwargs):
            self.assertTrue(leased)
            if "/Refresh?" in url:
                # Jellyfin can report no file change after a validation pass.
                if "MetadataRefreshMode=FullRefresh" in url:
                    item["MediaSources"] = [source]
                return b"", 204
            self.assertIn("/PlaybackInfo?", url)
            self.assertTrue(bridge._jf_source_matches(item, source_url))
            return json.dumps({"MediaSources": [source]}).encode(), 200

        with patch.object(bridge, "urlopen", side_effect=lease), \
                patch.object(bridge, "http_get", side_effect=lambda *a, **kw: (
                    json.dumps({"Items": [item]}).encode(), 200)), \
                patch.object(bridge, "http_post", side_effect=post_item) as post, \
                patch.object(bridge.time, "monotonic", side_effect=range(0, 100, 10)), \
                patch.object(bridge.time, "sleep"):
            self.assertTrue(bridge._jf_analyze_item(item, source_url))
        self.assertFalse(leased)
        self.assertEqual(post.call_count, 2)
        self.assertIn("/Refresh?", post.call_args_list[0].args[0])
        self.assertIn("/PlaybackInfo?", post.call_args_list[1].args[0])

    def test_current_source_analysis_does_not_force_metadata_refresh(self):
        item = self.item(self.stream())
        source_url = item["MediaSources"][0]["Path"]
        source = {"Path": source_url, "RunTimeTicks": 100,
                  "MediaStreams": [{"Type": "Video"}]}
        prepared = self.response({
            "X-STRM-Analysis-Token": "lease", "X-STRM-Analysis-TTL": "240",
        })
        with patch.object(bridge, "urlopen", side_effect=[prepared, self.response()]), \
                patch.object(bridge, "http_post", return_value=(
                    json.dumps({"MediaSources": [source]}).encode(), 200)) as post:
            self.assertTrue(bridge._jf_analyze_item(item, source_url))
        self.assertEqual(post.call_count, 1)
        self.assertIn("/PlaybackInfo?", post.call_args.args[0])

    def test_source_refresh_cannot_run_without_an_analysis_lease(self):
        item = self.item(self.stream())
        with patch.object(bridge, "urlopen", return_value=self.response()), \
                patch.object(bridge, "http_post") as post:
            with self.assertRaisesRegex(ValueError, "analysis lease"):
                bridge._jf_analyze_item(item, "http://cache/stream/video?link=new&index=1")
        post.assert_not_called()

    def test_publication_invalidates_existing_targets_without_remote_probe_fanout(self):
        path = self.stream(source="new")
        item = self.item(path)
        source_url = item["MediaSources"][0]["Path"]
        item["MediaSources"] = [{"Path": "http://cache/stream/video?link=old&index=1"}]

        def refresh(url, **kwargs):
            if "MetadataRefreshMode=FullRefresh" in url:
                item["MediaSources"] = [{"Path": source_url}]
            return b"", 204

        with patch.object(bridge, "_jf_media_page", return_value={
                "Items": [{"Id": item["Id"], "Path": item["Path"]}], "TotalRecordCount": 1}) as page, \
                patch.object(bridge, "http_get", side_effect=lambda *_, **__: (
                    json.dumps({"Items": [item]}), 200)), \
                patch.object(bridge, "http_post", side_effect=refresh) as post, \
                patch.object(bridge, "urlopen") as origin:
            bridge._jf_invalidate_strm_targets([path])
            self.assertTrue(bridge._jf_source_matches(item, source_url))
            bridge._jf_invalidate_strm_targets([path])
        self.assertEqual(post.call_count, 1)
        self.assertEqual({call.kwargs["fields"] for call in page.call_args_list}, {"Path"})
        self.assertNotIn("PlaybackInfo", post.call_args.args[0])
        origin.assert_not_called()

    def test_waiting_requests_do_not_hold_subtitles_back(self):
        class Stop(Exception):
            pass

        for watching in (False, True):
            wake = Mock()
            wake.wait.side_effect = Stop
            with self.subTest(watching=watching), patch.object(bridge, "jf_metadata_tick"), \
                    patch.object(bridge, "SUBTITLES") as subtitles, \
                    patch.object(bridge, "foreground_jobs_pending", return_value=True), \
                    patch.object(bridge, "playback_active", return_value=watching), \
                    patch.object(bridge, "JF_METADATA_WAKE", wake), self.assertRaises(Stop):
                bridge.jf_metadata_worker()
            self.assertEqual(subtitles.tick.called, not watching)


if __name__ == "__main__":
    unittest.main()
