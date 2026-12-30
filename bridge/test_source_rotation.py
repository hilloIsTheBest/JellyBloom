import os
import unittest
from unittest.mock import patch
from urllib.parse import parse_qs, urlparse

import strict_pipeline as strict
import webhook as bridge
from test_strict_pipeline import PipelineTests


class SourceRotationTests(PipelineTests):
    def clear_warm_cooldowns(self, job):
        state = self.state(job)
        state.update(nextWarm=0, warmCooldowns={})
        self.save_state(job, state)

    def assert_fair_preparation(self, split):
        first = self.links[0]
        second = "b" * 40 if split else first
        if split:
            self.links = [first, second]
            self.file_sets = {first: [self.files[0]], second: [self.files[1]]}
        self.cache_unknown = {(first, 1), (second, 2)}
        job = self.enqueue()
        with patch.dict(bridge.STRICT_SETTINGS, warmSources=1):
            bridge.job_tick()
            self.assertEqual(self.warms, [(first, 1)])
            self.retry(job)
            bridge.job_tick()
            self.assertEqual(self.warms, [(first, 1), (second, 2)],
                             "a later episode must not starve behind the first")
            self.retry(job)
            bridge.job_tick()
            self.assertEqual(len(self.warms), 2, "rotation must not bypass per-source warm cooldown")
            self.clear_warm_cooldowns(job)
            self.retry(job)
            bridge.job_tick()
            self.assertEqual(self.warms[-1], (first, 1))
            self.assertEqual(self.visible(), [])
        self.assertEqual(len(self.warms), 3)
        self.full = set(self.cache_unknown)
        self.cache_unknown.clear()
        self.retry(job)
        bridge.job_tick()
        self.assertEqual(self.read(job)["status"], "fulfilled")
        self.assertEqual(len(self.visible()), 2)

    def test_complete_pack_preparation_rotates_without_starving_later_episodes(self):
        self.assert_fair_preparation(split=False)

    def test_assembled_season_preparation_rotates_across_source_hashes(self):
        self.assert_fair_preparation(split=True)

    def test_one_attempt_warms_every_cold_episode_of_a_season_within_budget(self):
        second = "b" * 40
        self.links = [self.links[0], second]
        self.file_sets = {self.links[0]: [self.files[0]], second: [self.files[1]]}
        self.cache_unknown = {(self.links[0], 1), (second, 2)}
        job = self.enqueue()
        bridge.job_tick()
        self.assertEqual(sorted(self.warms), sorted(self.cache_unknown))
        self.retry(job)
        bridge.job_tick()
        self.assertEqual(len(self.warms), 2, "cooling sources are not resubmitted")

    def assert_alternative_warms_are_fair(self, assembled):
        self.links = [letter * 40 for letter in "abc"]
        if assembled:
            self.file_sets[self.links[0]] = self.files[:1]
        self.cache_unknown = {(hash_, file["id"])
                              for hash_ in self.links
                              for file in self.file_sets.get(hash_, self.files)}
        job = self.enqueue()
        budget = bridge.STRICT_SETTINGS["warmSources"]
        for turn in range(12):
            if turn:
                self.clear_warm_cooldowns(job)
                self.retry(job)
            before = len(self.warms)
            bridge.job_tick()
            submitted = self.warms[before:]
            self.assertTrue(1 <= len(submitted) <= budget, "bounded warms per turn")
            self.assertEqual(len(set(submitted)), len(submitted), "no duplicate warm within a turn")
            self.assertEqual(self.state(job)["preparationFailures"], {})
            self.assertEqual(self.state(job)["evidence"], {})
            self.assertEqual(self.visible(), [])
        self.assertEqual(set(self.warms), self.cache_unknown)
        for source in self.cache_unknown:
            self.assertGreaterEqual(self.warms.count(source), 2,
                                    "every alternative must be revisited without inventing a source failure")
        self.assertEqual(self.probes, [])

    def test_complete_pack_warming_revisits_every_alternative_for_each_episode(self):
        self.assert_alternative_warms_are_fair(assembled=False)

    def test_assembly_warming_revisits_every_alternative_for_each_episode(self):
        self.assert_alternative_warms_are_fair(assembled=True)

    def observe_stall(self, attempts=3, failures=3, epoch="gateway-one"):
        original = self.open
        headers = {
            "X-STRM-Maintenance-Epoch": epoch,
            "X-STRM-Maintenance-Attempts": str(attempts),
            "X-STRM-Maintenance-No-Progress": str(failures),
            "X-STRM-Maintenance-At": str(int(strict.time.time())),
            "X-STRM-Maintenance-Bytes": "42",
        }

        def observed(request, timeout):
            result = original(request, timeout)
            query = parse_qs(urlparse(request.full_url).query)
            if (request.get_header("X-strm-cache-only") == "true"
                    and (query["link"][0], int(query["index"][0])) in self.cache_unknown):
                result.headers.update(headers)
            return result

        self.opened.side_effect = observed
        return headers

    def save_state(self, job, state):
        strict.atomic_json(os.path.join(self.library, ".strmbridge", "pipeline", job["id"] + ".json"), state)

    def test_stalled_file_rotates_and_full_worker_assembles_alternative_without_losing_good_files(self):
        original, alternate = self.links[0], "b" * 40
        self.cache_unknown.add((original, 2))
        self.full.add((original, 1))
        job = self.enqueue()
        job.update(attempts=100, failureStreak=100)
        bridge._write_job(job)
        bridge.job_tick()
        first = self.state(job)
        self.assertEqual(len(self.warms), 1)
        self.observe_stall()
        self.retry(job)
        bridge.job_tick()
        state = self.state(job)
        self.assertEqual(self.read(job)["failureClass"], "source-rotation")
        self.assertEqual(self.read(job)["failureStreak"], 0)
        self.assertLess(self.read(job)["nextAttempt"] - strict.time.time(), 331)
        self.assertEqual(state["evidence"], first["evidence"])
        self.assertEqual(len(self.warms), 1)
        self.assertEqual(self.visible(), [])
        self.assertEqual(len(state["preparationFailures"]), 1)
        self.links = [original, alternate]
        self.file_sets[alternate] = [self.files[1]]
        self.full.add((alternate, 2))
        self.retry(job)
        bridge.job_tick()
        self.assertEqual(self.read(job)["status"], "fulfilled")
        self.assertEqual(len(self.visible()), 2)
        sources = {entry["episode"]["number"]: entry["source"]["hash"]
                   for entry in self.state(job)["admitted"].values()}
        self.assertEqual(sources, {1: original, 2: alternate})
        self.assertIn("Show S01E02", [call.args[0] for call in self.search.call_args_list])
        self.assertEqual(self.probes, [])

    def test_same_observation_cannot_repeatedly_cool_source_after_expiry(self):
        self.cache_unknown.add((self.links[0], 2))
        self.observe_stall()
        job = self.enqueue()
        bridge.job_tick()
        state = self.state(job)
        failure = next(iter(state["preparationFailures"].values()))
        failure["until"] = strict.time.time() - 1
        self.save_state(job, state)
        self.retry(job)
        bridge.job_tick()
        self.assertEqual(self.read(job)["failureClass"], "cache-preparation")
        self.assertEqual(next(iter(self.state(job)["preparationFailures"].values()))["until"], failure["until"])
        headers = self.observe_stall(attempts=6, failures=6)
        self.retry(job)
        bridge.job_tick()
        self.assertEqual(self.read(job)["failureClass"], "source-rotation")
        self.assertEqual(next(iter(self.state(job)["preparationFailures"].values()))["attempts"], int(headers["X-STRM-Maintenance-Attempts"]))

    def test_gateway_restart_requires_new_failures_not_old_counter_arithmetic(self):
        self.cache_unknown.add((self.links[0], 2))
        self.observe_stall(attempts=100, failures=3)
        job = self.enqueue()
        bridge.job_tick()
        state = self.state(job)
        next(iter(state["preparationFailures"].values()))["until"] = strict.time.time() - 1
        self.save_state(job, state)
        self.observe_stall(attempts=2, failures=2, epoch="gateway-two")
        self.retry(job)
        bridge.job_tick()
        self.assertEqual(self.read(job)["failureClass"], "cache-preparation")
        self.observe_stall(attempts=3, failures=3, epoch="gateway-two")
        self.retry(job)
        bridge.job_tick()
        self.assertEqual(self.read(job)["failureClass"], "source-rotation")

    def test_isolated_failures_across_gateway_restarts_add_up_to_a_rotation(self):
        self.cache_unknown.add((self.links[0], 2))
        headers = self.observe_stall(attempts=1, failures=1)
        job = self.enqueue()
        now = int(strict.time.time())
        for turn, expected in enumerate(("cache-preparation", "cache-preparation", "source-rotation")):
            headers["X-STRM-Maintenance-Epoch"] = f"gateway-{turn}"
            headers["X-STRM-Maintenance-At"] = str(now - 30 + turn)
            self.retry(job)
            bridge.job_tick()
            self.assertEqual(self.read(job)["failureClass"], expected)
            if turn == 0:
                # Seeing the same result again is not another failure.
                self.retry(job)
                bridge.job_tick()
        self.assertEqual(self.state(job)["preparationStrikes"], {})

    def test_new_bytes_restart_the_failure_count(self):
        self.cache_unknown.add((self.links[0], 2))
        headers = self.observe_stall(attempts=1, failures=1)
        job = self.enqueue()
        now = int(strict.time.time())
        for turn in range(4):
            headers["X-STRM-Maintenance-At"] = str(now - 30 + turn)
            headers["X-STRM-Maintenance-Bytes"] = str(100 * (turn // 2))
            self.retry(job)
            bridge.job_tick()
            self.assertEqual(self.read(job)["failureClass"], "cache-preparation")
        self.assertEqual(self.state(job)["preparationFailures"], {})

    def split_season_with_alternative(self):
        self.links = [letter * 40 for letter in "abc"]
        self.file_sets = {self.links[0]: [self.files[0]], self.links[1]: [self.files[1]],
                          self.links[2]: [self.files[1]]}
        self.cache_unknown = {(self.links[0], 1), (self.links[1], 2), (self.links[2], 2)}

    def test_only_one_copy_of_an_episode_is_prepared_until_it_fails(self):
        self.split_season_with_alternative()
        job = self.enqueue()
        bridge.job_tick()
        self.assertEqual(sorted(index for _, index in self.warms), [1, 2])
        self.retry(job)
        bridge.job_tick()
        self.assertEqual(len(self.warms), 2, "a healthy wait must not start the alternative")
        self.observe_stall(attempts=1, failures=1)
        self.retry(job)
        bridge.job_tick()
        self.assertEqual({source for source in self.warms if source[1] == 2},
                         {(self.links[1], 2), (self.links[2], 2)})

    def test_every_copy_of_the_last_episode_is_prepared_at_once(self):
        self.split_season_with_alternative()
        self.cache_unknown.discard((self.links[0], 1))
        self.full.add((self.links[0], 1))
        job = self.enqueue()
        for _ in range(2):
            bridge.job_tick()
            self.retry(job)
        self.assertEqual(set(self.warms), {(self.links[1], 2), (self.links[2], 2)})
        self.assertNotEqual(self.read(job)["status"], "fulfilled")

    def test_failed_copy_forces_a_search_only_when_spares_run_low(self):
        first = self.links[0]
        for spares, searches in (("bcd", 1), ("bc", 2)):
            with self.subTest(copies=len(spares)):
                self.links = [first] + [letter * 40 for letter in spares]
                self.file_sets = {first: [self.files[0]],
                                  **{hash_: [self.files[1]] for hash_ in self.links[1:]}}
                self.cache_unknown = {(first, 1)} | {(hash_, 2) for hash_ in self.links[1:]}
                job = self.enqueue()
                bridge.job_tick()
                state = self.state(job)
                failed = next(source for candidate in state["seasons"]["1"]["candidates"]
                              for source in candidate["sources"].values()
                              if source["hash"] == self.links[1])
                state["preparationFailures"][strict.preparation_key(failed)] = {
                    "until": strict.time.time() + 3600}
                self.save_state(job, state)
                self.search.reset_mock()
                self.retry(job)
                bridge.job_tick()
                self.assertEqual(self.search.call_count, searches - 1)
                self.tearDown()
                self.setUp()

    def test_cached_alternative_is_used_while_another_copy_is_waiting(self):
        self.split_season_with_alternative()
        job = self.enqueue()
        bridge.job_tick()
        waiting = next(hash_ for hash_, index in self.warms if index == 2)
        other = next(hash_ for hash_ in self.links[1:] if hash_ != waiting)
        for source in ((self.links[0], 1), (other, 2)):
            self.cache_unknown.discard(source)
            self.full.add(source)
        self.retry(job)
        bridge.job_tick()
        self.assertEqual(self.read(job)["status"], "fulfilled")

    def test_unproven_gap_is_recorded_for_scheduling(self):
        self.cache_unknown.add((self.links[0], 2))
        self.full.add((self.links[0], 1))
        job = self.enqueue()
        bridge.job_tick()
        self.assertEqual(len(self.read(job)["missingEpisodeIds"]), 2)
        self.assertEqual(self.read(job)["nearestGap"], 1)

    def test_waiting_progressing_or_stale_observations_do_not_rotate(self):
        for attempts, failures, age in ((10, 0, 0), (10, 2, 0), (10, 10, 7201)):
            with self.subTest(attempts=attempts, failures=failures, age=age):
                self.cache_unknown.add((self.links[0], 2))
                headers = self.observe_stall(attempts=attempts, failures=failures)
                headers["X-STRM-Maintenance-At"] = str(int(strict.time.time()) - age)
                job = self.enqueue()
                self.retry(job)
                bridge.job_tick()
                self.assertEqual(self.read(job)["failureClass"], "cache-preparation")
                self.assertEqual(self.state(job)["preparationFailures"], {})

    def test_invalid_telemetry_is_dependency_failure_not_source_rejection(self):
        self.cache_unknown.add((self.links[0], 2))
        headers = self.observe_stall()
        headers["X-STRM-Maintenance-Attempts"] = "1"
        job = self.enqueue()
        bridge.job_tick()
        self.assertEqual(self.read(job)["failureClass"], "dependency-unavailable")
        self.assertEqual(self.state(job)["preparationFailures"], {})
        self.assertEqual(self.warms, [])

    def test_repeated_below_floor_transfers_rotate_without_discarding_cached_bytes(self):
        bridge.TORR_STREAM_MIN_MIBPS = .5
        self.cache_unknown.add((self.links[0], 2))
        headers = self.observe_stall(attempts=3, failures=0)
        headers["X-STRM-Maintenance-Slow-Progress"] = "3"
        job = self.enqueue()
        bridge.job_tick()
        self.assertEqual(self.read(job)["failureClass"], "source-rotation")
        failure = next(iter(self.state(job)["preparationFailures"].values()))
        self.assertEqual(failure["bytes"], 42)
        self.assertEqual(failure["slowProgress"], 3)
        self.assertIn("below-floor warms", self.read(job)["lastError"])
        # The same telemetry is consumed once, just like no-progress failures.
        state = self.state(job)
        next(iter(state["preparationFailures"].values()))["until"] = strict.time.time() - 1
        self.save_state(job, state)
        self.retry(job)
        bridge.job_tick()
        self.assertEqual(self.read(job)["failureClass"], "cache-preparation")

    def test_slow_source_telemetry_respects_custom_lower_playback_floor(self):
        self.cache_unknown.add((self.links[0], 2))
        headers = self.observe_stall(attempts=3, failures=0)
        headers["X-STRM-Maintenance-Slow-Progress"] = "3"
        job = self.enqueue()
        bridge.job_tick()
        self.assertEqual(self.read(job)["failureClass"], "cache-preparation")
        self.assertEqual(self.state(job)["preparationFailures"], {})

    def test_previous_warm_is_checked_even_when_another_cold_episode_would_stop_candidate(self):
        bridge.STRICT_SETTINGS["warmSources"] = 1
        bridge.TORR_STREAM_MIN_MIBPS = .5
        self.cache_unknown = {(self.links[0], 1), (self.links[0], 2)}
        job = self.enqueue()
        bridge.job_tick()
        self.assertEqual(self.warms, [(self.links[0], 1)])
        state = self.state(job)
        state["nextWarm"] = 0
        self.save_state(job, state)
        original = self.open
        def stalled_first(request, timeout):
            result = original(request, timeout)
            query = parse_qs(urlparse(request.full_url).query)
            if (request.get_header("X-strm-cache-only") == "true"
                    and query.get("index") == ["1"]):
                result.headers.update({
                    "X-STRM-Maintenance-Epoch": "gateway-slow",
                    "X-STRM-Maintenance-Attempts": "3",
                    "X-STRM-Maintenance-No-Progress": "0",
                    "X-STRM-Maintenance-Slow-Progress": "3",
                    "X-STRM-Maintenance-At": str(int(strict.time.time())),
                    "X-STRM-Maintenance-Bytes": "42",
                })
            return result
        self.opened.side_effect = stalled_first
        self.retry(job)
        bridge.job_tick()
        self.assertEqual(self.read(job)["failureClass"], "source-rotation")
        self.assertEqual(self.warms, [(self.links[0], 1)])


def load_tests(loader, tests, pattern):
    return unittest.TestSuite(
        SourceRotationTests(name) for name in SourceRotationTests.__dict__
        if name.startswith("test_"))
