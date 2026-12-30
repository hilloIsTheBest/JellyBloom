import copy
import json
import os
import tempfile
import unittest
from types import SimpleNamespace
from unittest.mock import patch
from urllib.parse import parse_qs, urlparse

import webhook as bridge


class DownloadRecoveryTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.now = 1791516000
        self.series = {"id": 35, "tvdbId": 275274, "monitored": True,
                       "seasons": [{"seasonNumber": s, "monitored": True} for s in (0, 9)]}
        self.episodes = [
            {"id": 465 + n, "seasonNumber": 9, "episodeNumber": n,
             "airDateUtc": "2026-07-01T03:00:00Z", "monitored": True,
             "hasFile": n in (1, 7, 8, 10)}
            for n in range(1, 11)
        ]
        self.requests = [{"id": 138, "status": 2, "serverId": 1,
                          "media": {"mediaType": "tv", "tvdbId": 275274},
                          "seasons": [{"seasonNumber": 0}, {"seasonNumber": 9}]}]
        self.servers = [{"id": 1, "hostname": "sonarr", "port": 8989,
                         "activeDirectory": "/data/media/Shows", "apiKey": "test-only"}]
        self.commands = []
        self.queue = []
        for name, value in [
            ("JOBS_DIR", os.path.join(self.temp.name, "jobs")),
            ("STRMROOT", self.temp.name), ("SONARR_PARTIAL_RETRY_ENABLED", True),
            ("SEERR_URL", "http://seerr"), ("SEERR_KEY", "test-only"),
        ]:
            patcher = patch.object(bridge, name, value)
            patcher.start()
            self.addCleanup(patcher.stop)
        self.clock = self.patch(bridge.time, "time", return_value=self.now)
        self.patch(bridge.os, "statvfs", return_value=SimpleNamespace(
            f_bavail=400 * 1024**3, f_frsize=1))
        self.get = self.patch(bridge, "http_get", side_effect=self.api_get)
        self.post = self.patch(bridge, "http_post", return_value=(
            b'{"id":123,"status":"queued"}', 201))
        self.log = self.patch(bridge, "log")

    def patch(self, target, name, **kwargs):
        patcher = patch.object(target, name, **kwargs)
        result = patcher.start()
        self.addCleanup(patcher.stop)
        return result

    def api_get(self, url, **kwargs):
        path = urlparse(url).path
        if path == "/api/v1/settings/sonarr":
            result = self.servers
        elif path.endswith("/command"):
            result = self.commands
        elif path.endswith("/queue"):
            page = int(parse_qs(urlparse(url).query)["page"][0])
            result = {"records": self.queue[(page - 1) * 100:page * 100],
                      "totalRecords": len(self.queue)}
        elif path.endswith("/series"):
            result = [self.series]
        elif path.endswith("/episode"):
            result = self.episodes
        else:
            raise AssertionError(url)
        return json.dumps(result).encode(), 200

    def state(self):
        return bridge.strict_pipeline.read_json(os.path.join(self.temp.name, "download-retry.json"))

    def run_recovery(self):
        bridge.retry_partial_downloads(self.requests)

    def test_searches_exact_six_missing_episodes_without_changing_request_or_profile(self):
        original = copy.deepcopy(self.requests)
        self.run_recovery()
        self.assertEqual(self.post.call_args.kwargs["data"],
                         {"name": "EpisodeSearch", "episodeIds": [467, 468, 469, 470, 471, 474]})
        self.assertEqual(self.requests, original)
        self.assertEqual(self.post.call_count, 1)
        self.assertEqual(self.state()["seasons"]["1:35:9"]["commandId"], 123)
        self.assertEqual(self.state()["nextCheck"], self.now + 3600)

    def test_cooldowns_survive_reentry_and_season_retries_after_six_hours(self):
        self.run_recovery()
        self.run_recovery()
        self.clock.return_value = self.now + 3600
        self.run_recovery()
        self.assertEqual(self.post.call_count, 1)
        self.clock.return_value = self.now + 21601
        self.run_recovery()
        self.assertEqual(self.post.call_count, 2)

    def test_pending_imports_and_second_queue_page_prevent_duplicate_searches(self):
        self.queue = [{"seriesId": 999, "episodeId": n} for n in range(100)]
        self.queue += [{"seriesId": 35, "episodeId": 467, "status": "completed"}]
        self.run_recovery()
        self.assertNotIn(467, self.post.call_args.kwargs["data"]["episodeIds"])

    def test_unknown_episode_in_series_queue_blocks_ambiguous_pack_duplicates(self):
        self.queue = [{"seriesId": 35}]
        self.run_recovery()
        self.post.assert_not_called()

    def test_active_native_search_defers_without_accepted_cooldown(self):
        self.commands = [{"name": "EpisodeSearch", "status": "started"}]
        self.run_recovery()
        self.post.assert_not_called()
        self.assertNotIn("seasons", self.state())
        self.assertEqual(self.state()["nextCheck"], self.now + 300)
        self.log.assert_called()

    def test_unmonitored_future_and_undated_episodes_are_not_searched(self):
        self.episodes[1]["monitored"] = False
        self.episodes[2]["airDateUtc"] = "2999-01-01T00:00:00Z"
        self.episodes[3].pop("airDateUtc")
        self.run_recovery()
        self.assertEqual(self.post.call_args.kwargs["data"]["episodeIds"], [470, 471, 474])

    def test_unmonitored_series_and_season_are_not_reenabled(self):
        self.series["monitored"] = False
        self.run_recovery()
        self.post.assert_not_called()
        self.series["monitored"] = True
        self.series["seasons"][1]["monitored"] = False
        self.clock.return_value += 301
        self.run_recovery()
        self.post.assert_not_called()

    def test_declined_requests_and_unrequested_seasons_do_not_create_downloads(self):
        self.requests[0]["status"] = 3
        self.run_recovery()
        self.get.assert_not_called()
        self.requests[0]["status"] = 2
        self.requests[0]["seasons"] = [{"seasonNumber": 0}]
        self.run_recovery()
        self.post.assert_not_called()

    def test_completed_request_with_monitored_partial_season_is_retried(self):
        self.requests[0]["status"] = 5
        self.run_recovery()
        self.post.assert_called_once()

    def test_complete_and_entirely_absent_seasons_are_out_of_partial_recovery_scope(self):
        for present in (True, False):
            for e in self.episodes:
                e["hasFile"] = present
            self.run_recovery()
            self.post.assert_not_called()
            self.clock.return_value += 301

    def test_stream_spoof_server_never_receives_download_commands(self):
        self.servers[0]["activeDirectory"] = bridge.SPOOF_ROOT_TV
        self.run_recovery()
        self.post.assert_not_called()
        self.assertEqual(self.get.call_count, 1)

    def test_normal_seasons_before_specials_and_batch_rotation(self):
        specials = [{**self.episodes[0], "id": 1000 + n, "seasonNumber": 0,
                     "episodeNumber": n, "hasFile": n == 0} for n in range(15)]
        self.episodes.extend(specials)
        self.run_recovery()
        self.assertEqual(self.post.call_args.kwargs["data"]["episodeIds"][0], 467)
        self.clock.return_value += 3601
        self.run_recovery()
        self.assertEqual(self.post.call_args.kwargs["data"]["episodeIds"], list(range(1001, 1007)))
        for e in self.episodes:
            if e["seasonNumber"] == 9:
                e["hasFile"] = True
        self.clock.return_value += 21601
        self.run_recovery()
        self.assertEqual(self.post.call_args.kwargs["data"]["episodeIds"], list(range(1007, 1013)))

    def test_api_failure_is_visible_and_does_not_create_success_receipt(self):
        self.post.side_effect = TimeoutError("Sonarr timed out")
        self.run_recovery()
        self.assertIn("TimeoutError", self.state()["lastError"])
        self.assertNotIn("seasons", self.state())
        self.log.assert_called()
        self.run_recovery()
        self.assertEqual(self.post.call_count, 1)

    def test_unaccepted_command_is_not_success(self):
        self.post.return_value = (b'{"id":123,"status":"failed"}', 201)
        self.run_recovery()
        self.assertIn("did not accept", self.state()["lastError"])
        self.assertNotIn("seasons", self.state())

    def test_queue_inventory_truncation_fails_closed(self):
        self.queue = [{"seriesId": 999, "episodeId": n} for n in range(1001)]
        self.run_recovery()
        self.post.assert_not_called()
        self.assertIn("bounded recovery inventory", self.state()["lastError"])

    def test_disk_reserve_blocks_search_not_existing_files(self):
        bridge.os.statvfs.return_value.f_bavail = 64 * 1024**3
        self.run_recovery()
        self.post.assert_not_called()
        self.assertIn("free-space reserve", self.state()["lastError"])
        self.get.assert_not_called()

    def test_disable_switch_prevents_native_calls(self):
        with patch.object(bridge, "SONARR_PARTIAL_RETRY_ENABLED", False):
            self.run_recovery()
        self.get.assert_not_called()
        self.post.assert_not_called()


if __name__ == "__main__":
    unittest.main()
