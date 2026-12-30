import io
import http.client
import os
import re
import subprocess
import sqlite3
import sys
import time
from types import SimpleNamespace
import unittest
from unittest.mock import patch
from urllib.error import HTTPError
from urllib.parse import parse_qs, urlparse

import hls_browser
import audio_policy
import hls_benchmark
import hls_sources
import strict_pipeline as strict
import webhook as bridge
from test_strict_pipeline import PipelineTests

HEADERS = {"origin": "https://www.vidy.st", "referer": "https://www.vidy.st/"}
RUNTIME = 2700
SEGMENT = b"\x00\x00\x00\x10moof" + b"\x00" * 1000


def media_playlist(seconds=RUNTIME, extra="", token="one"):
    lines = ["#EXTM3U", '#EXT-X-MAP:URI="init.mp4"', extra]
    for number in range(int(seconds / 6)):
        lines += ["#EXTINF:6.0,", f"seg{number}.m4s?token={token}"]
    return "\n".join(lines + ["#EXT-X-ENDLIST"])


def init_box(width=1920, height=1080):
    entry = b"avc1" + b"\x00" * 24 + width.to_bytes(2, "big") + height.to_bytes(2, "big")
    return b"\x00\x00\x00\x10ftyp" + b"stsd" + b"\x00" * 12 + entry


class Response(io.BytesIO):
    def __init__(self, body):
        super().__init__(body)
        self.headers = {"Content-Length": str(len(body))}


class Player:
    """A browser resolver and origin that answer for whichever title was asked."""

    def __init__(self):
        self.pages, self.fetched, self.token = [], [], "one"
        self.missing, self.expired, self.wrong_title = set(), set(), False
        self.playlist = media_playlist
        self.width = 1920

    def capture(self, page, timeout):
        self.pages.append(page)
        parsed = urlparse(page)
        if page in self.missing or parsed.path in self.missing:
            return {"page": page, "frames": [], "playlists": []}
        host = "player.vidqueen.st/embed" if "sweetfox" in page else "www.vidy.st"
        found = re.search(r"(movie|tv)\D*?(\d+)", parsed.fragment or parsed.path)
        frame = f"https://{host}/{found[1]}/{found[2]}"
        if found[1] == "tv":
            values = parse_qs(parsed.query or parsed.fragment.partition("?")[2])
            season, episode = values.get("season") or values["s"], values.get("episode") or values["e"]
            frame += f"/{season[0]}/{episode[0]}"
        if self.wrong_title:
            frame += "9"
        return {"page": page, "frames": [frame], "playlists": [{
            "url": "https://cdn.example/a/index.m3u8?token=" + self.token,
            "body": self.playlist(token=self.token),
            "headers": {**HEADERS, "referer": f"https://{urlparse(frame).netloc}/"},
        }]}

    def fetch(self, url, headers, timeout):
        self.fetched.append((url, headers))
        if any(part in url for part in self.expired):
            raise HTTPError(url, 403, "expired", {}, None)
        if url.endswith(".m3u8") or ".m3u8?" in url:
            return Response(self.playlist(token=self.token).encode())
        if "init.mp4" in url:
            return Response(init_box(self.width, self.width * 9 // 16))
        return Response(SEGMENT)


class HlsTests(PipelineTests):
    # Reuse the strict fixture, not the strict test cases.
    def setUp(self):
        super().setUp()
        self.player = Player()
        self.hls = hls_sources.HlsSources(
            bridge, hls_sources.Store(os.path.join(self.root, "hls")), self.player.capture,
            "http://bridge:5000", sites=["1waves", "7reels"], fetch=self.player.fetch,
            settings={"repeatPause": 0})
        self.patch(bridge, "HLS", self.hls)
        self.patch(bridge, "TORR_STREAM_SPEED_FACTOR", 1.5)
        self.patch(bridge, "TORR_STREAM_MAX_START_SECONDS", 10)
        # The strict fixture freezes time.monotonic, so samples measure as instant.
        self.patch(bridge, "viewer_needs_data", return_value=False)
        self.patch(bridge, "maintenance_deferred", return_value=False)
        self.patch(self.hls, "decode", return_value=None)

    def episode(self, number):
        return {"season": 1, "number": number, "id": 100 + number, "runtime": RUNTIME,
                "series": "Show", "title": f"Episode {number}"}

    def test_audio_policy_unknown_hls_does_not_preempt_verified_english_torrent(self):
        self.patch(bridge, "PREFER_ENGLISH_AUDIO", True)
        self.patch(strict, "checked_sleep", side_effect=lambda seconds: setattr(self.clock, "now", self.clock.now + seconds))
        self.details["original_language"] = "ja"
        self.patch(audio_policy, "inspect_bytes", return_value=audio_policy.evidence([
            {"codec_type": "audio", "tags": {"language": "und"}}]))
        self.patch(bridge, "inspect_source_audio", return_value=audio_policy.evidence([
            {"codec_type": "audio", "tags": {"language": "eng"}}]))
        self.hls.request_episodes(7, [self.episode(1), self.episode(2)])
        self.resolve_all()
        self.assertTrue(self.hls.store.proof(self.tv(1))["boundAudio"])
        job = self.enqueue()
        self.assertTrue(bridge.stream_tv_job("Show", 2020, [1], job=job))
        self.assertTrue(self.published())
        self.assertTrue(all(not hls_sources.is_hls_url(url) for url in self.published().values()))

    def test_audio_rendition_binding_changes_new_fingerprint_not_legacy_fingerprint(self):
        base = {"video": {"segments": [{"duration": 6}]}, "initBytes": b"header",
                "prefixFingerprint": "prefix", "audioBinding": {"language": "eng"}, "bindAudio": True}
        switched = {**base, "audioBinding": {"language": "jpn"}}
        self.assertNotEqual(hls_sources.fingerprint(base), hls_sources.fingerprint(switched))
        self.assertEqual(hls_sources.fingerprint({**base, "bindAudio": False}),
                         hls_sources.fingerprint({**switched, "bindAudio": False}))
        chosen = hls_sources.choose_audio([
            {"group": "a", "language": "eng", "name": "English Commentary", "default": True},
            {"group": "a", "language": "jpn", "name": "Japanese", "default": False}], "a", "ja")
        self.assertEqual(chosen["language"], "jpn")
        legacy = hls_sources.choose_audio([
            {"group": "a", "language": "eng", "name": "English Commentary", "default": True},
            {"group": "a", "language": "jpn", "name": "Japanese", "default": False}], "a")
        self.assertEqual(legacy["language"], "eng")

    def test_partial_english_hls_improves_only_the_matching_original_language_episode(self):
        self.patch(bridge, "PREFER_ENGLISH_AUDIO", True)
        self.patch(strict, "checked_sleep", side_effect=lambda seconds: setattr(self.clock, "now", self.clock.now + seconds))
        self.details["original_language"] = "ja"
        self.patch(audio_policy, "inspect_bytes", return_value=audio_policy.evidence([
            {"codec_type": "audio", "tags": {"language": "eng"}}]))
        self.patch(bridge, "inspect_source_audio", return_value=audio_policy.evidence([
            {"codec_type": "audio", "tags": {"language": "jpn"}}]))
        self.hls.request_episodes(7, [self.episode(1)])
        self.resolve_all()
        job = self.enqueue()
        self.assertTrue(bridge.stream_tv_job("Show", 2020, [1], job=job))
        self.assertEqual(sum(hls_sources.is_hls_url(url) for url in self.published().values()), 1)

    def test_existing_original_audio_episode_can_upgrade_to_partial_english_hls(self):
        with patch.object(self.hls, "request_episodes"):
            job, first, second = self.audio_upgrade_job()
        self.patch(audio_policy, "inspect_bytes", return_value=audio_policy.evidence([
            {"codec_type": "audio", "tags": {"language": "eng"}}]))
        self.hls.request_episodes(7, [self.episode(1)], hls_sources.LIBRARY, audio_upgrade=True)
        self.resolve_all()
        self.retry(job)
        with patch.object(self.hls, "request_episodes", wraps=self.hls.request_episodes) as request:
            bridge.job_tick()
        state = self.state(job)
        episodes = {entry["episode"]["number"]: entry for entry in state["admitted"].values()}
        self.assertEqual(self.read(job)["status"], "fulfilled")
        self.assertEqual(episodes[1]["source"]["kind"], "hls")
        self.assertEqual(episodes[2]["source"]["hash"], first)
        self.assertEqual(request.call_args.args[2], hls_sources.LIBRARY)
        self.assertTrue(request.call_args.kwargs["audio_upgrade"])

    def queue_legacy_audio_upgrade(self):
        self.patch(bridge, "PREFER_ENGLISH_AUDIO", False)
        identity = self.tv(1)
        self.hls.request(identity, meta={"title": "Show", "runtime": RUNTIME})
        self.resolve_all()
        before = self.hls.store.proof(identity)
        plan = self.hls.plan(identity)
        self.patch(bridge, "PREFER_ENGLISH_AUDIO", True)
        self.details["original_language"] = "ja"
        self.patch(audio_policy, "inspect_bytes", return_value=audio_policy.evidence([
            {"codec_type": "audio", "tags": {"language": "eng"}}]))
        self.hls.request_episodes(7, [self.episode(1)], hls_sources.LIBRARY, audio_upgrade=True)
        return identity, before, plan

    def test_library_audio_upgrade_revalidates_legacy_proof_and_pins_old_playback(self):
        identity, before, old_plan = self.queue_legacy_audio_upgrade()
        task = self.rows("SELECT lane, state FROM queue WHERE identity=?", identity)[0]
        self.assertEqual((task["lane"], task["state"]), (hls_sources.LIBRARY, "queued"))
        self.resolve_all()
        after = self.hls.store.proof(identity)
        self.assertTrue(after["boundAudio"])
        self.assertEqual(audio_policy.preference(after["audio"]), 2)
        self.assertNotEqual(after["fingerprint"], before["fingerprint"])
        self.assertIs(self.hls.plan(identity, version=before["fingerprint"]), old_plan)
        current = self.hls.plan(identity)
        reopened = self.hls.plan(identity, stale=old_plan, playing=True, version=before["fingerprint"])
        self.assertFalse(reopened["bindAudio"])
        self.assertEqual(hls_sources.fingerprint(reopened), before["fingerprint"])
        self.assertEqual(self.hls.store.proof(identity), after)
        self.assertIs(self.hls.plan(identity), current)

    def test_library_audio_refresh_preserves_proof_and_retry_backoff_during_playback(self):
        identity, before, old_plan = self.queue_legacy_audio_upgrade()
        attempts = self.rows("SELECT attempts FROM queue WHERE identity=?", identity)[0]["attempts"]
        self.playing.return_value = True
        self.assertFalse(self.hls.tick())
        self.assertEqual(self.hls.store.proof(identity), before)
        self.assertIs(self.hls.plan(identity), old_plan)
        task = self.rows("SELECT state, not_before, attempts FROM queue WHERE identity=?", identity)[0]
        self.assertEqual((task["state"], task["attempts"]), ("queued", attempts))
        self.assertGreater(task["not_before"], time.time())
        self.hls.request_episodes(7, [self.episode(1)], hls_sources.LIBRARY, audio_upgrade=True)
        self.assertEqual(self.rows("SELECT not_before FROM queue WHERE identity=?", identity)[0]["not_before"],
                         task["not_before"])

    def test_retired_http_segments_keep_their_plan_and_cannot_poison_current_health(self):
        identity, before, _ = self.queue_legacy_audio_upgrade()
        self.resolve_all()
        current = self.hls.store.proof(identity)
        old_query = "&v=" + before["fingerprint"]
        url = self.hls.url(identity)
        playlist = self.serve(url.replace("index.m3u8", "video.m3u8") + old_query)
        self.assertEqual(playlist.code, 200)
        self.assertIn(old_query, playlist.wfile.getvalue().decode())
        segment = url.replace("index.m3u8", "video-0.m4s")
        self.assertEqual(self.serve(segment + old_query).wfile.getvalue(), SEGMENT)
        with patch.object(self.hls, "fetch", side_effect=HTTPError("https://cdn.example/old", 500, "old host", {}, None)):
            self.assertEqual(self.serve(segment + old_query).code, 502)
            self.assertEqual(self.serve(segment + old_query).code, 502)
        self.assertEqual(self.hls.store.proof(identity), current)
        self.hls.store.playback_result(identity, False, current["fingerprint"])
        self.assertEqual(self.serve(segment + old_query).code, 200)
        self.assertEqual(self.hls.store.candidate(identity)["failures"], 1)
        self.assertEqual(self.serve(segment + "&v=" + current["fingerprint"]).code, 200)
        self.assertEqual(self.hls.store.candidate(identity)["failures"], 0)

    def test_viewer_arriving_during_audio_refresh_prevents_candidate_replacement(self):
        identity, before, old_plan = self.queue_legacy_audio_upgrade()
        resolve = self.hls.resolve

        def viewer_arrives(*args, **kwargs):
            result = resolve(*args, **kwargs)
            self.clock.now += 1
            self.hls.last_served = time.monotonic()
            return result

        with patch.object(self.hls, "resolve", side_effect=viewer_arrives):
            self.assertFalse(self.hls.tick())
        self.assertEqual(self.hls.store.proof(identity), before)
        self.assertIs(self.hls.plan(identity), old_plan)
        self.assertFalse(self.hls.retired)

    def test_failed_audio_refresh_keeps_legacy_source_playable(self):
        identity, before, old_plan = self.queue_legacy_audio_upgrade()
        with patch.object(self.hls, "resolve", side_effect=hls_sources.Rejected("no qualified alternative")):
            self.assertTrue(self.hls.tick())
        self.assertEqual(self.hls.store.proof(identity), before)
        self.assertIs(self.hls.plan(identity), old_plan)
        self.assertEqual(self.rows("SELECT state FROM queue WHERE identity=?", identity)[0]["state"], "queued")

    def test_enabling_audio_policy_does_not_add_metadata_dependencies_to_legacy_reopening(self):
        identity = self.tv(1)
        self.hls.request(identity, meta={"title": "Show", "runtime": RUNTIME})
        self.resolve_all()
        original = self.hls.store.proof(identity)["fingerprint"]
        self.hls.live.clear()
        self.patch(bridge, "PREFER_ENGLISH_AUDIO", True)
        self.patch(bridge, "tmdb_get", side_effect=AssertionError("legacy reopening must not require new TMDB metadata"))
        plan = self.hls.plan(identity)
        self.assertEqual(hls_sources.fingerprint(plan), original)
        self.assertFalse(plan["bindAudio"])

    def tv(self, number):
        return hls_sources.identity_of("tv", 7, 1, number)

    def resolve_all(self):
        while self.hls.tick():
            pass

    def rows(self, sql, *values):
        return [dict(row) for row in self.hls.store.run(sql, *values)]

    def test_playlist_rules_reject_protected_partial_and_small_streams(self):
        for body in (media_playlist(extra='#EXT-X-KEY:METHOD=AES-128,URI="k"'),
                     media_playlist(extra="#EXT-X-DISCONTINUITY"),
                     media_playlist().replace("#EXT-X-ENDLIST", ""), "<html>"):
            with self.subTest(body=body[:80]), self.assertRaises(hls_sources.Rejected):
                hls_sources.parse_playlist(body, "https://cdn.example/index.m3u8")
        variants = [{"width": w, "height": h, "bandwidth": b, "codecs": "avc1"}
                    for w, h, b in ((640, 360, 1), (1920, 800, 5), (3840, 1600, 20))]
        self.assertEqual(hls_sources.choose_variant(variants)["width"], 1920)
        with self.assertRaises(hls_sources.Rejected):
            hls_sources.choose_variant(variants[:1])
        with self.assertRaises(hls_sources.Rejected):
            hls_sources.choose_audio([{"group": "a", "language": "it", "name": "Italiano",
                                       "default": True}], "a")
        advertised = [{"url": "https://cdn.example/master.m3u8", "body":
                       '#EXTM3U\n#EXT-X-STREAM-INF:BANDWIDTH=5000000,RESOLUTION=1920x1080\nindex.m3u8'}]
        self.player.width = 640
        with self.assertRaises(hls_sources.Rejected):
            self.hls.analyse(advertised)

    def test_upstream_must_be_public_https(self):
        for url in ("http://cdn.example/x", "https://127.0.0.1/x", "https://10.0.0.1/x",
                    "https://[::1]/x", "file:///etc/passwd"):
            with self.subTest(url=url), self.assertRaises(hls_sources.Rejected):
                hls_sources.public_address(url)

    def test_bad_decode_and_protected_initialization_are_not_admitted(self):
        with patch.object(hls_sources.subprocess, "run", return_value=SimpleNamespace(
                returncode=1, stdout=b"frame=0\n", stderr=b"invalid media")), self.assertRaises(hls_sources.Rejected):
            hls_sources.HlsSources.decode({"initBytes": b""}, b"not-video")
        capture = self.player.capture("https://www.1waves.gd/movies/771-home-alone", 1)
        with patch.object(self.hls, "read", return_value=init_box() + b"tenc"), \
                self.assertRaises(hls_sources.Rejected):
            self.hls.analyse(capture["playlists"])

    def test_wrong_title_low_resolution_and_wrong_runtime_are_not_admitted(self):
        for change in ({"wrong_title": True}, {"width": 640},
                       {"playlist": lambda token="one": media_playlist(600, token=token)}):
            with self.subTest(change=list(change)):
                saved = dict(self.player.__dict__)
                self.player.__dict__.update(change)
                with self.assertRaises(hls_sources.Rejected):
                    self.hls.resolve(self.tv(1), {"title": "Show", "runtime": RUNTIME})
                self.player.__dict__.update(saved)
                self.hls.store.run("DELETE FROM sites")
        self.assertIsNone(self.hls.store.proof(self.tv(1)))

    def test_unavailable_wrapper_does_not_suppress_an_alternative_for_the_same_provider(self):
        proof, _ = self.hls.resolve("movie-771", {"title": "Home Alone", "runtime": RUNTIME})
        self.assertIn(proof["site"], self.hls.sites)
        self.assertEqual(proof["checks"], 2)
        self.player.pages.clear()
        self.hls.sites = ["1waves", "7reels", "sweetfox"]
        self.player.expired.add("token=one")
        self.player.token = "two"
        self.player.missing.add("/movies/771-home-alone")
        proof, _ = self.hls.resolve("movie-771", {"title": "Home Alone", "runtime": RUNTIME})
        self.assertIn(proof["site"], ("7reels", "sweetfox"))
        self.assertTrue(any("7reels" in page for page in self.player.pages))
        self.assertEqual(len(self.player.pages), 3)

    def test_background_urls_are_reused_but_still_need_foreground_admission(self):
        self.hls.request("movie-9", hls_sources.CATALOGUE, {"title": "Nine", "runtime": RUNTIME})
        self.hls.tick()
        self.assertIsNone(self.hls.store.proof("movie-9"))
        self.assertEqual(self.player.fetched, [])
        self.hls.request("movie-9", hls_sources.REQUEST)
        self.hls.tick()
        self.assertTrue(self.hls.store.proof("movie-9"))
        self.assertEqual(len(self.player.pages), 2)
        self.assertTrue(self.player.fetched)

    def test_refused_cached_urls_refresh_through_the_browser(self):
        self.hls.request("movie-9", hls_sources.CATALOGUE, {"title": "Nine", "runtime": RUNTIME})
        self.hls.tick()
        self.player.expired.add("token=one")
        self.player.token = "two"
        self.hls.request("movie-9", hls_sources.REQUEST)
        self.hls.tick()
        self.assertTrue(self.hls.store.proof("movie-9"))
        self.assertEqual(len(self.player.pages), 3)

    def test_benchmark_needs_frames_not_just_successful_process_exit(self):
        for progress, expected in ((b"frame=0\n", False), (b"frame=1\n", True)):
            with self.subTest(progress=progress), patch.object(hls_benchmark.subprocess, "run",
                    return_value=SimpleNamespace(returncode=0, stdout=progress, stderr=b"")):
                self.assertEqual(hls_benchmark.decode_playback(["ffmpeg"])["ok"], expected)

    def test_undefined_original_audio_is_not_a_known_foreign_dub(self):
        tracks = [{"group": "audio", "language": "it", "name": "Italiano", "default": True},
                  {"group": "audio", "language": "und", "name": "Original", "default": False}]
        self.assertEqual(hls_sources.choose_audio(tracks, "audio")["name"], "Original")
        with self.assertRaises(hls_sources.Rejected):
            hls_sources.choose_audio(tracks[:1], "audio")

    def test_unlabelled_playlist_uses_a_bounded_codec_probe(self):
        self.player.playlist = lambda token="one": media_playlist(token=token).replace(
            '#EXT-X-MAP:URI="init.mp4"\n', '')
        observed = self.player.capture("https://www.1waves.gd/movies/771-home-alone", 1)["playlists"]
        with patch.object(hls_sources.subprocess, "run", return_value=SimpleNamespace(
                stdout=b'{"streams":[{"width":1920,"height":1080}]}')) as probe:
            plan = self.hls.analyse(observed)
        self.assertEqual((plan["width"], plan["height"]), (1920, 1080))
        self.assertLessEqual(len(probe.call_args.kwargs["input"]), hls_sources.MAX_INIT_BYTES)
        self.player.fetched.clear()
        with patch.object(hls_sources.subprocess, "run") as probe:
            self.hls.analyse(observed, probe=False)
        probe.assert_not_called()
        self.assertEqual(self.player.fetched, [])

    def test_revocation_requeues_immediately_and_old_fingerprints_are_not_ready(self):
        self.hls.request(self.tv(1), meta={"title": "Show", "runtime": RUNTIME})
        self.resolve_all()
        source, proof = self.hls.season_sources(7, {"one": self.episode(1)})["one"]
        self.assertTrue(self.hls.valid_receipt(source, proof))
        other = {**proof, "fingerprint": "different-cut"}
        self.hls.store.admit(self.tv(1), other["site"], other)
        self.assertFalse(self.hls.ready(source))
        self.assertFalse(self.hls.valid_receipt(source, proof))
        self.hls.revoke(self.tv(1))
        queued = self.rows("SELECT state, not_before FROM queue WHERE identity=?", self.tv(1))[0]
        self.assertEqual(queued["state"], "queued")
        self.assertLessEqual(queued["not_before"], time.time())

    def test_backup_restores_queue_and_comparison_history_without_signed_urls(self):
        self.admit_movie()
        directory = os.path.join(self.root, "backups")
        os.mkdir(directory)
        path = self.hls.store.backup(directory)
        with sqlite3.connect(path) as restored:
            self.assertEqual(restored.execute("SELECT identity FROM candidates").fetchone()[0], "movie-9")
            dump = "\n".join(restored.iterdump())
        self.assertNotIn("token=", dump)
        self.assertNotIn("sig=", dump)
        measurements = self.hls.store.comparisons("movie-9")["measurements"]
        self.assertEqual(measurements[0]["resolution"], [1920, 1080])
        self.assertGreater(measurements[0]["speed"], 0)

    def test_upcoming_new_season_is_queued_and_requests_preempt_feeding(self):
        self.patch(bridge, "list_jobs", return_value=[{"id": "one", "tmdbId": 7, "seasons": [1]}])
        self.patch(bridge, "tmdb_get", return_value={"next_episode_to_air": {
            "season_number": 2, "episode_number": 1, "air_date": "2099-01-01"}})
        self.hls.feed_upcoming()
        self.assertEqual(self.rows("SELECT lane FROM queue WHERE identity='tv-7-2-1'")[0]["lane"], 2)
        self.hls.request("movie-1")
        with patch.object(self.hls, "feed_upcoming") as upcoming, \
                patch.object(self.hls, "feed_library") as library, \
                patch.object(self.hls, "feed_catalogue") as catalogue:
            self.hls.feed()
        upcoming.assert_not_called()
        library.assert_not_called()
        catalogue.assert_not_called()

    def test_ready_hls_survives_comparison_deadline_not_cancellation(self):
        for number in (1, 2):
            self.hls.request(self.tv(number), meta={"title": "Show", "runtime": RUNTIME})
        self.resolve_all()
        def exhausted(pipeline, *args):
            self.clock.now = pipeline.budget.deadline
            raise strict.BudgetStopped("comparison deadline")
        with patch.object(strict.Pipeline, "tournament", autospec=True, side_effect=exhausted) as tournament:
            self.run_job()
        tournament.assert_called_once()
        self.assertEqual(len(self.published()), 2)

    def test_ready_hls_does_not_mask_tournament_cancellation(self):
        for number in (1, 2):
            self.hls.request(self.tv(number), meta={"title": "Show", "runtime": RUNTIME})
        self.resolve_all()
        with patch.object(strict.Pipeline, "tournament", side_effect=strict.BudgetStopped("cancelled")):
            self.assertFalse(self.run_job())
        self.assertFalse(self.published())

    def test_qualified_fast_torrent_beats_cold_hls_for_tv(self):
        for number in (1, 2):
            identity = self.tv(number)
            self.hls.request(identity, meta={"title": "Show", "runtime": RUNTIME})
            self.resolve_all()
            proof = self.hls.store.proof(identity)
            self.hls.store.admit(identity, proof["site"], {**proof, "coldResolveSeconds": 30})
        job = self.enqueue()
        self.assertTrue(bridge.stream_tv_job("Show", 2020, [1], job=job))
        self.assertEqual(len(self.published()), 2)
        self.assertTrue(all(not hls_sources.is_hls_url(url) for url in self.published().values()))

    def test_fast_hls_beats_qualified_slow_torrent_for_tv(self):
        for number in (1, 2):
            self.hls.request(self.tv(number), meta={"title": "Show", "runtime": RUNTIME})
        self.resolve_all()
        self.delays["a" * 40] = 2
        job = self.enqueue()
        self.assertTrue(bridge.stream_tv_job("Show", 2020, [1], job=job))
        self.assertTrue(all(hls_sources.is_hls_url(url) for url in self.published().values()))

    def test_provider_order_does_not_hide_a_faster_identical_stream(self):
        capture = self.player.capture
        def timed(page, timeout):
            self.clock.now += 8 if "1waves" in page else 1
            return capture(page, timeout)
        self.hls.resolver = timed
        proof, _ = self.hls.resolve("movie-9", {"title": "Nine", "runtime": RUNTIME})
        self.assertEqual(proof["site"], "7reels")
        self.assertEqual(len(self.player.pages), 2)
        self.assertEqual(len(self.rows("SELECT * FROM history WHERE outcome='measurement'")), 2)

    def test_later_resolver_outage_keeps_an_already_qualified_provider(self):
        capture = self.player.capture
        def partial(page, timeout):
            if "7reels" in page:
                raise hls_sources.ResolverUnavailable("resolver stopped")
            return capture(page, timeout)
        self.hls.resolver = partial
        proof, _ = self.hls.resolve("movie-9", {"title": "Nine", "runtime": RUNTIME})
        self.assertEqual(proof["site"], "1waves")
        self.assertEqual(proof["checks"], 2)

    def test_provider_comparison_yield_does_not_publish_partial_work(self):
        capture = self.player.capture
        def interrupted(page, timeout):
            if "7reels" in page:
                raise hls_sources.Yield("requested work arrived")
            return capture(page, timeout)
        self.hls.resolver = interrupted
        with self.assertRaises(hls_sources.Yield):
            self.hls.resolve("movie-9", {"title": "Nine", "runtime": RUNTIME})
        self.assertIsNone(self.hls.store.proof("movie-9"))

    def test_cold_reopen_latency_is_preserved_in_source_comparison(self):
        self.admit_movie()
        self.hls.live.clear()
        self.hls.observed.clear()
        capture = self.player.capture
        def slow(page, timeout):
            self.clock.now += 59
            return capture(page, timeout)
        self.hls.resolver = slow
        self.hls.plan("movie-9")
        choice = self.hls.movie_choice(9)
        self.assertGreaterEqual(choice["measurement"]["startupSeconds"], 59)

    def test_bound_original_audio_is_revisited_before_long_proof_expiry(self):
        self.patch(bridge, "PREFER_ENGLISH_AUDIO", True)
        self.patch(bridge, "STRICT_SETTINGS", {**bridge.STRICT_SETTINGS, "evidenceTTL": 14 * 86400})
        self.details["original_language"] = "ja"
        self.patch(audio_policy, "inspect_bytes", return_value=audio_policy.evidence([
            {"codec_type": "audio", "tags": {"language": "jpn"}}]))
        self.hls.request(self.tv(1))
        self.resolve_all()
        before = self.hls.store.proof(self.tv(1))
        self.assertTrue(before["boundAudio"])
        self.hls.request_episodes(7, [self.episode(1)], hls_sources.LIBRARY, audio_upgrade=True)
        self.assertEqual(self.rows("SELECT state FROM queue")[0]["state"], "done")
        proof = {**before, "checked": time.time() - self.hls.settings["audioRetrySeconds"] - 1}
        proof["expires"] = proof["checked"] + bridge.STRICT_SETTINGS["evidenceTTL"]
        self.hls.store.admit(self.tv(1), proof["site"], proof)
        source, receipt = self.hls.season_sources(7, {"one": self.episode(1)})["one"]
        self.assertTrue(self.hls.valid_receipt(source, receipt, checks=2))
        self.hls.request_episodes(7, [self.episode(1)], hls_sources.LIBRARY, audio_upgrade=True)
        self.assertEqual(self.rows("SELECT lane, state FROM queue")[0], {"lane": hls_sources.LIBRARY, "state": "queued"})
        self.assertEqual(self.hls.store.proof(self.tv(1)), proof)

    def test_origin_errors_affect_health_but_client_disconnects_do_not(self):
        url = self.admit_movie().replace("index.m3u8", "video-0.m4s")
        with patch.object(self.hls, "fetch", side_effect=OSError("origin timeout")):
            self.assertEqual(self.serve(url).code, 502)
            self.assertEqual(self.serve(url).code, 502)
        self.assertFalse(self.hls.health(url))
        self.hls.store.playback_result("movie-9", True)

        class ClosedClient:
            def write(self, data):
                raise BrokenPipeError()

        self.serve(url, writer=ClosedClient())
        self.assertEqual(self.hls.store.candidate("movie-9")["failures"], 0)

    def test_ready_movie_hls_remains_available_when_indexer_search_fails(self):
        self.admit_movie()
        with patch.object(bridge, "tmdb_get", return_value={"id": 9, "title": "Nine", "release_date": "2020-01-01", "runtime": 45}), \
                patch.object(bridge, "search_prowlarr_candidates", return_value=None) as search, \
                patch.object(bridge, "write_strm"), patch.object(bridge, "seerr_scan_recently_added"), \
                patch.object(bridge, "seerr_update_status", return_value=True):
            self.assertTrue(bridge.stream_movie_job("Nine", 2020, "/x/nine.strm", tmdb_id=9))
        search.assert_called_once()

    def competing_movie(self, *, hls_startup=30, torrent_delay=.02):
        native = self.admit_movie()
        proof = self.hls.store.proof("movie-9")
        self.hls.store.admit("movie-9", proof["site"], {**proof, "coldResolveSeconds": hls_startup})
        self.patch(bridge, "tmdb_get", return_value={"id": 9, "title": "Nine", "release_date": "2020-01-01",
                                                   "runtime": 45, "original_language": "en"})
        self.patch(bridge, "inspect_source_audio", return_value=audio_policy.evidence([
            {"codec_type": "audio", "tags": {"language": "eng"}}]))
        self.files = [{"id": 1, "path": "Nine.2020.1080p.mkv", "length": 1024 ** 2}]
        self.delays["a" * 40] = torrent_delay
        return native

    def test_movie_torrent_competes_using_independent_uncached_samples(self):
        native = self.competing_movie()
        selected = bridge.select_movie_transport("Nine", 2020, 9)
        self.assertNotEqual(selected, native)
        self.assertTrue(selected.startswith("http://cache/stream/"))
        self.assertGreaterEqual(len(self.probes), 2)
        ranges = [(left, right) for _, left, right in self.probes]
        self.assertTrue(all(right < other_left or other_right < left
                            for index, (left, right) in enumerate(ranges)
                            for other_left, other_right in ranges[index + 1:]))

    def test_movie_fast_hls_beats_slower_qualified_torrent(self):
        native = self.competing_movie(hls_startup=0, torrent_delay=2)
        self.assertEqual(bridge.select_movie_transport("Nine", 2020, 9), native)
        self.assertGreaterEqual(len(self.probes), 2)

    def test_movie_hls_without_comparable_qualified_evidence_cannot_bypass_selection(self):
        self.admit_movie()
        with patch.object(self.hls, "measurement", return_value=None):
            self.assertIsNone(self.hls.movie_choice(9))

    def test_movie_rejects_mismatched_torrent_identity(self):
        native = self.competing_movie()
        self.files[0]["path"] = "Other.Movie.2020.1080p.mkv"
        self.assertEqual(bridge.select_movie_transport("Nine", 2020, 9), native)
        self.assertFalse(self.probes)

    def test_movie_pack_chooses_matching_feature_not_larger_wrong_movie(self):
        native = self.competing_movie()
        self.files.append({"id": 2, "path": "Other.Movie.2020.1080p.mkv", "length": 2 * 1024 ** 2})
        selected = bridge.select_movie_transport("Nine", 2020, 9)
        self.assertNotEqual(selected, native)
        self.assertTrue(all(key[1] == 1 for key, _, _ in self.probes))

    def test_movie_anime_original_fallback_does_not_require_a_known_tmdb_language(self):
        native = self.competing_movie()
        self.patch(bridge, "PREFER_ENGLISH_AUDIO", True)
        self.patch(bridge, "tmdb_get", return_value={"id": 9, "title": "Nine", "release_date": "2020-01-01",
                                                   "runtime": 45, "genres": [{"id": 16}]})
        self.patch(bridge, "inspect_source_audio", return_value=audio_policy.evidence([
            {"codec_type": "audio", "tags": {"language": "jpn"}}]))
        self.assertNotEqual(bridge.select_movie_transport("Nine", 2020, 9), native)

    def test_movie_comparison_deadline_keeps_native_and_restores_budget(self):
        native = self.competing_movie()
        def guarded_viewer_status():
            strict.current_budget().timeout(10)
            return False
        def delayed(*args, **kwargs):
            budget = strict.current_budget()
            self.clock.now = budget.deadline
            budget.check()
        with patch.object(bridge, "search_prowlarr_candidates", side_effect=delayed), \
                patch.object(bridge, "viewer_needs_data", side_effect=guarded_viewer_status):
            self.assertEqual(bridge.select_movie_transport("Nine", 2020, 9), native)
        self.assertIsNone(strict.current_budget())

    def test_movie_cancellation_at_comparison_deadline_is_not_masked(self):
        self.competing_movie()
        job = self.enqueue()
        def cancelled(*args, **kwargs):
            budget = strict.current_budget()
            self.clock.now = budget.deadline
            bridge._write_job({**job, "status": "cancelled"})
            budget.check()
        with patch.object(bridge, "search_prowlarr_candidates", side_effect=cancelled):
            with self.assertRaisesRegex(strict.BudgetStopped, "cancelled"):
                bridge.select_movie_transport("Nine", 2020, 9, job)
        self.assertIsNone(strict.current_budget())

    def test_movie_keeps_outer_budget_cancellation_guard_and_restores_it(self):
        self.competing_movie()
        def cancelled():
            raise strict.BudgetStopped("outer cancellation")
        outer = strict.Budget(check=cancelled)
        with patch.object(strict.LOCAL, "budget", outer, create=True):
            with self.assertRaisesRegex(strict.BudgetStopped, "outer cancellation"):
                bridge.select_movie_transport("Nine", 2020, 9)
            self.assertIs(strict.current_budget(), outer)
            self.assertIs(outer.guard, cancelled)

    def test_movie_warm_wait_yields_without_changing_cache_defaults(self):
        with patch.object(bridge, "request_startup_cache") as warm:
            self.assertFalse(bridge.wait_for_startup_cache("http://gateway/example", cancelled=lambda: True))
        warm.assert_not_called()

    def owned_movie_upgrade(self):
        self.patch(bridge, "PREFER_ENGLISH_AUDIO", True)
        self.patch(bridge, "SPOOF_ROOT_MOVIE", os.path.join(self.library, "Movies"))
        self.patch(bridge, "foreground_jobs_pending", return_value=False)
        self.patch(bridge, "enqueue_jf_metadata")
        self.old_movie_url = "http://cache/stream/Nine.2020.1080p.mkv?link=" + "a" * 40 + "&index=1&play"
        path = bridge.movie_strm_path("Nine", 2020)
        bridge.write_strm(path, self.old_movie_url)
        owner = bridge.enqueue_job("movie", "Nine", 2020, external_id=9)
        bridge._write_job({**owner, "status": "fulfilled"})
        item = {"Type": "Movie", "ProviderIds": {"Tmdb": "9"}}
        upgrade = bridge.enqueue_movie_audio_upgrade(item, path)
        self.patch(bridge, "inspect_source_audio", return_value=audio_policy.evidence([
            {"codec_type": "audio", "tags": {"language": "jpn"}}]))
        self.patch(bridge, "select_movie_transport", return_value={
            "source": {"url": "http://cache/stream/English.1080p.mkv?link=" + "b" * 40 + "&index=1&play"},
            "measurement": {"audioRank": 2}})
        return path, owner, upgrade

    def test_existing_movie_audio_upgrade_is_isolated_idempotent_and_background(self):
        path, owner, upgrade = self.owned_movie_upgrade()
        repeated = bridge.enqueue_movie_audio_upgrade({"ProviderIds": {"Tmdb": "9"}}, path)
        self.assertNotEqual(upgrade["id"], owner["id"])
        self.assertEqual(repeated["revision"], upgrade["revision"])
        self.assertEqual(upgrade["priority"], 100)
        self.assertTrue(bridge.job_eligible({**upgrade, "status": "fulfilled"}))
        self.assertFalse(bridge.repair_unneeded(upgrade))
        self.assertEqual(len(bridge.queued_spoof_items("movie")), 1)

    def test_existing_movie_publishes_only_verified_english_and_schedules_analysis(self):
        path, owner, upgrade = self.owned_movie_upgrade()
        self.assertTrue(bridge.upgrade_movie_audio(upgrade))
        with open(path) as handle:
            self.assertIn("English.1080p", handle.read())
        bridge.enqueue_jf_metadata.assert_called_once_with([path], priority=100, force_analysis=True)
        self.assertIsNone(strict.current_budget())

    def test_existing_movie_keeps_original_when_only_fallback_or_no_alternative_is_ready(self):
        path, owner, upgrade = self.owned_movie_upgrade()
        for choice in (None, {"source": {"url": "http://cache/stream/other"}, "measurement": {"audioRank": 1}}):
            with self.subTest(choice=choice), patch.object(bridge, "select_movie_transport", return_value=choice):
                self.assertTrue(bridge.upgrade_movie_audio(upgrade))
                with open(path) as handle:
                    self.assertEqual(handle.read().strip(), self.old_movie_url)

    def test_existing_movie_upgrade_respects_viewer_cancellation_and_changed_pointer(self):
        path, owner, upgrade = self.owned_movie_upgrade()
        with patch.object(bridge, "playback_active", return_value=True):
            with self.assertRaises(strict.BudgetStopped):
                bridge.upgrade_movie_audio(upgrade)
        def revised(*args, **kwargs):
            bridge.write_strm(path, self.old_movie_url + "&replacement=user")
            return {"source": {"url": "http://cache/stream/english"}, "measurement": {"audioRank": 2}}
        with patch.object(bridge, "select_movie_transport", side_effect=revised):
            with self.assertRaisesRegex(strict.BudgetStopped, "source changed"):
                bridge.upgrade_movie_audio(upgrade)
        bridge._write_job({**upgrade, "status": "cancelled"})
        with self.assertRaises(strict.BudgetStopped):
            bridge.upgrade_movie_audio(upgrade)

    def test_existing_movie_does_not_enroll_unowned_or_replace_physical_media(self):
        path, owner, upgrade = self.owned_movie_upgrade()
        item = {"ProviderIds": {"Tmdb": "9"}}
        self.assertIsNone(bridge.enqueue_movie_audio_upgrade(item, path + ".mkv"))
        bridge._write_job({**owner, "status": "cancelled"})
        self.assertIsNone(bridge.enqueue_movie_audio_upgrade(item, path))
        with self.assertRaisesRegex(strict.BudgetStopped, "admitted owner"):
            bridge.upgrade_movie_audio(upgrade)

    def test_existing_movie_upgrade_does_not_probe_user_replaced_external_source(self):
        path, owner, upgrade = self.owned_movie_upgrade()
        bridge.write_strm(path, "https://external.example/movie")
        with self.assertRaisesRegex(strict.Deferred, "engine torrent"):
            bridge.upgrade_movie_audio(upgrade)
        bridge.inspect_source_audio.assert_not_called()

    def test_existing_movie_upgrade_keeps_english_and_does_not_search(self):
        path, owner, upgrade = self.owned_movie_upgrade()
        bridge.inspect_source_audio.return_value = audio_policy.evidence([
            {"codec_type": "audio", "tags": {"language": "eng"}}])
        self.assertTrue(bridge.upgrade_movie_audio(upgrade))
        bridge.select_movie_transport.assert_not_called()
        with open(path) as handle:
            self.assertEqual(handle.read().strip(), self.old_movie_url)

    def test_existing_movie_hls_revision_change_blocks_publication(self):
        path, owner, upgrade = self.owned_movie_upgrade()
        bridge.select_movie_transport.return_value = {
            "source": {"kind": "hls", "url": self.hls.url("movie-9")},
            "proof": {}, "measurement": {"audioRank": 2}}
        with patch.object(self.hls, "measurement", return_value=None):
            with self.assertRaisesRegex(strict.Deferred, "qualification changed"):
                bridge.upgrade_movie_audio(upgrade)
        with open(path) as handle:
            self.assertEqual(handle.read().strip(), self.old_movie_url)

    def test_existing_movie_upgrade_restores_and_honors_outer_guard(self):
        path, owner, upgrade = self.owned_movie_upgrade()
        def cancelled():
            raise strict.BudgetStopped("outer cancellation")
        outer = strict.Budget(check=cancelled)
        bridge.select_movie_transport.side_effect = lambda *a, **k: strict.current_budget().check()
        with patch.object(strict.LOCAL, "budget", outer, create=True):
            with self.assertRaisesRegex(strict.BudgetStopped, "outer cancellation"):
                bridge.upgrade_movie_audio(upgrade)
            self.assertIs(strict.current_budget(), outer)
            self.assertIs(outer.guard, cancelled)

    def test_existing_movie_background_success_gets_retry_interval_without_duplicate_api_item(self):
        path, owner, upgrade = self.owned_movie_upgrade()
        with patch.object(bridge, "_job_result", return_value=True):
            self.assertTrue(bridge.job_tick())
        saved = bridge._read_job(bridge._job_path(upgrade["id"]))
        self.assertEqual(saved["status"], "fulfilled")
        self.assertGreater(saved["nextAttempt"], time.time() + 2 * 86400)
        self.assertEqual(len(bridge.queued_spoof_items("movie")), 1)

    def test_priority_promotion_and_restart(self):
        store = self.hls.store
        store.enqueue("movie-4", hls_sources.CATALOGUE)
        store.enqueue("movie-3", hls_sources.LIBRARY)
        store.enqueue("movie-2", hls_sources.UPCOMING)
        store.enqueue("movie-1", hls_sources.REQUEST)
        store.enqueue("movie-4", hls_sources.UPCOMING)
        self.assertEqual(store.claim(hls_sources.CATALOGUE)["identity"], "movie-1")
        self.assertIsNone(hls_sources.Store(os.path.join(self.root, "other")).claim(4))
        # A restart makes the interrupted task due again, in the same order.
        restarted = hls_sources.Store(os.path.join(self.root, "hls"))
        order = [restarted.claim(4)["identity"] for _ in range(4)]
        self.assertEqual(order, ["movie-1", "movie-4", "movie-2", "movie-3"])

    def test_request_promotion_during_failed_background_work_is_immediately_due(self):
        self.hls.request("movie-9", hls_sources.CATALOGUE, {"title": "Nine", "runtime": RUNTIME})

        def promoted_failure(*args, **kwargs):
            self.hls.request("movie-9", hls_sources.REQUEST)
            raise hls_sources.Rejected("background attempt failed")

        with patch.object(self.hls, "resolve", side_effect=promoted_failure):
            self.hls.tick()
        task = self.rows("SELECT lane, state, not_before FROM queue WHERE identity='movie-9'")[0]
        self.assertEqual((task["lane"], task["state"]), (1, "queued"))
        self.assertLessEqual(task["not_before"], time.time())

    def test_background_discovery_reads_no_media_until_promoted(self):
        self.patch(bridge, "tmdb_get", return_value={"id": 9, "title": "Nine", "runtime": 45})
        self.hls.request("movie-9", hls_sources.CATALOGUE)
        self.resolve_all()
        self.assertFalse([url for url, _ in self.player.fetched if ".m4s" in url])
        self.assertIsNone(self.hls.movie_url(9))
        self.assertEqual(self.rows("SELECT last_outcome, failures FROM archive")[0],
                         {"last_outcome": "discovered", "failures": 0})
        self.assertEqual(bridge.hls_movie_url(9), None)  # promotes to a request
        self.resolve_all()
        self.assertTrue([url for url, _ in self.player.fetched if ".m4s" in url])
        self.assertEqual(bridge.hls_movie_url(9), self.hls.url("movie-9"))

    def test_viewer_blocks_the_lane_and_failures_keep_history_without_addresses(self):
        self.hls.request("movie-9", hls_sources.REQUEST, {"title": "Nine", "runtime": RUNTIME})
        with patch.object(bridge, "viewer_needs_data", return_value=True):
            self.assertFalse(self.hls.tick())
        self.assertEqual(self.player.pages, [])
        self.resolve_all()
        self.player.missing.update(["/movies/9-nine", "/movie/9/watch"])
        self.player.expired.add("token=one")
        self.hls.store.revoke("movie-9")
        self.hls.store.run("UPDATE queue SET state='queued', not_before=0")
        self.hls.store.run("DELETE FROM candidates")
        self.resolve_all()
        history = self.rows("SELECT outcome, detail FROM history")
        self.assertIn("validated", [row["outcome"] for row in history])
        self.assertIn("rejected", [row["outcome"] for row in history])
        dump = "\n".join(self.hls.store.db.iterdump())
        self.assertNotIn("token=", dump)
        self.assertNotIn("cdn.example", dump)
        task = self.rows("SELECT state, not_before FROM queue")[0]
        self.assertEqual(task["state"], "queued")
        self.assertGreater(task["not_before"], 0)

    def admit_movie(self):
        self.patch(bridge, "tmdb_get", return_value={"id": 9, "title": "Nine", "runtime": 45})
        self.hls.request("movie-9")
        self.resolve_all()
        return self.hls.url("movie-9")

    def serve(self, url, head=False, headers=None, writer=None, request_version="HTTP/1.0"):
        class Handler:
            def __init__(self):
                parsed = urlparse(url)
                self.path = f"{parsed.path}?{parsed.query}"
                self.wfile, self.code, self.headers = writer or io.BytesIO(), None, dict(headers or {})
                self.request_version = request_version
                self.close_connection = False

            def send_response(self, code):
                self.code = code

            def send_header(self, name, value):
                self.headers[name] = value

            def end_headers(self):
                pass

        handler = Handler()
        self.hls.handle(handler, head)
        return handler

    def test_stable_address_proxies_with_observed_headers_and_refreshes(self):
        url = self.admit_movie()
        self.assertEqual(bridge.normalize_stream_url(url), url)
        self.assertEqual(self.serve(url.replace("sig=", "sig=0")).code, 404)
        master = self.serve(url).wfile.getvalue().decode()
        self.assertIn("RESOLUTION=1920x1080", master)
        head = self.serve(url, head=True)
        self.assertEqual(head.wfile.getvalue(), b"")
        self.assertEqual(int(head.headers["Content-Length"]), len(master.encode()))
        video = self.serve(url.replace("index.m3u8", "video.m3u8")).wfile.getvalue().decode()
        self.assertNotIn("cdn.example", video + master)
        self.assertIn("video-0.m4s?sig=", video)
        self.assertIn("&v=", video)
        segment = url.replace("index.m3u8", "video-0.m4s")
        self.assertEqual(self.serve(segment + "&v=wrong-cut").code, 502)
        self.player.fetched.clear()
        self.assertEqual(self.serve(segment).wfile.getvalue(), SEGMENT)
        self.assertEqual(self.player.fetched[-1][1]["Referer"], "https://www.vidy.st/")
        self.assertEqual(self.player.fetched[-1][1]["Origin"], "https://www.vidy.st")
        # The host refuses the old signed address; the same stream is found again.
        self.player.expired.add("token=one")
        self.player.token = "two"
        self.assertEqual(self.serve(segment).code, 200)
        self.assertIn("token=two", self.player.fetched[-1][0])
        # A different cut must not be spliced into a running playback.
        self.player.expired.add("token=two")
        self.player.token = "three"
        original_fetch = self.hls.fetch
        self.hls.fetch = lambda address, headers, timeout: (
            Response(SEGMENT + b"different-encoding") if "seg" in address and "token=three" in address
            else original_fetch(address, headers, timeout))
        self.assertEqual(self.serve(segment).code, 502)

    def test_disabled_feature_is_inert(self):
        self.assertIsNone(hls_sources.configure(bridge, {}))
        url = self.hls.url("movie-9")
        with patch.object(bridge, "HLS", None):
            self.assertIsNone(bridge.hls_movie_url(9))
            self.assertFalse(strict.valid_receipt({"kind": "hls"}, {"version": "hls-1"}, bridge))
            path = os.path.join(self.root, "nine.strm")
            with open(path, "w") as handle:
                handle.write(url)
            self.assertFalse(bridge._existing_stream_healthy(path))

    def test_transport_stream_image_preamble_is_removed_before_serving(self):
        transport = (b"\x47" + b"\x00" * 187) * 5
        wrapped = b"\x89PNG\r\n\x1a\n" + b"\x00" * 114 + transport
        plan = {"video": {"map": None, "segments": [{"url": "https://cdn.example/one"}]},
                "headers": {}}
        self.assertTrue(hls_sources.recognised_container(wrapped[:512], False))
        with patch.object(self.hls, "plan", return_value=plan), \
                patch.object(self.hls, "fetch", return_value=Response(wrapped)):
            handler = self.serve(self.hls.url("movie-9").replace("index.m3u8", "video-0.ts"))
        self.assertEqual(handler.wfile.getvalue(), transport)
        self.assertEqual(int(handler.headers["Content-Length"]), len(transport))

    def test_sample_normalizes_preambles_split_across_short_network_reads(self):
        transport = (b"\x47" + b"\x00" * 187) * 5
        wrapped = b"\x89PNG\r\n\x1a\n" + b"\x00" * 114 + transport

        class ShortReads(Response):
            def read1(self, size):
                return self.read(min(size, 100))

        plan = {"video": {"map": None, "segments": [
            {"url": "https://cdn.example/one", "duration": 6}] * 6},
            "audio": None, "initBytes": b"", "headers": {}}
        with patch.object(self.hls, "fetch", side_effect=lambda *a: ShortReads(wrapped)), \
                patch.object(self.hls, "decode") as decode:
            self.hls.sample(plan, 0)
        self.assertEqual(decode.call_args.args[1], transport * 3)

    def test_unknown_length_segments_have_complete_http11_framing(self):
        plan = {"video": {"map": "init", "segments": [{"url": "https://cdn.example/one"}]},
                "headers": {}}
        origin = Response(SEGMENT)
        origin.headers = {}
        with patch.object(self.hls, "plan", return_value=plan), \
                patch.object(self.hls, "fetch", return_value=origin):
            handler = self.serve(self.hls.url("movie-9").replace("index.m3u8", "video-0.m4s"),
                                 request_version="HTTP/1.1")
        self.assertEqual(handler.headers["Transfer-Encoding"], "chunked")
        wire = b"HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\n\r\n" + handler.wfile.getvalue()
        socket = SimpleNamespace(makefile=lambda *a: io.BytesIO(wire))
        response = http.client.HTTPResponse(socket)
        response.begin()
        self.assertEqual(response.read(), SEGMENT)

    def test_segment_ranges_and_head_describe_the_normalized_video(self):
        transport = (b"\x47" + b"\x00" * 187) * 5
        wrapped = b"\x89PNG\r\n\x1a\n" + b"\x00" * 114 + transport
        plan = {"video": {"map": None, "segments": [{"url": "https://cdn.example/one"}]},
                "headers": {}}
        url = self.hls.url("movie-9").replace("index.m3u8", "video-0.ts")
        with patch.object(self.hls, "plan", return_value=plan), \
                patch.object(self.hls, "fetch", side_effect=lambda *a: Response(wrapped)):
            for value, start, end in (("bytes=20-49", 20, 49), ("bytes=900-", 900, 939),
                                      ("bytes=-12", 928, 939)):
                handler = self.serve(url, headers={"Range": value})
                self.assertEqual(handler.code, 206)
                self.assertEqual(handler.wfile.getvalue(), transport[start:end + 1])
                self.assertEqual(handler.headers["Content-Range"], f"bytes {start}-{end}/940")
            handler = self.serve(url, head=True)
            self.assertEqual(handler.wfile.getvalue(), b"")
            self.assertEqual(int(handler.headers["Content-Length"]), 940)
            self.assertEqual(self.serve(url, headers={"Range": "bytes=940-"}).code, 416)

    def test_movie_without_a_usable_torrent_publishes_the_validated_stream(self):
        url = self.admit_movie()
        self.links = []
        written = []
        with patch.object(bridge, "write_strm", side_effect=lambda *a: written.append(a)), \
                patch.object(bridge, "seerr_scan_recently_added"), \
                patch.object(bridge, "seerr_update_status", return_value=True):
            self.assertTrue(bridge.stream_movie_job("Nine", 2020, "/x/nine.strm", tmdb_id=9))
        self.assertEqual(written, [("/x/nine.strm", url)])

    def run_job(self):
        self.links = []
        job = bridge.enqueue_job("tv", "Show", 2020, [1])
        job["tmdbId"] = 7
        bridge._write_job(job)
        return bridge.stream_tv_job("Show", 2020, [1], job=job)

    def published(self):
        found = {}
        for root, _, names in os.walk(os.path.join(self.library, "TV")):
            for name in names:
                if name.endswith(".strm"):
                    with open(os.path.join(root, name)) as handle:
                        found[name] = handle.read().strip()
        return found

    def test_strict_season_publishes_only_when_every_episode_is_validated(self):
        meta = {"title": "Show", "runtime": RUNTIME}
        self.hls.request(self.tv(1), hls_sources.REQUEST, meta)
        self.resolve_all()
        self.run_job()
        self.assertEqual(self.published(), {})
        # The missing episode was queued ahead of background work by that run.
        self.assertEqual(self.rows("SELECT lane FROM queue WHERE identity=?", self.tv(2))[0]["lane"], 1)
        self.resolve_all()
        self.run_job()
        self.assertEqual(sorted(self.published().values()),
                         [self.hls.url(self.tv(1)), self.hls.url(self.tv(2))])


for _name in [name for name in dir(PipelineTests) if name.startswith("test_")]:
    if _name not in HlsTests.__dict__:
        setattr(HlsTests, _name, None)
del PipelineTests


class BrowserDeadlineTests(unittest.TestCase):
    def test_hung_capture_and_its_browser_are_killed_at_the_wall_deadline(self):
        # A grandchild in its own session, as Playwright starts browsers, holds the pipe.
        hang = ("import subprocess,sys,time\n"
                "subprocess.Popen([sys.executable,'-c','import time; time.sleep(60)'],"
                "start_new_session=True)\ntime.sleep(60)")
        began = time.monotonic()
        with self.assertRaises(subprocess.TimeoutExpired):
            hls_browser.run_bounded([sys.executable, "-c", hang], 1)
        self.assertLess(time.monotonic() - began, 20)


if __name__ == "__main__":
    unittest.main()
