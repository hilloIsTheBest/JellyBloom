import json
import subprocess
import unittest
from unittest.mock import Mock, patch

import audio_policy as audio


class AudioPolicyTests(unittest.TestCase):
    def test_english_beats_original_but_multi_is_not_track_proof(self):
        original = audio.evidence([{"codec_type": "audio", "tags": {"language": "ja-JP"}}])
        english = audio.evidence([{"Type": "Audio", "Language": "en-US"}])
        unknown = audio.evidence([{"codec_type": "audio", "tags": {"title": "MULTi Dual Audio"}}])
        foreign = audio.evidence([{"codec_type": "audio", "tags": {"language": "ger"}}])
        self.assertGreater(audio.preference(english, "jpn"), audio.preference(original, "jpn"))
        self.assertGreater(audio.preference(original, "jpn"), audio.preference(unknown, "jpn"))
        self.assertGreater(audio.preference(unknown, "jpn"), audio.preference(foreign, "jpn"))
        self.assertEqual(foreign["languages"], ["deu"])

    def test_english_commentary_is_not_an_english_dub(self):
        observed = audio.evidence([
            {"codec_type": "audio", "tags": {"language": "eng", "title": "Director Commentary"}},
            {"codec_type": "audio", "tags": {"language": "jpn"}}])
        self.assertEqual(audio.preference(observed, "ja"), 1)
        self.assertNotIn("eng", observed["languages"])

    def test_english_subtitles_and_no_audio_do_not_pass(self):
        with self.assertRaises(audio.AudioUnavailable):
            audio.evidence([{"codec_type": "subtitle", "tags": {"language": "eng"}}])

    def test_actual_track_title_can_identify_an_untagged_rendition(self):
        observed = audio.evidence([{"Type": "Audio", "Language": "und", "Title": "English AAC 2.0"}])
        self.assertEqual(audio.preference(observed, "ja"), 2)

    @patch.object(audio.subprocess, "run")
    def test_cache_only_probe_is_bounded_and_checks_viewer_guard(self, run):
        run.return_value = subprocess.CompletedProcess([], 0, json.dumps({"streams": [
            {"codec_type": "audio", "tags": {"language": "eng"}}]}).encode(), b"")
        guard = Mock()
        observed = audio.inspect_cached("http://engine/stream", timeout=7, check=guard)
        self.assertEqual(audio.preference(observed, "ja"), 2)
        self.assertEqual(guard.call_count, 2)
        self.assertEqual(run.call_args.kwargs["timeout"], 7)
        self.assertIn("X-STRM-Cache-Only: true", run.call_args.args[0][
            run.call_args.args[0].index("-headers") + 1])
        run.return_value = subprocess.CompletedProcess([], 1, b'{}', b'error')
        with self.assertRaises(audio.AudioUnavailable):
            audio.inspect_cached("http://engine/stream")

    @patch.object(audio.subprocess, "run")
    def test_header_only_audio_without_decoded_samples_does_not_pass(self, run):
        run.side_effect = [subprocess.CompletedProcess([], 0, json.dumps({"streams": [
            {"codec_type": "audio", "tags": {"language": "eng"}}]}).encode(), b""),
            subprocess.CompletedProcess([], 0, b"out_time_us=0\nprogress=end\n", b"")]
        with self.assertRaises(audio.AudioUnavailable):
            audio.inspect_bytes(b"not real media")

    def test_movie_selection_checks_actual_audio_and_keeps_original_over_unknown(self):
        import webhook as bridge
        for languages, expected in ((["jpn", "eng"], "second"), (["jpn", "und"], "first"),
                                    (["deu", "eng"], "second")):
            with self.subTest(languages=languages):
                write = Mock()
                observed = [audio.evidence([{"codec_type": "audio", "tags": {"language": code}}])
                            for code in languages]
                with patch.multiple(bridge, PREFER_ENGLISH_AUDIO=True, HLS=None,
                                    tmdb_get=Mock(return_value={"id": 9, "original_language": "ja"}),
                                    search_prowlarr_candidates=Mock(return_value=["first", "second"]),
                                    torrserver_stream=Mock(side_effect=["http://cache/first", "http://cache/second"]),
                                    inspect_source_audio=Mock(side_effect=observed), write_strm=write,
                                    jf_refresh=Mock(return_value=True), seerr_scan_recently_added=Mock(),
                                    seerr_update_status=Mock(return_value=True)):
                    self.assertTrue(bridge.stream_movie_job("Movie", 2020, "/test/movie.strm", tmdb_id=9))
                write.assert_called_once_with("/test/movie.strm", "http://cache/" + expected)


if __name__ == "__main__":
    unittest.main()
