import unittest

import audio_policy
import source_selection as selection


class SelectionTests(unittest.TestCase):
    def setUp(self):
        self.source = {"kind": "hls", "identity": "tv-7-1-1", "fingerprint": "one", "qualityTier": 0}
        self.proof = {"identity": "tv-7-1-1", "fingerprint": "one", "checked": 10,
                      "expires": 100, "checks": 2, "decoded": True, "headroom": 30,
                      "startup": .1, "resolveSeconds": 20, "manifestSeconds": 1}

    def hls(self, **changes):
        return selection.measure(self.source, {**self.proof, **changes},
                                 admitted=True, compatible=True, now=20)

    def torrent(self, **changes):
        source = {"revision": "torrent-one", "length": 104857600, "qualityTier": 0}
        proof = {"revision": "torrent-one", "checked": 10, "expires": 100, "checks": 2,
                 "startup": .2, "speed": 2, "headroom": 1, "fullCache": False, **changes}
        return selection.measure(source, proof, admitted=True, compatible=True, runtime=100, now=20)

    def test_cold_hls_does_not_preempt_a_qualified_fast_torrent(self):
        self.assertTrue(selection.better(self.torrent(), self.hls()))
        self.assertEqual(self.hls()["startupSeconds"], 21.1)

    def test_headroom_uses_playback_rate_not_transport_specific_admission_floor(self):
        self.assertEqual(self.torrent()["headroom"], 2)
        self.assertEqual(self.hls()["headroom"], 30)
        self.assertTrue(selection.better(self.hls(resolveSeconds=0, manifestSeconds=0), self.torrent()))

    def test_unknown_or_unqualified_measurements_never_win(self):
        self.assertIsNone(self.hls(checks=1))
        self.assertIsNone(self.hls(expires=19))
        self.assertIsNone(self.hls(fingerprint="wrong"))
        self.assertIsNone(self.hls(headroom=float("nan")))
        self.assertIsNone(self.hls(resolveSeconds=None))
        self.assertIsNone(selection.measure(self.source, self.proof, admitted=True, now=20))

    def test_verified_english_is_preferred_without_rejecting_original_fallback(self):
        japanese = audio_policy.evidence([{"codec_type": "audio", "tags": {"language": "jpn"}}])
        english = audio_policy.evidence([{"codec_type": "audio", "tags": {"language": "eng"}}])
        choices = [selection.measure(self.source, {**self.proof, "audio": audio, "resolveSeconds": delay},
                                    admitted=True, compatible=True, prefer_english=True,
                                    original="ja", now=20) for audio, delay in ((japanese, 0), (english, 20))]
        self.assertTrue(selection.better(choices[1], choices[0]))
        self.assertIsNotNone(choices[0])


if __name__ == "__main__":
    unittest.main()
