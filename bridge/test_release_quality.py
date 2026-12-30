import base64
import threading
import time
import unittest
from concurrent.futures import ThreadPoolExecutor
from unittest.mock import patch

import webhook as bridge


class ReleaseQualityTests(unittest.TestCase):
    def setUp(self):
        bridge.RELEASE_LINKS.clear()

    def search(self, items, media_type="movie"):
        with patch.object(bridge, "PROWLARR_RESULT_CACHE", {}), \
                patch.object(bridge, "PROWLARR_SEARCH_INTERVAL", 0), \
                patch.object(bridge, "_available_prowlarr_indexers", return_value=[1]), \
                patch.object(bridge, "_search_prowlarr_indexers", return_value=items):
            return bridge.search_prowlarr_candidates("Example 2020", media_type)

    def release(self, label, seeds):
        return {"title": f"Example 2020 {label}", "seeders": seeds,
                "size": 100, "magnetUrl": "magnet:?xt=urn:btih:" + label}

    def test_movie_and_legacy_tv_reject_sd_and_unknown_resolution(self):
        items = [self.release(label, 10000) for label in ["360p", "480p", "unknown", "1080p 360p"]]
        items.append(self.release("720p", 1))
        for kind in ("movie", "tv"):
            with self.subTest(kind=kind):
                self.assertEqual(self.search(items, kind), [items[-1]["magnetUrl"]])

    def test_prefer_seeded_1080p_then_higher_then_720p(self):
        items = [self.release("720p", 1000), self.release("1080p", 5), self.release("2160p", 50)]
        self.assertEqual(self.search(items), [items[1]["magnetUrl"], items[2]["magnetUrl"],
                                              items[0]["magnetUrl"]])

    def test_available_720p_precedes_unseeded_1080p(self):
        items = [self.release("1080p", 0), self.release("720p", 1)]
        self.assertEqual(self.search(items), [items[1]["magnetUrl"], items[0]["magnetUrl"]])

    def test_http_1080p_release_keeps_preference_over_720p_magnet(self):
        higher = {"title": "Example 2020 1080p", "seeders": 10,
                  "downloadUrl": "http://indexer/release"}
        lower = self.release("720p", 1000)
        with patch.object(bridge, "resolve_link", return_value="magnet:?xt=urn:btih:higher"):
            self.assertEqual(self.search([lower, higher]),
                             ["magnet:?xt=urn:btih:higher", lower["magnetUrl"]])

    def test_links_resolve_together_without_changing_preference(self):
        items = [{"title": "Example 2020 1080p", "seeders": 100 - n,
                  "infoHash": f"{n:040x}", "downloadUrl": f"http://indexer/{n}"} for n in range(6)]

        def resolve(url):
            n = int(url.rsplit("/", 1)[1])
            time.sleep(.3 if n == 0 else .1)
            return None if n == 2 else f"magnet:?xt=urn:btih:{n}"

        with patch.object(bridge, "resolve_link", side_effect=resolve):
            started = time.monotonic()
            self.assertEqual(self.search(items),
                             [f"magnet:?xt=urn:btih:{n}" for n in (0, 1, 3, 4, 5)])
            self.assertLess(time.monotonic() - started, .6)

    def test_slow_release_pages_do_not_hold_up_a_search_and_are_remembered(self):
        gate, asked = threading.Event(), []

        def resolve(link, timeout=5):
            asked.append(link)
            gate.wait(5)
            return "magnet:?xt=urn:btih:slow"

        slow = {"title": "Example 2020 1080p", "seeders": 90, "guid": "http://site/page",
                "downloadUrl": "http://indexer/one-time-link"}
        ready = self.release("720p", 5)
        with patch.object(bridge, "resolve_link", side_effect=resolve), \
                patch.object(bridge, "RELEASE_LINK_SHORT_WAIT", .3):
            started = time.monotonic()
            self.assertEqual(self.search([slow, ready]), [ready["magnetUrl"]])
            self.assertLess(time.monotonic() - started, 2)
            gate.set()
            slow["downloadUrl"] = "http://indexer/another-one-time-link"
            self.assertEqual(self.search([slow, ready]),
                             ["magnet:?xt=urn:btih:slow", ready["magnetUrl"]])
        self.assertEqual(asked, ["http://indexer/one-time-link"])

    def test_only_a_few_unique_releases_need_a_page_lookup_per_search(self):
        listed = self.release("1080p WEB-GRP", 50)
        items = [listed, {"title": "Example.2020.1080p.WEB.GRP", "seeders": 90, "guid": "http://site/same"}]
        items += [{"title": f"Example 2020 1080p BluRay-{n}", "seeders": 40 - n,
                   "guid": f"http://site/{n}"} for n in range(5)]
        with patch.object(bridge, "resolve_link", side_effect=lambda url, timeout: "magnet:?xt=urn:btih:" + url[-1]) as asked:
            first, again = self.search(items), self.search(items)
        self.assertNotIn("http://site/same", [call.args[0] for call in asked.call_args_list])
        self.assertEqual((len(first), len(again)), (4, 6))

    def test_known_torrent_ids_never_use_the_slow_queue(self):
        item = {"title": "Example 2020 1080p", "seeders": 9, "infoHash": "a" * 40,
                "magnetUrl": "http://indexer/redirect"}
        with patch.object(bridge, "resolve_link", return_value="magnet:?xt=urn:btih:a"), \
                patch.object(bridge, "RELEASE_LINK_POOL") as pool:
            self.assertEqual(self.search([item]), ["magnet:?xt=urn:btih:a"])
        pool.submit.assert_not_called()

    def test_searches_overlap_but_start_at_spaced_times(self):
        starts, together = [], threading.Barrier(2, timeout=5)

        def search(*_args, **_kwargs):
            starts.append(time.monotonic())
            together.wait()
            return []

        with patch.object(bridge, "PROWLARR_RESULT_CACHE", {}), \
                patch.object(bridge, "PROWLARR_SEARCH_STATE", {"last": 0}), \
                patch.object(bridge, "PROWLARR_SEARCH_INTERVAL", .3), \
                patch.object(bridge, "_available_prowlarr_indexers", return_value=[1]), \
                patch.object(bridge, "_search_prowlarr_indexers", side_effect=search), \
                ThreadPoolExecutor(2) as pool:
            list(pool.map(lambda q: bridge.search_prowlarr_candidates(q, "movie"),
                          ["Example 2020", "Other 2021"]))
        self.assertGreaterEqual(abs(starts[1] - starts[0]), .25)

    def test_tracker_hash_encoding_and_resolved_duplicates_do_not_consume_shortlist(self):
        hash_ = "6bb26da89a512ef34d6b6e48bfb8452b89890b3b"
        best = "magnet:?xt=urn:btih:" + hash_
        encoded = base64.b32encode(bytes.fromhex(hash_)).decode()
        variants = [best + "&dn=mirror-" + str(n) for n in range(6)]
        variants += ["magnet:?xt=URN%3ABTIH%3A" + hash_.upper(),
                     "magnet:?xt=urn:btih:" + encoded.lower()]
        items = [{"title": "Example 2020 1080p", "seeders": 1000,
                  "magnetUrl": best}]
        items += [{"title": "Example 2020 1080p", "seeders": 900 - n,
                   "magnetUrl": value, "downloadUrl": "http://indexer/already-known"}
                  for n, value in enumerate(variants)]
        items.append({"title": "Example 2020 1080p", "seeders": 800,
                      "infoHash": hash_, "downloadUrl": "http://indexer/http-only"})
        alternatives = ["magnet:?xt=urn:btih:" + f"{n:040x}" for n in range(1, 9)]
        items += [{"title": "Example 2020 1080p", "seeders": 700 - n, "magnetUrl": link}
                  for n, link in enumerate(alternatives)]
        with patch.object(bridge, "resolve_link", return_value=best + "&tr=another") as resolve:
            self.assertEqual(self.search(items), [best] + alternatives[:7])
            resolve.assert_called_once_with("http://indexer/http-only")

    def test_actual_movie_filename_cannot_downgrade_search_result(self):
        for path in ("Example.360p.mkv", "Example.1080p/Example.480p.mkv", "Example.mkv"):
            with self.subTest(path=path), \
                    patch.object(bridge, "torrserver_add", return_value="hash"), \
                    patch.object(bridge, "torrserver_files", return_value=[
                        {"path": path, "id": 1, "length": 1024}]), \
                    patch.object(bridge, "probe_stream") as probe, \
                    patch.object(bridge, "torrserver_release") as release, \
                    patch.object(bridge, "torrserver_remove_if_orphan") as remove:
                self.assertIsNone(bridge.torrserver_stream("magnet:?xt=urn:btih:hash"))
                probe.assert_not_called()
                release.assert_called_once_with("hash")
                remove.assert_called_once()

    def test_720p_and_1080p_keep_existing_probe_and_cache_gates(self):
        for quality in ("720p", "1080p"):
            with self.subTest(quality=quality), \
                    patch.object(bridge, "torrserver_add", return_value="hash"), \
                    patch.object(bridge, "torrserver_files", return_value=[
                        {"path": f"Example.{quality}.mkv", "id": 1, "length": 1024}]), \
                    patch.object(bridge, "probe_stream", return_value=True) as probe, \
                    patch.object(bridge, "wait_for_startup_cache", return_value=True) as warm, \
                    patch.object(bridge, "torrserver_release"), \
                    patch.object(bridge, "torrserver_remove_if_orphan") as remove:
                self.assertIsNotNone(bridge.torrserver_stream("magnet:?xt=urn:btih:hash"))
                probe.assert_called_once()
                warm.assert_called_once()
                remove.assert_not_called()


if __name__ == "__main__":
    unittest.main()
