"""Local-only RSS/128-MiB regression harness; never connects to Jellyfin."""
import argparse
import concurrent.futures
import io
import json
import os
import resource
import subprocess
import sys
import unittest
from types import SimpleNamespace
from unittest.mock import Mock
from unittest.mock import patch
from urllib.parse import parse_qs, urlparse

import strict_pipeline as strict


MIB = 1024 ** 2


class Catalog:
    def __init__(self, count=4555):
        self.count = count
        self.calls = 0
        self.target = "/media/stream-files/TV/Requested/Requested S01E01.strm"

    def _jf_media_page(self, start, limit, **kwargs):
        self.calls += 1
        streams = [{
            "Type": "Video" if n == 0 else "Audio" if n < 3 else "Subtitle",
            "Codec": "h264" if n == 0 else "aac", "Language": "eng",
            "DisplayTitle": "English - Surround audio / complete stream metadata",
            "TimeBase": "1/1000", "VideoRange": "SDR", "VideoRangeType": "SDR",
            "ColorSpace": "bt709", "ColorTransfer": "bt709", "ColorPrimaries": "bt709",
            "Profile": "High", "Level": 41, "AspectRatio": "16:9", "PixelFormat": "yuv420p",
            "Width": 1920, "Height": 1080, "BitRate": 4000000, "BitDepth": 8,
            "RealFrameRate": 23.976, "AverageFrameRate": 23.976, "Channels": 6,
            "ChannelLayout": "5.1", "SampleRate": 48000, "Index": n,
            "IsDefault": n < 2, "IsForced": False, "IsExternal": False,
            "IsTextSubtitleStream": n >= 3, "SupportsExternalStream": n >= 3,
            "IsInterlaced": False, "RefFrames": 4, "NalLengthSize": "4",
        } for n in range(4)]
        rows = []
        for n in range(start, min(start + limit, self.count)):
            path = self.target if n == self.count - 1 else f"/media/Shows/Series-{n}/Season 01/Episode S01E01.mkv"
            rows.append({
                "Id": f"item-{n}", "Name": f"Episode {n}", "Type": "Episode", "Path": path,
                "ProviderIds": {"Tmdb": str(100 + n)}, "SeriesId": f"series-{n}",
                "ParentIndexNumber": 1, "IndexNumber": 1, "RunTimeTicks": 27000000000,
                "MediaStreams": streams,
                "MediaSources": [{
                    "Id": f"source-{n}", "Path": "http://cache/stream/file.mkv?link=" + "a" * 40 + "&index=1&play",
                    "MediaStreams": streams, "Container": "mkv", "Protocol": "Http",
                    "SupportsDirectPlay": True, "SupportsDirectStream": True,
                    "RunTimeTicks": 27000000000, "Size": 2000000000,
                }],
            })
        # JSON parsing reproduces distinct decoded DTOs and duplicated nested
        # stream graphs, rather than sharing one cheap Python template per row.
        return json.loads(json.dumps({"Items": rows, "TotalRecordCount": self.count}))


def memory_probe(count, limit_mib, threads):
    if limit_mib:
        resource.setrlimit(resource.RLIMIT_AS, (limit_mib * MIB, limit_mib * MIB))
    catalogs = [Catalog(count) for _ in range(threads)]

    def scan(catalog):
        # Permit a before/after measurement of the actual production function.
        if strict.indexed_items.__code__.co_argcount == 1:
            return strict.indexed_items(catalog)
        return strict.indexed_items(catalog, {catalog.target}, {})

    try:
        if threads == 1:
            results = [scan(catalogs[0])]
        else:
            with concurrent.futures.ThreadPoolExecutor(max_workers=threads) as pool:
                results = list(pool.map(scan, catalogs))
        result = {"status": "ok", "retained_items": [len(items) for items in results]}
        code = 0
    except MemoryError:
        result, code = {"status": "MemoryError"}, 2
    with open("/proc/self/status", encoding="utf-8") as handle:
        memory = {line.split(":")[0]: round(int(line.split()[1]) / 1024, 2)
                  for line in handle if line.startswith(("VmHWM:", "VmRSS:", "VmPeak:", "VmSize:"))}
    # ru_maxrss can retain a launcher/fork high-water across exec; VmHWM belongs
    # to this Python address space and is comparable to the process-local limit.
    result.update(catalog_items=count, threads=threads, limit_mib=limit_mib,
                  peak_rss_mib=memory["VmHWM"], resident_mib=memory["VmRSS"],
                  peak_address_mib=memory["VmPeak"], pages=sum(catalog.calls for catalog in catalogs))
    print(json.dumps(result), flush=True)
    return code


class StrictMemoryTests(unittest.TestCase):
    def test_control_response_body_obeys_explicit_provider_deadline(self):
        import webhook as bridge
        clock = [0.0]

        class SlowResponse(io.BytesIO):
            headers = {}

            def read1(self, size):
                clock[0] += 1
                return super().read1(min(size, 1))

        with patch.object(strict, "current_budget", return_value=None), \
                patch.object(bridge.time, "monotonic", side_effect=lambda: clock[0]), \
                patch.object(bridge, "urlopen", return_value=SlowResponse(b"abcdef")) as get:
            with self.assertRaises(TimeoutError):
                bridge.http_get("http://provider/search", timeout=30, deadline=2.5)
            self.assertEqual(clock[0], 3)
            self.assertEqual(get.call_args.kwargs["timeout"], 2.5)

    def test_streaming_torrent_catalog_exceeds_old_total_limit_without_retaining_files(self):
        import webhook as bridge
        torrent = {"hash": "a" * 40, "category": "managed", "timestamp": 42,
                   "data": '{"quote": "\\\\nested"}' + "x" * 100000}
        payload = json.dumps([torrent] * 50).encode()
        self.assertGreater(len(payload), 4 * MIB)
        with patch.object(bridge, "urlopen", return_value=io.BytesIO(payload)):
            result = bridge.torrserver_list()
        self.assertEqual(len(result), 50)
        self.assertEqual(result[0], {"hash": "a" * 40, "category": "managed", "timestamp": 42})

    def test_catalog_framing_and_item_limits_fail_closed(self):
        import webhook as bridge
        for payload in (b"", b"{}", b"[{}", b"[{},]", b"[{}]junk", b"[null]", b"[{]}]",
                        b'[{"data":"' + b"x" * 1024 + b'"}]'):
            with self.subTest(payload=payload[:20]), \
                    patch.object(bridge, "CONTROL_RESPONSE_MAX_BYTES", 1024):
                with self.assertRaises(ValueError):
                    list(bridge.torrent_catalog_objects(io.BytesIO(payload), strict.Budget()))

    def test_catalog_handles_split_utf8_escaped_quotes_and_nested_arrays(self):
        import webhook as bridge

        class Chunks(io.BytesIO):
            def read1(self, size):
                return super().read1(min(size, 1))

        records = [{"value": 'quote\\" } [ caf\u00e9', "nested": [{"k": []}]}]
        response = Chunks(json.dumps(records, ensure_ascii=False).encode())
        self.assertEqual(list(bridge.torrent_catalog_objects(response, strict.Budget())), records)

    def test_large_catalog_concurrent_lookups_fit_128_mib_process_limit(self):
        process = subprocess.run(
            [sys.executable, __file__, "--probe", "--count", "12000",
             "--limit-mib", "128", "--threads", "2"],
            env={**os.environ, "MALLOC_ARENA_MAX": "1"}, text=True,
            stdout=subprocess.PIPE, stderr=subprocess.PIPE, timeout=90,
        )
        self.assertEqual(process.returncode, 0, process.stdout + process.stderr)
        result = json.loads(process.stdout)
        self.assertEqual(result["retained_items"], [1, 1])
        self.assertLess(result["peak_rss_mib"], 80, result)

    def test_no_admitted_paths_never_enumerates_the_catalog(self):
        bridge = SimpleNamespace(_jf_media_page=Mock(side_effect=AssertionError("catalog scanned")))
        pipeline = SimpleNamespace(b=bridge, state={"admitted": {}})
        self.assertEqual(strict.Pipeline.indexed(pipeline, {"missing-episode": {}}), ["missing-episode"])
        bridge._jf_media_page.assert_not_called()

    def test_identity_cache_is_bounded_and_drops_nested_stream_graphs(self):
        catalog = Catalog(300)
        cache = {}
        with patch.object(strict, "EXACT_INDEX_CACHE_BYTES", 4096):
            result = strict.indexed_items(catalog, {catalog.target}, cache)
            calls = catalog.calls
            self.assertEqual(strict.indexed_items(catalog, {catalog.target}, cache), result)
            self.assertEqual(catalog.calls, calls)
        self.assertLessEqual(cache["bytes"], 4096)
        self.assertLess(len(cache["items"]), 4)
        self.assertEqual(set(result), {catalog.target})
        item = result[catalog.target]
        self.assertNotIn("MediaStreams", item)
        self.assertNotIn("MediaStreams", item["MediaSources"][0])
        self.assertIn("link=" + "a" * 40, item["MediaSources"][0]["Path"])

    def test_duplicate_requested_path_on_later_page_is_not_admitted_or_cached_ready(self):
        catalog = Catalog(205)
        original = catalog._jf_media_page

        def page(start, limit, **kwargs):
            result = original(start, limit, **kwargs)
            if start == 0:
                result["Items"][0]["Path"] = catalog.target
            return result
        catalog._jf_media_page = page
        cache = {}
        result = strict.indexed_items(catalog, {catalog.target}, cache)
        self.assertIsNone(result[catalog.target])
        calls = catalog.calls
        self.assertIsNone(strict.indexed_items(catalog, {catalog.target}, cache)[catalog.target])
        self.assertEqual(catalog.calls, calls)

    def test_unbudgeted_control_responses_are_still_hard_capped(self):
        import webhook as bridge

        class Response:
            headers = {}
            read_bytes = 0

            def __enter__(self):
                return self

            def __exit__(self, *args):
                return False

            def read1(self, size):
                self.read_bytes += size
                return b"x" * size

            def read(self, *args):
                raise AssertionError("unbounded read")

        self.assertIsNone(strict.current_budget())
        response = Response()
        with patch.object(bridge, "CONTROL_RESPONSE_MAX_BYTES", 1024), \
                patch.object(bridge, "urlopen", return_value=response):
            with self.assertRaisesRegex(ValueError, "control response exceeds 1024"):
                bridge._req("http://control/metadata?secret=not-printed")
        self.assertEqual(response.read_bytes, 1025)
        response.headers = {"Content-Length": "2048"}
        response.read_bytes = 0
        with patch.object(bridge, "CONTROL_RESPONSE_MAX_BYTES", 1024), \
                patch.object(bridge, "urlopen", return_value=response):
            with self.assertRaises(ValueError):
                bridge._req("http://control/metadata")
        self.assertEqual(response.read_bytes, 0)

    def test_series_movie_inventory_pages_and_retains_only_requested_summaries(self):
        import webhook as bridge
        rows = [{"Id": str(n), "Type": "Movie", "Path": f"/media/Movies/{n}.mkv",
                 "ProviderIds": {"Tmdb": str(n)}, "MediaStreams": [{"extraneous": "x" * 1024}]}
                for n in range(100)]
        rows += [
            {"Id": "series-real", "Type": "Series", "Path": "/media/Shows/Show", "ProviderIds": {"Tmdb": "1000"}},
            {"Id": "series-strm", "Type": "Series", "Path": "/media/stream-files/TV/Show",
             "ProviderIds": {"Tmdb": "1000"}},
        ]
        queries = []

        def get(url, **kwargs):
            query = parse_qs(urlparse(url).query)
            queries.append(query)
            self.assertEqual(kwargs["headers"], bridge.jellyfin_headers())
            start, limit = int(query["StartIndex"][0]), int(query["Limit"][0])
            return json.dumps({"Items": rows[start:start + limit], "TotalRecordCount": len(rows)}).encode(), 200

        requests = [
            {"status": 2, "media": {"mediaType": "movie", "tmdbId": 7}},
            {"status": 2, "media": {"mediaType": "tv", "tmdbId": 1000}},
        ]
        with patch.object(bridge, "http_get", side_effect=get):
            matched = bridge.jellyfin_request_media(requests)
        self.assertEqual([q["StartIndex"][0] for q in queries], ["0", "100"])
        self.assertTrue(all(q["Limit"] == ["100"] for q in queries))
        self.assertEqual({item["Id"] for item in matched}, {"7", "series-real", "series-strm"})
        self.assertTrue(all("MediaStreams" not in item for item in matched))

    def test_health_inventory_retains_runtime_but_not_stream_graphs(self):
        import webhook as bridge
        catalog = Catalog(205)

        def page(start, limit, **kwargs):
            result = catalog._jf_media_page(start, limit, **kwargs)
            for item in result["Items"]:
                item["Path"] = "/media/stream-files/TV/" + item["Id"] + ".strm"
            return result

        with patch.object(bridge, "_jf_media_page", side_effect=page), \
                patch.object(bridge, "JF_STRM_ROOT", "/media/stream-files"), \
                patch.object(bridge, "STRMROOT", "/virtual-strm"), \
                patch.object(bridge.os.path, "isfile", return_value=True):
            items = bridge._jellyfin_strm_media()
        self.assertEqual(len(items), 205)
        self.assertTrue(all(item["RunTimeTicks"] == 27000000000 for _, item in items))
        self.assertTrue(all("MediaStreams" not in item and "MediaSources" not in item for _, item in items))


if __name__ == "__main__":
    if "--probe" in sys.argv:
        parser = argparse.ArgumentParser()
        parser.add_argument("--probe", action="store_true")
        parser.add_argument("--count", type=int, default=4555)
        parser.add_argument("--limit-mib", type=int, default=128)
        parser.add_argument("--threads", type=int, default=1)
        args = parser.parse_args()
        raise SystemExit(memory_probe(args.count, args.limit_mib, args.threads))
    unittest.main()
