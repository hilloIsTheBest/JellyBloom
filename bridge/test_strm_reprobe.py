import hashlib
import io
import json
import os
import re
import shutil
import subprocess
from pathlib import Path
from concurrent.futures import ThreadPoolExecutor
from http.server import BaseHTTPRequestHandler
import time
import unittest
from unittest.mock import patch
from urllib.parse import parse_qs, urlencode, urljoin, urlsplit
from urllib.error import HTTPError
from urllib.request import Request, urlopen

import webhook as bridge
import original_language


class SyntheticMediaHandler(BaseHTTPRequestHandler):
    media_root = Path()

    def log_message(self, *args):
        pass

    def do_HEAD(self):
        self.serve(False)

    def do_GET(self):
        self.serve(True)

    def serve(self, body):
        path = urlsplit(self.path).path
        if path not in ("/english.mkv", "/foreign.mkv", "/slow/english.mkv"):
            self.send_error(404)
            return
        if path.startswith("/slow/"):
            time.sleep(8)
        path = self.media_root / path.rsplit("/", 1)[-1]
        size = path.stat().st_size
        start, end = 0, size - 1
        requested = self.headers.get("Range")
        if requested:
            match = re.fullmatch(r"bytes=(\d+)-(\d*)", requested)
            if not match or int(match[1]) >= size:
                self.send_error(416)
                return
            start = int(match[1])
            end = min(int(match[2]) if match[2] else end, end)
        self.send_response(206 if requested else 200)
        self.send_header("Accept-Ranges", "bytes")
        self.send_header("Content-Type", "video/x-matroska")
        self.send_header("Content-Length", str(end - start + 1))
        if requested:
            self.send_header("Content-Range", f"bytes {start}-{end}/{size}")
        self.end_headers()
        if body:
            with path.open("rb") as handle:
                handle.seek(start)
                try:
                    while start <= end:
                        chunk = handle.read(min(65536, end - start + 1))
                        if not chunk:
                            break
                        self.wfile.write(chunk)
                        start += len(chunk)
                except (BrokenPipeError, ConnectionResetError):
                    pass


class Lease(io.BytesIO):
    def __init__(self):
        super().__init__(b"")
        self.headers = {"X-STRM-Analysis-Token": "lease", "X-STRM-Analysis-TTL": "240"}


class ReprobeTests(unittest.TestCase):
    def setUp(self):
        self.url = "http://cache/stream?link=" + "a" * 40 + "&index=1&play"
        self.item = {"Id": "item", "Path": "/media/Example.strm", "RunTimeTicks": 100,
                     "MediaStreams": [{"Type": "Video"}, {"Type": "Audio", "Language": "eng"}],
                     "MediaSources": [{"Path": self.url}]}
        self.revision = hashlib.sha256(self.url.encode()).hexdigest()
        self.patches = [
            patch.object(bridge, "JF_STRM_REPROBE", True),
            patch.object(bridge, "JF_URL", "http://jf"),
            patch.object(bridge, "urlopen", side_effect=lambda *a, **k: Lease()),
            patch.object(bridge, "http_post", return_value=(
                json.dumps({"SourceRevision": self.revision}).encode(), 200)),
            patch.object(bridge, "_jf_item_by_id", return_value=self.item),
        ]
        self.enabled, self.base, self.open, self.post, self.found = [p.start() for p in self.patches]
        for p in self.patches:
            self.addCleanup(p.stop)

    def test_remote_probe_binds_source_and_releases_analysis_lease(self):
        self.assertTrue(bridge._jf_analyze_item(self.item, self.url))
        self.assertEqual(self.post.call_args.args[0], "http://jf/StrmMediaInfo/item/Refresh")
        self.assertEqual(self.post.call_args.kwargs["data"], {"SourceRevision": self.revision})
        self.assertEqual(self.open.call_args.args[0].get_header("X-strm-analysis"), "complete")

    def test_stale_source_response_never_counts_as_success(self):
        self.post.return_value = (b'{"SourceRevision":"different"}', 200)
        with self.assertRaises(ValueError):
            bridge._jf_analyze_item(self.item, self.url)
        self.assertEqual(self.open.call_args.args[0].get_header("X-strm-analysis"), "complete")

    def test_unavailable_plugin_does_not_fall_back_to_cached_playback_info(self):
        self.post.side_effect = HTTPError("http://jf", 404, "missing plugin", {}, None)
        with self.assertRaises(HTTPError):
            bridge._jf_analyze_item(self.item, self.url)
        self.post.assert_called_once()
        self.assertEqual(self.open.call_args.args[0].get_header("X-strm-analysis"), "complete")

    def test_changed_source_after_refresh_is_not_accepted(self):
        self.found.return_value = {**self.item, "MediaSources": [{"Path": "http://other/source"}]}
        self.assertFalse(bridge._jf_analyze_item(self.item, self.url))

    def test_successful_endpoint_without_video_metadata_is_not_accepted(self):
        self.found.return_value = {**self.item, "MediaStreams": [{"Type": "Audio", "Language": "eng"}]}
        self.assertFalse(bridge._jf_analyze_item(self.item, self.url))

    def test_native_hls_reprobe_does_not_acquire_a_torrent_analysis_lease(self):
        source = "http://bridge/hls/play/tv-7-1-1/index.m3u8?sig=local-test"
        self.post.return_value = (json.dumps({"SourceRevision": hashlib.sha256(source.encode()).hexdigest()}).encode(), 200)
        self.found.return_value = {**self.item, "MediaSources": [{"Path": source}]}
        self.assertTrue(bridge._jf_analyze_item(self.item, source))
        self.open.assert_not_called()

    def test_actual_japanese_source_is_reprobed_once_not_on_every_inventory_pass(self):
        foreign = {**self.item, "MediaStreams": [{"Type": "Audio", "Language": "jpn"}]}
        key = hashlib.sha256(self.item["Path"].encode()).hexdigest()[:20]
        self.assertTrue(bridge._jf_needs_audio_reprobe(foreign, self.url, {}))
        state = {"audioReprobes": {key: {"revision": bridge._jf_audio_revision(self.url)}}}
        self.assertFalse(bridge._jf_needs_audio_reprobe(foreign, self.url, state))
        self.assertTrue(bridge._jf_needs_audio_reprobe(foreign, self.url + "&changed=1", state))
        self.assertFalse(bridge._jf_needs_audio_reprobe(self.item, self.url, {}))


@unittest.skipUnless(os.getenv("STRM_REPROBE_INTEGRATION_FIXTURE"), "isolated Jellyfin integration only")
class ReprobeIntegrationTests(unittest.TestCase):
    def test_automatic_audio_fallback_preserves_profile_and_explicit_choices(self):
        fixture = json.loads(Path(os.environ["STRM_REPROBE_INTEGRATION_FIXTURE"]).read_text())
        base = fixture["base"]
        self.assertIn(urlsplit(base).hostname, ("127.0.0.1", "localhost"))
        headers = {"Authorization": 'MediaBrowser Token="' + fixture["token"] + '"',
                   "Content-Type": "application/json"}

        def api(path, body=None):
            request = Request(base + path, headers=headers,
                              data=json.dumps(body).encode() if body is not None else None)
            with urlopen(request, timeout=100) as response:
                raw = response.read()
                return json.loads(raw) if raw else None

        config = "/Plugins/7a146e2b-79d4-4a2d-bfb1-c416dc33c7bc/Configuration"
        allowed = {"AllowedLibraryRoots": ["/media/qualification"],
                   "AllowedSourceOrigins": fixture["origins"]}
        user_path = "/Users/" + fixture["userId"]
        original_profile = api(user_path)["Configuration"]
        profile = {**original_profile, "AudioLanguagePreference": "eng",
                   "PlayDefaultAudioTrack": False, "RememberAudioSelections": False}
        item = "/Items/" + fixture["itemId"]
        playback = item + "/PlaybackInfo"
        source_file = Path(fixture["sourceFile"])

        def selection(query="", body=None):
            result = api(playback + "?UserId=" + fixture["userId"] + query, body)
            source = result["MediaSources"][0]
            selected = next(track for track in source["MediaStreams"]
                            if track["Type"] == "Audio" and track["Index"] == source["DefaultAudioStreamIndex"])
            return selected["Language"], source

        def refresh(source):
            source_file.write_text(source + "\n")
            refreshed = api("/StrmMediaInfo/" + fixture["itemId"] + "/Refresh",
                            {"SourceRevision": hashlib.sha256(source.encode()).hexdigest()})
            self.assertIn(refreshed.get("OriginalLanguage"), ("ja", "jpn"))

        device_profile = {"Name": "fallback-transcoding", "MaxStreamingBitrate": 5000000,
                          "DirectPlayProfiles": [], "TranscodingProfiles": [{
                              "Container": "ts", "Type": "Video", "VideoCodec": "h264",
                              "AudioCodec": "aac", "Protocol": "hls", "Context": "Streaming",
                              "MaxAudioChannels": "2", "MinSegments": 1, "SegmentLength": 6}]}

        try:
            metadata = api("/Items?Ids=" + fixture["itemId"])["Items"][0]
            metadata["OriginalLanguage"] = "ja"
            api(item, metadata)
            api(config, allowed)
            api(user_path + "/Configuration", profile)
            refresh(fixture["foreign"])
            language, source = selection()
            self.assertIn(language, ("deu", "ger"), "disabled feature must leave server selection unchanged")
            german = next(track["Index"] for track in source["MediaStreams"]
                          if track.get("Language") in ("deu", "ger"))
            enabled = {**allowed, "PreferEnglishWithOriginalFallback": True}
            api(config, enabled)
            self.assertEqual(selection()[0], "jpn")
            self.assertEqual(selection(body={"UserId": fixture["userId"], "IsPlayback": False})[0], "jpn")
            source_file.write_text(fixture["english"] + "\n")
            try:
                self.assertEqual(selection()[0], "eng", "changed source must not use cached Japanese fallback")
                self.assertEqual(selection()[0], "eng", "current English source must keep its English track")
            finally:
                source_file.write_text(fixture["foreign"] + "\n")
            api(item, {**metadata, "OriginalLanguage": None})
            try:
                self.assertIn(selection()[0], ("deu", "ger"), "unknown original language must not be guessed")
            finally:
                api(item, metadata)
            language, transcoding = selection(body={
                "UserId": fixture["userId"], "IsPlayback": False,
                "DeviceProfile": device_profile})
            self.assertEqual(language, "jpn")
            japanese = next(track["Index"] for track in transcoding["MediaStreams"]
                            if track.get("Language") == "jpn")
            self.assertEqual(parse_qs(urlsplit(transcoding["TranscodingUrl"]).query)["AudioStreamIndex"],
                             [str(japanese)])
            try:
                api("/Sessions/Capabilities/Full", {"DeviceProfile": device_profile})
                language, negotiated = selection(body={"UserId": fixture["userId"], "IsPlayback": True})
                self.assertEqual(language, "jpn")
                self.assertEqual(parse_qs(urlsplit(negotiated["TranscodingUrl"]).query)["AudioStreamIndex"],
                                 [str(japanese)])
                media_url = urljoin(base, negotiated["TranscodingUrl"])
                for _ in range(3):
                    self.assertEqual(urlsplit(media_url).netloc, urlsplit(base).netloc)
                    try:
                        with urlopen(Request(media_url, headers=headers), timeout=30) as response:
                            data = response.read(2 * 1024 * 1024 + 1)
                    except HTTPError as error:
                        self.fail("isolated playback returned HTTP " + str(error.code))
                    self.assertLessEqual(len(data), 2 * 1024 * 1024)
                    if not data.startswith(b"#EXTM3U"):
                        break
                    media_url = urljoin(media_url, next(line for line in data.decode().splitlines()
                                                        if line and not line.startswith("#")))
                else:
                    self.fail("isolated HLS did not reach a media segment")
                decoder = shutil.which("ffmpeg")
                self.assertIsNotNone(decoder, "isolated playback qualification requires FFmpeg")
                decoded = subprocess.run([decoder, "-v", "error", "-i", "pipe:0", "-t", "0.2",
                                          "-map", "0:v:0", "-map", "0:a:0", "-f", "null", "-"],
                                         input=data, capture_output=True, timeout=30)
                self.assertEqual(decoded.returncode, 0, decoded.stderr.decode(errors="replace")[:500])
            finally:
                api("/Sessions/Capabilities/Full", {})
            api(user_path + "/Configuration", {**profile, "RememberAudioSelections": True})
            playing = {"ItemId": fixture["itemId"], "MediaSourceId": source["Id"],
                       "PlaySessionId": "fallback-remembered-choice", "CanSeek": True,
                       "IsPaused": False, "PositionTicks": 0, "AudioStreamIndex": german,
                       "PlayMethod": "DirectStream"}
            try:
                api("/Sessions/Playing", playing)
                api("/Sessions/Playing/Progress", {**playing, "PositionTicks": 10000000})
            finally:
                api("/Sessions/Playing/Stopped", {**playing, "PositionTicks": 10000000})
            self.assertIn(selection()[0], ("deu", "ger"), "remembered track choice was overridden")
            api(user_path + "/Configuration", profile)
            self.assertIn(selection("&AudioStreamIndex=" + str(german))[0], ("deu", "ger"))
            self.assertIn(selection(body={"UserId": fixture["userId"], "AudioStreamIndex": german,
                                          "IsPlayback": False})[0], ("deu", "ger"))
            api(user_path + "/Configuration", {**profile, "AudioLanguagePreference": "deu"})
            self.assertIn(selection()[0], ("deu", "ger"))
            api(user_path + "/Configuration", {**profile, "PlayDefaultAudioTrack": True})
            self.assertIn(selection()[0], ("deu", "ger"))
            api(user_path + "/Configuration", profile)
            api(config, {**enabled, "AllowedLibraryRoots": ["/not-the-library"]})
            self.assertIn(selection()[0], ("deu", "ger"))
            api(config, {**enabled, "AllowedSourceOrigins": ["http://not-the-fixture.invalid"]})
            self.assertIn(selection()[0], ("deu", "ger"))
            api(config, enabled)
            refresh(fixture["english"])
            self.assertEqual(selection()[0], "eng")
            self.assertEqual(api(user_path)["Configuration"], profile)
        finally:
            api(config, allowed)
            api(user_path + "/Configuration", original_profile)
            source_file.write_text(fixture["english"] + "\n")

    def test_original_language_repair_is_identity_and_source_bound(self):
        fixture = json.loads(Path(os.environ["STRM_REPROBE_INTEGRATION_FIXTURE"]).read_text())
        base = fixture["base"]
        self.assertIn(urlsplit(base).hostname, ("127.0.0.1", "localhost"))
        headers = {"Authorization": 'MediaBrowser Token="' + fixture["token"] + '"',
                   "Content-Type": "application/json"}

        def api(path, body=None, auth=True):
            request = Request(base + path, headers=headers if auth else {"Content-Type": "application/json"},
                              data=json.dumps(body).encode() if body is not None else None)
            with urlopen(request, timeout=100) as response:
                raw = response.read()
                return json.loads(raw) if raw else None

        def metadata(item_id):
            return api("/Items?" + urlencode({"Ids": item_id,
                        "Fields": "Path,ProviderIds,OriginalLanguage,MediaStreams"}))["Items"][0]

        config = "/Plugins/7a146e2b-79d4-4a2d-bfb1-c416dc33c7bc/Configuration"
        original_config = api(config)
        allowed = {"AllowedLibraryRoots": ["/media/qualification"],
                   "AllowedSourceOrigins": fixture["origins"]}
        user_path = "/Users/" + fixture["userId"] + "/Configuration"
        original_profile = api("/Users/" + fixture["userId"])["Configuration"]
        originals = {}
        try:
            api(config, allowed)
            self.assertTrue(api("/StrmMediaInfo/Status")["OriginalLanguageRepair"])
            for target, source_item, source in ((fixture["itemId"], fixture["itemId"], fixture["english"]),
                                                (fixture["seriesItemId"], fixture["episodeItemId"], fixture["foreign"])):
                original = originals[target] = metadata(target)
                api("/Items/" + target, {**original, "OriginalLanguage": None, "ProviderIds": {"Tmdb": "7"}})
                before = metadata(target)
                endpoint = "/StrmMediaInfo/" + target + "/OriginalLanguage"
                request = {"SourceItemId": source_item, "SourceRevision": hashlib.sha256(source.encode()).hexdigest(),
                           "TmdbId": "7", "OriginalLanguage": "ja"}
                for change, expected, auth in (({}, 401, False), ({"TmdbId": "8"}, 409, True),
                                                ({"SourceRevision": "changed"}, 409, True),
                                                ({"OriginalLanguage": "und"}, 400, True),
                                                ({"SourceItemId": fixture["otherEpisodeItemId"]}, 400, True)):
                    with self.assertRaises(HTTPError) as caught:
                        api(endpoint, {**request, **change}, auth)
                    self.assertEqual(caught.exception.code, expected)
                    self.assertIsNone(metadata(target).get("OriginalLanguage"))
                for change in ({"AllowedLibraryRoots": ["/not-the-library"]},
                               {"AllowedSourceOrigins": ["http://not-the-fixture.invalid"]}):
                    api(config, {**allowed, **change})
                    with self.assertRaises(HTTPError) as caught:
                        api(endpoint, request)
                    self.assertEqual(caught.exception.code, 403)
                api(config, allowed)
                playing = {"ItemId": source_item, "MediaSourceId": source_item,
                           "PlaySessionId": "language-repair-viewer-guard", "CanSeek": True,
                           "IsPaused": True, "PositionTicks": 0}
                try:
                    api("/Sessions/Playing", playing)
                    with self.assertRaises(HTTPError) as caught:
                        api(endpoint, request)
                    self.assertEqual(caught.exception.code, 409)
                finally:
                    api("/Sessions/Playing/Stopped", playing)
                user_data = "/UserItems/" + source_item + "/UserData"
                history = api(user_data)
                dry_run = original_language.repair(api, api,
                    lambda kind, identity: {"id": int(identity), "original_language": "ja"}, limit=1)
                self.assertEqual(dry_run["planned"], 1)
                self.assertEqual(dry_run["repaired"], 0)
                self.assertIsNone(metadata(target).get("OriginalLanguage"))
                batch = original_language.repair(api, api,
                    lambda kind, identity: {"id": int(identity), "original_language": "ja"}, apply=True, limit=1)
                self.assertEqual(batch["repaired"], 1)
                for _ in range(2):
                    repaired = api(endpoint, request)
                    self.assertEqual(repaired["OriginalLanguage"], "ja")
                    self.assertEqual(repaired["SourceRevision"], request["SourceRevision"])
                with self.assertRaises(HTTPError) as caught:
                    api(endpoint, {**request, "OriginalLanguage": "en"})
                self.assertEqual(caught.exception.code, 409)
                after = metadata(target)
                self.assertEqual(after["OriginalLanguage"], "ja")
                for field in ("Id", "Name", "Path", "ProviderIds", "MediaStreams"):
                    self.assertEqual(after.get(field), before.get(field), field + " changed during narrow repair")
                self.assertEqual(api(user_data), history)
                if target == fixture["seriesItemId"]:
                    api("/StrmMediaInfo/" + source_item + "/Refresh", {"SourceRevision": request["SourceRevision"]})
                    api(config, {**allowed, "PreferEnglishWithOriginalFallback": True})
                    api(user_path, {**original_profile, "AudioLanguagePreference": "eng",
                                    "PlayDefaultAudioTrack": False, "RememberAudioSelections": False})
                    playback = api("/Items/" + source_item + "/PlaybackInfo?UserId=" + fixture["userId"])
                    media = playback["MediaSources"][0]
                    track = next(track for track in media["MediaStreams"]
                                 if track["Index"] == media["DefaultAudioStreamIndex"])
                    self.assertEqual(track["Language"], "jpn", "repaired series language was not inherited")
        finally:
            for item_id, original in originals.items():
                api("/Items/" + item_id, original)
            api(config, original_config)
            api(user_path, original_profile)

    def test_stale_tracks_are_replaced_without_replacing_the_item(self):
        fixture = json.loads(Path(os.environ["STRM_REPROBE_INTEGRATION_FIXTURE"]).read_text())
        base = fixture["base"]
        self.assertIn(urlsplit(base).hostname, ("127.0.0.1", "localhost"))
        headers = {"Authorization": 'MediaBrowser Token="' + fixture["token"] + '"',
                   "Content-Type": "application/json"}

        def api(path, body=None, auth=True):
            request = Request(base + path, headers=headers if auth else {"Content-Type": "application/json"},
                              data=json.dumps(body).encode() if body is not None else None)
            with urlopen(request, timeout=100) as response:
                raw = response.read()
                return json.loads(raw) if raw else None

        plugin = "/StrmMediaInfo/" + fixture["itemId"] + "/Refresh"
        config = "/Plugins/7a146e2b-79d4-4a2d-bfb1-c416dc33c7bc/Configuration"
        allowed = {"AllowedLibraryRoots": ["/media/qualification"],
                   "AllowedSourceOrigins": fixture["origins"]}
        api(config, allowed)
        status = api("/StrmMediaInfo/Status")
        self.assertTrue(status.get("Configured", status.get("configured")))
        self.assertFalse(status.get("Busy", status.get("busy")))

        def refresh(source):
            return api(plugin, {"SourceRevision": hashlib.sha256(source.encode()).hexdigest()})

        def tracks():
            result = api("/Items?" + urlencode({"Ids": fixture["itemId"], "Fields": "MediaStreams"}))
            item = result["Items"][0]
            self.assertEqual(item["Id"], fixture["itemId"])
            return {track.get("Language") for track in item.get("MediaStreams", [])
                    if track.get("Type") == "Audio"}

        source_file = Path(fixture["sourceFile"])
        source_file.write_text(fixture["foreign"] + "\n")
        refresh(fixture["foreign"])
        self.assertTrue(tracks() & {"deu", "ger"})
        self.assertNotIn("eng", tracks())

        source_file.write_text(fixture["english"] + "\n")
        api("/Items/" + fixture["itemId"] + "/Refresh?MetadataRefreshMode=FullRefresh&ImageRefreshMode=None", {})
        time.sleep(2)
        self.assertNotIn("eng", tracks(), "ordinary refresh unexpectedly fixed remote probing")

        for auth, source, expected in ((False, fixture["english"], 401),
                                       (True, fixture["foreign"], 409)):
            with self.assertRaises(HTTPError) as caught:
                api(plugin, {"SourceRevision": hashlib.sha256(source.encode()).hexdigest()}, auth=auth)
            self.assertEqual(caught.exception.code, expected)

        api(config, {**allowed, "AllowedLibraryRoots": ["/not-the-library"]})
        with self.assertRaises(HTTPError) as caught:
            refresh(fixture["english"])
        self.assertEqual(caught.exception.code, 403)
        api(config, allowed)

        api("/Sessions/Playing", {"ItemId": fixture["itemId"], "MediaSourceId": fixture["itemId"],
                                  "PlaySessionId": "reprobe-viewer-guard", "CanSeek": True,
                                  "IsPaused": True, "PositionTicks": 0})
        try:
            status = api("/StrmMediaInfo/Status")
            self.assertTrue(status.get("ViewerActive", status.get("viewerActive")))
            with self.assertRaises(HTTPError) as caught:
                refresh(fixture["english"])
            self.assertEqual(caught.exception.code, 409)
        finally:
            api("/Sessions/Playing/Stopped", {"ItemId": fixture["itemId"], "PositionTicks": 0,
                                              "PlaySessionId": "reprobe-viewer-guard"})

        refresh(fixture["english"])
        self.assertIn("eng", tracks())
        self.assertIn("jpn", tracks())

        slow = fixture["english"].rsplit("/", 1)[0] + "/slow/english.mkv"
        source_file.write_text(slow + "\n")
        with ThreadPoolExecutor(max_workers=1) as pool:
            pending = pool.submit(refresh, slow)
            try:
                until = time.monotonic() + 10
                while time.monotonic() < until:
                    status = api("/StrmMediaInfo/Status")
                    if status.get("Busy", status.get("busy")):
                        break
                    time.sleep(.1)
                else:
                    self.fail("delayed reprobe did not enter the single-flight gate")
                time.sleep(.5)
                api("/Sessions/Playing", {"ItemId": fixture["itemId"], "MediaSourceId": fixture["itemId"],
                                          "PlaySessionId": "reprobe-cancel-guard", "CanSeek": True,
                                          "IsPaused": True, "PositionTicks": 0})
                with self.assertRaises(HTTPError) as caught:
                    pending.result(timeout=15)
                self.assertEqual(caught.exception.code, 409)
                status = api("/StrmMediaInfo/Status")
                self.assertFalse(status.get("Busy", status.get("busy")))
            finally:
                api("/Sessions/Playing/Stopped", {"ItemId": fixture["itemId"], "PositionTicks": 0,
                                                  "PlaySessionId": "reprobe-cancel-guard"})
                source_file.write_text(fixture["english"] + "\n")
        refresh(fixture["english"])
        self.assertIn("eng", tracks())


if __name__ == "__main__":
    unittest.main()
