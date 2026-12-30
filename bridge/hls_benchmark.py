#!/usr/bin/env python3
"""Bounded real-provider checks using the engine's HLS resolver and proxy."""

import argparse
import json
import os
import re
import shutil
import subprocess
import tempfile
import threading
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from types import SimpleNamespace
from urllib.parse import urlparse

import hls_sources


def decode_playback(command):
    began = time.monotonic()
    try:
        completed = subprocess.run(command, capture_output=True, timeout=45)
        diagnostics, progress = completed.stderr, completed.stdout
        frames = [int(value) for value in re.findall(rb"^frame=(\d+)$", progress, re.M)]
        ok = completed.returncode == 0 and bool(frames) and max(frames) > 0
    except subprocess.TimeoutExpired as error:
        diagnostics, progress, ok = error.stderr or b"", error.stdout or b"", False
    times = [int(value) / 1000000 for value in re.findall(rb"^out_time_us=(\d+)$", progress, re.M)]
    return {"ok": ok, "firstFrameSeconds": round(time.monotonic() - began, 3),
            "outputTimestampSeconds": round(max(times, default=0), 3),
            "diagnostic": re.sub(r"https?://\S+", "<address>",
                                 diagnostics.decode(errors="replace"))[:600]}


class TransferBudget:
    def __init__(self):
        self.lock = threading.Lock()
        self.reset(64 * 1024 ** 2)

    def reset(self, limit):
        with self.lock:
            self.remaining, self.received = limit, 0

    def fetch(self, url, headers, timeout):
        origin = hls_sources.open_upstream(url, headers, timeout)
        budget = self

        class Response:
            def __init__(self):
                self.headers = origin.headers

            def read(self, size):
                return self.take(origin.read, size)

            def read1(self, size):
                return self.take(getattr(origin, "read1", origin.read), size)

            def take(self, reader, size):
                with budget.lock:
                    if budget.remaining <= 0:
                        raise OSError("benchmark transfer budget exhausted")
                    data = reader(min(size, budget.remaining))
                    budget.remaining -= len(data)
                    budget.received += len(data)
                    return data

            def __enter__(self):
                return self

            def __exit__(self, *values):
                origin.close()

        return Response()


def benchmark(args):
    bridge = SimpleNamespace(SECRET=os.urandom(32).hex(),
                             STRICT_SETTINGS={"evidenceTTL": 3600},
                             TORR_STREAM_SPEED_FACTOR=1.5, TORR_STREAM_MAX_START_SECONDS=15,
                             log=lambda *values: None)
    identity = hls_sources.identity_of(args.kind, args.tmdb_id, args.season, args.episode)
    metadata = {"title": args.title, "runtime": args.runtime,
                "seasonId": args.season_id, "episodeId": args.episode_id}
    resolver = (hls_sources.remote_resolver(args.resolver, os.getenv("HLS_RESOLVER_TOKEN", ""))
                if args.resolver else hls_sources.local_resolver)
    report = {"identity": identity, "at": time.time(), "videoStored": False, "sites": []}
    if args.decode and not shutil.which("ffmpeg"):
        raise RuntimeError("ffmpeg is required for --decode")
    with tempfile.TemporaryDirectory(prefix="hls-benchmark-") as directory:
        store = hls_sources.Store(directory)
        budget = TransferBudget()
        engine = hls_sources.HlsSources(bridge, store, resolver, "", sites=[],
                                        settings={"resolveSeconds": args.timeout}, fetch=budget.fetch)
        requests = []

        class Handler(BaseHTTPRequestHandler):
            def do_GET(self):
                started = time.monotonic()
                try:
                    engine.handle(self)
                finally:
                    requests.append({"path": urlparse(self.path).path.rsplit("/", 1)[-1],
                                     "range": self.headers.get("Range"),
                                     "seconds": round(time.monotonic() - started, 3)})

            def do_HEAD(self):
                engine.handle(self, head=True)

            def log_message(self, *values):
                pass

        server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
        engine.public = f"http://127.0.0.1:{server.server_port}"
        worker = threading.Thread(target=server.serve_forever, daemon=True)
        worker.start()
        try:
            for site in args.sites.split(","):
                budget.reset(64 * 1024 ** 2)
                requests.clear()
                engine.sites = [site]
                started = time.monotonic()
                result = {"site": site}
                try:
                    proof, plan = engine.resolve(identity, metadata)
                    store.admit(identity, site, proof)
                    engine.remember(identity, plan)
                    result.update(status="validated", **{key: proof[key] for key in (
                        "speed", "startup", "headroom", "resolution", "duration",
                        "resolveSeconds", "manifestSeconds", "passes")})
                    if args.decode:
                        decoded = []
                        for offset in (0, proof["duration"] / 2, max(0, proof["duration"] - 30)):
                            budget.reset(32 * 1024 ** 2)
                            frame = decode_playback(
                                ["ffmpeg", "-nostdin", "-v", "error", "-xerror", "-threads", "2",
                                 "-rw_timeout", "15000000", "-ss", str(offset),
                                 "-i", engine.url(identity), "-frames:v", "1", "-an", "-sn",
                                 "-progress", "pipe:1", "-f", "null", "-"])
                            decoded.append({"offset": round(offset, 2), **frame})
                            result["decode"] = decoded
                        if not all(item["ok"] for item in decoded):
                            result["status"] = "decode-failed"
                        if getattr(args, "play_seconds", 0):
                            budget.reset(32 * 1024 ** 2)
                            playback = decode_playback([
                                "ffmpeg", "-nostdin", "-v", "error", "-xerror", "-threads", "2",
                                "-rw_timeout", "15000000", "-ss", str(proof["duration"] / 2),
                                "-i", engine.url(identity), "-t", str(args.play_seconds),
                                "-map", "0:v:0", "-map", "0:a:0", "-sn", "-progress", "pipe:1",
                                "-vf", "setpts=PTS-STARTPTS", "-af", "asetpts=PTS-STARTPTS",
                                "-f", "null", "-"])
                            playback["elapsedSeconds"] = playback.pop("firstFrameSeconds")
                            playback["decodedMediaSeconds"] = playback.pop("outputTimestampSeconds")
                            playback["timestampsNormalized"] = True
                            playback["ok"] &= playback["decodedMediaSeconds"] >= args.play_seconds * 0.9
                            result["playback"] = playback
                            if not playback["ok"]:
                                result["status"] = "playback-failed"
                except Exception as error:
                    result.update(status="unavailable", error=type(error).__name__)
                    if isinstance(error, hls_sources.Rejected):
                        result["reason"] = str(error)
                result["elapsed"] = round(time.monotonic() - started, 3)
                result["proxyRequests"] = requests[:20]
                report["sites"].append(result)
                # Never print resolver captures, signed addresses or ffmpeg diagnostics.
                print(json.dumps(result), flush=True)
                if args.output:
                    with open(args.output, "w") as handle:
                        json.dump(report, handle, indent=2)
        finally:
            server.shutdown()
            server.server_close()
            worker.join()
            store.db.close()
    return report


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--kind", choices=("movie", "tv"), default="movie")
    parser.add_argument("--tmdb-id", type=int, required=True)
    parser.add_argument("--title", required=True)
    parser.add_argument("--runtime", type=int, required=True, help="authoritative runtime in seconds")
    parser.add_argument("--season", type=int)
    parser.add_argument("--episode", type=int)
    parser.add_argument("--season-id", type=int, help="TMDB season ID for Aether TV")
    parser.add_argument("--episode-id", type=int, help="TMDB episode ID for Aether TV")
    parser.add_argument("--sites", default=",".join(hls_sources.SITES))
    parser.add_argument("--resolver", default=os.getenv("HLS_RESOLVER_URL", ""))
    parser.add_argument("--timeout", type=int, default=45)
    parser.add_argument("--decode", action="store_true", help="decode one frame at beginning/middle/end")
    parser.add_argument("--play-seconds", type=int, default=0,
                        help="also decode 1-15 seconds of both video and audio at the middle")
    parser.add_argument("--output", help="write timing-only JSON; no video or signed addresses")
    args = parser.parse_args()
    if any(site not in hls_sources.SITES for site in args.sites.split(",")):
        parser.error("unknown site")
    if args.runtime <= 0 or not 10 <= args.timeout <= 90:
        parser.error("positive runtime and timeout between 10 and 90 seconds required")
    if args.kind == "tv" and (args.season is None or args.episode is None):
        parser.error("TV checks require --season and --episode")
    if args.play_seconds and (not args.decode or not 1 <= args.play_seconds <= 15):
        parser.error("--play-seconds needs --decode and a value between 1 and 15")
    report = benchmark(args)
    raise SystemExit(0 if all(site["status"] == "validated" for site in report["sites"]) else 1)


if __name__ == "__main__":
    main()
