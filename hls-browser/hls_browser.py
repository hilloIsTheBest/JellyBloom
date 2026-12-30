#!/usr/bin/env python3
"""Observe the playlist an ordinary Firefox player requests. Needs Playwright.

Nothing is decrypted or bypassed: the page is opened and played as a viewer
would, the playlist request is noted, further media requests are aborted and the
page is closed. Run `python3 hls_browser.py serve` to offer this to the bridge.
"""

import hmac
import json
import os
import re
import select
import signal
import subprocess
import sys
import tempfile
import threading
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import urlparse

ALLOWED_HOSTS = {"sweetfox.st", "www.sweetfox.st", "www.1waves.gd", "7reels.cc", "aether.st"}
MAX_PLAYLIST_BYTES = 4 * 1024 ** 2
# Time after the first playlist in which a master playlist may still arrive.
SETTLE_SECONDS = 2
# Browser start and shutdown allowed beyond the page timeout before it is killed.
GRACE_SECONDS = 40  # a cold Firefox start alone has taken 30s on a loaded host
CLICK_SECONDS, MAX_CLICKS = 6, 6
VIDEO_FILES = re.compile(r"\.(mp4|mkv|webm)(\?|$)")
PREFS = {"media.autoplay.default": 0, "permissions.default.image": 2,
         "gfx.downloadable_fonts.enabled": False, "browser.cache.disk.enable": False}
# Media events do not bubble, so they are caught on the way down.
AUTOPLAY = """for (const name of ['loadstart', 'loadedmetadata', 'canplay'])
    document.addEventListener(name, event => {
        const video = event.target
        if (video instanceof HTMLVideoElement && video.paused) {
            video.muted = true
            video.play().catch(() => {})
        }
    }, true)"""
LOCK = threading.Lock()


def is_playlist(url, content_type):
    return "mpegurl" in content_type.lower() or urlparse(url).path.endswith(".m3u8")


def descendants(root):
    """Child processes of `root` at any depth; the browser makes its own groups."""
    children = {}
    for entry in os.listdir("/proc"):
        if entry.isdigit():
            try:
                with open(f"/proc/{entry}/stat", "rb") as handle:
                    parent = int(handle.read().rsplit(b")", 1)[1].split()[1])
            except (OSError, IndexError, ValueError):
                continue
            children.setdefault(parent, []).append(int(entry))
    found = [root]
    for pid in found:
        found.extend(children.get(pid, ()))
    return found[1:]


def run_bounded(command, seconds):
    """First line printed by `command`; then it and all it started are killed.

    Playwright calls can block far past their own timeouts, so only an outer
    process deadline reliably frees the single browser lane. Killing also skips
    the browser shutdown, which can take many seconds on a busy disk.
    """
    with tempfile.TemporaryDirectory(prefix="hls-capture-", ignore_cleanup_errors=True) as scratch:
        # The browser profile lands here, so it is removed even after a kill.
        child = subprocess.Popen(command, stdin=subprocess.PIPE, stdout=subprocess.PIPE,
                                 stderr=subprocess.DEVNULL, env={**os.environ, "TMPDIR": scratch})
        output = bytearray()
        deadline = time.monotonic() + seconds
        try:
            while not output.endswith(b"\n"):
                wait = max(0, deadline - time.monotonic())
                if not select.select([child.stdout], [], [], wait)[0]:
                    raise subprocess.TimeoutExpired("browser capture", seconds)
                chunk = os.read(child.stdout.fileno(), 65536)
                if not chunk:
                    raise RuntimeError("browser capture failed")
                output += chunk
                if len(output) > 48 * 1024 ** 2:
                    raise RuntimeError("browser capture response too large")
        finally:
            for pid in [*descendants(child.pid), child.pid]:
                try:
                    os.kill(pid, signal.SIGKILL)
                except ProcessLookupError:
                    pass
            child.wait()
            child.stdin.close()
            child.stdout.close()
    return bytes(output)


def capture(url, timeout=45):
    if urlparse(url).scheme != "https" or urlparse(url).netloc not in ALLOWED_HOSTS:
        raise ValueError("unsupported site")
    with LOCK:
        return json.loads(run_bounded(
            [sys.executable, os.path.abspath(__file__), "capture", url, str(timeout)],
            2 * timeout + GRACE_SECONDS))  # navigation, observation, start-up


def observe(url, timeout, emit):
    """Play the page and pass what was seen to `emit` while the browser is open."""
    from playwright.sync_api import sync_playwright

    playlists, finished = [], []
    with sync_playwright() as driver:
        browser = driver.firefox.launch(headless=True, firefox_user_prefs=PREFS)
        try:
            context = browser.new_context(service_workers="block")
            page = context.new_page()

            def only_playlists(request_route):
                if urlparse(request_route.request.url).path.endswith(".m3u8"):
                    return request_route.continue_()
                return request_route.abort()

            def response(received):
                try:
                    if received.status != 200 or not is_playlist(
                            received.url, received.headers.get("content-type", "")):
                        return
                    body = received.body()
                    if len(body) > MAX_PLAYLIST_BYTES or not body.lstrip().startswith(b"#EXTM3U"):
                        return
                    sent = received.request.all_headers()
                    playlists.append({
                        "url": received.url, "body": body.decode("utf-8", "replace"),
                        "headers": {k: sent[k] for k in ("origin", "referer", "user-agent") if k in sent},
                    })
                    if not finished:
                        finished.append(time.monotonic())
                        # No segment may download once the manifest is known.
                        context.route("**/*", only_playlists)
                except Exception:
                    return

            # Intercepting every request while the page loads slows it badly, so
            # only plain video files are blocked until a playlist is seen.
            context.route(VIDEO_FILES, lambda request_route: request_route.abort())
            # Runs inside each frame: evaluating frames from here blocks for 20s
            # or more while any of them (often an advert) is still loading.
            context.add_init_script(AUTOPLAY)
            context.on("response", response)
            context.on("page", lambda other: other.close() if other != page else None)
            try:
                page.goto(url, timeout=timeout * 1000, wait_until="commit")
            except Exception:
                pass
            # Timed from here: a slow load must not use up the clicks that start playback.
            started = time.monotonic()
            deadline = started + timeout
            clicks, clicked = 0, started
            while time.monotonic() < deadline:
                if finished and time.monotonic() - finished[0] >= SETTLE_SECONDS:
                    break
                page.wait_for_timeout(1000)
                if finished:
                    continue
                # Spaced from the last click: a burst would toggle playback off again.
                if clicks < MAX_CLICKS and time.monotonic() - clicked >= CLICK_SECONDS:
                    page.mouse.click(640, 360)
                    clicks, clicked = clicks + 1, time.monotonic()
            emit({"page": page.url, "frames": [frame.url for frame in page.frames[1:]][:16],
                  "playlists": playlists[:8]})
        finally:
            browser.close()


class Handler(BaseHTTPRequestHandler):
    def log_message(self, format, *args):
        pass

    def do_POST(self):
        token = os.getenv("HLS_RESOLVER_TOKEN", "")
        given = self.headers.get("Authorization", "")
        if not hmac.compare_digest(given.encode(), f"Bearer {token}".encode()):
            return self.answer(403, {"error": "forbidden"})
        try:
            length = int(self.headers.get("Content-Length") or 0)
            if self.path != "/capture" or not 0 < length <= 4096:
                return self.answer(400, {"error": "bad request"})
            data = json.loads(self.rfile.read(length))
            result = capture(data["url"], min(90, max(10, int(data.get("timeout", 45)))))
        except Exception as error:
            return self.answer(502, {"error": type(error).__name__})
        return self.answer(200, result)

    def answer(self, code, value):
        body = json.dumps(value).encode()
        self.send_response(code)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)


if __name__ == "__main__":
    if sys.argv[1:2] == ["capture"] and len(sys.argv) == 4:
        # Child of capture(): the parent enforces the wall deadline.
        def emit(result):
            print(json.dumps(result), flush=True)
            sys.stdin.read()  # until the parent kills this process and its browser

        observe(sys.argv[2], int(sys.argv[3]), emit)
        sys.exit(0)
    if sys.argv[1:] != ["serve"]:
        raise SystemExit("usage: hls_browser.py serve")
    if not os.getenv("HLS_RESOLVER_TOKEN"):
        raise SystemExit("HLS_RESOLVER_TOKEN is required")
    address = (os.getenv("HLS_RESOLVER_BIND", "127.0.0.1"), int(os.getenv("HLS_RESOLVER_PORT", "5003")))
    ThreadingHTTPServer(address, Handler).serve_forever()
