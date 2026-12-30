package main

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"testing"
	"time"
)

func TestOriginRequestPreservesEscapedPathAndConfiguredAuthority(t *testing.T) {
	old := upstreamURL
	t.Cleanup(func() { upstreamURL = old })
	const path = "/stream/file%20%28test%29%25%2B.mkv?link=example&index=2&play"
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.RequestURI != path || r.Header.Get("Range") != "bytes=10-19" {
			t.Errorf("origin request changed: %q %q", r.RequestURI, r.Header.Get("Range"))
		}
		w.WriteHeader(http.StatusNoContent)
	}))
	defer server.Close()
	var err error
	upstreamURL, err = url.Parse(server.URL)
	if err != nil {
		t.Fatal(err)
	}
	response, err := fetchOrigin(context.Background(), http.MethodGet, path, "bytes=10-19")
	if err != nil {
		t.Fatal(err)
	}
	response.Body.Close()
	for _, bad := range []string{"http://other.invalid/stream/file", "relative/file", "/stream/bad%zz"} {
		if response, err := fetchOrigin(context.Background(), http.MethodGet, bad, ""); err == nil {
			response.Body.Close()
			t.Fatalf("accepted invalid origin path %q", bad)
		}
	}
}

func TestReadAheadFailureBackoffIsBounded(t *testing.T) {
	want := []time.Duration{5 * time.Second, 15 * time.Second, time.Minute, 5 * time.Minute, 5 * time.Minute}
	for index, delay := range want {
		if got := readAheadFailureDelay(index + 1); got != delay {
			t.Fatalf("attempt %d: %s, want %s", index+1, got, delay)
		}
	}
}

func TestReadAheadRetryRequiresCurrentTimerAndLiveReader(t *testing.T) {
	for _, mode := range []string{"active", "departed", "shutdown", "superseded"} {
		t.Run(mode, func(t *testing.T) {
			owner := newCallbackLifecycle()
			previous := readAheadYieldQueue
			readAheadYieldQueue = make(chan mediaRef, 1)
			ref := mediaRef{Hash: "0123456789abcdef0123456789abcdef01234567", Index: "91"}
			key := ref.Hash + "-" + ref.Index
			state := &readAheadActivityState{active: 1}
			readAheadActivity.Store(key, state)
			t.Cleanup(func() {
				owner.shutdown()
				readAheadYieldQueue = previous
				readAheadActivity.Delete(key)
				readAheadRetry.Delete(key)
				readAheadFailures.Delete(key)
				readAheadYieldReady.Delete(key)
			})
			scheduleReadAheadRetry(ref, owner, 10*time.Millisecond)
			switch mode {
			case "departed":
				state.mu.Lock()
				state.active = 0
				state.mu.Unlock()
			case "shutdown":
				owner.shutdown()
			case "superseded":
				readAheadRetry.Store(key, time.Now().Add(time.Hour))
			}
			select {
			case queued := <-readAheadYieldQueue:
				if mode != "active" || queued != ref {
					t.Fatalf("unexpected retry in %s: %#v", mode, queued)
				}
			case <-time.After(50 * time.Millisecond):
				if mode == "active" {
					t.Fatal("active stream lost its retry")
				}
			}
		})
	}
}

func TestReadAheadColdHeaderAndBodyTimeoutRetainOwnedRetry(t *testing.T) {
	for _, headers := range []bool{false, true} {
		t.Run(map[bool]string{false: "headers", true: "body"}[headers], func(t *testing.T) {
			owner := newCallbackLifecycle()
			oldCache, oldHot, oldUpstream, oldIdle := cacheDir, hotCacheDir, upstreamURL, readAheadIdle
			cacheDir, hotCacheDir, readAheadIdle = t.TempDir(), t.TempDir(), 10*time.Millisecond
			ref := mediaRef{
				Hash: "0123456789abcdef0123456789abcdef01234567", Index: "92",
				OriginPath: "/stream/test?link=0123456789abcdef0123456789abcdef01234567&index=92&play",
			}
			key := ref.Hash + "-" + ref.Index
			readAheadActivity.Store(key, &readAheadActivityState{active: 1})
			t.Cleanup(func() {
				owner.shutdown()
				cacheDir, hotCacheDir, upstreamURL, readAheadIdle = oldCache, oldHot, oldUpstream, oldIdle
				readAheadActivity.Delete(key)
				readAheadRetry.Delete(key)
				readAheadFailures.Delete(key)
			})
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if headers {
					w.Header().Set("Content-Range", "bytes 10-29/30")
					w.WriteHeader(http.StatusPartialContent)
					w.(http.Flusher).Flush()
				}
				<-r.Context().Done()
			}))
			defer server.Close()
			var err error
			upstreamURL, err = url.Parse(server.URL)
			if err != nil {
				t.Fatal(err)
			}
			dataPath, metaPath := cachePaths(ref)
			meta, err := json.Marshal(cacheMeta{Total: 30, Size: 10, OriginPath: ref.OriginPath})
			if err != nil {
				t.Fatal(err)
			}
			for path, data := range map[string][]byte{dataPath: []byte("0123456789"), metaPath: meta} {
				if err := os.WriteFile(path, data, 0o640); err != nil {
					t.Fatal(err)
				}
			}
			readAheadWithLifecycle(ref, owner)
			retry, exists := readAheadRetry.Load(key)
			if !exists || time.Until(retry.(time.Time)) <= 0 || time.Until(retry.(time.Time)) > 5*time.Second {
				t.Fatalf("cold timeout did not retain its short retry: %v", retry)
			}
			if count, _ := readAheadFailures.Load(key); count != 1 {
				t.Fatalf("unexpected failure count: %v", count)
			}
		})
	}
}
