package main

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"testing"
	"time"
)

func TestReadAheadCancelsBlockedOriginAfterLastReaderGrace(t *testing.T) {
	for _, bodyStarted := range []bool{false, true} {
		t.Run(map[bool]string{false: "headers", true: "body"}[bodyStarted], func(t *testing.T) {
			defer isolateReadAheadCallbacks()()
			oldCache, oldHot, oldUpstream := cacheDir, hotCacheDir, upstreamURL
			oldGrace, oldPoll, oldIdle := readAheadGrace, readAheadActivityPoll, readAheadIdle
			cacheDir, hotCacheDir = t.TempDir(), t.TempDir()
			readAheadGrace, readAheadActivityPoll, readAheadIdle = 50*time.Millisecond, 5*time.Millisecond, time.Minute
			t.Cleanup(func() {
				cacheDir, hotCacheDir, upstreamURL = oldCache, oldHot, oldUpstream
				readAheadGrace, readAheadActivityPoll, readAheadIdle = oldGrace, oldPoll, oldIdle
			})
			ref := mediaRef{Hash: "0123456789abcdef0123456789abcdef01234567", Index: "42", OriginPath: "/stream/idle"}
			key := ref.Hash + "-" + ref.Index
			t.Cleanup(func() {
				readAheadActivity.Delete(key)
				readAheadRetry.Delete(key)
				readAheadYieldReady.Delete(key)
			})
			dataPath, metaPath := cachePaths(ref)
			if err := os.WriteFile(dataPath, []byte("0123456789"), 0o640); err != nil {
				t.Fatal(err)
			}
			raw, err := json.Marshal(cacheMeta{Total: 30, Size: 10, OriginPath: ref.OriginPath,
				OriginGeneration: originGeneration(ref), ContentType: "video/mp4"})
			if err != nil {
				t.Fatal(err)
			}
			if err := os.WriteFile(metaPath, raw, 0o640); err != nil {
				t.Fatal(err)
			}
			started, disconnected := make(chan struct{}), make(chan struct{})
			origin := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if bodyStarted {
					w.Header().Set("Content-Range", "bytes 10-29/30")
					w.WriteHeader(http.StatusPartialContent)
					w.(http.Flusher).Flush()
				}
				close(started)
				<-r.Context().Done()
				close(disconnected)
			}))
			defer origin.Close()
			defer readAheadCallbacks.shutdown()
			upstreamURL = mustURL(origin.URL)
			first, cancelFirst := context.WithCancel(context.Background())
			second, cancelSecond := context.WithCancel(context.Background())
			defer cancelFirst()
			defer cancelSecond()
			noteReadAheadActivity(ref, first)
			noteReadAheadActivity(ref, second)
			done := make(chan struct{})
			readAheadCallbacks.startWorkers(1)
			enqueueReadAhead(ref)
			select {
			case <-started:
			case <-time.After(time.Second):
				t.Fatal("origin never started")
			}
			cancelFirst()
			select {
			case <-disconnected:
				t.Fatal("disconnected while another reader remained")
			case <-time.After(100 * time.Millisecond):
			}
			left := time.Now()
			cancelSecond()
			select {
			case <-disconnected:
				if time.Since(left) < readAheadGrace {
					t.Fatal("grace measured from GET start instead of last reader exit")
				}
			case <-time.After(time.Second):
				t.Fatal("origin not cancelled after last reader grace")
			}
			go func() {
				readAheadCallbacks.shutdown()
				close(done)
			}()
			select {
			case <-done:
			case <-time.After(time.Second):
				t.Fatal("worker/watch did not drain")
			}
			if _, failed := readAheadRetry.Load(key); failed {
				t.Fatal("viewer departure created source-failure backoff")
			}
			prefix, err := os.ReadFile(dataPath)
			if err != nil || string(prefix) != "0123456789" {
				t.Fatalf("protected prefix changed: %q %v", prefix, err)
			}
		})
	}
}
