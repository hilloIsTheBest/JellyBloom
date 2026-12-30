package main

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"testing"
	"time"
)

func TestDistantSeekDisconnectsActualCompetingOrigin(t *testing.T) {
	defer isolateReadAheadCallbacks()()
	oldCache, oldHot, oldUpstream := cacheDir, hotCacheDir, upstreamURL
	cacheDir, hotCacheDir = t.TempDir(), t.TempDir()
	t.Cleanup(func() { cacheDir, hotCacheDir, upstreamURL = oldCache, oldHot, oldUpstream })
	ref := mediaRef{Hash: "0123456789abcdef0123456789abcdef01234567", Index: "47",
		OriginPath: "/stream/seek"}
	meta := cacheMeta{Size: 10, Total: 1000, ContentType: "video/mp4",
		OriginPath: ref.OriginPath, OriginGeneration: originGeneration(ref)}
	dataPath, metaPath := cachePaths(ref)
	if err := os.WriteFile(dataPath, []byte("0123456789"), 0o640); err != nil {
		t.Fatal(err)
	}
	raw, err := json.Marshal(meta)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(metaPath, raw, 0o640); err != nil {
		t.Fatal(err)
	}
	started, disconnected, done := make(chan struct{}), make(chan struct{}), make(chan struct{})
	origin := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		close(started)
		<-r.Context().Done()
		close(disconnected)
	}))
	defer origin.Close()
	defer readAheadCallbacks.shutdown()
	upstreamURL = mustURL(origin.URL)
	go func() { readAhead(ref); close(done) }()
	select {
	case <-started:
	case <-time.After(time.Second):
		t.Fatal("read-ahead origin never started")
	}
	request := httptest.NewRequest(http.MethodGet, "/stream", nil)
	request.Header.Set("Range", "bytes=500-599")
	finish := prioritizeSeek(request, ref, meta)
	defer finish()
	select {
	case <-disconnected:
	case <-time.After(time.Second):
		t.Fatal("cold seek left the competing torrent reader active")
	}
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("cancelled read-ahead did not finish")
	}
	if _, failed := readAheadRetry.Load(ref.Hash + "-" + ref.Index); failed {
		t.Fatal("intentional seek priority was misclassified as source failure")
	}
}
