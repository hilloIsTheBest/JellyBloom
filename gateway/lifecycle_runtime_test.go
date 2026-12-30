package main

import (
	"context"
	"encoding/json"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"sync/atomic"
	"testing"
	"time"
)

func TestGatewayShutdownDrainsCallbacksAndCancelsOriginWorker(t *testing.T) {
	defer isolateReadAheadCallbacks()()
	owner := readAheadCallbacks
	oldCache, oldHot, oldUpstream := cacheDir, hotCacheDir, upstreamURL
	oldQueue, oldYield := readAheadQueue, readAheadYieldQueue
	cacheDir, hotCacheDir = t.TempDir(), t.TempDir()
	readAheadQueue, readAheadYieldQueue = make(chan mediaRef, 4), make(chan mediaRef, 4)
	t.Cleanup(func() {
		cacheDir, hotCacheDir, upstreamURL = oldCache, oldHot, oldUpstream
		readAheadQueue, readAheadYieldQueue = oldQueue, oldYield
	})

	originStarted, originCancelled := make(chan struct{}), make(chan struct{})
	origin := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		close(originStarted)
		<-r.Context().Done()
		close(originCancelled)
	}))
	defer origin.Close()
	// Drain before closing the origin even when an assertion aborts this test.
	defer owner.shutdown()
	upstreamURL = mustURL(origin.URL)
	ref := mediaRef{Hash: "0123456789abcdef0123456789abcdef01234567", Index: "41", OriginPath: "/stream/shutdown"}
	key := ref.Hash + "-" + ref.Index
	t.Cleanup(func() {
		readAheadActivity.Delete(key)
		readAheadLeasePause.Delete(key)
		readAheadRetry.Delete(key)
		readAheadYieldReady.Delete(key)
	})
	dataPath, metaPath := cachePaths(ref)
	if err := os.WriteFile(dataPath, []byte("0123456789"), 0o640); err != nil {
		t.Fatal(err)
	}
	raw, err := json.Marshal(cacheMeta{Total: 20, Size: 10, OriginPath: ref.OriginPath,
		OriginGeneration: originGeneration(ref), ContentType: "video/mp4"})
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(metaPath, raw, 0o640); err != nil {
		t.Fatal(err)
	}
	noteReadAheadActivity(ref, context.Background())
	var fired atomic.Int32
	owner.scheduleTimer("yield", time.Hour, func() { fired.Add(1) })
	scheduleReadAheadResume(ref, analysisLease{Until: time.Now().Add(time.Hour), Token: "pending"}, readAheadYieldQueue)
	owner.startWorkers(1)
	enqueueReadAhead(ref)
	select {
	case <-originStarted:
	case <-time.After(2 * time.Second):
		t.Fatal("origin worker did not start")
	}

	listening := make(chan string, 1)
	server := &http.Server{
		Addr: "127.0.0.1:0",
		Handler: http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.WriteHeader(http.StatusNoContent)
		}),
		BaseContext: func(listener net.Listener) context.Context {
			listening <- listener.Addr().String()
			return context.Background()
		},
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done := make(chan error, 1)
	go func() { done <- serveGateway(ctx, server, owner) }()
	var address string
	select {
	case address = <-listening:
	case <-time.After(2 * time.Second):
		t.Fatal("gateway did not listen")
	}
	client := &http.Client{Timeout: time.Second}
	response, err := client.Get("http://" + address)
	if err != nil {
		t.Fatal(err)
	}
	response.Body.Close()
	if response.StatusCode != http.StatusNoContent {
		t.Fatalf("unexpected gateway response: %d", response.StatusCode)
	}
	cancel()
	select {
	case err := <-done:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("gateway did not drain")
	}
	select {
	case <-originCancelled:
	case <-time.After(time.Second):
		t.Fatal("origin request outlived the scheduler")
	}
	if fired.Load() != 0 || len(readAheadYieldQueue) != 0 {
		t.Fatal("retired callback changed queue state")
	}
	if owner.scheduleTimer("retired", 0, func() { fired.Add(1) }) {
		t.Fatal("closed scheduler accepted new work")
	}
	fresh := make(chan mediaRef, 1)
	if !enqueueReadAheadYieldTo(fresh, ref) {
		t.Fatal("retired scheduler left a marker blocking fresh enqueue")
	}
}
