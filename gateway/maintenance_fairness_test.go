package main

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"os"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

func TestMaintenanceSliceBoundsSlowOriginAndRetainsPartialPrefix(t *testing.T) {
	oldCache, oldClient, oldPrefix, oldSlice := cacheDir, originClient, prefixBytes, maintenanceSlice
	cacheDir, prefixBytes, maintenanceSlice = t.TempDir(), 6, 20*time.Millisecond
	defer func() {
		cacheDir, originClient, prefixBytes, maintenanceSlice = oldCache, oldClient, oldPrefix, oldSlice
	}()
	ref := mediaRef{Hash: "0123456789abcdef0123456789abcdef01234567", Index: "13", OriginPath: "/slow"}
	originClient = &http.Client{Transport: cacheHeadTransport(func(r *http.Request) (*http.Response, error) {
		return &http.Response{
			StatusCode: 206, Header: http.Header{"Content-Range": {"bytes 0-5/10"}},
			ContentLength: 6, Body: &cacheHeadStalledBody{ctx: r.Context(), started: make(chan struct{})},
		}, nil
	})}
	started := time.Now()
	if !warmMaintenanceSlice(context.Background(), ref) {
		t.Fatal("slow origin did not yield at the maintenance deadline")
	}
	if time.Since(started) > time.Second {
		t.Fatal("maintenance used the long foreground origin timeout")
	}
	data, _ := cachePaths(ref)
	part, err := os.ReadFile(data + ".part")
	if err != nil || string(part) != "ab" {
		t.Fatalf("partial prefix was lost: %q, %v", part, err)
	}
	if _, err := os.Stat(data); !os.IsNotExist(err) {
		t.Fatal("partial prefix was published as ready")
	}
}

func TestMaintenanceSliceRequeuesBehindOtherTitles(t *testing.T) {
	old := maintenanceQueue
	maintenanceQueue = make(chan mediaRef, 2)
	defer func() { maintenanceQueue = old }()
	first := mediaRef{Hash: "first", Index: "1"}
	second := mediaRef{Hash: "second", Index: "1"}
	maintenanceQueue <- second
	maintenanceQueued.Store("first-1", struct{}{})
	defer maintenanceQueued.Delete("first-1")
	if !requeueMaintenance(first) {
		t.Fatal("available retry slot rejected")
	}
	if got := <-maintenanceQueue; got.Hash != "second" {
		t.Fatal("slow source monopolized maintenance")
	}
	if got := <-maintenanceQueue; got.Hash != "first" {
		t.Fatal("partial warm was not retained for another slice")
	}
	if _, exists := maintenanceQueued.Load("first-1"); !exists {
		t.Fatal("requeued warm lost its duplicate-submission guard")
	}
}

func TestMaintenanceSliceFullQueueDoesNotBlock(t *testing.T) {
	old := maintenanceQueue
	maintenanceQueue = make(chan mediaRef, 1)
	defer func() { maintenanceQueue = old }()
	maintenanceQueue <- mediaRef{Hash: "other", Index: "1"}
	if requeueMaintenance(mediaRef{Hash: "full", Index: "1"}) {
		t.Fatal("full queue claimed to retain work")
	}
}

func TestForegroundInterruptionRotatesMaintenanceInsteadOfPinningHead(t *testing.T) {
	oldCache, oldClient, oldQueue := cacheDir, originClient, maintenanceQueue
	cacheDir, maintenanceQueue = t.TempDir(), make(chan mediaRef, 2)
	t.Setenv("MAINTENANCE_MIN_FREE_BYTES", "1")
	first := mediaRef{Hash: strings.Repeat("c", 40), Index: "1", OriginPath: "/first"}
	second := mediaRef{Hash: strings.Repeat("d", 40), Index: "1", OriginPath: "/second"}
	seen := make(chan string, 3)
	calls := 0
	originClient = &http.Client{Transport: cacheHeadTransport(func(r *http.Request) (*http.Response, error) {
		calls++
		seen <- r.URL.Path
		if calls == 1 {
			finish := beginForeground()
			finish()
			workMu.Lock()
			foregroundQuietUntil = time.Time{}
			workMu.Unlock()
			return nil, r.Context().Err()
		}
		return &http.Response{StatusCode: 503, Header: http.Header{},
			Body: io.NopCloser(strings.NewReader(""))}, nil
	})}
	enqueueMaintenance(first)
	enqueueMaintenance(second)
	done := make(chan struct{})
	go func() { maintenanceWorker(); close(done) }()
	var order []string
	for i := 0; i < 3; i++ {
		select {
		case path := <-seen:
			order = append(order, path)
		case <-time.After(5 * time.Second):
			t.Fatal("maintenance did not advance after foreground interruption")
		}
	}
	close(maintenanceQueue)
	<-done
	cacheDir, originClient, maintenanceQueue = oldCache, oldClient, oldQueue
	if strings.Join(order, ",") != "/first,/second,/first" {
		t.Fatalf("foreground probes pinned the first source: %v", order)
	}
}

func TestMaintenanceDropsNoProgressSourceForDurableRetry(t *testing.T) {
	oldCache, oldClient, oldSlice := cacheDir, originClient, maintenanceSlice
	cacheDir, maintenanceSlice = t.TempDir(), 20*time.Millisecond
	defer func() { cacheDir, originClient, maintenanceSlice = oldCache, oldClient, oldSlice }()
	originClient = &http.Client{Transport: cacheHeadTransport(func(r *http.Request) (*http.Response, error) {
		<-r.Context().Done()
		return nil, r.Context().Err()
	})}
	if warmMaintenanceSlice(context.Background(), mediaRef{Hash: strings.Repeat("a", 40), Index: "1", OriginPath: "/dead"}) {
		t.Fatal("zero-progress source would loop forever in the maintenance queue")
	}
}

func TestTailWarmResumesPartialWithoutPublishingTruncation(t *testing.T) {
	oldCache, oldHot, oldClient, oldTail := cacheDir, hotCacheDir, originClient, tailBytes
	cacheDir, hotCacheDir, tailBytes = t.TempDir(), t.TempDir(), 6
	defer func() { cacheDir, hotCacheDir, originClient, tailBytes = oldCache, oldHot, oldClient, oldTail }()
	ref := mediaRef{Hash: strings.Repeat("b", 40), Index: "1", OriginPath: "/tail"}
	defer tailRetryAt.Delete(ref.Hash + "-1")
	meta := cacheMeta{Total: 10, Size: 4}
	_, metadata := cachePaths(ref)
	raw, _ := json.Marshal(meta)
	if err := os.WriteFile(metadata, raw, 0600); err != nil {
		t.Fatal(err)
	}
	calls := 0
	originClient = &http.Client{Transport: cacheHeadTransport(func(r *http.Request) (*http.Response, error) {
		calls++
		expected, contentRange, content := "bytes=4-9", "bytes 4-9/10", "ef"
		if calls == 2 {
			expected, contentRange, content = "bytes=6-9", "bytes 6-9/10", "ghij"
		}
		if r.Header.Get("Range") != expected {
			t.Errorf("range %q, want %q", r.Header.Get("Range"), expected)
		}
		return &http.Response{StatusCode: 206, Header: http.Header{"Content-Range": {contentRange}},
			Body: io.NopCloser(strings.NewReader(content))}, nil
	})}
	if warmTail(context.Background(), ref, meta) {
		t.Fatal("truncated tail accepted")
	}
	if _, err := os.Stat(tailPath(ref)); !os.IsNotExist(err) {
		t.Fatal("partial tail was published")
	}
	if !warmTail(context.Background(), ref, meta) {
		t.Fatal("resumed tail failed")
	}
	content, err := os.ReadFile(tailPath(ref))
	if err != nil || string(content) != "efghij" {
		t.Fatalf("resumed tail %q, error %v", content, err)
	}
}

func TestForegroundCancelsEveryConcurrentMaintenanceSlice(t *testing.T) {
	t.Cleanup(func() {
		workMu.Lock()
		foregroundQuietUntil = time.Time{}
		workMu.Unlock()
	})
	first, cancelFirst, firstReady := startMaintenance()
	second, cancelSecond, secondReady := startMaintenance()
	if !firstReady || !secondReady {
		t.Fatal("idle concurrent maintenance slices were not admitted")
	}
	finish := beginForeground()
	for _, ctx := range []context.Context{first, second} {
		select {
		case <-ctx.Done():
		case <-time.After(time.Second):
			t.Fatal("foreground playback left a maintenance slice running")
		}
	}
	finish()
	cancelFirst()
	cancelSecond()
	workMu.Lock()
	registered := len(maintenanceCancels)
	workMu.Unlock()
	if registered != 0 {
		t.Fatal("finished maintenance slices stayed registered for cancellation")
	}
}

func TestProgressingMaintenanceSourceContinuesBeforeRotating(t *testing.T) {
	oldCache, oldClient, oldQueue := cacheDir, originClient, maintenanceQueue
	oldPrefix, oldSlice, oldTurn := prefixBytes, maintenanceSlice, maintenanceTurn
	cacheDir, maintenanceQueue = t.TempDir(), make(chan mediaRef, 2)
	prefixBytes, maintenanceSlice, maintenanceTurn = 6, 30*time.Millisecond, 2
	t.Setenv("MAINTENANCE_MIN_FREE_BYTES", "1")
	first := mediaRef{Hash: strings.Repeat("e", 40), Index: "1", OriginPath: "/first"}
	second := mediaRef{Hash: strings.Repeat("f", 40), Index: "1", OriginPath: "/second"}
	seen := make(chan string, 16)
	var stopped atomic.Bool
	originClient = &http.Client{Transport: cacheHeadTransport(func(r *http.Request) (*http.Response, error) {
		var start, end int64
		if _, err := fmt.Sscanf(r.Header.Get("Range"), "bytes=%d-%d", &start, &end); err != nil || stopped.Load() {
			return &http.Response{StatusCode: 503, Header: http.Header{}, Body: io.NopCloser(strings.NewReader(""))}, nil
		}
		select {
		case seen <- r.URL.Path:
		default:
		}
		return &http.Response{
			StatusCode: 206, ContentLength: end - start + 1,
			Header: http.Header{"Content-Range": {fmt.Sprintf("bytes %d-%d/10", start, end)}},
			Body:   &cacheHeadStalledBody{ctx: r.Context(), started: make(chan struct{})},
		}, nil
	})}
	enqueueMaintenance(first)
	enqueueMaintenance(second)
	done := make(chan struct{})
	go func() { maintenanceWorker(); close(done) }()
	var order []string
	for len(order) < 4 {
		select {
		case path := <-seen:
			order = append(order, path)
		case <-time.After(5 * time.Second):
			t.Fatalf("maintenance stalled after %v", order)
		}
	}
	// Failing origins release (not requeue) work, so the worker drains idle.
	stopped.Store(true)
	for deadline := time.Now().Add(5 * time.Second); syncMapSize(&maintenanceQueued) > 0; {
		if time.Now().After(deadline) {
			t.Fatal("maintenance did not drain after the origin stopped")
		}
		time.Sleep(10 * time.Millisecond)
	}
	close(maintenanceQueue)
	<-done
	cacheDir, originClient, maintenanceQueue = oldCache, oldClient, oldQueue
	prefixBytes, maintenanceSlice, maintenanceTurn = oldPrefix, oldSlice, oldTurn
	if strings.Join(order, ",") != "/first,/first,/second,/second" {
		t.Fatalf("progressing source did not keep its bounded continuation: %v", order)
	}
}
