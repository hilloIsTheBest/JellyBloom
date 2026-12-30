package main

import (
	"context"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"testing"
	"time"
)

func TestHeaderBudgetOnlyBoundsMaintenanceBeforeHeaders(t *testing.T) {
	const budget = 100 * time.Millisecond
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/body" {
			w.(http.Flusher).Flush()
		}
		time.Sleep(3 * budget)
		io.WriteString(w, "ok")
	}))
	defer server.Close()
	transport := newOriginTransport(budget, budget)
	defer transport.maintenance.CloseIdleConnections()
	client := &http.Client{Transport: transport, Timeout: 3 * time.Second}
	warm := context.WithValue(context.Background(), maintenanceTraceKey{}, &maintenanceTrace{})
	for _, tc := range []struct {
		ctx     context.Context
		path    string
		timeout bool
	}{{warm, "/headers", true}, {warm, "/body", false}, {context.Background(), "/headers", false}} {
		req, err := http.NewRequestWithContext(tc.ctx, http.MethodGet, server.URL+tc.path, nil)
		if err != nil {
			t.Fatal(err)
		}
		resp, err := client.Do(req)
		if err != nil {
			if tc.timeout && errors.Is(err, context.DeadlineExceeded) && tc.ctx.Err() == nil {
				continue
			}
			t.Fatal(err)
		}
		body, err := io.ReadAll(resp.Body)
		resp.Body.Close()
		if tc.timeout || err != nil || string(body) != "ok" {
			t.Fatalf("%s: unexpected result %q, %v", tc.path, body, err)
		}
	}
}

func TestMaintenanceObservationsCountRealFailuresAndResetOnProgress(t *testing.T) {
	h := newMaintenanceHistory(2)
	ref := mediaRef{Hash: strings.Repeat("a", 40), Index: "1"}
	now := time.Now()
	for i := 0; i < 3; i++ {
		h.record(ref, 12, 12, now)
	}
	get := func(bytes int64, at time.Time) http.Header {
		w := httptest.NewRecorder()
		h.headers(w, ref, bytes, at)
		return w.Header()
	}
	if got := get(12, now).Get("X-STRM-Maintenance-No-Progress"); got != "3" {
		t.Fatalf("actual failures: got %q, want 3", got)
	}
	if got := get(13, now).Get("X-STRM-Maintenance-No-Progress"); got != "0" {
		t.Fatal("bytes written by another path did not invalidate stale failures")
	}
	h.record(ref, 12, 20, now)
	if got := get(20, now).Get("X-STRM-Maintenance-No-Progress"); got != "0" {
		t.Fatal("real transfer did not reset the consecutive failure counter")
	}
	if get(20, now.Add(3*time.Hour)).Get("X-STRM-Maintenance-Epoch") != "" {
		t.Fatal("expired evidence exported")
	}
	for _, index := range []string{"2", "3"} {
		h.record(mediaRef{Hash: ref.Hash, Index: index}, 0, 0, now.Add(time.Second))
	}
	if len(h.entries) != 2 || get(20, now).Get("X-STRM-Maintenance-Epoch") != "" {
		t.Fatal("history is not bounded or did not evict oldest evidence")
	}
}

func TestMaintenanceObservationCounterResetsHaveNewGeneration(t *testing.T) {
	for _, reason := range []string{"eviction", "expiry"} {
		t.Run(reason, func(t *testing.T) {
			h := newMaintenanceHistory(1)
			ref := mediaRef{Hash: strings.Repeat("a", 40), Index: "1"}
			now := time.Now()
			for i := 0; i < 8; i++ {
				h.record(ref, 12, 12, now)
			}
			before := httptest.NewRecorder()
			h.headers(before, ref, 12, now)
			if reason == "eviction" {
				h.record(mediaRef{Hash: ref.Hash, Index: "2"}, 0, 0, now.Add(time.Second))
				now = now.Add(2 * time.Second)
			} else {
				now = now.Add(3 * time.Hour)
			}
			for i := 0; i < 3; i++ {
				h.record(ref, 12, 12, now)
			}
			after := httptest.NewRecorder()
			h.headers(after, ref, 12, now)
			if after.Header().Get("X-STRM-Maintenance-Attempts") != "3" ||
				after.Header().Get("X-STRM-Maintenance-No-Progress") != "3" {
				t.Fatal("recreated entry did not start a fresh attempt history")
			}
			if epoch := after.Header().Get("X-STRM-Maintenance-Epoch"); epoch == "" ||
				epoch == before.Header().Get("X-STRM-Maintenance-Epoch") {
				t.Fatal("reset counters retained their consumed evidence generation")
			}
		})
	}
}

func TestMaintenanceDoesNotBlameSourceForCapacityWaitOrViewerInterruption(t *testing.T) {
	oldCache, oldClient, oldSlice, oldSlots, oldResults := cacheDir, originClient, maintenanceSlice, backgroundSlots, maintenanceResults
	cacheDir, maintenanceSlice, maintenanceResults = t.TempDir(), 20*time.Millisecond, newMaintenanceHistory(10)
	defer func() {
		cacheDir, originClient, maintenanceSlice, backgroundSlots, maintenanceResults = oldCache, oldClient, oldSlice, oldSlots, oldResults
	}()
	ref := mediaRef{Hash: strings.Repeat("e", 40), Index: "1", OriginPath: "/media"}
	backgroundSlots = make(chan struct{}, 1)
	backgroundSlots <- struct{}{}
	warmMaintenanceSlice(context.Background(), ref)
	if len(maintenanceResults.entries) != 0 {
		t.Fatal("capacity wait was counted as an origin failure")
	}
	<-backgroundSlots
	ctx, cancel := context.WithCancel(context.Background())
	originClient = &http.Client{Transport: cacheHeadTransport(func(r *http.Request) (*http.Response, error) {
		cancel()
		return nil, r.Context().Err()
	})}
	warmMaintenanceSlice(ctx, ref)
	if len(maintenanceResults.entries) != 0 {
		t.Fatal("viewer cancellation was counted as an origin failure")
	}
	originClient = &http.Client{Transport: cacheHeadTransport(func(r *http.Request) (*http.Response, error) {
		return &http.Response{StatusCode: 404, Header: http.Header{}, Body: io.NopCloser(strings.NewReader(""))}, nil
	})}
	warmMaintenanceSlice(context.Background(), ref)
	w := httptest.NewRecorder()
	request := httptest.NewRequest("HEAD", "http://cache/media", nil)
	request.Header.Set("X-STRM-Cache-Only", "true")
	if !handleCacheControl(w, request, ref, true) || w.Code != 202 {
		t.Fatal("missing cache control response changed")
	}
	if w.Header().Get("X-STRM-Maintenance-No-Progress") != "1" {
		t.Fatal("actual failed origin attempt was not observable through cache-only HEAD")
	}
	maintenanceResults = newMaintenanceHistory(10)
	data, _ := cachePaths(ref)
	if err := os.WriteFile(data+".part", []byte("kept"), 0o640); err != nil {
		t.Fatal(err)
	}
	originClient = &http.Client{Transport: cacheHeadTransport(func(r *http.Request) (*http.Response, error) {
		if !strings.HasPrefix(r.Header.Get("Range"), "bytes=4-") {
			t.Error("partial prefix was not resumed")
		}
		<-r.Context().Done()
		return nil, r.Context().Err()
	})}
	if warmMaintenanceSlice(context.Background(), ref) {
		t.Fatal("a stalled resumed origin retained its maintenance slot")
	}
	w = httptest.NewRecorder()
	if !handleCacheControl(w, request, ref, true) || w.Code != 202 ||
		w.Header().Get("X-STRM-Maintenance-No-Progress") != "1" ||
		w.Header().Get("X-STRM-Maintenance-Bytes") != "4" {
		t.Fatal("a slice deadline must report a real failure without discarding the partial prefix")
	}
}

func TestColdPeerDiscoveryIsNotCountedAsSlowTransfer(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		time.Sleep(50 * time.Millisecond)
	}))
	defer server.Close()
	trace := &maintenanceTrace{}
	request, err := http.NewRequestWithContext(
		context.WithValue(context.Background(), maintenanceTraceKey{}, trace), http.MethodGet, server.URL, nil)
	if err != nil {
		t.Fatal(err)
	}
	response, err := newOriginTransport(time.Second, time.Second).RoundTrip(request)
	if err != nil {
		t.Fatal(err)
	}
	response.Body.Close()
	if waited := time.Duration(trace.headerWait.Load()); waited < 50*time.Millisecond {
		t.Fatalf("header wait not measured: %s", waited)
	}

	now := time.Now()
	trace.started, trace.requests = now.Add(-100*time.Second), 1
	trace.headerWait.Store(int64(70 * time.Second))
	if got := trace.bodyBudget(now); got != 30*time.Second {
		t.Fatalf("cold start charged to transfer: %s", got)
	}
	trace.headerWait.Store(int64(time.Second))
	if got := trace.bodyBudget(now); got != 85*time.Second {
		t.Fatalf("startup allowance lost: %s", got)
	}
}

func TestOnlyTheFirstTryOfAnUnknownSourceGivesUpEarly(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		time.Sleep(200 * time.Millisecond)
		io.WriteString(w, "ok")
	}))
	defer server.Close()
	client := &http.Client{Transport: newOriginTransport(50*time.Millisecond, 3*time.Second)}
	h := newMaintenanceHistory(2)
	ref := mediaRef{Hash: strings.Repeat("b", 40), Index: "1"}
	for _, wantTimeout := range []bool{true, false} {
		ctx := context.WithValue(context.Background(), maintenanceTraceKey{}, &maintenanceTrace{firstTry: h.untried(ref)})
		req, _ := http.NewRequestWithContext(ctx, http.MethodGet, server.URL, nil)
		resp, err := client.Do(req)
		if (err != nil) != wantTimeout {
			t.Fatalf("timeout=%v, want %v", err, wantTimeout)
		}
		if err == nil {
			resp.Body.Close()
		}
		h.record(ref, 0, 0, time.Now())
	}
}
