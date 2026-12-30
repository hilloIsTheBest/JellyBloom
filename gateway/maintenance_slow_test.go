package main

import (
	"net/http/httptest"
	"testing"
	"time"
)

func TestTricklingTransfersCannotResetSlowSourceCounter(t *testing.T) {
	h := newMaintenanceHistory(4)
	ref := mediaRef{Hash: "slow-source", Index: "1"}
	now := time.Now()
	var bytes int64
	for i := 0; i < 3; i++ {
		h.record(ref, bytes, bytes+3*1024*1024, now, 30*time.Second)
		bytes += 3 * 1024 * 1024
	}
	headers := func(stored int64) string {
		w := httptest.NewRecorder()
		h.headers(w, ref, stored, now)
		return w.Header().Get("X-STRM-Maintenance-Slow-Progress")
	}
	if headers(bytes) != "3" {
		t.Fatal("small positive transfers hid persistently inadequate speed")
	}
	if !h.repeatedlySlow(ref) {
		t.Fatal("slow transfer retained its request reservation indefinitely")
	}
	if headers(bytes+1) != "0" {
		t.Fatal("concurrent transfer did not invalidate stale diagnosis")
	}
	h.record(ref, bytes, bytes+15*1024*1024, now, 30*time.Second)
	bytes += 15 * 1024 * 1024
	if headers(bytes) != "0" {
		t.Fatal("transfer meeting the floor was classified as slow")
	}
	if h.repeatedlySlow(ref) {
		t.Fatal("recovered source did not release its slow classification")
	}
	h.record(ref, bytes, bytes+1, now, time.Second)
	if headers(bytes+1) != "0" {
		t.Fatal("short observation was sufficient to blame the source")
	}
}
