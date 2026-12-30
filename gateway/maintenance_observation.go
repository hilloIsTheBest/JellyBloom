package main

import (
	"net/http"
	"strconv"
	"sync"
	"sync/atomic"
	"time"
)

type maintenanceTraceKey struct{}

type originTransport struct {
	first       *http.Transport
	maintenance *http.Transport
}

// Most silent sources are only ever tried once, so a first try gives up early.
// Any retry gets the full wait, so a slow but usable source is never lost.
func newOriginTransport(firstTimeout, headerTimeout time.Duration) originTransport {
	first := http.DefaultTransport.(*http.Transport).Clone()
	first.ResponseHeaderTimeout = min(firstTimeout, headerTimeout)
	transport := http.DefaultTransport.(*http.Transport).Clone()
	transport.ResponseHeaderTimeout = headerTimeout
	return originTransport{first: first, maintenance: transport}
}

func (t originTransport) RoundTrip(r *http.Request) (*http.Response, error) {
	if trace, ok := r.Context().Value(maintenanceTraceKey{}).(*maintenanceTrace); ok {
		began := time.Now()
		defer func() { trace.headerWait.Add(int64(time.Since(began))) }()
		if trace.firstTry {
			return t.first.RoundTrip(r)
		}
		return t.maintenance.RoundTrip(r)
	}
	return http.DefaultTransport.RoundTrip(r)
}

type maintenanceTrace struct {
	origin     atomic.Bool
	firstTry   bool
	started    time.Time
	requests   int
	headerWait atomic.Int64
}

// bodyBudget is the time spent transferring rather than finding peers. Each
// request gets at least 15 seconds of startup, or its measured header wait.
func (t *maintenanceTrace) bodyBudget(now time.Time) time.Duration {
	startup := max(time.Duration(t.requests)*15*time.Second, time.Duration(t.headerWait.Load()))
	return now.Sub(t.started) - startup
}

type maintenanceObservation struct {
	Epoch        string
	Attempts     int64
	NoProgress   int64
	SlowProgress int64
	Bytes        int64
	At           time.Time
}

type maintenanceHistory struct {
	mu         sync.Mutex
	epoch      string
	generation uint64
	limit      int
	entries    map[string]maintenanceObservation
}

var maintenanceResults = newMaintenanceHistory(2048)

func newMaintenanceHistory(limit int) *maintenanceHistory {
	return &maintenanceHistory{
		epoch: strconv.FormatInt(time.Now().UnixNano(), 10),
		limit: limit, entries: make(map[string]maintenanceObservation),
	}
}

func (h *maintenanceHistory) record(ref mediaRef, before, after int64, now time.Time, bodyBudget ...time.Duration) {
	h.mu.Lock()
	defer h.mu.Unlock()
	key := ref.Hash + "-" + ref.Index
	for other, value := range h.entries {
		if now.Sub(value.At) > 2*time.Hour {
			delete(h.entries, other)
		}
	}
	if _, exists := h.entries[key]; !exists && len(h.entries) >= h.limit {
		var oldest string
		var at time.Time
		for other, value := range h.entries {
			if oldest == "" || value.At.Before(at) {
				oldest, at = other, value.At
			}
		}
		delete(h.entries, oldest)
	}
	result, exists := h.entries[key]
	if !exists {
		h.generation++
		result.Epoch = h.epoch + "-" + strconv.FormatUint(h.generation, 10)
	}
	result.Attempts++
	if after > before || before != result.Bytes {
		result.NoProgress = 0
	}
	if after <= before {
		result.NoProgress++
	}
	if before != result.Bytes {
		result.SlowProgress = 0
	}
	if len(bodyBudget) == 1 && bodyBudget[0] >= 15*time.Second &&
		after > before && float64(after-before) < bodyBudget[0].Seconds()*0.5*1024*1024 {
		result.SlowProgress++
	} else {
		result.SlowProgress = 0
	}
	result.Bytes, result.At = after, now
	h.entries[key] = result
}

func (h *maintenanceHistory) untried(ref mediaRef) bool {
	h.mu.Lock()
	defer h.mu.Unlock()
	_, exists := h.entries[ref.Hash+"-"+ref.Index]
	return !exists
}

func (h *maintenanceHistory) headers(writer http.ResponseWriter, ref mediaRef, stored int64, now time.Time) {
	h.mu.Lock()
	result, exists := h.entries[ref.Hash+"-"+ref.Index]
	h.mu.Unlock()
	if !exists || now.Sub(result.At) > 2*time.Hour {
		return
	}
	if stored != result.Bytes {
		result.NoProgress = 0
		result.SlowProgress = 0
	}
	writer.Header().Set("X-STRM-Maintenance-Epoch", result.Epoch)
	writer.Header().Set("X-STRM-Maintenance-Attempts", strconv.FormatInt(result.Attempts, 10))
	writer.Header().Set("X-STRM-Maintenance-No-Progress", strconv.FormatInt(result.NoProgress, 10))
	writer.Header().Set("X-STRM-Maintenance-Slow-Progress", strconv.FormatInt(result.SlowProgress, 10))
	writer.Header().Set("X-STRM-Maintenance-At", strconv.FormatInt(result.At.Unix(), 10))
	writer.Header().Set("X-STRM-Maintenance-Bytes", strconv.FormatInt(stored, 10))
}
