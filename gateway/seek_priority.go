package main

import (
	"context"
	"net/http"
	"sync"
)

var seekPriority = struct {
	sync.Mutex
	readers map[string]int
	ahead   map[string]context.CancelFunc
}{readers: make(map[string]int), ahead: make(map[string]context.CancelFunc)}

// Sequential read-ahead starts at the cached frontier, not at an arbitrary
// seek target. Cancel that competing reader while the distant range is served.
func prioritizeSeek(request *http.Request, ref mediaRef, meta cacheMeta) func() {
	start, _, valid := parseRange(request.Header.Get("Range"), meta.Total)
	if !valid || start <= meta.Size+meta.HotSize ||
		(meta.TailSize > 0 && start >= meta.Total-meta.TailSize) {
		return func() {}
	}
	key := ref.Hash + "-" + ref.Index
	seekPriority.Lock()
	seekPriority.readers[key]++
	if cancel := seekPriority.ahead[key]; cancel != nil {
		cancel()
	}
	seekPriority.Unlock()
	return func() {
		seekPriority.Lock()
		seekPriority.readers[key]--
		last := seekPriority.readers[key] == 0
		if last {
			delete(seekPriority.readers, key)
		}
		seekPriority.Unlock()
		if last && readAheadActive(ref) {
			enqueueReadAhead(ref)
		}
	}
}

func registerSeekAwareReadAhead(ref mediaRef, cancel context.CancelFunc) (func(), bool) {
	key := ref.Hash + "-" + ref.Index
	seekPriority.Lock()
	defer seekPriority.Unlock()
	if seekPriority.readers[key] > 0 {
		return func() {}, false
	}

	seekPriority.ahead[key] = cancel
	return func() {
		seekPriority.Lock()
		delete(seekPriority.ahead, key)
		seekPriority.Unlock()
	}, true
}

func readAheadBlockedBySeek(ref mediaRef) bool {
	seekPriority.Lock()
	defer seekPriority.Unlock()
	return seekPriority.readers[ref.Hash+"-"+ref.Index] > 0
}
