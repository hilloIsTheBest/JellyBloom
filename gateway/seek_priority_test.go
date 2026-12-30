package main

import (
	"context"
	"net/http"
	"net/http/httptest"
	"testing"
)

func TestDistantSeekCancelsCompetingReadAhead(t *testing.T) {
	ref := mediaRef{Hash: "seek-priority", Index: "1"}
	meta := cacheMeta{Size: 128, HotSize: 64, Total: 1000, TailSize: 8}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	unregister, allowed := registerSeekAwareReadAhead(ref, cancel)
	if !allowed {
		t.Fatal("initial read-ahead blocked")
	}
	defer unregister()
	request := httptest.NewRequest(http.MethodGet, "/stream", nil)
	request.Header.Set("Range", "bytes=500-599")
	finish1 := prioritizeSeek(request, ref, meta)
	finish2 := prioritizeSeek(request, ref, meta)
	if ctx.Err() == nil {
		t.Fatal("distant seek did not cancel the competing origin reader")
	}
	if cleanup, ok := registerSeekAwareReadAhead(ref, func() {}); ok {
		cleanup()
		t.Fatal("read-ahead restarted during two seeks")
	}
	finish1()
	if cleanup, ok := registerSeekAwareReadAhead(ref, func() {}); ok {
		cleanup()
		t.Fatal("first completed seek released the second reader's priority")
	}
	finish2()
	unregister()
	cleanup, ok := registerSeekAwareReadAhead(ref, func() {})
	if !ok {
		t.Fatal("finished seeks leaked their priority")
	}
	cleanup()
	seekPriority.Lock()
	defer seekPriority.Unlock()
	if len(seekPriority.readers) != 0 || len(seekPriority.ahead) != 0 {
		t.Fatal("seek state leaked")
	}
}

func TestCachedSequentialAndTailReadsKeepReadAhead(t *testing.T) {
	for _, rangeHeader := range []string{"", "bytes=0-", "bytes=150-170", "bytes=192-",
		"bytes=992-", "bytes=-8", "invalid", "bytes=1001-", "bytes=1-2,500-600"} {
		t.Run(rangeHeader, func(t *testing.T) {
			ref := mediaRef{Hash: "cached-read", Index: "1"}
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			unregister, ok := registerSeekAwareReadAhead(ref, cancel)
			if !ok {
				t.Fatal("read-ahead unexpectedly blocked")
			}

			defer unregister()
			request := httptest.NewRequest(http.MethodGet, "/stream", nil)
			request.Header.Set("Range", rangeHeader)
			finish := prioritizeSeek(request, ref, cacheMeta{
				Size: 128, HotSize: 64, Total: 1000, TailSize: 8,
			})
			defer finish()
			if ctx.Err() != nil {
				t.Fatal("cached/sequential read cancelled useful read-ahead")
			}
		})
	}
}
