package main

import (
	"bytes"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"
)

type blockingWriter struct {
	headers http.Header
	status  int
	buf     bytes.Buffer
	once    sync.Once
	gate    <-chan struct{}
}

func (w *blockingWriter) Header() http.Header {
	if w.headers == nil {
		w.headers = make(http.Header)
	}
	return w.headers
}

func (w *blockingWriter) WriteHeader(status int) { w.status = status }

func (w *blockingWriter) Write(p []byte) (int, error) {
	w.once.Do(func() { <-w.gate })
	return w.buf.Write(p)
}

func TestCachedGetLaunchesReadAheadBeforeResponseReturnsAndSurvivesClose(t *testing.T) {
	previousCacheDir := cacheDir
	previousHotCacheDir := hotCacheDir
	previousUpstreamURL := upstreamURL
	previousReadAheadBytes := readAheadBytes
	previousReadAheadChunk := readAheadChunk
	previousReadAheadTime := readAheadTime
	previousReadAheadIdle := readAheadIdle
	previousHotCacheMax := hotCacheMax
	previousReadAheadCount := readAheadCount
	previousBackgroundSlots := backgroundSlots
	cacheDir = t.TempDir()
	hotCacheDir = t.TempDir()
	readAheadBytes = 10
	readAheadChunk = 10
	readAheadTime = time.Second
	readAheadIdle = time.Second
	hotCacheMax = 1024
	readAheadCount = 1
	backgroundSlots = make(chan struct{}, 1)
	t.Cleanup(func() {
		cacheDir = previousCacheDir
		hotCacheDir = previousHotCacheDir
		upstreamURL = previousUpstreamURL
		readAheadBytes = previousReadAheadBytes
		readAheadChunk = previousReadAheadChunk
		readAheadTime = previousReadAheadTime
		readAheadIdle = previousReadAheadIdle
		hotCacheMax = previousHotCacheMax
		readAheadCount = previousReadAheadCount
		backgroundSlots = previousBackgroundSlots
	})

	ref := mediaRef{Hash: "0123456789abcdef0123456789abcdef01234567", Index: "5", OriginPath: "/stream/test?link=0123456789abcdef0123456789abcdef01234567&index=5&play"}
	if err := os.WriteFile(filepath.Join(cacheDir, ref.Hash+"-"+ref.Index+".bin"), []byte("0123456789"), 0o640); err != nil {
		t.Fatal(err)
	}
	metaRaw := []byte(`{"total":20,"size":10,"contentType":"video/mp4","originPath":"` + ref.OriginPath + `"}`)
	if err := os.WriteFile(filepath.Join(cacheDir, ref.Hash+"-"+ref.Index+".json"), metaRaw, 0o640); err != nil {
		t.Fatal(err)
	}

	originSeen := make(chan struct{})
	releaseOrigin := make(chan struct{})
	originReqs := make(chan string, 1)
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		originReqs <- r.Header.Get("Range")
		close(originSeen)
		<-releaseOrigin
		w.Header().Set("Content-Range", "bytes 10-19/20")
		w.WriteHeader(http.StatusPartialContent)
		_, _ = io.WriteString(w, "ABCDEFGHIJ")
	}))
	defer upstream.Close()
	parsed, err := url.Parse(upstream.URL)
	if err != nil {
		t.Fatal(err)
	}
	upstreamURL = parsed

	readAheadDone := make(chan struct{})
	go func() {
		for queued := range readAheadQueue {
			if queued.Hash != ref.Hash || queued.Index != ref.Index {
				continue
			}
			readAhead(queued)
			close(readAheadDone)
			return
		}
	}()

	req := httptest.NewRequest(http.MethodGet, "/play/0123456789abcdef0123456789abcdef01234567/5", nil)
	req.Header.Set("Range", "bytes=0-9")

	writer := &blockingWriter{gate: originSeen}
	handlerDone := make(chan struct{})
	handlerErr := make(chan error, 1)
	go func() {
		defer func() { close(handlerDone) }()
		enqueueReadAhead(ref)
		if file, meta, err := loadCache(ref); err == nil {
			defer file.Close()
			if serveCachedRange(writer, req, ref, file, meta) {
				handlerErr <- nil
				return
			}
		}
		handlerErr <- fmt.Errorf("handler did not serve cached range")
	}()

	select {
	case rangeHeader := <-originReqs:
		if rangeHeader != "bytes=10-19" {
			t.Fatalf("read-ahead range = %q", rangeHeader)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("read-ahead did not start while cached bytes were still blocked")
	}

	select {
	case <-handlerDone:
		// expected after the cached response is released
	case <-time.After(2 * time.Second):
		t.Fatal("cached response did not complete")
	}
	if err := <-handlerErr; err != nil {
		t.Fatal(err)
	}

	close(releaseOrigin)
	select {
	case <-readAheadDone:
	case <-time.After(2 * time.Second):
		t.Fatal("read-ahead did not survive request close")
	}

	hot, err := os.ReadFile(filepath.Join(hotCacheDir, ref.Hash+"-"+ref.Index+".hot"))
	if err != nil {
		t.Fatal(err)
	}
	if string(hot) != "ABCDEFGHIJ" {
		t.Fatalf("hot cache = %q", hot)
	}
	if !bytes.Equal(writer.buf.Bytes(), []byte("0123456789")) {
		t.Fatalf("cached body = %q", writer.buf.Bytes())
	}
	if writer.status != http.StatusPartialContent {
		t.Fatalf("status = %d", writer.status)
	}
	fmt.Println("ok")
}
