package main

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"testing"
	"time"
)

func TestMediaReference(t *testing.T) {
	tests := []struct {
		raw   string
		hash  string
		index string
		ok    bool
	}{
		{
			raw:   "/play/0123456789abcdef0123456789abcdef01234567/3",
			hash:  "0123456789abcdef0123456789abcdef01234567",
			index: "3",
			ok:    true,
		},
		{
			raw:   "/stream/video.mkv?link=0123456789ABCDEF0123456789ABCDEF01234567&index=9&play",
			hash:  "0123456789abcdef0123456789abcdef01234567",
			index: "9",
			ok:    true,
		},
		{raw: "/stream/video.mkv?link=bad&index=9&play", ok: false},
		{raw: "/stream/video.mkv?link=0123456789abcdef0123456789abcdef01234567&index=-1&play", ok: false},
		{raw: "/stream/video.mkv?link=0123456789abcdef0123456789abcdef01234567&index=%2B1&play", ok: false},
	}
	for _, test := range tests {
		parsed, err := url.Parse(test.raw)
		if err != nil {
			t.Fatal(err)
		}
		ref, ok := mediaReference(parsed)
		if ok != test.ok || ref.Hash != test.hash || ref.Index != test.index {
			t.Fatalf("%s: got %#v, %v", test.raw, ref, ok)
		}
	}
}

func TestParseRange(t *testing.T) {
	tests := []struct {
		raw        string
		total      int64
		start, end int64
		ok         bool
	}{
		{raw: "bytes=0-99", total: 1000, start: 0, end: 99, ok: true},
		{raw: "bytes=100-", total: 1000, start: 100, end: 999, ok: true},
		{raw: "bytes=900-1200", total: 1000, start: 900, end: 999, ok: true},
		{raw: "bytes=-100", total: 1000, start: 900, end: 999, ok: true},
		{raw: "bytes=0-1,5-6", total: 1000, ok: false},
		{raw: "bytes=1000-", total: 1000, ok: false},
	}
	for _, test := range tests {
		start, end, ok := parseRange(test.raw, test.total)
		if start != test.start || end != test.end || ok != test.ok {
			t.Fatalf("%s: got %d-%d, %v", test.raw, start, end, ok)
		}
	}
}

func TestParseContentRange(t *testing.T) {
	start, end, total, ok := parseContentRange("bytes 90-99/100")
	if !ok || start != 90 || end != 99 || total != 100 {
		t.Fatalf("got %d-%d/%d, %v", start, end, total, ok)
	}
	if _, _, _, ok := parseContentRange("bytes 91-100/100"); ok {
		t.Fatal("accepted invalid content range")
	}
}

func TestServeCachedRange(t *testing.T) {
	file, err := os.CreateTemp(t.TempDir(), "cache")
	if err != nil {
		t.Fatal(err)
	}

	defer file.Close()
	if _, err := file.Write([]byte("0123456789")); err != nil {
		t.Fatal(err)
	}
	if _, err := file.Seek(0, 0); err != nil {
		t.Fatal(err)
	}
	request := httptest.NewRequest(http.MethodGet, "/play/0123456789abcdef0123456789abcdef01234567/1", nil)
	request.Header.Set("Range", "bytes=2-5")
	recorder := httptest.NewRecorder()
	ref := mediaRef{Hash: "0123456789abcdef0123456789abcdef01234567", Index: "1"}
	meta := cacheMeta{Total: 100, Size: 10, ContentType: "video/mp4"}

	if !serveCachedRange(recorder, request, ref, file, meta) {
		t.Fatal("cached range was not served")
	}
	response := recorder.Result()
	if response.StatusCode != http.StatusPartialContent {
		t.Fatalf("status = %d", response.StatusCode)
	}
	if response.Header.Get("Content-Range") != "bytes 2-5/100" {
		t.Fatalf("content-range = %q", response.Header.Get("Content-Range"))
	}
	if !bytes.Equal(recorder.Body.Bytes(), []byte("2345")) {
		t.Fatalf("body = %q", recorder.Body.Bytes())
	}
}

func TestServeCachedHeadReportsPrefix(t *testing.T) {
	recorder := httptest.NewRecorder()
	ref := mediaRef{Hash: "0123456789abcdef0123456789abcdef01234567", Index: "1"}
	meta := cacheMeta{
		Total:       1000,
		Size:        100,
		HotSize:     200,
		TailSize:    50,
		ContentType: "video/mp4",
	}

	serveCachedHead(recorder, ref, meta)

	if recorder.Code != http.StatusOK {
		t.Fatalf("status = %d", recorder.Code)
	}
	if recorder.Header().Get("X-STRM-Cache") != "prefix" {
		t.Fatalf("cache marker = %q", recorder.Header().Get("X-STRM-Cache"))
	}
	if recorder.Header().Get("X-STRM-Prefix-Bytes") != "100" {
		t.Fatalf("prefix bytes = %q", recorder.Header().Get("X-STRM-Prefix-Bytes"))
	}
	if recorder.Header().Get("X-STRM-Hot-Bytes") != "200" {
		t.Fatalf("hot bytes = %q", recorder.Header().Get("X-STRM-Hot-Bytes"))
	}
	if recorder.Header().Get("X-STRM-Tail-Bytes") != "50" {
		t.Fatalf("tail bytes = %q", recorder.Header().Get("X-STRM-Tail-Bytes"))
	}
}

func TestServeCachedTailRange(t *testing.T) {
	previousCacheDir := cacheDir
	previousHotCacheDir := hotCacheDir
	cacheDir = t.TempDir()
	t.Cleanup(func() {
		cacheDir = previousCacheDir
		hotCacheDir = previousHotCacheDir
	})
	hotCacheDir = cacheDir

	prefix, err := os.CreateTemp(t.TempDir(), "prefix")
	if err != nil {
		t.Fatal(err)
	}
	defer prefix.Close()

	ref := mediaRef{Hash: "0123456789abcdef0123456789abcdef01234567", Index: "2"}
	if err := os.WriteFile(tailPath(ref), []byte("ABCDEFGHIJ"), 0o640); err != nil {
		t.Fatal(err)
	}
	request := httptest.NewRequest(http.MethodGet, "/play/0123456789abcdef0123456789abcdef01234567/2", nil)
	request.Header.Set("Range", "bytes=95-99")
	recorder := httptest.NewRecorder()
	meta := cacheMeta{Total: 100, Size: 10, TailSize: 10, ContentType: "video/mp4"}

	if !serveCachedRange(recorder, request, ref, prefix, meta) {
		t.Fatal("cached tail range was not served")
	}
	if recorder.Code != http.StatusPartialContent {
		t.Fatalf("status = %d", recorder.Code)
	}
	if !bytes.Equal(recorder.Body.Bytes(), []byte("FGHIJ")) {
		t.Fatalf("body = %q", recorder.Body.Bytes())
	}
}

func TestServeCachedPrefixAndHotRange(t *testing.T) {
	previousCacheDir := cacheDir
	previousHotCacheDir := hotCacheDir
	cacheDir = t.TempDir()
	hotCacheDir = cacheDir
	t.Cleanup(func() {
		cacheDir = previousCacheDir
		hotCacheDir = previousHotCacheDir
	})

	prefix, err := os.CreateTemp(t.TempDir(), "prefix")
	if err != nil {
		t.Fatal(err)
	}
	defer prefix.Close()
	if _, err := prefix.Write([]byte("0123456789")); err != nil {
		t.Fatal(err)
	}

	ref := mediaRef{Hash: "0123456789abcdef0123456789abcdef01234567", Index: "4"}
	if err := os.WriteFile(hotPath(ref), []byte("ABCDEFGHIJ"), 0o640); err != nil {
		t.Fatal(err)
	}
	request := httptest.NewRequest(http.MethodGet, "/play/0123456789abcdef0123456789abcdef01234567/4", nil)
	request.Header.Set("Range", "bytes=8-15")
	recorder := httptest.NewRecorder()
	meta := cacheMeta{Total: 100, Size: 10, HotSize: 10, ContentType: "video/mp4"}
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

	if !serveCachedRange(recorder, request, ref, prefix, meta) {
		t.Fatal("prefix and hot range was not served")
	}
	if recorder.Code != http.StatusPartialContent {
		t.Fatalf("status = %d", recorder.Code)
	}
	if !bytes.Equal(recorder.Body.Bytes(), []byte("89ABCDEF")) {
		t.Fatalf("body = %q", recorder.Body.Bytes())
	}
}

func isolateReadAheadCallbacks() func() {
	previous := readAheadCallbacks
	owner := newCallbackLifecycle()
	readAheadCallbacks = owner
	return func() {
		owner.shutdown()
		readAheadCallbacks = previous
	}
}

func TestReadAheadPersistsHotContinuation(t *testing.T) {
	defer isolateReadAheadCallbacks()()
	previousCacheDir := cacheDir
	previousHotCacheDir := hotCacheDir
	previousUpstreamURL := upstreamURL
	previousReadAheadBytes := readAheadBytes
	previousReadAheadTime := readAheadTime
	previousReadAheadChunk := readAheadChunk
	previousHotCacheMax := hotCacheMax
	cacheDir = t.TempDir()
	hotCacheDir = t.TempDir()
	readAheadBytes = 20
	readAheadChunk = 10
	readAheadTime = 5 * time.Second
	hotCacheMax = 1024
	t.Cleanup(func() {
		cacheDir = previousCacheDir
		hotCacheDir = previousHotCacheDir
		upstreamURL = previousUpstreamURL
		readAheadBytes = previousReadAheadBytes
		readAheadTime = previousReadAheadTime
		readAheadChunk = previousReadAheadChunk
		hotCacheMax = previousHotCacheMax
	})

	server := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
		if request.Header.Get("Range") != "bytes=10-19" {
			t.Errorf("range = %q", request.Header.Get("Range"))
		}
		writer.Header().Set("Content-Range", "bytes 10-19/30")
		writer.WriteHeader(http.StatusPartialContent)
		_, _ = writer.Write([]byte("ABCDEFGHIJ"))
	}))
	defer server.Close()
	parsed, err := url.Parse(server.URL)
	if err != nil {
		t.Fatal(err)
	}
	upstreamURL = parsed

	ref := mediaRef{
		Hash:       "0123456789abcdef0123456789abcdef01234567",
		Index:      "5",
		OriginPath: "/stream/video.mkv?link=0123456789abcdef0123456789abcdef01234567&index=5&play",
	}
	dataPath, metaPath := cachePaths(ref)
	if err := os.WriteFile(dataPath, []byte("0123456789"), 0o640); err != nil {
		t.Fatal(err)
	}
	raw, err := json.Marshal(cacheMeta{
		Total: 30, Size: 10, ContentType: "video/mp4", OriginPath: ref.OriginPath,
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(metaPath, raw, 0o640); err != nil {
		t.Fatal(err)
	}

	readAhead(ref)

	hot, err := os.ReadFile(hotPath(ref))
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(hot, []byte("ABCDEFGHIJ")) {
		t.Fatalf("hot continuation = %q", hot)
	}
	raw, err = os.ReadFile(metaPath)
	if err != nil {
		t.Fatal(err)
	}
	var meta cacheMeta
	if err := json.Unmarshal(raw, &meta); err != nil {
		t.Fatal(err)
	}
	if meta.HotSize != 10 {
		t.Fatalf("hot size = %d", meta.HotSize)
	}
}

func TestReadAheadContinuesAcrossOneGETWhileActive(t *testing.T) {
	defer isolateReadAheadCallbacks()()
	previousCacheDir, previousHotCacheDir := cacheDir, hotCacheDir
	previousUpstreamURL := upstreamURL
	previousReadAheadBytes, previousReadAheadChunk := readAheadBytes, readAheadChunk
	previousReadAheadTime, previousReadAheadIdle := readAheadTime, readAheadIdle
	previousReadAheadSlice := readAheadSlice
	previousReadAheadYield := readAheadYield
	previousReadAheadGrace := readAheadGrace
	previousBackgroundSlots := backgroundSlots
	previousReadAheadQueue := readAheadQueue
	previousReadAheadYieldQueue := readAheadYieldQueue
	cacheDir, hotCacheDir = t.TempDir(), t.TempDir()
	readAheadBytes = 20
	readAheadChunk = 10
	readAheadTime = time.Second
	readAheadIdle = time.Second
	readAheadSlice = 20 * time.Millisecond
	readAheadYield = 5 * time.Millisecond
	readAheadGrace = time.Second
	backgroundSlots = make(chan struct{}, 2)
	readAheadQueue = make(chan mediaRef, 4)
	readAheadYieldQueue = make(chan mediaRef, 4)
	t.Cleanup(func() {
		cacheDir, hotCacheDir = previousCacheDir, previousHotCacheDir
		upstreamURL = previousUpstreamURL
		readAheadBytes, readAheadChunk = previousReadAheadBytes, previousReadAheadChunk
		readAheadTime, readAheadIdle = previousReadAheadTime, previousReadAheadIdle
		readAheadSlice = previousReadAheadSlice
		readAheadYield = previousReadAheadYield
		readAheadGrace = previousReadAheadGrace
		backgroundSlots = previousBackgroundSlots
		readAheadQueue = previousReadAheadQueue
		readAheadYieldQueue = previousReadAheadYieldQueue
	})

	ref := mediaRef{
		Hash:       "0123456789abcdef0123456789abcdef01234567",
		Index:      "30",
		OriginPath: "/stream/one",
	}
	key := ref.Hash + "-" + ref.Index
	t.Cleanup(func() { readAheadActivity.Delete(key) })
	dataPath, metaPath := cachePaths(ref)
	if err := os.WriteFile(dataPath, []byte("0123456789"), 0o640); err != nil {
		t.Fatal(err)
	}
	raw, err := json.Marshal(cacheMeta{
		Total: 30, Size: 10, ContentType: "video/mp4", OriginPath: ref.OriginPath, OriginGeneration: originGeneration(ref),
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(metaPath, raw, 0o640); err != nil {
		t.Fatal(err)
	}

	requests := make(chan string, 4)
	releaseA := make(chan struct{})
	server := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
		requests <- request.URL.Path + " " + request.Header.Get("Range")
		switch request.URL.Path {
		case "/stream/one":
			if request.URL.Path != "/stream/one" {
				t.Errorf("first path = %q", request.URL.Path)
			}
			switch request.Header.Get("Range") {
			case "bytes=10-19":
				writer.Header().Set("Content-Range", "bytes 10-19/30")
				writer.WriteHeader(http.StatusPartialContent)
				_, _ = writer.Write([]byte("ABCDE"))
				if flusher, ok := writer.(http.Flusher); ok {
					flusher.Flush()
				}
				<-releaseA
				_, _ = writer.Write([]byte("FGHIJ"))
			case "bytes=15-24":
				writer.Header().Set("Content-Range", "bytes 15-24/30")
				writer.WriteHeader(http.StatusPartialContent)
				_, _ = writer.Write([]byte("FGHIJKLMNO"))
			case "bytes=25-29":
				writer.Header().Set("Content-Range", "bytes 25-29/30")
				writer.WriteHeader(http.StatusPartialContent)
				_, _ = writer.Write([]byte("PQRST"))
			default:
				t.Errorf("stream-one range = %q", request.Header.Get("Range"))
			}
		case "/stream/b":
			if request.Header.Get("Range") != "bytes=10-19" {
				t.Errorf("stream-b range = %q", request.Header.Get("Range"))
			}
			writer.Header().Set("Content-Range", "bytes 10-19/30")
			writer.WriteHeader(http.StatusPartialContent)
			_, _ = writer.Write([]byte("KLMNOPQRST"))
		default:
			t.Fatalf("unexpected path %q", request.URL.Path)
		}
	}))
	defer server.Close()
	upstreamURL = mustURL(server.URL)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	noteReadAheadActivity(ref, ctx)

	stop := make(chan struct{})
	done := make(chan struct{})
	go func() {
		defer close(done)
		for {
			select {
			case queued := <-readAheadQueue:
				readAhead(queued)
			case queued := <-readAheadYieldQueue:
				readAhead(queued)
			case <-stop:
				return
			}
		}
	}()
	defer func() {
		close(stop)
		select {
		case <-done:
		case <-time.After(2 * time.Second):
			t.Fatal("read-ahead worker did not stop")
		}
	}()

	if !enqueueReadAhead(ref) {
		t.Fatal("initial read-ahead was rejected")
	}
	select {
	case first := <-requests:
		if first != "/stream/one bytes=10-19" {
			t.Fatalf("first request = %q", first)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("first chunk was not fetched")
	}
	select {
	case second := <-requests:
		if second != "/stream/b bytes=10-19" && second != "/stream/one bytes=15-24" {
			t.Fatalf("second request = %q", second)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("second request was not fetched after yielding")
	}
	deadline := time.Now().Add(2 * time.Second)
	for {
		info, err := os.Stat(hotPath(ref))
		if err == nil && info.Size() == 20 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("hot cache never reached 20 bytes: %v", err)
		}
		time.Sleep(10 * time.Millisecond)
	}
	cancel()

	hot, err := os.ReadFile(hotPath(ref))
	if err != nil {
		t.Fatal(err)
	}
	if len(hot) != 20 {
		t.Fatalf("hot cache length = %d", len(hot))
	}
	deadline = time.Now().Add(2 * time.Second)
	for {
		raw, err = os.ReadFile(metaPath)
		if err == nil {
			var meta cacheMeta
			if json.Unmarshal(raw, &meta) == nil && meta.HotSize == 20 {
				break
			}
		}
		if time.Now().After(deadline) {
			t.Fatalf("hot metadata never reached 20 bytes: %v", err)
		}
		time.Sleep(10 * time.Millisecond)
	}
	close(releaseA)
	time.Sleep(10 * time.Millisecond)
}

func TestReadAheadStopsAfterGraceExpires(t *testing.T) {
	defer isolateReadAheadCallbacks()()
	previousCacheDir, previousHotCacheDir := cacheDir, hotCacheDir
	previousUpstreamURL := upstreamURL
	previousReadAheadBytes, previousReadAheadChunk := readAheadBytes, readAheadChunk
	previousReadAheadTime, previousReadAheadIdle := readAheadTime, readAheadIdle
	previousReadAheadSlice := readAheadSlice
	previousReadAheadYield := readAheadYield
	previousReadAheadGrace := readAheadGrace
	previousBackgroundSlots := backgroundSlots
	previousReadAheadQueue := readAheadQueue
	previousReadAheadYieldQueue := readAheadYieldQueue
	cacheDir, hotCacheDir = t.TempDir(), t.TempDir()
	readAheadBytes = 20
	readAheadChunk = 10
	readAheadTime = time.Second
	readAheadIdle = time.Second
	readAheadSlice = 20 * time.Millisecond
	readAheadYield = 5 * time.Millisecond
	readAheadGrace = time.Millisecond
	backgroundSlots = make(chan struct{}, 1)
	readAheadQueue = make(chan mediaRef, 4)
	readAheadYieldQueue = make(chan mediaRef, 4)
	t.Cleanup(func() {
		cacheDir, hotCacheDir = previousCacheDir, previousHotCacheDir
		upstreamURL = previousUpstreamURL
		readAheadBytes, readAheadChunk = previousReadAheadBytes, previousReadAheadChunk
		readAheadTime, readAheadIdle = previousReadAheadTime, previousReadAheadIdle
		readAheadSlice = previousReadAheadSlice
		readAheadYield = previousReadAheadYield
		readAheadGrace = previousReadAheadGrace
		backgroundSlots = previousBackgroundSlots
		readAheadQueue = previousReadAheadQueue
		readAheadYieldQueue = previousReadAheadYieldQueue
	})

	ref := mediaRef{
		Hash:       "0123456789abcdef0123456789abcdef01234567",
		Index:      "31",
		OriginPath: "/stream/grace",
	}
	key := ref.Hash + "-" + ref.Index
	t.Cleanup(func() {
		readAheadActivity.Delete(key)
		analysisUntil.Delete(key)
	})
	dataPath, metaPath := cachePaths(ref)
	if err := os.WriteFile(dataPath, []byte("0123456789"), 0o640); err != nil {
		t.Fatal(err)
	}
	raw, err := json.Marshal(cacheMeta{
		Total: 30, Size: 10, ContentType: "video/mp4", OriginPath: ref.OriginPath, OriginGeneration: originGeneration(ref),
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(metaPath, raw, 0o640); err != nil {
		t.Fatal(err)
	}

	started := make(chan struct{}, 1)
	release := make(chan struct{})
	requests := make(chan string, 3)
	server := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
		requests <- request.URL.Path + " " + request.Header.Get("Range")
		select {
		case started <- struct{}{}:
		default:
		}
		switch request.Header.Get("Range") {
		case "bytes=10-19":
			writer.Header().Set("Content-Range", "bytes 10-19/30")
			writer.WriteHeader(http.StatusPartialContent)
			_, _ = writer.Write([]byte("ABCDE"))
			if flusher, ok := writer.(http.Flusher); ok {
				flusher.Flush()
			}
			<-release
			_, _ = writer.Write([]byte("FGHIJ"))
		case "bytes=15-24":
			writer.Header().Set("Content-Range", "bytes 15-24/30")
			writer.WriteHeader(http.StatusPartialContent)
			_, _ = writer.Write([]byte("FGHIJKLMNO"))
		case "bytes=25-29":
			writer.Header().Set("Content-Range", "bytes 25-29/30")
			writer.WriteHeader(http.StatusPartialContent)
			_, _ = writer.Write([]byte("PQRST"))
		default:
			t.Fatalf("unexpected range %q", request.Header.Get("Range"))
		}
	}))
	defer server.Close()
	upstreamURL = mustURL(server.URL)

	ctx, cancel := context.WithCancel(context.Background())
	noteReadAheadActivity(ref, ctx)

	stop := make(chan struct{})
	done := make(chan struct{})
	go func() {
		defer close(done)
		for {
			select {
			case queued := <-readAheadQueue:
				readAhead(queued)
			case queued := <-readAheadYieldQueue:
				readAhead(queued)
			case <-stop:
				return
			}
		}
	}()
	defer func() {
		close(stop)
		select {
		case <-done:
		case <-time.After(2 * time.Second):
			t.Fatal("read-ahead worker did not stop")
		}
	}()

	if !enqueueReadAhead(ref) {
		t.Fatal("initial read-ahead was rejected")
	}

	select {
	case <-started:
	case <-time.After(2 * time.Second):
		t.Fatal("read-ahead did not start")
	}

	select {
	case first := <-requests:
		if first != "/stream/grace bytes=10-19" {
			t.Fatalf("first request = %q", first)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("first request not observed")
	}
	lease := prepareAnalysis(ref)
	lease.Until = time.Now().Add(60 * time.Millisecond)
	analysisUntil.Store(ref.Hash+"-"+ref.Index, lease)
	select {
	case second := <-requests:
		t.Fatalf("unexpected continued request %q", second)
	case <-time.After(25 * time.Millisecond):
	}
	select {
	case second := <-requests:
		if second != "/stream/grace bytes=15-24" {
			t.Fatalf("continued request = %q", second)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("continued request did not resume after analysis expiry")
	}
	deadline := time.Now().Add(2 * time.Second)
	for {
		info, err := os.Stat(hotPath(ref))
		if err == nil && info.Size() == 20 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("hot cache never reached 20 bytes: %v", err)
		}
		time.Sleep(10 * time.Millisecond)
	}
	deadline = time.Now().Add(2 * time.Second)
	for {
		raw, err := os.ReadFile(metaPath)
		if err == nil {
			var meta cacheMeta
			if json.Unmarshal(raw, &meta) == nil && meta.HotSize == 20 {
				break
			}
		}
		if time.Now().After(deadline) {
			t.Fatalf("hot metadata never reached 20 bytes: %v", err)
		}
		time.Sleep(10 * time.Millisecond)
	}
	close(release)
	time.Sleep(10 * time.Millisecond)
	cancel()
	if _, err := os.Stat(hotPath(ref)); err != nil {
		t.Fatal(err)
	}
}

func TestReadAheadFairlyQueuesSlowOrigin(t *testing.T) {
	defer isolateReadAheadCallbacks()()
	previousCacheDir, previousHotCacheDir := cacheDir, hotCacheDir
	previousUpstreamURL := upstreamURL
	previousReadAheadBytes, previousReadAheadChunk := readAheadBytes, readAheadChunk
	previousReadAheadTime, previousReadAheadIdle := readAheadTime, readAheadIdle
	previousReadAheadGrace := readAheadGrace
	previousBackgroundSlots := backgroundSlots
	previousReadAheadQueue := readAheadQueue
	previousReadAheadYieldQueue := readAheadYieldQueue
	cacheDir, hotCacheDir = t.TempDir(), t.TempDir()
	readAheadBytes = 20
	readAheadChunk = 10
	readAheadTime = time.Second
	readAheadIdle = time.Second
	readAheadGrace = time.Second
	backgroundSlots = make(chan struct{}, 1)
	readAheadQueue = make(chan mediaRef, 4)
	readAheadYieldQueue = make(chan mediaRef, 4)
	t.Cleanup(func() {
		cacheDir, hotCacheDir = previousCacheDir, previousHotCacheDir
		upstreamURL = previousUpstreamURL
		readAheadBytes, readAheadChunk = previousReadAheadBytes, previousReadAheadChunk
		readAheadTime, readAheadIdle = previousReadAheadTime, previousReadAheadIdle
		readAheadGrace = previousReadAheadGrace
		backgroundSlots = previousBackgroundSlots
		readAheadQueue = previousReadAheadQueue
		readAheadYieldQueue = previousReadAheadYieldQueue
	})

	refA := mediaRef{Hash: "0123456789abcdef0123456789abcdef01234567", Index: "32", OriginPath: "/stream/a"}
	refB := mediaRef{Hash: "fedcba9876543210fedcba9876543210fedcba98", Index: "33", OriginPath: "/stream/b"}
	for _, ref := range []mediaRef{refA, refB} {
		dataPath, metaPath := cachePaths(ref)
		if err := os.WriteFile(dataPath, []byte("0123456789"), 0o640); err != nil {
			t.Fatal(err)
		}
		raw, err := json.Marshal(cacheMeta{
			Total: 30, Size: 10, ContentType: "video/mp4", OriginPath: ref.OriginPath,
		})
		if err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(metaPath, raw, 0o640); err != nil {
			t.Fatal(err)
		}
	}

	requests := make(chan string, 4)
	server := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
		requests <- request.URL.Path + " " + request.Header.Get("Range")
		switch request.URL.Path {
		case "/stream/a":
			writer.Header().Set("Content-Range", "bytes 10-19/30")
			writer.WriteHeader(http.StatusPartialContent)
			_, _ = writer.Write([]byte("ABCDEFGHIJ"))
		case "/stream/b":
			writer.Header().Set("Content-Range", "bytes 10-19/30")
			writer.WriteHeader(http.StatusPartialContent)
			_, _ = writer.Write([]byte("KLMNOPQRST"))
		default:
			t.Fatalf("unexpected path %q", request.URL.Path)
		}
	}))
	defer server.Close()
	upstreamURL = mustURL(server.URL)

	ctxA, cancelA := context.WithCancel(context.Background())
	defer cancelA()
	noteReadAheadActivity(refA, ctxA)

	if !enqueueReadAhead(refA) || !enqueueReadAhead(refB) {
		t.Fatal("initial read-ahead enqueue failed")
	}

	stop := make(chan struct{})
	done := make(chan struct{})
	go func() {
		defer close(done)
		for {
			select {
			case queued := <-readAheadQueue:
				readAhead(queued)
			case queued := <-readAheadYieldQueue:
				readAhead(queued)
			case <-stop:
				return
			}
		}
	}()
	defer func() {
		close(stop)
		select {
		case <-done:
		case <-time.After(2 * time.Second):
			t.Fatal("read-ahead worker did not stop")
		}
	}()
	select {
	case first := <-requests:
		if first != "/stream/a bytes=10-19" {
			t.Fatalf("first request = %q", first)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("first request not observed")
	}
	select {
	case second := <-requests:
		if second != "/stream/b bytes=10-19" {
			t.Fatalf("second request = %q", second)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("second request not observed")
	}
	cancelA()
}

func TestReadAheadContinuesAfterDelayedHeaders(t *testing.T) {
	defer isolateReadAheadCallbacks()()
	previousCacheDir, previousHotCacheDir := cacheDir, hotCacheDir
	previousUpstreamURL := upstreamURL
	previousReadAheadBytes, previousReadAheadChunk := readAheadBytes, readAheadChunk
	previousReadAheadTime, previousReadAheadIdle := readAheadTime, readAheadIdle
	previousReadAheadSlice := readAheadSlice
	previousReadAheadYield := readAheadYield
	previousReadAheadGrace := readAheadGrace
	previousBackgroundSlots := backgroundSlots
	previousReadAheadQueue := readAheadQueue
	previousReadAheadYieldQueue := readAheadYieldQueue
	cacheDir, hotCacheDir = t.TempDir(), t.TempDir()
	readAheadBytes = 20
	readAheadChunk = 10
	readAheadTime = 500 * time.Millisecond
	readAheadIdle = 500 * time.Millisecond
	readAheadSlice = 20 * time.Millisecond
	readAheadYield = 5 * time.Millisecond
	readAheadGrace = time.Second
	backgroundSlots = make(chan struct{}, 1)
	readAheadQueue = make(chan mediaRef, 4)
	readAheadYieldQueue = make(chan mediaRef, 4)
	t.Cleanup(func() {
		cacheDir, hotCacheDir = previousCacheDir, previousHotCacheDir
		upstreamURL = previousUpstreamURL
		readAheadBytes, readAheadChunk = previousReadAheadBytes, previousReadAheadChunk
		readAheadTime, readAheadIdle = previousReadAheadTime, previousReadAheadIdle
		readAheadSlice = previousReadAheadSlice
		readAheadYield = previousReadAheadYield
		readAheadGrace = previousReadAheadGrace
		backgroundSlots = previousBackgroundSlots
		readAheadQueue = previousReadAheadQueue
		readAheadYieldQueue = previousReadAheadYieldQueue
	})

	ref := mediaRef{Hash: "0123456789abcdef0123456789abcdef01234567", Index: "36", OriginPath: "/stream/delayed-headers"}
	dataPath, metaPath := cachePaths(ref)
	if err := os.WriteFile(dataPath, []byte("0123456789"), 0o640); err != nil {
		t.Fatal(err)
	}
	raw, err := json.Marshal(cacheMeta{Total: 30, Size: 10, ContentType: "video/mp4", OriginPath: ref.OriginPath, OriginGeneration: originGeneration(ref)})
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(metaPath, raw, 0o640); err != nil {
		t.Fatal(err)
	}

	requests := make(chan string, 4)
	server := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
		requests <- request.URL.Path + " " + request.Header.Get("Range")
		switch request.Header.Get("Range") {
		case "bytes=10-19":
			time.Sleep(60 * time.Millisecond)
			writer.Header().Set("Content-Range", "bytes 10-19/30")
			writer.WriteHeader(http.StatusPartialContent)
			_, _ = writer.Write([]byte("ABCDEFGHIJ"))
		case "bytes=20-29":
			writer.Header().Set("Content-Range", "bytes 20-29/30")
			writer.WriteHeader(http.StatusPartialContent)
			_, _ = writer.Write([]byte("KLMNOPQRST"))
		default:
			t.Fatalf("unexpected range %q", request.Header.Get("Range"))
		}
	}))
	defer server.Close()
	upstreamURL = mustURL(server.URL)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	noteReadAheadActivity(ref, ctx)

	stop := make(chan struct{})
	done := make(chan struct{})
	go func() {
		defer close(done)
		for {
			select {
			case queued := <-readAheadQueue:
				readAhead(queued)
			case queued := <-readAheadYieldQueue:
				readAhead(queued)
			case <-stop:
				return
			}
		}
	}()
	defer func() {
		close(stop)
		select {
		case <-done:
		case <-time.After(2 * time.Second):
			t.Fatal("read-ahead worker did not stop")
		}
	}()

	if !enqueueReadAhead(ref) {
		t.Fatal("initial read-ahead was rejected")
	}
	select {
	case first := <-requests:
		if first != "/stream/delayed-headers bytes=10-19" {
			t.Fatalf("first request = %q", first)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("first request was not fetched")
	}
	select {
	case second := <-requests:
		if second != "/stream/delayed-headers bytes=20-29" {
			t.Fatalf("second request = %q", second)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("second request was not fetched after delayed headers")
	}
	deadline := time.Now().Add(2 * time.Second)
	for {
		info, err := os.Stat(hotPath(ref))
		if err == nil && info.Size() == 20 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("hot cache never reached 20 bytes: %v", err)
		}
		time.Sleep(10 * time.Millisecond)
	}
}

func TestReadAheadContinuesAfterSlowFirstBody(t *testing.T) {
	defer isolateReadAheadCallbacks()()
	previousCacheDir, previousHotCacheDir := cacheDir, hotCacheDir
	previousUpstreamURL := upstreamURL
	previousReadAheadBytes, previousReadAheadChunk := readAheadBytes, readAheadChunk
	previousReadAheadTime, previousReadAheadIdle := readAheadTime, readAheadIdle
	previousReadAheadSlice := readAheadSlice
	previousReadAheadYield := readAheadYield
	previousReadAheadGrace := readAheadGrace
	previousBackgroundSlots := backgroundSlots
	previousReadAheadQueue := readAheadQueue
	previousReadAheadYieldQueue := readAheadYieldQueue
	cacheDir, hotCacheDir = t.TempDir(), t.TempDir()
	readAheadBytes = 20
	readAheadChunk = 10
	readAheadTime = 500 * time.Millisecond
	readAheadIdle = 500 * time.Millisecond
	readAheadSlice = 20 * time.Millisecond
	readAheadYield = 5 * time.Millisecond
	readAheadGrace = time.Second
	backgroundSlots = make(chan struct{}, 1)
	readAheadQueue = make(chan mediaRef, 4)
	readAheadYieldQueue = make(chan mediaRef, 4)
	t.Cleanup(func() {
		cacheDir, hotCacheDir = previousCacheDir, previousHotCacheDir
		upstreamURL = previousUpstreamURL
		readAheadBytes, readAheadChunk = previousReadAheadBytes, previousReadAheadChunk
		readAheadTime, readAheadIdle = previousReadAheadTime, previousReadAheadIdle
		readAheadSlice = previousReadAheadSlice
		readAheadYield = previousReadAheadYield
		readAheadGrace = previousReadAheadGrace
		backgroundSlots = previousBackgroundSlots
		readAheadQueue = previousReadAheadQueue
		readAheadYieldQueue = previousReadAheadYieldQueue
	})

	ref := mediaRef{Hash: "0123456789abcdef0123456789abcdef01234567", Index: "37", OriginPath: "/stream/slow-body"}
	dataPath, metaPath := cachePaths(ref)
	if err := os.WriteFile(dataPath, []byte("0123456789"), 0o640); err != nil {
		t.Fatal(err)
	}
	raw, err := json.Marshal(cacheMeta{Total: 30, Size: 10, ContentType: "video/mp4", OriginPath: ref.OriginPath, OriginGeneration: originGeneration(ref)})
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(metaPath, raw, 0o640); err != nil {
		t.Fatal(err)
	}

	requests := make(chan string, 4)
	server := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
		requests <- request.URL.Path + " " + request.Header.Get("Range")
		switch request.Header.Get("Range") {
		case "bytes=10-19":
			writer.Header().Set("Content-Range", "bytes 10-19/30")
			writer.WriteHeader(http.StatusPartialContent)
			if flusher, ok := writer.(http.Flusher); ok {
				flusher.Flush()
			}
			time.Sleep(60 * time.Millisecond)
			_, _ = writer.Write([]byte("ABCDEFGHIJ"))
		case "bytes=20-29":
			writer.Header().Set("Content-Range", "bytes 20-29/30")
			writer.WriteHeader(http.StatusPartialContent)
			_, _ = writer.Write([]byte("KLMNOPQRST"))
		default:
			t.Fatalf("unexpected range %q", request.Header.Get("Range"))
		}
	}))
	defer server.Close()
	upstreamURL = mustURL(server.URL)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	noteReadAheadActivity(ref, ctx)

	stop := make(chan struct{})
	done := make(chan struct{})
	go func() {
		defer close(done)
		for {
			select {
			case queued := <-readAheadQueue:
				readAhead(queued)
			case queued := <-readAheadYieldQueue:
				readAhead(queued)
			case <-stop:
				return
			}
		}
	}()
	defer func() {
		close(stop)
		select {
		case <-done:
		case <-time.After(2 * time.Second):
			t.Fatal("read-ahead worker did not stop")
		}
	}()

	if !enqueueReadAhead(ref) {
		t.Fatal("initial read-ahead was rejected")
	}
	select {
	case first := <-requests:
		if first != "/stream/slow-body bytes=10-19" {
			t.Fatalf("first request = %q", first)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("first request was not fetched")
	}
	select {
	case second := <-requests:
		if second != "/stream/slow-body bytes=20-29" {
			t.Fatalf("second request = %q", second)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("second request was not fetched after slow body")
	}
	deadline := time.Now().Add(2 * time.Second)
	for {
		info, err := os.Stat(hotPath(ref))
		if err == nil && info.Size() == 20 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("hot cache never reached 20 bytes: %v", err)
		}
		time.Sleep(10 * time.Millisecond)
	}
}

func TestReadAheadAcceptsCanonicalAliasOrder(t *testing.T) {
	defer isolateReadAheadCallbacks()()
	previousCacheDir, previousHotCacheDir := cacheDir, hotCacheDir
	previousUpstreamURL := upstreamURL
	previousReadAheadBytes, previousReadAheadChunk := readAheadBytes, readAheadChunk
	previousReadAheadTime, previousReadAheadIdle := readAheadTime, readAheadIdle
	previousBackgroundSlots := backgroundSlots
	cacheDir, hotCacheDir = t.TempDir(), t.TempDir()
	readAheadBytes = 20
	readAheadChunk = 10
	readAheadTime = time.Second
	readAheadIdle = time.Second
	backgroundSlots = make(chan struct{}, 1)
	t.Cleanup(func() {
		cacheDir, hotCacheDir = previousCacheDir, previousHotCacheDir
		upstreamURL = previousUpstreamURL
		readAheadBytes, readAheadChunk = previousReadAheadBytes, previousReadAheadChunk
		readAheadTime, readAheadIdle = previousReadAheadTime, previousReadAheadIdle
		backgroundSlots = previousBackgroundSlots
	})

	ref := mediaRef{Hash: "0123456789abcdef0123456789abcdef01234567", Index: "34", OriginPath: "/stream/current?index=34&link=0123456789abcdef0123456789abcdef01234567&play"}
	dataPath, metaPath := cachePaths(ref)
	if err := os.WriteFile(dataPath, []byte("0123456789"), 0o640); err != nil {
		t.Fatal(err)
	}
	raw, err := json.Marshal(cacheMeta{
		Total: 30, Size: 10, ContentType: "video/mp4", OriginPath: "/stream/current?link=0123456789abcdef0123456789abcdef01234567&play&index=34", OriginGeneration: canonicalOriginPath("/stream/current?link=0123456789abcdef0123456789abcdef01234567&play&index=34"),
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(metaPath, raw, 0o640); err != nil {
		t.Fatal(err)
	}

	requested := make(chan struct{}, 1)
	server := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
		requested <- struct{}{}
		writer.Header().Set("Content-Range", "bytes 10-19/30")
		writer.WriteHeader(http.StatusPartialContent)
		_, _ = writer.Write([]byte("ABCDEFGHIJ"))
	}))
	defer server.Close()
	upstreamURL = mustURL(server.URL)

	readAhead(ref)
	select {
	case <-requested:
	case <-time.After(2 * time.Second):
		t.Fatal("canonical alias was not fetched upstream")
	}
	hot, err := os.ReadFile(hotPath(ref))
	if err != nil {
		t.Fatal(err)
	}
	if string(hot) != "ABCDEFGHIJ" {
		t.Fatalf("hot cache = %q", hot)
	}
}

func TestReadAheadActivityRetainsConcurrentGetsUntilGrace(t *testing.T) {
	defer isolateReadAheadCallbacks()()
	previousGrace := readAheadGrace
	readAheadGrace = 10 * time.Millisecond
	t.Cleanup(func() {
		readAheadGrace = previousGrace
		readAheadActivity.Delete("0123456789abcdef0123456789abcdef01234567-35")
	})
	ref := mediaRef{Hash: "0123456789abcdef0123456789abcdef01234567", Index: "35"}
	ctx1, cancel1 := context.WithCancel(context.Background())
	ctx2, cancel2 := context.WithCancel(context.Background())
	defer cancel1()
	defer cancel2()
	noteReadAheadActivity(ref, ctx1)
	noteReadAheadActivity(ref, ctx2)
	cancel1()
	time.Sleep(2 * time.Millisecond)
	if !readAheadActive(ref) {
		t.Fatal("second concurrent get was lost after first cancel")
	}
	cancel2()
	time.Sleep(2 * time.Millisecond)
	if !readAheadActive(ref) {
		t.Fatal("grace expired before the shared activity window ended")
	}
	time.Sleep(15 * time.Millisecond)
	if readAheadActive(ref) {
		t.Fatal("retired activity remained active after grace expiry")
	}
}

func TestReadAheadYieldTimerDrainsOnShutdown(t *testing.T) {
	defer isolateReadAheadCallbacks()()

	previousCacheDir, previousHotCacheDir := cacheDir, hotCacheDir
	previousUpstreamURL := upstreamURL
	previousReadAheadBytes, previousReadAheadChunk := readAheadBytes, readAheadChunk
	previousReadAheadTime, previousReadAheadIdle := readAheadTime, readAheadIdle
	previousReadAheadSlice := readAheadSlice
	previousReadAheadYield := readAheadYield
	previousReadAheadGrace := readAheadGrace
	previousBackgroundSlots := backgroundSlots
	previousReadAheadQueue := readAheadQueue
	previousReadAheadYieldQueue := readAheadYieldQueue
	cacheDir, hotCacheDir = t.TempDir(), t.TempDir()
	readAheadBytes = 20
	readAheadChunk = 10
	readAheadTime = 500 * time.Millisecond
	readAheadIdle = 500 * time.Millisecond
	readAheadSlice = 20 * time.Millisecond
	readAheadYield = 200 * time.Millisecond
	readAheadGrace = time.Second
	backgroundSlots = make(chan struct{}, 1)
	readAheadQueue = make(chan mediaRef, 4)
	readAheadYieldQueue = make(chan mediaRef, 4)
	t.Cleanup(func() {
		cacheDir, hotCacheDir = previousCacheDir, previousHotCacheDir
		upstreamURL = previousUpstreamURL
		readAheadBytes, readAheadChunk = previousReadAheadBytes, previousReadAheadChunk
		readAheadTime, readAheadIdle = previousReadAheadTime, previousReadAheadIdle
		readAheadSlice = previousReadAheadSlice
		readAheadYield = previousReadAheadYield
		readAheadGrace = previousReadAheadGrace
		backgroundSlots = previousBackgroundSlots
		readAheadQueue = previousReadAheadQueue
		readAheadYieldQueue = previousReadAheadYieldQueue
	})

	ref := mediaRef{Hash: "0123456789abcdef0123456789abcdef01234567", Index: "38", OriginPath: "/stream/yield"}
	dataPath, metaPath := cachePaths(ref)
	if err := os.WriteFile(dataPath, []byte("0123456789"), 0o640); err != nil {
		t.Fatal(err)
	}
	raw, err := json.Marshal(cacheMeta{Total: 30, Size: 10, ContentType: "video/mp4", OriginPath: ref.OriginPath, OriginGeneration: originGeneration(ref)})
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(metaPath, raw, 0o640); err != nil {
		t.Fatal(err)
	}

	server := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
		if request.Header.Get("Range") != "bytes=10-19" {
			t.Errorf("unexpected range %q", request.Header.Get("Range"))
			return
		}
		writer.Header().Set("Content-Range", "bytes 10-19/30")
		writer.WriteHeader(http.StatusPartialContent)
		_, _ = writer.Write([]byte("ABCDEFGHIJ"))
	}))
	defer server.Close()
	upstreamURL = mustURL(server.URL)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	noteReadAheadActivity(ref, ctx)
	readAhead(ref)
	readAheadCallbacks.shutdown()
	time.Sleep(250 * time.Millisecond)

	if got := len(readAheadYieldQueue); got != 0 {
		t.Fatalf("yield callback enqueued after shutdown: %d", got)
	}
	if got := len(readAheadQueue); got != 0 {
		t.Fatalf("read-ahead queue changed after shutdown: %d", got)
	}
}

func TestReadAheadLeaseResumeTimerDrainsOnShutdown(t *testing.T) {
	defer isolateReadAheadCallbacks()()

	previousCacheDir, previousHotCacheDir := cacheDir, hotCacheDir
	previousUpstreamURL := upstreamURL
	previousReadAheadGrace := readAheadGrace
	previousReadAheadYieldQueue := readAheadYieldQueue
	cacheDir, hotCacheDir = t.TempDir(), t.TempDir()
	readAheadGrace = time.Second
	readAheadYieldQueue = make(chan mediaRef, 4)
	t.Cleanup(func() {
		cacheDir, hotCacheDir = previousCacheDir, previousHotCacheDir
		upstreamURL = previousUpstreamURL
		readAheadGrace = previousReadAheadGrace
		readAheadYieldQueue = previousReadAheadYieldQueue
	})

	ref := mediaRef{Hash: "0123456789abcdef0123456789abcdef01234567", Index: "39", OriginPath: "/stream/lease"}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	noteReadAheadActivity(ref, ctx)
	scheduleReadAheadResume(ref, analysisLease{Until: time.Now().Add(200 * time.Millisecond), Token: "token-1"}, readAheadYieldQueue)
	readAheadCallbacks.shutdown()
	time.Sleep(250 * time.Millisecond)

	if got := len(readAheadYieldQueue); got != 0 {
		t.Fatalf("lease-resume callback enqueued after shutdown: %d", got)
	}
}

func TestReadAheadActivityCallbackDrainsOnShutdown(t *testing.T) {
	defer isolateReadAheadCallbacks()()

	previousGrace := readAheadGrace
	readAheadGrace = time.Second
	t.Cleanup(func() { readAheadGrace = previousGrace })

	started := make(chan struct{})
	release := make(chan struct{})
	readAheadCallbacks.mu.Lock()
	readAheadCallbacks.hook = func(site string) {
		if site != "activity-retire" {
			return
		}
		select {
		case <-started:
		default:
			close(started)
		}
		<-release
	}
	readAheadCallbacks.mu.Unlock()

	ref := mediaRef{Hash: "0123456789abcdef0123456789abcdef01234567", Index: "40"}
	key := ref.Hash + "-" + ref.Index
	t.Cleanup(func() { readAheadActivity.Delete(key) })
	ctx, cancel := context.WithCancel(context.Background())
	noteReadAheadActivity(ref, ctx)
	cancel()

	select {
	case <-started:
	case <-time.After(2 * time.Second):
		t.Fatal("activity callback did not start")
	}

	done := make(chan struct{})
	go func() {
		readAheadCallbacks.shutdown()
		close(done)
	}()
	time.Sleep(20 * time.Millisecond)
	close(release)
	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("scheduler shutdown did not drain activity callback")
	}

	value, ok := readAheadActivity.Load(key)
	if !ok {
		t.Fatal("activity state was removed despite shutdown")
	}
	state := value.(*readAheadActivityState)
	state.mu.Lock()
	defer state.mu.Unlock()
	if state.active != 1 {
		t.Fatalf("activity callback touched state after shutdown: active=%d", state.active)
	}
}

func TestBackgroundOriginBudget(t *testing.T) {
	for i := 0; i < cap(backgroundSlots); i++ {
		if !acquireBackground(context.Background()) {
			t.Fatal("available slot rejected")
		}
	}
	defer func() {
		for len(backgroundSlots) > 0 {
			<-backgroundSlots
		}
	}()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Millisecond)
	defer cancel()
	if acquireBackground(ctx) {
		t.Fatal("origin budget exceeded")
	}
	readAhead(mediaRef{Hash: "0123456789abcdef0123456789abcdef01234567", Index: "99"})
	if len(backgroundSlots) != cap(backgroundSlots) {
		t.Fatal("rejected read-ahead released another worker's slot")
	}
}

func TestWarmRejectsWrongRangeWithoutPoisoningPartial(t *testing.T) {
	previousCacheDir, previousUpstream, previousPrefix := cacheDir, upstreamURL, prefixBytes
	cacheDir, prefixBytes = t.TempDir(), 10
	t.Cleanup(func() {
		cacheDir, upstreamURL, prefixBytes = previousCacheDir, previousUpstream, previousPrefix
	})
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Range") != "bytes=3-9" {
			t.Errorf("unexpected range %q", r.Header.Get("Range"))
		}
		w.Header().Set("Content-Range", "bytes 0-9/20")
		w.WriteHeader(http.StatusPartialContent)
		_, _ = w.Write([]byte("0123456789"))
	}))
	defer server.Close()
	upstreamURL = mustURL(server.URL)
	ref := mediaRef{Hash: "0123456789abcdef0123456789abcdef01234567", Index: "98", OriginPath: "/stream/test"}
	dataPath, metaPath := cachePaths(ref)
	if err := os.WriteFile(dataPath+".part", []byte("012"), 0o640); err != nil {
		t.Fatal(err)
	}
	warm(ref)
	partial, err := os.ReadFile(dataPath + ".part")
	if err != nil || string(partial) != "012" {
		t.Fatalf("partial corrupted: %q, %v", partial, err)
	}
	if _, err := os.Stat(metaPath); !os.IsNotExist(err) {
		t.Fatalf("invalid prefix published: %v", err)
	}
}

func TestContinuationRejectsWrongOriginRange(t *testing.T) {
	previousUpstream := upstreamURL
	t.Cleanup(func() { upstreamURL = previousUpstream })
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Range", "bytes 0-3/10")
		w.WriteHeader(http.StatusPartialContent)
		_, _ = w.Write([]byte("BAD!"))
	}))
	defer server.Close()
	upstreamURL = mustURL(server.URL)
	file, err := os.CreateTemp(t.TempDir(), "prefix")
	if err != nil {
		t.Fatal(err)
	}
	defer file.Close()
	if _, err := file.WriteString("012"); err != nil {
		t.Fatal(err)
	}
	request := httptest.NewRequest(http.MethodGet, "/stream/test", nil)
	request.Header.Set("Range", "bytes=0-6")
	recorder := httptest.NewRecorder()
	ref := mediaRef{Hash: "0123456789abcdef0123456789abcdef01234567", Index: "97", OriginPath: "/stream/test"}
	if !serveCachedRange(recorder, request, ref, file, cacheMeta{Size: 3, Total: 10}) {
		t.Fatal("cached prefix not served")
	}
	if recorder.Body.String() != "012" {
		t.Fatalf("wrong-offset origin bytes leaked: %q", recorder.Body.String())
	}
}

func TestEnqueueDeduplicates(t *testing.T) {
	queue := make(chan mediaRef, 2)
	ref := mediaRef{
		Hash:  "fedcba9876543210fedcba9876543210fedcba98",
		Index: "7",
	}
	key := ref.Hash + "-" + ref.Index
	t.Cleanup(func() {
		scheduled.Delete(key)
	})

	if !enqueue(queue, ref) {
		t.Fatal("first enqueue was rejected")
	}
	if enqueue(queue, ref) {
		t.Fatal("duplicate enqueue was accepted")
	}
	if len(queue) != 1 {
		t.Fatalf("queue length = %d", len(queue))
	}
}

func TestEnqueuePriorityDeduplicates(t *testing.T) {
	queue := make(chan mediaRef, 2)
	ref := mediaRef{
		Hash:  "abcdef0123456789abcdef0123456789abcdef01",
		Index: "8",
	}
	key := ref.Hash + "-" + ref.Index
	t.Cleanup(func() {
		priorityQueued.Delete(key)
	})

	if !enqueuePriority(queue, ref) {
		t.Fatal("first priority enqueue was rejected")
	}
	if enqueuePriority(queue, ref) {
		t.Fatal("duplicate priority enqueue was accepted")
	}
	if len(queue) != 1 {
		t.Fatalf("priority queue length = %d", len(queue))
	}
}

func TestAnalysisWindowSuppressesReadAhead(t *testing.T) {
	ref := mediaRef{
		Hash:  "1234567890abcdef1234567890abcdef12345678",
		Index: "9",
	}
	key := ref.Hash + "-" + ref.Index
	t.Cleanup(func() {
		analysisUntil.Delete(key)
	})

	lease := prepareAnalysis(ref)
	if remaining := time.Until(lease.Until); remaining < 239*time.Second {
		t.Fatalf("analysis lease too short for 180 second metadata timeout: %s", remaining)
	}
	if !analysisPending(ref) {
		t.Fatal("prepared analysis window was not active")
	}

	lease.Until = time.Now().Add(-time.Second)
	analysisUntil.Store(key, lease)
	if analysisPending(ref) {
		t.Fatal("expired analysis window remained active")
	}
}

func TestCacheOnlyHeadDoesNotScheduleWork(t *testing.T) {
	previousCacheDir := cacheDir
	cacheDir = t.TempDir()
	t.Cleanup(func() { cacheDir = previousCacheDir })
	for _, path := range []string{
		"/play/0123456789abcdef0123456789abcdef01234567/11",
		"/play/unknown/11",
	} {
		request := httptest.NewRequest(http.MethodHead, path, nil)
		request.Header.Set("X-STRM-Cache-Only", "true")
		request.Header.Set("X-STRM-Warm", "maintenance")
		ref, media := mediaReference(request.URL)
		writer := httptest.NewRecorder()
		before := []int{syncMapSize(&scheduled), syncMapSize(&priorityQueued), len(maintenanceQueue), len(readAheadQueue), len(backgroundSlots)}
		if !handleCacheControl(writer, request, ref, media) {
			t.Fatal("cache-only request fell through to upstream")
		}
		after := []int{syncMapSize(&scheduled), syncMapSize(&priorityQueued), len(maintenanceQueue), len(readAheadQueue), len(backgroundSlots)}
		for i := range before {
			if before[i] != after[i] {
				t.Fatalf("cache-only request scheduled work: %v -> %v", before, after)
			}
		}
		if writer.Code != http.StatusAccepted || writer.Header().Get("Content-Length") != "0" ||
			writer.Header().Get("X-STRM-Prefix-Bytes") != "0" {
			t.Fatalf("unexpected miss response: %d %v", writer.Code, writer.Header())
		}
	}
}

func TestMaintenanceWarmsMissingTailWithoutForegroundQueue(t *testing.T) {
	previousCacheDir := cacheDir
	cacheDir = t.TempDir()
	ref := mediaRef{Hash: "0123456789abcdef0123456789abcdef01234567", Index: "12"}
	key := ref.Hash + "-" + ref.Index
	t.Cleanup(func() {
		cacheDir = previousCacheDir
		maintenanceQueued.Delete(key)
		for len(maintenanceQueue) > 0 {
			<-maintenanceQueue
		}
	})
	dataPath, metaPath := cachePaths(ref)
	if err := os.WriteFile(dataPath, []byte("012"), 0o640); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(metaPath, []byte(`{"total":10,"size":3,"tailSize":2}`), 0o640); err != nil {
		t.Fatal(err)
	}
	request := httptest.NewRequest(http.MethodHead, "/play/"+ref.Hash+"/"+ref.Index, nil)
	request.Header.Set("X-STRM-Cache-Only", "true")
	writer := httptest.NewRecorder()
	handleCacheControl(writer, request, ref, true)
	if writer.Code != http.StatusOK || writer.Header().Get("X-STRM-Tail-Bytes") != "0" ||
		writer.Header().Get("X-STRM-Metadata-Ready") != "false" {
		t.Fatalf("missing tail reported ready: %d %v", writer.Code, writer.Header())
	}
	request.Header.Del("X-STRM-Cache-Only")
	request.Header.Set("X-STRM-Warm", "maintenance")
	for i := 0; i < 2; i++ {
		writer = httptest.NewRecorder()
		if !handleCacheControl(writer, request, ref, true) || writer.Code != http.StatusAccepted {
			t.Fatalf("maintenance request was not acknowledged: %d", writer.Code)
		}
	}
	if len(maintenanceQueue) != 1 {
		t.Fatalf("maintenance was not deduplicated: %d", len(maintenanceQueue))
	}
	if _, exists := priorityQueued.Load(key); exists {
		t.Fatal("maintenance consumed foreground queue")
	}
}

func TestAnalysisCompletionCannotReleaseNewLease(t *testing.T) {
	ref := mediaRef{Hash: "0123456789abcdef0123456789abcdef01234567", Index: "13"}
	key := ref.Hash + "-" + ref.Index
	t.Cleanup(func() { analysisUntil.Delete(key) })
	old := prepareAnalysis(ref)
	current := prepareAnalysis(ref)
	request := httptest.NewRequest(http.MethodHead, "/play/"+ref.Hash+"/"+ref.Index, nil)
	request.Header.Set("X-STRM-Analysis", "complete")
	request.Header.Set("X-STRM-Analysis-Token", old.Token)
	writer := httptest.NewRecorder()
	handleCacheControl(writer, request, ref, true)
	if writer.Code != http.StatusConflict || !analysisPending(ref) {
		t.Fatal("stale completion released current analysis lease")
	}
	request.Header.Set("X-STRM-Analysis-Token", current.Token)
	writer = httptest.NewRecorder()
	handleCacheControl(writer, request, ref, true)
	if writer.Code != http.StatusNoContent || analysisPending(ref) {
		t.Fatal("matching completion failed to release analysis lease")
	}
	writer = httptest.NewRecorder()
	handleCacheControl(writer, request, ref, true)
	if writer.Code != http.StatusNoContent {
		t.Fatal("completion retry was not idempotent")
	}
}

func TestForegroundPreemptsMaintenanceOrigin(t *testing.T) {
	previousCacheDir, previousUpstream := cacheDir, upstreamURL
	cacheDir = t.TempDir()
	t.Cleanup(func() {
		cacheDir, upstreamURL = previousCacheDir, previousUpstream
		workMu.Lock()
		maintenanceCancels = map[*context.CancelFunc]struct{}{}
		foregroundQuietUntil = time.Time{}
		workMu.Unlock()
	})
	started := make(chan struct{})
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		close(started)
		<-r.Context().Done()
	}))
	defer server.Close()
	upstreamURL = mustURL(server.URL)
	ctx, cancel, ready := startMaintenance()
	if !ready {
		t.Fatal("idle maintenance was not admitted")
	}
	defer cancel()
	ref := mediaRef{Hash: "0123456789abcdef0123456789abcdef01234567", Index: "14", OriginPath: "/stream/test"}
	done := make(chan struct{})
	go func() {
		warmContext(ctx, ref)
		close(done)
	}()
	select {
	case <-started:
	case <-time.After(time.Second):
		t.Fatal("maintenance did not start")
	}
	finish := beginForeground()
	defer finish()
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("foreground did not cancel maintenance origin")
	}
	if _, _, ready := startMaintenance(); ready {
		t.Fatal("maintenance admitted during foreground activity")
	}
	if len(backgroundSlots) != 0 {
		t.Fatal("cancelled maintenance retained its origin slot")
	}
}

func TestCacheControlAnalysisRoundTripForCompleteSmallFile(t *testing.T) {
	previousCacheDir := cacheDir
	cacheDir = t.TempDir()
	ref := mediaRef{Hash: "0123456789abcdef0123456789abcdef01234567", Index: "15"}
	t.Cleanup(func() {
		cacheDir = previousCacheDir
		analysisUntil.Delete(ref.Hash + "-" + ref.Index)
	})
	dataPath, metaPath := cachePaths(ref)
	if err := os.WriteFile(dataPath, []byte("012"), 0o640); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(metaPath, []byte(`{"total":3,"size":3}`), 0o640); err != nil {
		t.Fatal(err)
	}
	request := httptest.NewRequest(http.MethodHead, "/play/"+ref.Hash+"/"+ref.Index, nil)
	request.Header.Set("X-STRM-Analysis", "prepare")
	writer := httptest.NewRecorder()
	handleCacheControl(writer, request, ref, true)
	token := writer.Header().Get("X-STRM-Analysis-Token")
	if writer.Code != http.StatusOK || token == "" ||
		writer.Header().Get("X-STRM-Analysis-TTL") != "240" ||
		writer.Header().Get("X-STRM-Metadata-Ready") != "true" {
		t.Fatalf("invalid analysis preparation response: %d %v", writer.Code, writer.Header())
	}
	request.Header.Set("X-STRM-Analysis", "complete")
	request.Header.Set("X-STRM-Analysis-Token", token)
	writer = httptest.NewRecorder()
	handleCacheControl(writer, request, ref, true)
	if writer.Code != http.StatusNoContent || analysisPending(ref) {
		t.Fatal("analysis completion did not immediately restore read-ahead")
	}
}

func TestMaintenanceQueueBackpressure(t *testing.T) {
	previousCacheDir, previousQueue := cacheDir, maintenanceQueue
	cacheDir, maintenanceQueue = t.TempDir(), make(chan mediaRef, 1)
	hash := "0123456789abcdef0123456789abcdef01234567"
	t.Cleanup(func() {
		cacheDir, maintenanceQueue = previousCacheDir, previousQueue
		maintenanceQueued.Delete(hash + "-16")
		maintenanceQueued.Delete(hash + "-17")
	})
	for _, index := range []string{"16", "17"} {
		ref := mediaRef{Hash: hash, Index: index}
		request := httptest.NewRequest(http.MethodHead, "/play/"+hash+"/"+index, nil)
		request.Header.Set("X-STRM-Warm", "maintenance")
		writer := httptest.NewRecorder()
		handleCacheControl(writer, request, ref, true)
		if index == "16" && writer.Code != http.StatusAccepted {
			t.Fatal("first maintenance request was not queued")
		}
		if index == "17" && (writer.Code != http.StatusServiceUnavailable ||
			writer.Header().Get("Retry-After") != "30") {
			t.Fatal("full maintenance queue silently acknowledged dropped work")
		}
	}
	if _, exists := maintenanceQueued.Load(hash + "-17"); exists {
		t.Fatal("rejected maintenance request remained marked queued")
	}
}
