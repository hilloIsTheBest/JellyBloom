package main

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"reflect"
	"testing"
)

type handoffWriter struct {
	*httptest.ResponseRecorder
	afterWrite func(int)
}

func (w *handoffWriter) Write(data []byte) (int, error) {
	n, err := w.ResponseRecorder.Write(data)
	w.afterWrite(w.Body.Len())
	return n, err
}

func TestCachedRangeConsumesRefillCommittedDuringPlayback(t *testing.T) {
	for _, test := range []struct {
		name       string
		initialHot int64
		tail       int64
		growth     map[int]int64
		fault      string
		noRange    bool
		wantRanges []string
	}{
		{name: "ordinary-full-get", growth: map[int]int64{10: 10}, noRange: true},
		{name: "prefix-and-tail-cover-full-get", tail: 10, noRange: true},
		{name: "prefix-and-tail-cover-range", tail: 10},
		{name: "hot-overlaps-tail", tail: 10, initialHot: 4},
		{name: "filled-during-prefix", growth: map[int]int64{10: 10}},
		{name: "incremental-refill", growth: map[int]int64{10: 5, 15: 10}},
		{name: "initial-hot-grows", initialHot: 4, growth: map[int]int64{10: 10}},
		{name: "partial-refill", growth: map[int]int64{10: 5}, wantRanges: []string{"bytes=15-19"}},
		{name: "uncommitted-bytes", growth: map[int]int64{10: 5}, fault: "uncommitted",
			wantRanges: []string{"bytes=15-19"}},
		{name: "changed-generation", growth: map[int]int64{10: 10}, fault: "generation",
			wantRanges: []string{"bytes=10-19"}},
		{name: "changed-initial-generation", initialHot: 4, growth: map[int]int64{10: 10}, fault: "generation",
			wantRanges: []string{"bytes=10-19"}},
		{name: "changed-total", growth: map[int]int64{10: 10}, fault: "total",
			wantRanges: []string{"bytes=10-19"}},
		{name: "truncated-hot", growth: map[int]int64{10: 10}, fault: "truncated",
			wantRanges: []string{"bytes=10-19"}},
		{name: "evicted-initial-hot", initialHot: 4, growth: map[int]int64{10: 4}, fault: "evicted",
			wantRanges: []string{"bytes=10-19"}},
		{name: "cancelled-reader", growth: map[int]int64{10: 10}, fault: "cancelled"},
	} {
		t.Run(test.name, func(t *testing.T) {
			oldCache, oldHot, oldUpstream := cacheDir, hotCacheDir, upstreamURL
			cacheDir, hotCacheDir = t.TempDir(), t.TempDir()
			t.Cleanup(func() {
				cacheDir, hotCacheDir, upstreamURL = oldCache, oldHot, oldUpstream
			})
			const data = "0123456789ABCDEFGHIJ"
			ref := mediaRef{
				Hash: "0123456789abcdef0123456789abcdef01234567", Index: "80",
				OriginPath: "/stream/handoff?link=0123456789abcdef0123456789abcdef01234567&index=80&play",
			}
			meta := cacheMeta{
				Total: 20, Size: 10, HotSize: test.initialHot, TailSize: test.tail,
				ContentType: "video/mp4", OriginPath: ref.OriginPath,
				OriginGeneration: originGeneration(ref),
			}
			dataPath, metaPath := cachePaths(ref)
			write := func(path string, data []byte) {
				t.Helper()
				if err := os.WriteFile(path, data, 0o640); err != nil {
					t.Fatal(err)
				}
			}
			raw, err := json.Marshal(meta)
			if err != nil {
				t.Fatal(err)
			}
			write(dataPath, []byte(data[:10]))
			write(metaPath, raw)
			if test.initialHot > 0 {
				write(hotPath(ref), []byte(data[10:10+test.initialHot]))
			}
			if test.tail > 0 {
				write(tailPath(ref), []byte(data[20-test.tail:]))
			}
			ranges := make(chan string, 4)
			origin := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				ranges <- r.Header.Get("Range")
				start, end, ok := parseRange(r.Header.Get("Range"), 20)
				if !ok {
					http.Error(w, "bad range", http.StatusBadRequest)
					return
				}
				w.Header().Set("Content-Range", fmt.Sprintf("bytes %d-%d/20", start, end))
				w.WriteHeader(http.StatusPartialContent)
				_, _ = w.Write([]byte(data[start : end+1]))
			}))
			t.Cleanup(origin.Close)
			upstreamURL, err = url.Parse(origin.URL)
			if err != nil {
				t.Fatal(err)
			}
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			request := httptest.NewRequest(http.MethodGet, ref.OriginPath, nil).WithContext(ctx)
			if !test.noRange {
				request.Header.Set("Range", "bytes=0-")
			}
			writer := &handoffWriter{ResponseRecorder: httptest.NewRecorder()}
			writer.afterWrite = func(written int) {
				size, ok := test.growth[written]
				if !ok {
					return
				}
				body := []byte(data[10 : 10+size])
				switch test.fault {
				case "generation", "total":
					body = []byte("XXXXXXXXXX")
				case "truncated":
					body = body[:5]
				case "uncommitted":
					body = []byte(data[10:])
				case "cancelled":
					cancel()
				}
				write(hotPath(ref), body)
				if test.fault == "evicted" {
					if err := os.Remove(hotPath(ref)); err != nil {
						t.Fatal(err)
					}
				}
				if err := updateMeta(ref, func(current *cacheMeta) {
					current.HotSize = size
					if test.fault == "generation" {
						current.OriginGeneration = "different-source"
					}
					if test.fault == "total" {
						current.Total = 30
					}
				}); err != nil {
					t.Fatal(err)
				}
			}
			prefix, err := os.Open(dataPath)
			if err != nil {
				t.Fatal(err)
			}
			defer prefix.Close()
			if !serveCachedRange(writer, request, ref, prefix, meta) {
				t.Fatal("cached range was not handled")
			}
			wantBody := data
			if test.fault == "cancelled" {
				wantBody = data[:10]
			}
			wantStatus, wantRange := http.StatusPartialContent, "bytes 0-19/20"
			if test.noRange {
				wantStatus, wantRange = http.StatusOK, ""
			}
			if writer.Code != wantStatus || writer.Body.String() != wantBody ||
				writer.Header().Get("Content-Range") != wantRange ||
				writer.Header().Get("Content-Length") != "20" {
				t.Fatalf("incorrect response: status=%d headers=%v body=%q",
					writer.Code, writer.Header(), writer.Body.String())
			}
			var got []string
			for len(ranges) > 0 {
				got = append(got, <-ranges)
			}
			if !reflect.DeepEqual(got, test.wantRanges) {
				t.Fatalf("origin requests=%v, want %v", got, test.wantRanges)
			}
		})
	}
}

func TestConditionalCachedGetsDeferToOrigin(t *testing.T) {
	for _, ranged := range []bool{false, true} {
		for _, header := range []string{"If-Range", "If-Match", "If-None-Match", "If-Modified-Since", "If-Unmodified-Since"} {
			request := httptest.NewRequest(http.MethodGet, "/play/example/1", nil)
			request.Header.Set(header, "condition")
			if ranged {
				request.Header.Set("Range", "bytes=0-")
			}
			writer := httptest.NewRecorder()
			if serveCachedRange(writer, request, mediaRef{}, nil, cacheMeta{Total: 20, Size: 10}) {
				t.Fatalf("cached handler bypassed %s (ranged=%v)", header, ranged)
			}
			if writer.Body.Len() != 0 {
				t.Fatal("conditional request emitted cached data")
			}
		}
	}
}
