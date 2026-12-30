package main

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"testing"
	"time"
)

func frozenStatusCache(t *testing.T) (mediaRef, map[string]time.Time) {
	t.Helper()
	oldCache, oldHot, oldQueue, oldClient := cacheDir, hotCacheDir, maintenanceQueue, originClient
	cacheDir, hotCacheDir = t.TempDir(), t.TempDir()
	maintenanceQueue = make(chan mediaRef, 1)
	ref := mediaRef{Hash: "0123456789abcdef0123456789abcdef01234567", Index: "93"}
	ref.OriginPath = "/play/" + ref.Hash + "/" + ref.Index
	key := ref.Hash + "-" + ref.Index
	t.Cleanup(func() {
		cacheDir, hotCacheDir, maintenanceQueue, originClient = oldCache, oldHot, oldQueue, oldClient
		maintenanceQueued.Delete(key)
		analysisUntil.Delete(key)
	})
	originClient = &http.Client{Transport: cacheHeadTransport(func(r *http.Request) (*http.Response, error) {
		t.Errorf("cache status unexpectedly requested origin: %s", r.URL)
		return nil, context.Canceled
	})}
	dataPath, metaPath := cachePaths(ref)
	raw, err := json.Marshal(cacheMeta{
		Size: 4, Total: 12, TailSize: 4, HotSize: 4,
		ContentType: "video/test", OriginPath: ref.OriginPath, OriginGeneration: originGeneration(ref),
	})
	if err != nil {
		t.Fatal(err)
	}
	files := map[string]string{
		dataPath: "0123", metaPath: string(raw), tailPath(ref): "89ab", hotPath(ref): "4567",
	}
	frozen := make(map[string]time.Time)
	old := time.Unix(946684800, 0)
	for path, data := range files {
		if err := os.WriteFile(path, []byte(data), 0o640); err != nil {
			t.Fatal(err)
		}
		if err := os.Chtimes(path, old, old); err != nil {
			t.Fatal(err)
		}
		frozen[path] = old
	}
	return ref, frozen
}

func assertFrozenStatusTimes(t *testing.T, frozen map[string]time.Time) {
	t.Helper()
	for path, want := range frozen {
		info, err := os.Stat(path)
		if err != nil {
			t.Fatal(err)
		}
		if !info.ModTime().Equal(want) {
			t.Errorf("observational HEAD changed mtime of %s: got %s, want %s", path, info.ModTime(), want)
		}
	}
}

func TestCacheControlStatusDoesNotTouchFiles(t *testing.T) {
	for _, header := range []struct{ name, value string }{
		{"X-STRM-Cache-Only", "true"},
		{"X-STRM-Warm", "maintenance"},
		{"X-STRM-Analysis", "prepare"},
	} {
		t.Run(header.name, func(t *testing.T) {
			ref, frozen := frozenStatusCache(t)
			for attempt := 0; attempt < 2; attempt++ {
				request := httptest.NewRequest(http.MethodHead, ref.OriginPath, nil)
				request.Header.Set(header.name, header.value)
				writer := httptest.NewRecorder()
				if !handleCacheControl(writer, request, ref, true) || writer.Code != http.StatusOK {
					t.Fatalf("status handling changed: %d", writer.Code)
				}
				for name, want := range map[string]string{
					"Accept-Ranges": "bytes", "Content-Type": "video/test", "Content-Length": "12",
					"ETag":         `"` + ref.Hash + "-" + ref.Index + `"`,
					"X-STRM-Cache": "prefix", "X-STRM-Prefix-Bytes": "4",
					"X-STRM-Hot-Bytes": "4", "X-STRM-Tail-Bytes": "4", "X-STRM-Metadata-Ready": "true",
				} {
					if got := writer.Header().Get(name); got != want {
						t.Errorf("%s: got %q, want %q", name, got, want)
					}
				}
				assertFrozenStatusTimes(t, frozen)
			}
			if len(maintenanceQueue) != 0 {
				t.Fatal("ready status unexpectedly queued maintenance")
			}
		})
	}
}

func TestMaintenanceStatusQueuesMissingTailWithoutTouch(t *testing.T) {
	ref, frozen := frozenStatusCache(t)
	if err := os.Remove(tailPath(ref)); err != nil {
		t.Fatal(err)
	}
	delete(frozen, tailPath(ref))
	request := httptest.NewRequest(http.MethodHead, ref.OriginPath, nil)
	request.Header.Set("X-STRM-Cache-Only", "true")
	writer := httptest.NewRecorder()
	handleCacheControl(writer, request, ref, true)
	if writer.Code != http.StatusOK || writer.Header().Get("X-STRM-Metadata-Ready") != "false" ||
		writer.Header().Get("X-STRM-Tail-Bytes") != "0" || writer.Header().Get("X-STRM-Hot-Bytes") != "4" {
		t.Fatalf("missing tail readiness changed: %d %v", writer.Code, writer.Header())
	}
	assertFrozenStatusTimes(t, frozen)
	request.Header.Del("X-STRM-Cache-Only")
	request.Header.Set("X-STRM-Warm", "maintenance")
	for i := 0; i < 2; i++ {
		writer = httptest.NewRecorder()
		handleCacheControl(writer, request, ref, true)
		if writer.Code != http.StatusAccepted || writer.Header().Get("X-STRM-Warm") != "queued" {
			t.Fatalf("maintenance queuing changed: %d %v", writer.Code, writer.Header())
		}
		assertFrozenStatusTimes(t, frozen)
	}
	if len(maintenanceQueue) != 1 {
		t.Fatalf("maintenance was not deduplicated: %d", len(maintenanceQueue))
	}
}

func TestForegroundCacheAccessStillTouchesFiles(t *testing.T) {
	ref, frozen := frozenStatusCache(t)
	file, meta, err := loadCache(ref)
	if err != nil {
		t.Fatal(err)
	}
	defer file.Close()
	for _, test := range []struct{ rangeHeader, body string }{
		{"bytes=0-7", "01234567"},
		{"bytes=8-11", "89ab"},
	} {
		request := httptest.NewRequest(http.MethodGet, ref.OriginPath, nil)
		request.Header.Set("Range", test.rangeHeader)
		writer := httptest.NewRecorder()
		if !serveCachedRange(writer, request, ref, file, meta) ||
			writer.Code != http.StatusPartialContent || writer.Body.String() != test.body {
			t.Fatalf("cached viewer GET changed: %d %q", writer.Code, writer.Body.String())
		}
	}
	for path, old := range frozen {
		info, err := os.Stat(path)
		if err != nil {
			t.Fatal(err)
		}
		if !info.ModTime().After(old) {
			t.Errorf("normal cache access no longer touches %s", path)
		}
	}
}
