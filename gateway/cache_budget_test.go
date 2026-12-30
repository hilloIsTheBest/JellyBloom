package main

import (
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"testing"
	"time"
)

func budgetFixture(t *testing.T) func(i int, meta cacheMeta, idle time.Duration) publishedStart {
	t.Helper()
	oldCache, oldHot, oldPrefix, oldSmall, oldTail := cacheDir, hotCacheDir, prefixBytes, smallPrefixBytes, tailBytes
	oldDivisor, oldMin, oldBatch, oldStarts := prefixDivisor, scaledPrefixMin, prefixTrimBatch, startsCacheMax
	oldTTL, oldFinished, oldHotMax := hotTTL, hotFinishedTTL, hotCacheMax
	t.Cleanup(func() {
		cacheDir, hotCacheDir, prefixBytes, smallPrefixBytes, tailBytes = oldCache, oldHot, oldPrefix, oldSmall, oldTail
		prefixDivisor, scaledPrefixMin, prefixTrimBatch, startsCacheMax = oldDivisor, oldMin, oldBatch, oldStarts
		hotTTL, hotFinishedTTL, hotCacheMax = oldTTL, oldFinished, oldHotMax
	})
	cacheDir, hotCacheDir = t.TempDir(), t.TempDir()
	prefixBytes, smallPrefixBytes, tailBytes = 64, 64, 2
	prefixDivisor, scaledPrefixMin, prefixTrimBatch = 20, 4, 10
	return func(i int, meta cacheMeta, idle time.Duration) publishedStart {
		ref := mediaRef{Hash: fmt.Sprintf("%040x", i), Index: "1", OriginPath: "/stream/x"}
		data, metaPath := cachePaths(ref)
		raw, _ := json.Marshal(meta)
		stamp := time.Now().Add(-idle)
		files := map[string][]byte{data: make([]byte, meta.Size), metaPath: raw, tailPath(ref): make([]byte, meta.TailSize)}
		if meta.HotSize > 0 {
			files[hotPath(ref)] = make([]byte, meta.HotSize)
		}
		for path, body := range files {
			if err := os.WriteFile(path, body, 0o600); err != nil {
				t.Fatal(err)
			}
			if err := os.Chtimes(path, stamp, stamp); err != nil {
				t.Fatal(err)
			}
		}
		file, loaded, err := loadCacheWithTouch(ref, false)
		if err != nil {
			t.Fatal(err)
		}
		defer file.Close()
		return newPublishedStart(fmt.Sprintf("Show - S01E%02d.strm", i), ref, loaded, file)
	}
}

func TestScaledPrefixOnlyShortensAndKeepsRetainedBytes(t *testing.T) {
	budgetFixture(t)
	for _, test := range []struct{ total, existing, want int64 }{
		{200, 0, 10}, {40, 0, 4}, {3, 0, 3}, {200, 30, 30}, {5000, 0, 64},
	} {
		if got := prefixTarget(test.total, test.existing); got != test.want {
			t.Fatalf("prefixTarget(%d, %d) = %d, want %d", test.total, test.existing, got, test.want)
		}
	}
}

func TestTrimShortensOnlyIdleStartsAndLeavesThemServable(t *testing.T) {
	add := budgetFixture(t)
	idle := add(1, cacheMeta{Total: 200, Size: 50, TailSize: 2}, 48*time.Hour)
	recent := add(2, cacheMeta{Total: 200, Size: 50, TailSize: 2}, time.Hour)
	hot := add(3, cacheMeta{Total: 200, Size: 50, TailSize: 2, HotSize: 20}, 48*time.Hour)
	noTail := add(4, cacheMeta{Total: 200, Size: 50}, 48*time.Hour)
	whole := add(5, cacheMeta{Total: 50, Size: 50}, 48*time.Hour)
	trimPrefixes([]publishedStart{idle, recent, hot, noTail, whole})
	for _, test := range []struct {
		start publishedStart
		want  int64
	}{{idle, 10}, {recent, 50}, {hot, 50}, {noTail, 10}, {whole, 50}} {
		file, meta, err := loadCacheWithTouch(test.start.ref, false)
		if err != nil {
			t.Fatal(err)
		}
		info, _ := file.Stat()
		file.Close()
		if meta.Size != test.want || !info.ModTime().Equal(test.start.modTime) {
			t.Fatalf("%s: size %d want %d, idle time changed %t", test.start.ref.Hash, meta.Size, test.want,
				!info.ModTime().Equal(test.start.modTime))
		}
	}
}

func TestStartsBudgetDropsLongestUnusedLaterEpisodesFirst(t *testing.T) {
	add := budgetFixture(t)
	meta := cacheMeta{Total: 200, Size: 10, TailSize: 2}
	starts := []publishedStart{
		add(1, meta, 900*time.Hour), add(3, meta, 200*time.Hour), add(4, meta, 300*time.Hour), add(5, meta, time.Hour),
	}
	refs := []mediaRef{starts[0].ref, starts[1].ref, starts[2].ref, starts[3].ref}
	startsCacheMax = 36
	if limitStarts(starts) {
		t.Fatal("a full budget accepted new starts")
	}
	for i, want := range []bool{true, true, false, true} {
		if _, err := cachedStatus(refs[i]); (err == nil) != want {
			t.Fatalf("start %d kept=%t, want %t", i, err == nil, want)
		}
	}
	startsCacheMax = 100
	if !limitStarts(starts[:1]) {
		t.Fatal("room in the budget was refused")
	}
}

func TestHotEvictionUsesAgeAndFinishedViewing(t *testing.T) {
	add := budgetFixture(t)
	hotCacheMax, hotTTL, hotFinishedTTL = 1<<40, 14*24*time.Hour, 3*24*time.Hour
	day := 24 * time.Hour
	meta := cacheMeta{Total: 200, Size: 10, TailSize: 2, HotSize: 20}
	finished := meta
	finished.Finished = true
	want := map[string]bool{
		add(1, meta, 5*day).ref.Hash:     true,
		add(2, finished, 5*day).ref.Hash: false,
		add(3, finished, 2*day).ref.Hash: true,
		add(4, meta, 15*day).ref.Hash:    false,
	}
	evictHot()
	for hash, kept := range want {
		current, err := cachedStatus(mediaRef{Hash: hash, Index: "1"})
		if err != nil {
			t.Fatal(err)
		}
		if (current.HotSize > 0) != kept {
			t.Fatalf("%s kept=%t, want %t", hash, current.HotSize > 0, kept)
		}
	}
}

func TestPlaybackIsFinishedOnlyAfterReadingThroughTheEnd(t *testing.T) {
	add := budgetFixture(t)
	for i, test := range []struct {
		header  string
		written int64
		want    bool
	}{
		{"", 185, true}, {"bytes=100-", 90, true}, {"", 60, false}, {"bytes=198-", 2, false}, {"bytes=0-", 2, false},
	} {
		start := add(i+1, cacheMeta{Total: 200, Size: 10, TailSize: 2, HotSize: 20}, time.Hour)
		notePlaybackEnd(start.ref, start.meta, test.header, test.written)
		if got, _ := cachedStatus(start.ref); got.Finished != test.want {
			t.Fatalf("%q after %d bytes: finished=%t", test.header, test.written, got.Finished)
		}
	}
}

func TestPlaybackWriterCountsAndStillFlushes(t *testing.T) {
	var written int64
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		playback := &playbackWriter{ResponseWriter: w}
		_, _ = playback.Write([]byte("ab"))
		if err := http.NewResponseController(playback).Flush(); err != nil {
			t.Error(err)
		}
		file, _ := os.CreateTemp(t.TempDir(), "x")
		_, _ = file.WriteString("cdefg")
		_, _ = file.Seek(0, io.SeekStart)
		_, _ = io.CopyN(playback, file, 3)
		file.Close()
		written = playback.written
	}))
	defer server.Close()
	response, err := http.Get(server.URL)
	if err != nil {
		t.Fatal(err)
	}
	body, _ := io.ReadAll(response.Body)
	response.Body.Close()
	if string(body) != "abcde" || written != 5 {
		t.Fatalf("body %q, counted %d", body, written)
	}
}

func TestPinnedKeysProtectOneFileOfATorrent(t *testing.T) {
	old := pinsResponse
	defer func() { pinsResponse = old }()
	pinsResponse = fmt.Sprintf(`{"hashes":[],"keys":["%040x-1","%040x-7"]}`, 3, 4)
	cached, exists := orphanFixture(t, "1")
	writeSTRM(t, "TV", 1)
	cached(3, "1000h")
	cached(4, "1000h")
	scanSTRMs()
	if !exists(3, ".bin") || exists(4, ".bin") {
		t.Fatal("pinned keys did not protect exactly the named file")
	}
}
