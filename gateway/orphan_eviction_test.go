package main

import (
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"testing"
	"time"
)

var pinsResponse = fmt.Sprintf(`{"hashes":["%040x","%064x"]}`, 9, 3)

func orphanFixture(t *testing.T, reserve string) (func(int, string), func(int, string) bool) {
	t.Helper()
	pins := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, _ *http.Request) {
		if pinsResponse == "" {
			http.Error(writer, "down", http.StatusServiceUnavailable)
			return
		}
		fmt.Fprint(writer, pinsResponse)
	}))
	oldRoot, oldCache, oldHot, oldQueue, oldPins := strmRoot, cacheDir, hotCacheDir, maintenanceQueue, strmbridgePinsURL
	strmRoot, cacheDir, hotCacheDir, maintenanceQueue = t.TempDir(), t.TempDir(), t.TempDir(), make(chan mediaRef, 32)
	strmbridgePinsURL = pins.URL
	t.Setenv("MAINTENANCE_MIN_FREE_BYTES", reserve)
	t.Cleanup(func() {
		pins.Close()
		for i := 1; i <= 16; i++ {
			maintenanceQueued.Delete(fmt.Sprintf("%040x-1", i))
		}
		strmRoot, cacheDir, hotCacheDir, maintenanceQueue, strmbridgePinsURL = oldRoot, oldCache, oldHot, oldQueue, oldPins
	})
	for _, category := range []string{"TV", "Movies", "Anime", "_staging"} {
		if err := os.Mkdir(filepath.Join(strmRoot, category), 0750); err != nil {
			t.Fatal(err)
		}
	}
	cached := func(i int, age string) {
		duration, _ := time.ParseDuration(age)
		stamp := time.Now().Add(-duration)
		key := fmt.Sprintf("%040x-1", i)
		for _, path := range []string{
			filepath.Join(cacheDir, key+".bin"), filepath.Join(cacheDir, key+".json"),
			filepath.Join(cacheDir, key+".tail"), filepath.Join(hotCacheDir, key+".hot"),
		} {
			if err := os.WriteFile(path, []byte("x"), 0600); err != nil {
				t.Fatal(err)
			}
			if err := os.Chtimes(path, stamp, stamp); err != nil {
				t.Fatal(err)
			}
		}
	}
	exists := func(i int, suffix string) bool {
		dir := cacheDir
		if suffix == ".hot" {
			dir = hotCacheDir
		}
		_, err := os.Stat(filepath.Join(dir, fmt.Sprintf("%040x-1", i)+suffix))
		return err == nil
	}
	return cached, exists
}

func writeSTRM(t *testing.T, category string, i int) {
	t.Helper()
	text := fmt.Sprintf("http://localhost:8090/stream/video.mkv?link=%040x&index=1\n", i)
	if err := os.WriteFile(filepath.Join(strmRoot, category, fmt.Sprintf("%d.strm", i)), []byte(text), 0600); err != nil {
		t.Fatal(err)
	}
}

func TestOrphanCacheEvictsOnlyIdleUnreferencedEntries(t *testing.T) {
	cached, exists := orphanFixture(t, "1")
	writeSTRM(t, "TV", 1)
	writeSTRM(t, "_staging", 2)
	for i := 1; i <= 6; i++ {
		age := "1000h"
		if i == 4 {
			age = "100h"
		}
		cached(i, age)
	}
	// A recent hit on any one file keeps the whole entry.
	recent := filepath.Join(cacheDir, fmt.Sprintf("%040x-1", 5)+".tail")
	if err := os.Chtimes(recent, time.Now(), time.Now()); err != nil {
		t.Fatal(err)
	}
	warming.Store(fmt.Sprintf("%040x-1", 6), make(chan struct{}))
	defer warming.Delete(fmt.Sprintf("%040x-1", 6))
	cached(7, "1000h")
	_ = os.Remove(filepath.Join(cacheDir, fmt.Sprintf("%040x-1", 7)+".json"))
	cached(9, "1000h") // strmbridge-owned candidate, polled without touching

	scanSTRMs()

	for _, i := range []int{1, 2, 4, 5, 6, 9} {
		for _, suffix := range []string{".bin", ".json", ".tail", ".hot"} {
			if !exists(i, suffix) {
				t.Fatalf("entry %d lost %s", i, suffix)
			}
		}
	}
	for _, i := range []int{3, 7} {
		for _, suffix := range []string{".bin", ".json", ".tail", ".hot"} {
			if exists(i, suffix) {
				t.Fatalf("idle orphan %d kept %s", i, suffix)
			}
		}
	}
}

func TestOrphanCacheEvictionFailsClosedOnIncompleteScan(t *testing.T) {
	cached, exists := orphanFixture(t, "1")
	writeSTRM(t, "TV", 1)
	cached(3, "1000h")
	if err := os.Remove(filepath.Join(strmRoot, "_staging")); err != nil {
		t.Fatal(err)
	}
	scanSTRMs()
	if !exists(3, ".bin") || !exists(3, ".json") {
		t.Fatal("eviction ran after an incomplete STRM scan")
	}
}

func TestOrphanCacheEvictionFailsClosedWithoutStrmbridgePins(t *testing.T) {
	for _, response := range []string{"", `{"hashes":[]}`, `{"hashes":["nothex"]}`, `not json`} {
		old := pinsResponse
		pinsResponse = response
		cached, exists := orphanFixture(t, "1")
		writeSTRM(t, "TV", 1)
		cached(3, "1000h")
		scanSTRMs()
		pinsResponse = old
		if !exists(3, ".bin") || !exists(3, ".json") {
			t.Fatalf("eviction ran with pin response %q", response)
		}
	}
}

func TestOrphanCacheUsesShorterTTLUnderDiskPressureAndBeforeSpacePause(t *testing.T) {
	cached, exists := orphanFixture(t, fmt.Sprint(int64(1)<<62))
	writeSTRM(t, "TV", 1)
	cached(3, "200h")
	cached(4, "100h")
	scanSTRMs()
	if exists(3, ".bin") {
		t.Fatal("pressure eviction kept an orphan idle beyond the pressure TTL")
	}
	if !exists(4, ".bin") {
		t.Fatal("pressure eviction removed an orphan inside the pressure TTL")
	}
	if len(maintenanceQueue) != 0 {
		t.Fatal("prewarm ignored the free-space reserve")
	}
}

func TestNewInstallCleansUpBeforeAnythingIsPublished(t *testing.T) {
	cached, exists := orphanFixture(t, "1")
	oldFolders, oldEmpty := libraryFolders, cleanEmptyLibrary
	t.Cleanup(func() { libraryFolders, cleanEmptyLibrary = oldFolders, oldEmpty })
	if err := os.Remove(filepath.Join(strmRoot, "Anime")); err != nil {
		t.Fatal(err)
	}
	cached(1, "2000h")
	cached(9, "2000h")

	libraryFolders = []string{"TV", "Movies", "_staging"}
	scanSTRMs()
	if !exists(1, ".bin") {
		t.Fatal("an empty library was cleaned without being allowed to")
	}
	cleanEmptyLibrary = true
	scanSTRMs()
	if exists(1, ".bin") || !exists(9, ".bin") {
		t.Fatal("expected only the unpinned entry to be removed")
	}
	cached(1, "2000h")
	libraryFolders = append(libraryFolders, "Anime")
	scanSTRMs()
	if !exists(1, ".bin") {
		t.Fatal("a missing library folder must stop the clean-up")
	}
}
