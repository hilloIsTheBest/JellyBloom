package main

import (
	"fmt"
	"os"
	"path/filepath"
	"testing"
)

func TestPublishedPrewarmIsBoundedRotatingAndExcludesStaging(t *testing.T) {
	oldRoot, oldCache, oldQueue, oldCursor := strmRoot, cacheDir, maintenanceQueue, libraryScanCursor
	strmRoot, cacheDir, maintenanceQueue, libraryScanCursor = t.TempDir(), t.TempDir(), make(chan mediaRef, 32), 0
	t.Setenv("MAINTENANCE_MIN_FREE_BYTES", "1")
	defer func() {
		for i := 1; i <= 8; i++ {
			maintenanceQueued.Delete(fmt.Sprintf("%040x-1", i))
		}
		strmRoot, cacheDir, maintenanceQueue, libraryScanCursor = oldRoot, oldCache, oldQueue, oldCursor
	}()
	for _, category := range []string{"TV", "Movies", "Anime", "_staging"} {
		if err := os.Mkdir(filepath.Join(strmRoot, category), 0750); err != nil {
			t.Fatal(err)
		}
	}
	for i := 1; i <= 8; i++ {
		category := "TV"
		if i == 8 {
			category = "_staging"
		}
		text := fmt.Sprintf("http://localhost:8090/stream/video.mkv?link=%040x&index=1\n", i)
		if err := os.WriteFile(filepath.Join(strmRoot, category, fmt.Sprintf("%d.strm", i)), []byte(text), 0600); err != nil {
			t.Fatal(err)
		}
	}
	if err := os.Symlink(filepath.Join(strmRoot, "_staging", "8.strm"), filepath.Join(strmRoot, "TV", "linked.strm")); err != nil {
		t.Fatal(err)
	}
	scanSTRMs()
	if len(maintenanceQueue) != 4 {
		t.Fatalf("first scan queued %d items, want four", len(maintenanceQueue))
	}
	seen := map[string]bool{}
	for len(maintenanceQueue) > 0 {
		ref := <-maintenanceQueue
		seen[ref.Hash] = true
		maintenanceQueued.Delete(ref.Hash + "-" + ref.Index)
	}
	scanSTRMs()
	for len(maintenanceQueue) > 0 {
		ref := <-maintenanceQueue
		seen[ref.Hash] = true
	}
	if len(seen) != 7 || seen[fmt.Sprintf("%040x", 8)] {
		t.Fatalf("scan did not rotate across published-only items: %v", seen)
	}
}

func TestMaintenanceSpaceGuardFailsClosed(t *testing.T) {
	oldCache := cacheDir
	defer func() { cacheDir = oldCache }()
	cacheDir = filepath.Join(t.TempDir(), "absent")
	if maintenanceSpaceAvailable() {
		t.Fatal("missing cache filesystem passed space guard")
	}
	cacheDir = t.TempDir()
	t.Setenv("MAINTENANCE_MIN_FREE_BYTES", "9223372036854775807")
	if maintenanceSpaceAvailable() {
		t.Fatal("insufficient space passed reserve guard")
	}
}

func TestMaintenanceSubmissionFullQueueReleasesOwnership(t *testing.T) {
	old := maintenanceQueue
	maintenanceQueue = make(chan mediaRef, 1)
	defer func() { maintenanceQueue = old }()
	maintenanceQueue <- mediaRef{Hash: "occupied", Index: "1"}
	ref := mediaRef{Hash: "rejected", Index: "1"}
	if enqueueMaintenance(ref) {
		t.Fatal("full queue accepted work")
	}
	if _, exists := maintenanceQueued.Load("rejected-1"); exists {
		t.Fatal("failed submission kept duplicate ownership")
	}
}
