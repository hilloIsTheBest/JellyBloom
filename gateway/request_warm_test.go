package main

import (
	"fmt"
	"net/http"
	"net/http/httptest"
	"testing"
)

func isolateRequestWarms(t *testing.T) {
	t.Helper()
	oldRepairs, oldRequests, oldLater := maintenanceQueue, requestWarmQueue, laterWarmQueue
	laterWarmQueue = make(chan mediaRef, 4)
	maintenanceQueue, requestWarmQueue = make(chan mediaRef, 24), make(chan mediaRef, 8)
	t.Cleanup(func() {
		for len(maintenanceQueue) > 0 {
			releaseMaintenance(<-maintenanceQueue)
		}
		for len(requestWarmQueue) > 0 {
			releaseMaintenance(<-requestWarmQueue)
		}
		for len(laterWarmQueue) > 0 {
			releaseMaintenance(<-laterWarmQueue)
		}
		maintenanceQueue, requestWarmQueue, laterWarmQueue = oldRepairs, oldRequests, oldLater
	})
}

func TestRequestWarmsReserveCapacityAndResumeWithoutLosingSlot(t *testing.T) {
	isolateRequestWarms(t)
	for i := 0; i < 24; i++ {
		if !enqueueMaintenance(mediaRef{Hash: fmt.Sprintf("repair-%d", i), Index: "1"}) {
			t.Fatal("repair capacity unexpectedly reduced")
		}
	}
	if enqueueMaintenance(mediaRef{Hash: "repair-overflow", Index: "1"}) {
		t.Fatal("repair consumed reserved request capacity")
	}
	for i := 0; i < 8; i++ {
		if !enqueueRequestWarm(mediaRef{Hash: fmt.Sprintf("request-%d", i), Index: "1"}) {
			t.Fatal("full repair backlog blocked an explicit request")
		}
	}
	streak := warmStreak{}
	active, ok := nextMaintenance(&streak)
	if !ok || active.Hash != "request-0" {
		t.Fatal("old repair backlog ran ahead of the user request")
	}
	defer releaseMaintenance(active)
	if enqueueRequestWarm(mediaRef{Hash: "overflow", Index: "1"}) {
		t.Fatal("new request stole the active partial transfer's reserved slot")
	}
	if !requeueMaintenance(active) {
		t.Fatal("partial requested file lost its continuation to new arrivals")
	}
	if len(maintenanceQueue)+len(requestWarmQueue) != 32 {
		t.Fatal("combined queue size changed")
	}
}

func TestRequestAndRepairSlicesAreWeightedAndNeitherStarves(t *testing.T) {
	isolateRequestWarms(t)
	for i := 0; i < 6; i++ {
		enqueueRequestWarm(mediaRef{Hash: fmt.Sprintf("request-%d", i), Index: "1"})
	}
	for i := 0; i < 2; i++ {
		enqueueMaintenance(mediaRef{Hash: fmt.Sprintf("repair-%d", i), Index: "1"})
	}
	streak := warmStreak{}
	want := []string{"request-0", "request-1", "request-2", "repair-0",
		"request-3", "request-4", "request-5", "repair-1"}
	for _, expected := range want {
		ref, ok := nextMaintenance(&streak)
		if !ok || ref.Hash != expected {
			t.Fatalf("got %s, expected %s", ref.Hash, expected)
		}
		releaseMaintenance(ref)
	}
}

func TestExistingRepairPromotesWithoutDuplicateTransfer(t *testing.T) {
	isolateRequestWarms(t)
	ref := mediaRef{Hash: "promote", Index: "1"}
	enqueueMaintenance(ref)
	if !enqueueRequestWarm(ref) || !enqueueRequestWarm(ref) {
		t.Fatal("could not promote existing repair")
	}
	if len(maintenanceQueue) != 1 || len(requestWarmQueue) != 0 {
		t.Fatal("promotion duplicated a transfer")
	}
	streak := warmStreak{}
	selected, _ := nextMaintenance(&streak)
	if !requeueMaintenance(selected) || len(requestWarmQueue) != 1 {
		t.Fatal("promoted continuation returned to the repair backlog")
	}
}

func TestMaintenanceRequestHeaderUsesReservedLane(t *testing.T) {
	isolateRequestWarms(t)
	oldCache, oldHot := cacheDir, hotCacheDir
	cacheDir, hotCacheDir = t.TempDir(), t.TempDir()
	defer func() { cacheDir, hotCacheDir = oldCache, oldHot }()
	ref := mediaRef{Hash: "0123456789abcdef0123456789abcdef01234567", Index: "61",
		OriginPath: "/stream/request"}
	r := httptest.NewRequest(http.MethodHead, ref.OriginPath, nil)
	r.Header.Set("X-STRM-Warm", "maintenance")
	r.Header.Set("X-STRM-Warm-Class", "request")
	w := httptest.NewRecorder()
	if !handleCacheControl(w, r, ref, true) || w.Code != http.StatusAccepted {
		t.Fatalf("request warm failed: %d", w.Code)
	}
	if len(requestWarmQueue) != 1 || len(maintenanceQueue) != 0 {
		t.Fatal("request header did not reach the reserved lane")
	}
}

func TestFarFromFinishedRequestsNeitherBlockNorStarve(t *testing.T) {
	isolateRequestWarms(t)
	for i := 0; i < 4; i++ {
		if !enqueueLaterWarm(mediaRef{Hash: fmt.Sprintf("later-%d", i), Index: "1"}) {
			t.Fatal("later lane smaller than expected")
		}
	}
	if enqueueLaterWarm(mediaRef{Hash: "later-overflow", Index: "1"}) {
		t.Fatal("later lane has no limit")
	}
	for i := 0; i < 6; i++ {
		if !enqueueRequestWarm(mediaRef{Hash: fmt.Sprintf("request-%d", i), Index: "1"}) {
			t.Fatal("a full later lane blocked a nearly finished request")
		}
	}
	enqueueMaintenance(mediaRef{Hash: "repair-0", Index: "1"})
	streak := warmStreak{}
	for step, expected := range []string{"request-0", "request-1", "request-2", "later-0",
		"request-3", "request-4", "request-5", "repair-0", "later-1", "later-2", "later-3"} {
		ref, _ := nextMaintenance(&streak)
		if ref.Hash != expected {
			t.Fatalf("got %s, expected %s", ref.Hash, expected)
		}
		if step == 3 && (!requeueMaintenance(ref) || len(laterWarmQueue) != 4) {
			t.Fatal("an unfinished later file left its lane")
		} else if step == 3 {
			// Drop the continuation again to keep the expected order short.
			for i := 0; i < 3; i++ {
				laterWarmQueue <- <-laterWarmQueue
			}
			<-laterWarmQueue
		}
		releaseMaintenance(ref)
	}
}
