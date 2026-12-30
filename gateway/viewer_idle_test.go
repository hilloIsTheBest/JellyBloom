package main

import (
	"testing"
	"time"
)

func TestViewerIdleSecondsCountsOnlyAfterTheLastReadEnds(t *testing.T) {
	finish := beginForeground()
	if idle := viewerIdleSeconds(time.Now().Add(time.Hour)); idle != 0 {
		finish()
		t.Fatalf("idle = %d while a viewer is reading", idle)
	}
	finish()
	if idle := viewerIdleSeconds(time.Now().Add(121 * time.Second)); idle < 120 || idle > 122 {
		t.Fatalf("idle = %d two minutes after the last read", idle)
	}
	readAheadBusy.Store("viewer-idle", struct{}{})
	defer readAheadBusy.Delete("viewer-idle")
	if idle := viewerIdleSeconds(time.Now().Add(time.Hour)); idle != 0 {
		t.Fatalf("idle = %d while saving ahead for a viewer", idle)
	}
	workMu.Lock()
	foregroundQuietUntil = time.Time{}
	workMu.Unlock()
}
