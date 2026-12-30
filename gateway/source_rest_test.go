package main

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

func TestSilentTorrentRestsLongerUntilItDelivers(t *testing.T) {
	rests := &sourceRests{entries: map[string]sourceRest{}}
	now := time.Unix(1000, 0)
	for index, want := range []time.Duration{3 * time.Minute, 10 * time.Minute, 30 * time.Minute, 30 * time.Minute} {
		rests.record("a", false, now)
		rests.record("a", false, now.Add(time.Second))
		rest, resting := rests.resting("a", now.Add(want-time.Second))
		if !resting || rest.Silences != index+1 {
			t.Fatalf("silence %d: resting=%t %+v", index+1, resting, rest)
		}
		now = now.Add(want)
		if _, resting := rests.resting("a", now); resting {
			t.Fatalf("silence %d still resting after %s", index+1, want)
		}
	}
	rests.record("a", false, now)
	rests.record("a", true, now)
	if _, resting := rests.resting("a", now); resting {
		t.Fatal("delivery did not end the rest")
	}
	rests.record("a", false, now)
	if rest, _ := rests.resting("a", now); rest.Silences != 1 {
		t.Fatalf("delivery kept old silences: %+v", rest)
	}
}

func TestWarmRequestForRestingTorrentIsNotQueued(t *testing.T) {
	ref := mediaRef{Hash: strings.Repeat("e", 40), Index: "7"}
	restingSources.record(ref.Hash, false, time.Now())
	defer restingSources.record(ref.Hash, true, time.Now())
	request := httptest.NewRequest(http.MethodHead, "/stream/x?link="+ref.Hash+"&index=7&play", nil)
	request.Header.Set("X-STRM-Warm", "maintenance")
	request.Header.Set("X-STRM-Warm-Class", "request")
	writer := httptest.NewRecorder()
	if !handleCacheControl(writer, request, ref, true) {
		t.Fatal("warm request not handled")
	}
	if writer.Code != http.StatusAccepted || writer.Header().Get("X-STRM-Warm") != "resting" ||
		writer.Header().Get("X-STRM-Source-Silences") != "1" || writer.Header().Get("Retry-After") == "" {
		t.Fatalf("response: %d %v", writer.Code, writer.Header())
	}
	if _, queued := maintenanceQueued.Load(ref.Hash + "-7"); queued {
		t.Fatal("resting torrent was queued")
	}
}
