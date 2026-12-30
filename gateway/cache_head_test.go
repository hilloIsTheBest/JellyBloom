package main

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"testing"
	"time"
)

type cacheHeadTransport func(*http.Request) (*http.Response, error)

func (f cacheHeadTransport) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }

type cacheHeadStalledBody struct {
	ctx     context.Context
	started chan struct{}
	sent    bool
}

func (b *cacheHeadStalledBody) Read(p []byte) (int, error) {
	if !b.sent {
		b.sent = true
		return copy(p, "ab"), nil
	}
	close(b.started)
	<-b.ctx.Done()
	return 0, b.ctx.Err()
}

func (*cacheHeadStalledBody) Close() error { return nil }

func TestCacheOnlyHEADDuringStalledOriginWarm(t *testing.T) {
	for _, tail := range []bool{false, true} {
		t.Run(fmt.Sprintf("tail=%t", tail), func(t *testing.T) {
			oldCache, oldUpstream, oldClient := cacheDir, upstreamURL, originClient
			oldPrefix, oldTail := prefixBytes, tailBytes
			cacheDir, upstreamURL = t.TempDir(), mustURL("http://offline.invalid")
			prefixBytes, tailBytes = 6, 4
			ref := mediaRef{Hash: "0123456789abcdef0123456789abcdef01234567", Index: "91"}
			ref.OriginPath = "/play/" + ref.Hash + "/" + ref.Index
			key := ref.Hash + "-" + ref.Index
			t.Cleanup(func() {
				cacheDir, upstreamURL, originClient = oldCache, oldUpstream, oldClient
				prefixBytes, tailBytes = oldPrefix, oldTail
				tailRetryAt.Delete(key)
			})
			dataPath, metaPath := cachePaths(ref)
			if tail {
				if err := os.WriteFile(dataPath, []byte("012345"), 0o640); err != nil {
					t.Fatal(err)
				}
				raw, err := json.Marshal(cacheMeta{
					Size: 6, Total: 10, OriginPath: ref.OriginPath,
					OriginGeneration: originGeneration(ref),
				})
				if err != nil {
					t.Fatal(err)
				}
				if err := os.WriteFile(metaPath, raw, 0o640); err != nil {
					t.Fatal(err)
				}
			}
			started := make(chan struct{})
			originClient = &http.Client{Transport: cacheHeadTransport(func(r *http.Request) (*http.Response, error) {
				rangeValue, length := "bytes 0-5/10", int64(6)
				if tail {
					rangeValue, length = "bytes 6-9/10", 4
				}
				return &http.Response{
					StatusCode: http.StatusPartialContent,
					Header:     http.Header{"Content-Range": {rangeValue}}, ContentLength: length,
					Body: &cacheHeadStalledBody{ctx: r.Context(), started: started},
				}, nil
			})}
			ctx, cancel := context.WithCancel(context.Background())
			done := make(chan struct{})
			go func() {
				defer close(done)
				warmContext(ctx, ref)
			}()
			defer func() {
				cancel()
				select {
				case <-done:
				case <-time.After(time.Second):
					t.Error("stalled warm failed to cancel")
				}
			}()
			select {
			case <-started:
			case <-time.After(time.Second):
				t.Fatal("origin did not stall after writing partial bytes")
			}
			if _, exists := warming.Load(key); !exists {
				t.Fatal("test did not hold the per-key warming guard")
			}
			partialPath := dataPath + ".part"
			if tail {
				partialPath = tailPath(ref) + ".tmp"
			}
			if info, err := os.Stat(partialPath); err != nil || info.Size() != 2 {
				t.Fatalf("expected two written partial bytes, got %v %v", info, err)
			}
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				current, media := mediaReference(r.URL)
				if !handleCacheControl(w, r, current, media) {
					http.Error(w, "unexpected control fallthrough", http.StatusInternalServerError)
				}
			}))
			defer server.Close()
			client := &http.Client{Timeout: time.Second}
			// Hold the other cache writer lock as well: production cache-only HEAD
			// does not acquire either this lock or the per-key warming guard.
			metaMu.Lock()
			defer metaMu.Unlock()
			for _, index := range []string{ref.Index, "92"} {
				request, err := http.NewRequest(http.MethodHead, server.URL+"/play/"+ref.Hash+"/"+index, nil)
				if err != nil {
					t.Fatal(err)
				}
				request.Header.Set("X-STRM-Cache-Only", "true")
				before := time.Now()
				response, err := client.Do(request)
				if err != nil {
					t.Fatalf("cache-only HEAD blocked behind warm: %v", err)
				}
				response.Body.Close()
				want := http.StatusAccepted
				if tail && index == ref.Index {
					want = http.StatusOK
				}
				if response.StatusCode != want || response.Header.Get("X-STRM-Metadata-Ready") != "false" {
					t.Fatalf("incorrect status: %d %v", response.StatusCode, response.Header)
				}
				t.Logf("index=%s status=%d elapsed=%s while origin stalled", index, response.StatusCode, time.Since(before))
			}
			select {
			case <-done:
				t.Fatal("HEAD only returned after origin warm ended")
			default:
			}
		})
	}
}
