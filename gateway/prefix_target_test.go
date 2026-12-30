package main

import (
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"testing"
	"time"
)

func TestSmallFilesFinishAtShorterPrefixAndKeepRetainedBytes(t *testing.T) {
	oldCache, oldClient, oldPrefix, oldTail := cacheDir, originClient, prefixBytes, tailBytes
	oldSmall, oldMax := smallPrefixBytes, smallPrefixMaxTotal
	t.Cleanup(func() {
		cacheDir, originClient, prefixBytes, tailBytes = oldCache, oldClient, oldPrefix, oldTail
		smallPrefixBytes, smallPrefixMaxTotal = oldSmall, oldMax
	})
	prefixBytes, tailBytes, smallPrefixBytes, smallPrefixMaxTotal = 8, 2, 4, 20
	for _, test := range []struct{ name, body, partial, prefix string }{
		{"fresh small file", "abcdefghijklmnopqrst", "", "abcd"},
		{"resumed small file", "abcdefghijklmnopqrst", "ab", "abcd"},
		{"exactly at the short target", "abcdefghijklmnopqrst", "abcd", "abcd"},
		{"already past the short target", "abcdefghijklmnopqrst", "abcdef", "abcdef"},
		{"large file keeps the long prefix", "abcdefghijklmnopqrstu", "abcdef", "abcdefgh"},
		{"file shorter than the short target", "abc", "", "abc"},
	} {
		t.Run(test.name, func(t *testing.T) {
			cacheDir = t.TempDir()
			originClient = &http.Client{Transport: cacheHeadTransport(func(r *http.Request) (*http.Response, error) {
				recorder := httptest.NewRecorder()
				http.ServeContent(recorder, r, "x.mkv", time.Time{}, strings.NewReader(test.body))
				return &http.Response{StatusCode: recorder.Code, Header: recorder.Header(),
					ContentLength: int64(recorder.Body.Len()), Body: io.NopCloser(strings.NewReader(recorder.Body.String()))}, nil
			})}
			ref := mediaRef{Hash: "0123456789abcdef0123456789abcdef01234567", Index: "31", OriginPath: "/stream/x"}
			data, _ := cachePaths(ref)
			if test.partial != "" {
				if err := os.WriteFile(data+".part", []byte(test.partial), 0o640); err != nil {
					t.Fatal(err)
				}
			}
			warm(ref)
			file, meta, err := loadCache(ref)
			if err != nil {
				t.Fatalf("prefix was not published: %v", err)
			}
			defer file.Close()
			got, _ := io.ReadAll(file)
			if string(got) != test.prefix || meta.Size != int64(len(test.prefix)) || meta.Total != int64(len(test.body)) {
				t.Fatalf("published %q with %+v, want %q", got, meta, test.prefix)
			}
		})
	}
}
