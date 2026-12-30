package main

import (
	"io"
	"log"
	"net/http"
	"os"
	"path/filepath"
	"regexp"
	"sort"
	"time"
)

// All limits are off when zero, which keeps the earlier behaviour.
var (
	prefixDivisor   = optionalInt64("PREFIX_DIVISOR")
	scaledPrefixMin = envInt64("SCALED_PREFIX_MIN_BYTES", 24*1024*1024)
	prefixTrimBatch = int(optionalInt64("PREFIX_TRIM_BATCH"))
	prefixTrimIdle  = envDuration("PREFIX_TRIM_IDLE", 24*time.Hour)
	startsCacheMax  = optionalInt64("STARTS_CACHE_MAX_BYTES")
	cacheTotalMax   = optionalInt64("CACHE_TOTAL_MAX_BYTES")
	hotTTL          = optionalDuration("HOT_CACHE_TTL")
	hotFinishedTTL  = optionalDuration("HOT_CACHE_FINISHED_TTL")

	firstEpisodes = regexp.MustCompile(`(?i)\bS\d+E0*[12]\b`)
)

func optionalInt64(name string) int64 {
	if os.Getenv(name) == "" {
		return 0
	}
	return envInt64(name, 0)
}

func optionalDuration(name string) time.Duration {
	if os.Getenv(name) == "" {
		return 0
	}
	return envDuration(name, 0)
}

type publishedStart struct {
	ref     mediaRef
	meta    cacheMeta
	first   bool
	modTime time.Time
}

func newPublishedStart(path string, ref mediaRef, meta cacheMeta, file *os.File) publishedStart {
	start := publishedStart{ref: ref, meta: meta, first: firstEpisodes.MatchString(filepath.Base(path))}
	if info, err := file.Stat(); err == nil {
		start.modTime = info.ModTime()
	}
	return start
}

// updateIdleMeta edits metadata without making an idle entry look used.
func updateIdleMeta(ref mediaRef, mutate func(*cacheMeta)) error {
	_, metaPath := cachePaths(ref)
	info, statErr := os.Stat(metaPath)
	if err := updateMeta(ref, mutate); err != nil {
		return err
	}
	if statErr == nil {
		_ = os.Chtimes(metaPath, info.ModTime(), info.ModTime())
	}
	return nil
}

// trimPrefixes shortens library starts saved under an older, longer target.
// Hot continuations begin where the prefix ends, so entries with one are kept, as
// are whole files: without a saved tail they would stop being complete.
func trimPrefixes(starts []publishedStart) {
	trimmed, freed := 0, int64(0)
	for i := range starts {
		if trimmed >= prefixTrimBatch {
			break
		}
		start := &starts[i]
		target := prefixTarget(start.meta.Total, 0)
		key := start.ref.Hash + "-" + start.ref.Index
		if start.meta.HotSize > 0 || start.meta.Size >= start.meta.Total || start.meta.Size <= target+target/8 ||
			time.Since(start.modTime) < prefixTrimIdle || cacheKeyInFlight(key) {
			continue
		}
		dataPath, _ := cachePaths(start.ref)
		info, err := os.Stat(dataPath)
		if err != nil || !info.ModTime().Equal(start.modTime) {
			continue
		}
		changed := false
		if err := updateIdleMeta(start.ref, func(current *cacheMeta) {
			if current.HotSize == 0 && current.Size == start.meta.Size {
				current.Size, changed = target, true
			}
		}); err != nil || !changed {
			continue
		}
		if err := os.Truncate(dataPath, target); err != nil {
			log.Printf("prefix trim failed for %s: %v", key, err)
			_ = updateIdleMeta(start.ref, func(current *cacheMeta) { current.Size = start.meta.Size })
			continue
		}
		_ = os.Chtimes(dataPath, start.modTime, start.modTime)
		freed += start.meta.Size - target
		start.meta.Size = target
		trimmed++
	}
	if trimmed > 0 {
		log.Printf("trimmed %d library starts, freed %d bytes", trimmed, freed)
	}
}

// limitStarts keeps library starts inside their budget, giving up the longest
// unused later episodes first. It reports whether new starts still fit; the gap
// between the two thresholds stops removed starts from being fetched again.
func limitStarts(starts []publishedStart) bool {
	if startsCacheMax <= 0 {
		return true
	}
	var total int64
	for _, start := range starts {
		total += start.meta.Size + start.meta.TailSize
	}
	if total <= startsCacheMax {
		return total < startsCacheMax/10*9
	}
	sort.SliceStable(starts, func(i, j int) bool {
		if starts[i].first != starts[j].first {
			return !starts[i].first
		}
		return starts[i].modTime.Before(starts[j].modTime)
	})
	removed := 0
	for _, start := range starts {
		if total <= startsCacheMax || removed >= orphanEvictionBatch {
			break
		}
		key := start.ref.Hash + "-" + start.ref.Index
		if start.meta.HotSize > 0 || time.Since(start.modTime) < prefixTrimIdle || cacheKeyInFlight(key) {
			continue
		}
		dataPath, metaPath := cachePaths(start.ref)
		if err := os.Remove(metaPath); err != nil {
			continue
		}
		_ = os.Remove(dataPath)
		_ = os.Remove(tailPath(start.ref))
		total -= start.meta.Size + start.meta.TailSize
		removed++
	}
	log.Printf("starts over budget: removed %d, %d bytes kept", removed, total)
	return false
}

// hotExpired reports whether a saved episode has outlived its use.
func hotExpired(ref mediaRef, modTime time.Time) bool {
	idle := time.Since(modTime)
	if hotTTL > 0 && idle > hotTTL {
		return true
	}
	if hotFinishedTTL <= 0 || idle <= hotFinishedTTL {
		return false
	}
	file, meta, err := loadCacheWithTouch(ref, false)
	if err != nil {
		return false
	}
	file.Close()
	return meta.Finished
}

// playbackWriter counts delivered bytes while leaving sendfile available.
type playbackWriter struct {
	http.ResponseWriter
	written int64
}

func (w *playbackWriter) Write(data []byte) (int, error) {
	n, err := w.ResponseWriter.Write(data)
	w.written += int64(n)
	return n, err
}

func (w *playbackWriter) ReadFrom(source io.Reader) (int64, error) {
	n, err := io.Copy(w.ResponseWriter, source)
	w.written += n
	return n, err
}

func (w *playbackWriter) Unwrap() http.ResponseWriter { return w.ResponseWriter }

// notePlaybackEnd marks a file finished once a reader has moved through its
// last tenth. Reads of the saved tail alone are container metadata, not viewing.
func notePlaybackEnd(ref mediaRef, meta cacheMeta, rangeHeader string, written int64) {
	start := int64(0)
	if rangeHeader != "" {
		parsed, _, ok := parseRange(rangeHeader, meta.Total)
		if !ok {
			return
		}
		start = parsed
	}
	if meta.Finished || meta.HotSize <= 0 || start >= meta.Total-max(meta.TailSize, tailBytes) ||
		start+written < meta.Total/10*9 {
		return
	}
	if err := updateMeta(ref, func(current *cacheMeta) { current.Finished = true }); err != nil {
		log.Printf("finished mark failed for %s-%s: %v", ref.Hash, ref.Index, err)
	}
}
