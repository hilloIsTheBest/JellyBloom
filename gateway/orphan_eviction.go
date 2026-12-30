package main

import (
	"encoding/json"
	"fmt"
	"log"
	"net/http"
	"os"
	"path/filepath"
	"regexp"
	"sort"
	"strings"
	"syscall"
	"time"
)

// Prefix/tail entries for torrents that no published or staged STRM references
// (retired candidates, replaced releases) otherwise accumulate forever and
// eventually pause all warming via the free-space reserve. Every cache hit
// refreshes an entry's mtime, so "idle" means no playback or warm probe used it.
var (
	orphanCacheTTL         = envDuration("ORPHAN_CACHE_TTL", 30*24*time.Hour)
	orphanCachePressureTTL = envDuration("ORPHAN_CACHE_PRESSURE_TTL", 7*24*time.Hour)
	orphanEvictionBatch    = int(envInt64("ORPHAN_CACHE_EVICTION_BATCH", 2000))
	// strmbridge also owns unpublished candidates, journals and warm leases
	// whose prefixes it polls without refreshing mtime; never evict those.
	strmbridgePinsURL = env("STRMBRIDGE_PINS_URL", "http://bridge:5002/cache-pins")
	pinsClient        = &http.Client{Timeout: 2 * time.Minute}
)

// v2 (64-hex) pins are valid but can never match a 40-hex cache key.
var pinnedHashPattern = regexp.MustCompile(`^(?:[0-9a-f]{40}|[0-9a-f]{64})$`)

func fetchStrmbridgePins() (map[string]struct{}, error) {
	response, err := pinsClient.Get(strmbridgePinsURL)
	if err != nil {
		return nil, err
	}
	defer response.Body.Close()
	if response.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("status %d", response.StatusCode)
	}
	var body struct {
		Hashes []string `json:"hashes"`
		// Single files, for owners that need only part of a torrent.
		Keys []string `json:"keys"`
	}
	if err := json.NewDecoder(response.Body).Decode(&body); err != nil {
		return nil, err
	}
	if len(body.Hashes)+len(body.Keys) == 0 {
		return nil, fmt.Errorf("empty pin set")
	}
	pins := make(map[string]struct{}, len(body.Hashes))
	for _, hash := range body.Hashes {
		hash = strings.ToLower(hash)
		if !pinnedHashPattern.MatchString(hash) {
			return nil, fmt.Errorf("invalid pinned hash %q", hash)
		}
		if len(hash) == 40 {
			pins[hash] = struct{}{}
		}
	}
	for _, key := range body.Keys {
		if !keyPattern.MatchString(key) {
			return nil, fmt.Errorf("invalid pinned key %q", key)
		}
		pins[strings.ToLower(key)] = struct{}{}
	}
	return pins, nil
}

var orphanCacheSuffixes = []string{".bin", ".json", ".tail", ".bin.part", ".tail.tmp", ".json.tmp"}

type orphanEntry struct {
	key    string
	paths  []string
	bytes  int64
	newest time.Time
}

func cacheKeyInFlight(key string) bool {
	for _, active := range []interface{ Load(any) (any, bool) }{
		&warming, &scheduled, &priorityQueued, &readAheadBusy, &maintenanceQueued,
		&requestWarmOwners, &laterWarmOwners, &readAheadActivity, &analysisUntil,
	} {
		if _, ok := active.Load(key); ok {
			return true
		}
	}
	return false
}

func cacheFreeBytes() (uint64, bool) {
	var stat syscall.Statfs_t
	if err := syscall.Statfs(cacheDir, &stat); err != nil || stat.Bsize <= 0 {
		return 0, false
	}
	return stat.Bavail * uint64(stat.Bsize), true
}

func cacheKeyFromName(name string, suffixes []string) (string, bool) {
	for _, suffix := range suffixes {
		if key, found := strings.CutSuffix(name, suffix); found && keyPattern.MatchString(key) {
			return key, true
		}
	}
	return "", false
}

func collectOrphanEntries(dir string, suffixes []string, entries map[string]*orphanEntry) bool {
	listing, err := os.ReadDir(dir)
	if err != nil {
		log.Printf("orphan cache eviction skipped: cannot list %s: %v", dir, err)
		return false
	}
	for _, item := range listing {
		if item.IsDir() {
			continue
		}
		key, ok := cacheKeyFromName(item.Name(), suffixes)
		if !ok {
			continue
		}
		info, err := item.Info()
		if err != nil {
			continue
		}
		entry := entries[key]
		if entry == nil {
			entry = &orphanEntry{key: key}
			entries[key] = entry
		}
		entry.paths = append(entry.paths, filepath.Join(dir, item.Name()))
		entry.bytes += info.Size()
		if info.ModTime().After(entry.newest) {
			entry.newest = info.ModTime()
		}
	}
	return true
}

// stillIdle re-reads every file just before deletion so a hit that landed after
// the directory listing keeps the entry.
func stillIdle(entry *orphanEntry, cutoff time.Time) bool {
	for _, path := range entry.paths {
		info, err := os.Stat(path)
		if err == nil && !info.ModTime().Before(cutoff) {
			return false
		}
	}
	return true
}

func evictOrphanCache(referenced map[string]struct{}) {
	ttl := orphanCacheTTL
	reserve := envInt64("MAINTENANCE_MIN_FREE_BYTES", 64*1024*1024*1024)
	if free, ok := cacheFreeBytes(); ok && reserve > 0 && free < 2*uint64(reserve) {
		ttl = orphanCachePressureTTL
	}
	if ttl <= 0 {
		return
	}
	entries := map[string]*orphanEntry{}
	if !collectOrphanEntries(cacheDir, orphanCacheSuffixes, entries) {
		return
	}
	if !collectOrphanEntries(hotCacheDir, []string{".hot"}, entries) {
		return
	}
	if cacheTotalMax > 0 {
		var total int64
		for _, entry := range entries {
			total += entry.bytes
		}
		if total > cacheTotalMax && orphanCachePressureTTL < ttl {
			ttl = orphanCachePressureTTL
		}
	}
	cutoff := time.Now().Add(-ttl)
	var candidates []*orphanEntry
	for key, entry := range entries {
		if _, kept := referenced[key]; kept || !entry.newest.Before(cutoff) {
			continue
		}
		candidates = append(candidates, entry)
	}
	if len(candidates) == 0 {
		return
	}
	pins, err := fetchStrmbridgePins()
	if err != nil {
		log.Printf("orphan cache eviction skipped: strmbridge pins unavailable: %v", err)
		return
	}
	unpinned := candidates[:0]
	for _, entry := range candidates {
		_, hashPinned := pins[strings.SplitN(entry.key, "-", 2)[0]]
		if _, keyPinned := pins[entry.key]; !hashPinned && !keyPinned {
			unpinned = append(unpinned, entry)
		}
	}
	candidates = unpinned
	sort.Slice(candidates, func(i, j int) bool { return candidates[i].newest.Before(candidates[j].newest) })
	removed, freed := 0, int64(0)
	for _, entry := range candidates {
		if removed >= orphanEvictionBatch {
			break
		}
		if cacheKeyInFlight(entry.key) || !stillIdle(entry, cutoff) {
			continue
		}
		// Metadata first: a concurrent loader then sees a clean miss, never a
		// metadata record pointing at a vanished prefix.
		sort.SliceStable(entry.paths, func(i, j int) bool {
			return strings.HasSuffix(entry.paths[i], ".json") && !strings.HasSuffix(entry.paths[j], ".json")
		})
		ok := true
		for _, path := range entry.paths {
			if err := os.Remove(path); err != nil && !os.IsNotExist(err) {
				log.Printf("orphan cache eviction failed for %s: %v", path, err)
				ok = false
				break
			}
		}
		if ok {
			removed++
			freed += entry.bytes
		}
	}
	if removed > 0 || len(candidates) > 0 {
		log.Printf("orphan cache eviction: removed %d of %d unreferenced entries idle >%s, freed %d bytes",
			removed, len(candidates), ttl, freed)
	}
}
