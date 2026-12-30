package main

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"net/http"
	"net/http/httputil"
	"net/url"
	"os"
	"os/signal"
	"path/filepath"
	"regexp"
	"slices"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"
)

type cacheMeta struct {
	Total            int64  `json:"total"`
	Size             int64  `json:"size"`
	TailSize         int64  `json:"tailSize,omitempty"`
	HotSize          int64  `json:"hotSize,omitempty"`
	Finished         bool   `json:"finished,omitempty"`
	ContentType      string `json:"contentType"`
	OriginPath       string `json:"originPath"`
	OriginGeneration string `json:"originGeneration,omitempty"`
}

type readAheadActivityState struct {
	mu         sync.Mutex
	active     int
	graceUntil time.Time
	retired    bool
}

type mediaRef struct {
	Hash       string
	Index      string
	OriginPath string
}

type analysisLease struct {
	Until time.Time
	Token string
}

type callbackLifecycle struct {
	mu     sync.Mutex
	stop   chan struct{}
	closed bool
	wg     sync.WaitGroup
	hook   func(string)
	ctx    context.Context
	cancel context.CancelFunc
}

func newCallbackLifecycle() *callbackLifecycle {
	ctx, cancel := context.WithCancel(context.Background())
	return &callbackLifecycle{stop: make(chan struct{}), ctx: ctx, cancel: cancel}
}

func (l *callbackLifecycle) startWorkers(count int) {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.closed {
		return
	}
	for worker := 0; worker < count; worker++ {
		l.wg.Add(1)
		go func() {
			defer l.wg.Done()
			for {
				var ref mediaRef
				select {
				case <-l.stop:
					return
				case ref = <-readAheadQueue:
				default:
					select {
					case <-l.stop:
						return
					case ref = <-readAheadQueue:
					case ref = <-readAheadYieldQueue:
					}
				}
				readAheadWithLifecycle(ref, l)
			}
		}()
	}
}

func (l *callbackLifecycle) scheduleTimer(site string, after time.Duration, fn func()) bool {
	l.mu.Lock()
	if l.closed {
		l.mu.Unlock()
		return false
	}
	stop := l.stop
	hook := l.hook
	l.wg.Add(1)
	l.mu.Unlock()

	go func() {
		defer l.wg.Done()
		timer := time.NewTimer(after)
		defer func() {
			if !timer.Stop() {
				select {
				case <-timer.C:
				default:
				}
			}
		}()
		select {
		case <-timer.C:
			if !l.enter(site, hook, fn) {
				return
			}
		case <-stop:
			return
		}
	}()

	return true
}

func (l *callbackLifecycle) scheduleContext(site string, ctx context.Context, fn func()) bool {
	l.mu.Lock()
	if l.closed {
		l.mu.Unlock()
		return false
	}
	stop := l.stop
	hook := l.hook
	l.wg.Add(1)
	l.mu.Unlock()

	go func() {
		defer l.wg.Done()
		select {
		case <-ctx.Done():
			_ = l.enter(site, hook, fn)
		case <-stop:
		}
	}()

	return true
}

func (l *callbackLifecycle) enter(site string, hook func(string), fn func()) bool {
	l.mu.Lock()
	closed := l.closed
	l.mu.Unlock()
	if closed {
		return false
	}
	if hook != nil {
		hook(site)
	}
	l.mu.Lock()
	closed = l.closed
	l.mu.Unlock()
	if closed {
		return false
	}
	fn()
	return true
}

func (l *callbackLifecycle) shutdown() {
	l.mu.Lock()
	if !l.closed {
		l.closed = true
		close(l.stop)
		l.cancel()
	}
	l.mu.Unlock()
	l.wg.Wait()
}

var (
	upstreamURL = mustURL(env("UPSTREAM_URL", "http://torrserver:8090"))
	cacheDir    = env("CACHE_DIR", "/cache")
	hotCacheDir = env("HOT_CACHE_DIR", cacheDir)
	strmRoot    = env("STRM_ROOT", "/strm")
	listenAddr  = env("LISTEN_ADDR", ":8090")
	// Every folder must be readable, or nothing is evicted.
	libraryFolders = strings.Fields(strings.ReplaceAll(env("LIBRARY_FOLDERS", "TV,Movies,Anime,_staging"), ",", " "))
	// Off by default: an empty library can also mean a failed mount.
	cleanEmptyLibrary   = env("CLEAN_EMPTY_LIBRARY", "false") == "true"
	prefixBytes         = envInt64("PREFIX_BYTES", 128*1024*1024)
	smallPrefixBytes    = envInt64("SMALL_PREFIX_BYTES", 128*1024*1024)
	smallPrefixMaxTotal = envInt64("SMALL_PREFIX_MAX_TOTAL_BYTES", 4*1024*1024*1024)
	tailBytes           = envInt64("TAIL_BYTES", 8*1024*1024)
	hotCacheMax         = envInt64("HOT_CACHE_MAX_BYTES", 2*1024*1024*1024*1024)
	readAheadBytes      = envInt64("ACTIVE_READ_AHEAD_BYTES", 16*1024*1024*1024)
	readAheadTime       = envDuration("ACTIVE_READ_AHEAD_TIMEOUT", 2*time.Hour)
	readAheadIdle       = envDuration("ACTIVE_READ_AHEAD_IDLE_TIMEOUT", 45*time.Second)
	readAheadSlice      = envDuration("ACTIVE_READ_AHEAD_SLICE", 5*time.Second)
	readAheadYield      = envDuration("ACTIVE_READ_AHEAD_YIELD", 10*time.Millisecond)
	readAheadCount      = int(envInt64("ACTIVE_READ_AHEAD_WORKERS", 5))
	readAheadChunk      = envInt64("ACTIVE_READ_AHEAD_CHUNK_BYTES", 256*1024*1024)
	backgroundSlots     = make(chan struct{}, int(envInt64("BACKGROUND_ORIGIN_LIMIT", 2)))
	scanInterval        = envDuration("SCAN_INTERVAL", 15*time.Minute)
	originTimeout       = envDuration("ORIGIN_TIMEOUT", 3*time.Minute)
	maintenanceSlice    = envDuration("MAINTENANCE_SLICE", 45*time.Second)
	maintenanceWorkers  = int(envInt64("MAINTENANCE_WORKERS", 1))
	maintenanceTurn     = int(envInt64("MAINTENANCE_SLICES_PER_TURN", 1))
	tailTimeout         = envDuration("TAIL_TIMEOUT", time.Minute)
	tailBackoff         = envDuration("TAIL_RETRY_BACKOFF", 30*time.Minute)
	prewarmWorkers      = int(envInt64("PREWARM_WORKERS", 2))
	bulkPrewarm         = envBool("BULK_PREWARM_ENABLED", true)
	originClient        = &http.Client{Transport: newOriginTransport(
		envDuration("MAINTENANCE_FIRST_HEADER_TIMEOUT", 30*time.Second),
		envDuration("MAINTENANCE_HEADER_TIMEOUT", 25*time.Second))}
	keyPattern           = regexp.MustCompile(`^[0-9a-fA-F]{40}-[0-9]+$`)
	playPattern          = regexp.MustCompile(`^/play/([0-9a-fA-F]{40})/([0-9]+)$`)
	warming              sync.Map
	scheduled            sync.Map
	priorityQueued       sync.Map
	readAheadQueue       = make(chan mediaRef, 256)
	readAheadYieldQueue  = make(chan mediaRef, 256)
	readAheadReady       sync.Map
	readAheadYieldReady  sync.Map
	readAheadBusy        sync.Map
	readAheadRetry       sync.Map
	readAheadFailures    sync.Map
	readAheadLeasePause  sync.Map
	readAheadCallbacks   = newCallbackLifecycle()
	readAheadActivity    sync.Map
	analysisUntil        sync.Map
	analysisSequence     atomic.Uint64
	maintenanceQueue     = make(chan mediaRef, 24)
	requestWarmQueue     = make(chan mediaRef, 32)
	requestWarmOwners    sync.Map
	maintenanceQueued    sync.Map
	workMu               sync.Mutex
	maintenanceCancels   = map[*context.CancelFunc]struct{}{}
	foregroundWork       int
	foregroundQuietUntil time.Time
	lastForeground       = time.Now()
	tailRetryAt          sync.Map
	metaMu               sync.Mutex
	cacheHits            atomic.Uint64
	cacheMisses          atomic.Uint64
)

var readAheadGrace = 30 * time.Second
var readAheadActivityPoll = time.Second

func env(name, fallback string) string {
	if value := strings.TrimSpace(os.Getenv(name)); value != "" {
		return value
	}
	return fallback
}

func envInt64(name string, fallback int64) int64 {
	value, err := strconv.ParseInt(env(name, strconv.FormatInt(fallback, 10)), 10, 64)
	if err != nil || value <= 0 {
		log.Fatalf("invalid %s", name)
	}
	return value
}

func envDuration(name string, fallback time.Duration) time.Duration {
	value, err := time.ParseDuration(env(name, fallback.String()))
	if err != nil || value <= 0 {
		log.Fatalf("invalid %s", name)
	}
	return value
}

func envBool(name string, fallback bool) bool {
	value := strings.TrimSpace(os.Getenv(name))
	if value == "" {
		return fallback
	}
	parsed, err := strconv.ParseBool(value)
	if err != nil {
		log.Fatalf("invalid %s", name)
	}
	return parsed
}

func syncMapSize(values *sync.Map) int {
	count := 0
	values.Range(func(_, _ any) bool {
		count++
		return true
	})
	return count
}

func mustURL(raw string) *url.URL {
	parsed, err := url.Parse(raw)
	if err != nil {
		log.Fatal(err)
	}
	return parsed
}

func canonicalOriginPath(raw string) string {
	parsed, err := url.Parse(raw)
	if err != nil {
		return raw
	}
	if parsed.RawQuery != "" {
		parsed.RawQuery = parsed.Query().Encode()
	}
	return parsed.RequestURI()
}

func originGeneration(ref mediaRef) string {
	return canonicalOriginPath(ref.OriginPath)
}

func mediaReference(requestURL *url.URL) (mediaRef, bool) {
	if match := playPattern.FindStringSubmatch(requestURL.Path); match != nil {
		return mediaRef{Hash: strings.ToLower(match[1]), Index: match[2], OriginPath: requestURL.RequestURI()}, true
	}
	if !strings.HasPrefix(requestURL.Path, "/stream/") {
		return mediaRef{}, false
	}
	hash := strings.ToLower(requestURL.Query().Get("link"))
	index := requestURL.Query().Get("index")
	if !regexp.MustCompile(`^[0-9a-f]{40}$`).MatchString(hash) {
		return mediaRef{}, false
	}
	if _, err := strconv.Atoi(index); err != nil || !keyPattern.MatchString(hash+"-"+index) {
		return mediaRef{}, false
	}
	return mediaRef{Hash: hash, Index: index, OriginPath: requestURL.RequestURI()}, true
}

func cachePaths(ref mediaRef) (string, string) {
	key := ref.Hash + "-" + ref.Index
	if !keyPattern.MatchString(key) {
		panic("invalid cache key")
	}
	return filepath.Join(cacheDir, key+".bin"), filepath.Join(cacheDir, key+".json")
}

func tailPath(ref mediaRef) string {
	key := ref.Hash + "-" + ref.Index
	if !keyPattern.MatchString(key) {
		panic("invalid cache key")
	}
	return filepath.Join(cacheDir, key+".tail")
}

func hotPath(ref mediaRef) string {
	key := ref.Hash + "-" + ref.Index
	if !keyPattern.MatchString(key) {
		panic("invalid cache key")
	}
	return filepath.Join(hotCacheDir, key+".hot")
}

func updateMeta(ref mediaRef, mutate func(*cacheMeta)) error {
	metaMu.Lock()
	defer metaMu.Unlock()

	_, metaPath := cachePaths(ref)
	raw, err := os.ReadFile(metaPath)
	if err != nil {
		return err
	}
	var meta cacheMeta
	if err := json.Unmarshal(raw, &meta); err != nil {
		return err
	}
	mutate(&meta)
	raw, err = json.Marshal(meta)
	if err != nil {
		return err
	}
	if err := os.WriteFile(metaPath+".tmp", raw, 0o640); err != nil {
		return err
	}
	return os.Rename(metaPath+".tmp", metaPath)
}

func loadCache(ref mediaRef) (*os.File, cacheMeta, error) {
	return loadCacheWithTouch(ref, true)
}

func loadCacheWithTouch(ref mediaRef, touch bool) (*os.File, cacheMeta, error) {
	dataPath, metaPath := cachePaths(ref)
	raw, err := os.ReadFile(metaPath)
	if err != nil {
		return nil, cacheMeta{}, err
	}
	var meta cacheMeta
	if err := json.Unmarshal(raw, &meta); err != nil {
		return nil, cacheMeta{}, err
	}
	file, err := os.Open(dataPath)
	if err != nil {
		return nil, cacheMeta{}, err
	}
	info, err := file.Stat()
	if err != nil || info.Size() != meta.Size || meta.Size <= 0 || meta.Total <= 0 {
		file.Close()
		return nil, cacheMeta{}, errors.New("incomplete cache entry")
	}
	if touch {
		now := time.Now()
		_ = os.Chtimes(dataPath, now, now)
		_ = os.Chtimes(metaPath, now, now)
	}
	return file, meta, nil
}

func loadTail(ref mediaRef, meta cacheMeta) (*os.File, error) {
	return loadTailWithTouch(ref, meta, true)
}

func loadTailWithTouch(ref mediaRef, meta cacheMeta, touch bool) (*os.File, error) {
	if meta.TailSize <= 0 || meta.TailSize > meta.Total {
		return nil, errors.New("tail is not cached")
	}
	path := tailPath(ref)
	file, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	info, err := file.Stat()
	if err != nil || info.Size() != meta.TailSize {
		file.Close()
		return nil, errors.New("incomplete tail cache entry")
	}
	if touch {
		now := time.Now()
		_ = os.Chtimes(path, now, now)
	}
	return file, nil
}

func loadHot(ref mediaRef, meta cacheMeta) (*os.File, error) {
	return loadHotWithTouch(ref, meta, true)
}

func loadHotWithTouch(ref mediaRef, meta cacheMeta, touch bool) (*os.File, error) {
	if meta.HotSize <= 0 || meta.Size+meta.HotSize > meta.Total {
		return nil, errors.New("hot continuation is not cached")
	}
	path := hotPath(ref)
	file, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	info, err := file.Stat()
	if err != nil || info.Size() < meta.HotSize {
		file.Close()
		return nil, errors.New("incomplete hot continuation")
	}
	if touch {
		now := time.Now()
		_ = os.Chtimes(path, now, now)
	}
	return file, nil
}

func parseRange(value string, total int64) (int64, int64, bool) {
	if !strings.HasPrefix(value, "bytes=") || strings.Contains(value, ",") {
		return 0, 0, false
	}
	parts := strings.SplitN(strings.TrimPrefix(value, "bytes="), "-", 2)
	if len(parts) != 2 {
		return 0, 0, false
	}
	if parts[0] == "" {
		suffix, err := strconv.ParseInt(parts[1], 10, 64)
		if err != nil || suffix <= 0 {
			return 0, 0, false
		}
		if suffix > total {
			suffix = total
		}
		return total - suffix, total - 1, true
	}
	start, err := strconv.ParseInt(parts[0], 10, 64)
	if err != nil || start < 0 || start >= total {
		return 0, 0, false
	}
	end := total - 1
	if parts[1] != "" {
		end, err = strconv.ParseInt(parts[1], 10, 64)
		if err != nil || end < start {
			return 0, 0, false
		}
		if end >= total {
			end = total - 1
		}
	}
	return start, end, true
}

func parseContentRange(value string) (int64, int64, int64, bool) {
	var start, end, total int64
	if _, err := fmt.Sscanf(value, "bytes %d-%d/%d", &start, &end, &total); err != nil {
		return 0, 0, 0, false
	}
	if start < 0 || end < start || total <= end {
		return 0, 0, 0, false
	}
	return start, end, total, true
}

func serveCachedHead(writer http.ResponseWriter, ref mediaRef, meta cacheMeta) {
	writer.Header().Set("Accept-Ranges", "bytes")
	writer.Header().Set("Content-Type", meta.ContentType)
	writer.Header().Set("Content-Length", strconv.FormatInt(meta.Total, 10))
	writer.Header().Set("ETag", fmt.Sprintf(`"%s-%s"`, ref.Hash, ref.Index))
	writer.Header().Set("X-STRM-Cache", "prefix")
	writer.Header().Set("X-STRM-Prefix-Bytes", strconv.FormatInt(meta.Size, 10))
	writer.Header().Set("X-STRM-Hot-Bytes", strconv.FormatInt(meta.HotSize, 10))
	writer.Header().Set("X-STRM-Tail-Bytes", strconv.FormatInt(meta.TailSize, 10))
	writer.Header().Set("X-STRM-Metadata-Ready", strconv.FormatBool(meta.Total <= meta.Size || meta.TailSize > 0))
	writer.WriteHeader(http.StatusOK)
	cacheHits.Add(1)
}

func fetchOrigin(ctx context.Context, method, path, rangeHeader string) (*http.Response, error) {
	relative, err := url.ParseRequestURI(path)
	if err != nil {
		return nil, err
	}
	if relative.IsAbs() || relative.Host != "" || !strings.HasPrefix(relative.Path, "/") {
		return nil, errors.New("origin path must remain relative to configured upstream")
	}
	target := upstreamURL.ResolveReference(relative)
	request, err := http.NewRequestWithContext(ctx, method, target.String(), nil)
	if err != nil {
		return nil, err
	}
	if rangeHeader != "" {
		request.Header.Set("Range", rangeHeader)
	}
	if trace, ok := ctx.Value(maintenanceTraceKey{}).(*maintenanceTrace); ok {
		if trace.origin.CompareAndSwap(false, true) {
			trace.started = time.Now()
		}
		trace.requests++
	}
	return originClient.Do(request)
}

func sameOrigin(meta cacheMeta, ref mediaRef) bool {
	current := originGeneration(ref)
	if meta.OriginGeneration != "" {
		return meta.OriginGeneration == current
	}
	if meta.OriginPath == "" {
		return true
	}
	return canonicalOriginPath(meta.OriginPath) == current
}

// Required publication warms and detached readers share the same origin budget.
// Foreground streaming never waits for these slots.
func acquireBackground(ctx context.Context) bool {
	select {
	case backgroundSlots <- struct{}{}:
		return true
	case <-ctx.Done():
		return false
	}
}

func serveCachedRange(writer http.ResponseWriter, request *http.Request, ref mediaRef, file *os.File, meta cacheMeta) bool {
	for _, header := range []string{"If-Range", "If-Match", "If-None-Match", "If-Modified-Since", "If-Unmodified-Since"} {
		if request.Header.Get(header) != "" {
			return false
		}
	}
	rangeHeader := request.Header.Get("Range")
	start, end, ok := int64(0), meta.Total-1, meta.Total > 0
	status := http.StatusOK
	if rangeHeader != "" {
		start, end, ok = parseRange(rangeHeader, meta.Total)
		status = http.StatusPartialContent
	}
	if !ok {
		return false
	}

	cachedEnd := meta.Size + meta.HotSize
	if start >= cachedEnd {
		tailStart := meta.Total - meta.TailSize
		if meta.TailSize <= 0 || start < tailStart {
			return false
		}
		tail, err := loadTail(ref, meta)
		if err != nil {
			return false
		}
		defer tail.Close()

		writer.Header().Set("Accept-Ranges", "bytes")
		writer.Header().Set("Content-Type", meta.ContentType)
		if rangeHeader != "" {
			writer.Header().Set("Content-Range", fmt.Sprintf("bytes %d-%d/%d", start, end, meta.Total))
		}
		writer.Header().Set("Content-Length", strconv.FormatInt(end-start+1, 10))
		writer.Header().Set("ETag", fmt.Sprintf(`"%s-%s"`, ref.Hash, ref.Index))
		writer.WriteHeader(status)
		if _, err := tail.Seek(start-tailStart, io.SeekStart); err != nil {
			log.Printf("tail cache seek failed for %s-%s: %v", ref.Hash, ref.Index, err)
			return true
		}
		if _, err := io.CopyN(writer, tail, end-start+1); err != nil {
			log.Printf("tail cache response failed for %s-%s: %v", ref.Hash, ref.Index, err)
			return true
		}
		cacheHits.Add(1)
		return true
	}

	writer.Header().Set("Accept-Ranges", "bytes")
	writer.Header().Set("Content-Type", meta.ContentType)
	if rangeHeader != "" {
		writer.Header().Set("Content-Range", fmt.Sprintf("bytes %d-%d/%d", start, end, meta.Total))
	}
	writer.Header().Set("Content-Length", strconv.FormatInt(end-start+1, 10))
	writer.Header().Set("ETag", fmt.Sprintf(`"%s-%s"`, ref.Hash, ref.Index))
	writer.WriteHeader(status)

	position := start
	if position < meta.Size {
		prefixEnd := min(end, meta.Size-1)
		if _, err := file.Seek(position, io.SeekStart); err != nil {
			log.Printf("cache seek failed for %s-%s: %v", ref.Hash, ref.Index, err)
			return true
		}
		if _, err := io.CopyN(writer, file, prefixEnd-position+1); err != nil {
			log.Printf("cache response failed for %s-%s: %v", ref.Hash, ref.Index, err)
			return true
		}
		position = prefixEnd + 1
	}
	for position <= end {
		if request.Context().Err() != nil {
			return true
		}
		// A paced reader may spend minutes in the previous extent while
		// read-ahead commits more data. Never download that extent twice.
		prefix, latest, err := loadCacheWithTouch(ref, false)
		if err != nil {
			log.Printf("handoff cache refresh failed for %s-%s: %v", ref.Hash, ref.Index, err)
			break
		}
		prefix.Close()
		if latest.Total != meta.Total || latest.Size != meta.Size || !sameOrigin(latest, ref) {
			log.Printf("handoff cache identity changed for %s-%s; using origin", ref.Hash, ref.Index)
			break
		}
		if latest.Size+latest.HotSize <= position {
			tailStart := latest.Total - latest.TailSize
			if latest.TailSize > 0 && position >= tailStart {
				tail, err := loadTail(ref, latest)
				if err != nil {
					log.Printf("handoff tail open failed for %s-%s: %v", ref.Hash, ref.Index, err)
					break
				}
				length := end - position + 1
				_, copyErr := io.CopyN(writer, io.NewSectionReader(tail, position-tailStart, length), length)
				tail.Close()
				if copyErr != nil {
					log.Printf("handoff tail response failed for %s-%s: %v", ref.Hash, ref.Index, copyErr)
					return true
				}
				position = end + 1
			}
			break
		}
		hot, err := loadHot(ref, latest)
		if err != nil {
			log.Printf("hot cache open failed for %s-%s: %v", ref.Hash, ref.Index, err)
			break
		}
		hotEnd := min(end, latest.Size+latest.HotSize-1)
		if _, err := hot.Seek(position-latest.Size, io.SeekStart); err != nil {
			hot.Close()
			log.Printf("hot cache seek failed for %s-%s: %v", ref.Hash, ref.Index, err)
			break
		}
		_, copyErr := io.CopyN(writer, hot, hotEnd-position+1)
		hot.Close()
		if copyErr != nil {
			log.Printf("hot cache response failed for %s-%s: %v", ref.Hash, ref.Index, copyErr)
			return true
		}
		position = hotEnd + 1
	}
	if position > end {
		cacheHits.Add(1)
		return true
	}

	response, err := fetchOrigin(request.Context(), http.MethodGet, ref.OriginPath,
		fmt.Sprintf("bytes=%d-%d", position, end))
	if err != nil {
		log.Printf("origin continuation failed for %s-%s: %v", ref.Hash, ref.Index, err)
		return true
	}
	defer response.Body.Close()
	if response.StatusCode != http.StatusPartialContent {
		log.Printf("origin continuation returned %d for %s-%s", response.StatusCode, ref.Hash, ref.Index)
		return true
	}
	rangeStart, rangeEnd, rangeTotal, valid := parseContentRange(response.Header.Get("Content-Range"))
	if !valid || rangeStart != position || rangeEnd != end || rangeTotal != meta.Total {
		log.Printf("origin continuation invalid content-range %q for %s-%s",
			response.Header.Get("Content-Range"), ref.Hash, ref.Index)
		return true
	}
	if _, err := io.CopyN(writer, response.Body, end-position+1); err != nil {
		log.Printf("origin continuation copy failed for %s-%s: %v", ref.Hash, ref.Index, err)
	}
	cacheHits.Add(1)
	return true
}

func warmTail(parent context.Context, ref mediaRef, meta cacheMeta) bool {
	key := ref.Hash + "-" + ref.Index
	success := false
	defer func() {
		if success {
			tailRetryAt.Delete(key)
			return
		}
		tailRetryAt.Store(key, time.Now().Add(tailBackoff))
	}()
	if meta.Total <= meta.Size {
		success = true
		return true
	}
	targetSize := tailBytes
	if available := meta.Total - meta.Size; targetSize > available {
		targetSize = available
	}
	path := tailPath(ref)
	tempPath := path + ".tmp"
	var existing int64
	if info, err := os.Stat(tempPath); err == nil {
		existing = info.Size()
		if existing >= targetSize {
			if err := os.Remove(tempPath); err != nil {
				log.Printf("tail partial reset failed for %s: %v", key, err)
				return false
			}
			existing = 0
		}
	} else if !errors.Is(err, os.ErrNotExist) {
		log.Printf("tail partial inspection failed for %s: %v", key, err)
		return false
	}
	start := meta.Total - targetSize + existing
	ctx, cancel := context.WithTimeout(parent, tailTimeout)
	defer cancel()
	response, err := fetchOrigin(ctx, http.MethodGet, ref.OriginPath,
		fmt.Sprintf("bytes=%d-%d", start, meta.Total-1))
	if err != nil {
		log.Printf("tail prewarm failed for %s-%s: %v", ref.Hash, ref.Index, err)
		return false
	}
	defer response.Body.Close()
	if response.StatusCode != http.StatusPartialContent {
		log.Printf("tail prewarm returned %d for %s-%s", response.StatusCode, ref.Hash, ref.Index)
		return false
	}
	rangeStart, rangeEnd, rangeTotal, ok := parseContentRange(response.Header.Get("Content-Range"))
	if !ok || rangeStart != start || rangeEnd != meta.Total-1 || rangeTotal != meta.Total {
		log.Printf("tail prewarm invalid content-range %q for %s-%s",
			response.Header.Get("Content-Range"), ref.Hash, ref.Index)
		return false
	}

	file, err := os.OpenFile(tempPath, os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0o640)
	if err != nil {
		log.Printf("tail prewarm create failed for %s-%s: %v", ref.Hash, ref.Index, err)
		return false
	}
	written, copyErr := io.CopyN(file, response.Body, targetSize-existing)
	closeErr := file.Close()
	if closeErr != nil || copyErr != nil || written+existing != targetSize {
		log.Printf("tail prewarm partial for %s-%s: %d of %d bytes: %v",
			ref.Hash, ref.Index, written+existing, targetSize, errors.Join(copyErr, closeErr))
		return false
	}
	if err := os.Rename(tempPath, path); err != nil {
		log.Printf("tail prewarm rename failed for %s-%s: %v", ref.Hash, ref.Index, err)
		return false
	}

	if err := updateMeta(ref, func(current *cacheMeta) {
		current.TailSize = targetSize
	}); err != nil {
		log.Printf("tail metadata update failed for %s-%s: %v", ref.Hash, ref.Index, err)
		return false
	}
	log.Printf("tail prewarmed %s-%s: %d bytes", ref.Hash, ref.Index, targetSize)
	evictHot()
	success = true
	return true
}

func warm(ref mediaRef) {
	warmContext(context.Background(), ref)
}

func warmContext(parent context.Context, ref mediaRef) {
	ctx, cancel := context.WithTimeout(parent, originTimeout)
	defer cancel()
	key := ref.Hash + "-" + ref.Index
	done := make(chan struct{})
	for {
		active, loaded := warming.LoadOrStore(key, done)
		if !loaded {
			break
		}
		select {
		case <-active.(chan struct{}):
		case <-ctx.Done():
			log.Printf("prewarm wait cancelled for %s: %v", key, ctx.Err())
			return
		}
	}
	defer func() {
		warming.Delete(key)
		close(done)
	}()
	if !acquireBackground(ctx) {
		log.Printf("prewarm origin capacity timeout for %s: %v", key, ctx.Err())
		return
	}
	defer func() { <-backgroundSlots }()
	if file, meta, err := loadCache(ref); err == nil {
		file.Close()
		if meta.Total > meta.Size {
			if tail, tailErr := loadTail(ref, meta); tailErr == nil {
				tail.Close()
				return
			}
			warmTail(ctx, ref, meta)
		}
		return
	}

	dataPath, metaPath := cachePaths(ref)
	tempPath := dataPath + ".part"
	var existing int64
	if info, err := os.Stat(tempPath); err == nil {
		existing = info.Size()
		if existing >= prefixBytes {
			_ = os.Remove(tempPath)
			existing = 0
		}
	}
	response, err := fetchOrigin(ctx, http.MethodGet, ref.OriginPath,
		fmt.Sprintf("bytes=%d-%d", existing, prefixBytes-1))
	if err != nil {
		log.Printf("prewarm failed for %s: %v", key, err)
		return
	}
	defer response.Body.Close()
	if response.StatusCode != http.StatusPartialContent && response.StatusCode != http.StatusOK {
		log.Printf("prewarm returned %d for %s", response.StatusCode, key)
		return
	}
	if existing > 0 && response.StatusCode != http.StatusPartialContent {
		_ = os.Remove(tempPath)
		log.Printf("prewarm origin ignored resume range for %s", key)
		return
	}

	total := response.ContentLength
	if response.StatusCode == http.StatusPartialContent {
		rangeStart, rangeEnd, rangeTotal, valid := parseContentRange(response.Header.Get("Content-Range"))
		if !valid || rangeStart != existing || rangeEnd != min(prefixBytes, rangeTotal)-1 {
			log.Printf("prewarm invalid content-range %q for %s",
				response.Header.Get("Content-Range"), key)
			return
		}
		total = rangeTotal
	}
	if total <= 0 {
		log.Printf("prewarm missing total length for %s", key)
		return
	}
	targetSize := prefixTarget(total, existing)
	if existing > targetSize {
		existing = 0
		_ = os.Remove(tempPath)
	}
	file, err := os.OpenFile(tempPath, os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0o640)
	if err != nil {
		log.Printf("prewarm create failed for %s: %v", key, err)
		return
	}
	written, copyErr := io.CopyN(file, response.Body, targetSize-existing)
	closeErr := file.Close()
	progress := existing + written
	if closeErr != nil {
		log.Printf("prewarm close failed for %s: %v", key, closeErr)
		return
	}
	if copyErr != nil || progress != targetSize {
		log.Printf("prewarm partial for %s: %d of %d bytes: %v", key, progress, targetSize, copyErr)
		return
	}
	meta := cacheMeta{
		Total:            total,
		Size:             targetSize,
		ContentType:      response.Header.Get("Content-Type"),
		OriginPath:       ref.OriginPath,
		OriginGeneration: originGeneration(ref),
	}
	if meta.ContentType == "" {
		meta.ContentType = "application/octet-stream"
	}
	raw, _ := json.Marshal(meta)
	if err := os.WriteFile(metaPath+".tmp", raw, 0o640); err != nil {
		_ = os.Remove(tempPath)
		log.Printf("prewarm metadata failed for %s: %v", key, err)
		return
	}
	if err := os.Rename(tempPath, dataPath); err != nil {
		log.Printf("prewarm rename failed for %s: %v", key, err)
		return
	}
	if err := os.Rename(metaPath+".tmp", metaPath); err != nil {
		_ = os.Remove(dataPath)
		log.Printf("prewarm metadata rename failed for %s: %v", key, err)
		return
	}
	log.Printf("prewarmed %s: %d bytes", key, targetSize)
	warmTail(ctx, ref, meta)
	evictHot()
}

// Smaller files have lower bitrates, so a shorter prefix still hides a cold
// origin start. Bytes already retained past that point count as complete.
func prefixTarget(total, existing int64) int64 {
	target := min(prefixBytes, total)
	if smallPrefixBytes < target && total <= smallPrefixMaxTotal {
		target = min(target, max(smallPrefixBytes, existing))
	}
	if prefixDivisor > 0 {
		target = min(target, max(scaledPrefixMin, total/prefixDivisor, existing))
	}
	return target
}

func tailRetryPending(ref mediaRef) bool {
	value, ok := tailRetryAt.Load(ref.Hash + "-" + ref.Index)
	if !ok {
		return false
	}
	retryAt, ok := value.(time.Time)
	if !ok || !time.Now().Before(retryAt) {
		tailRetryAt.Delete(ref.Hash + "-" + ref.Index)
		return false
	}
	return true
}

func enqueue(queue chan<- mediaRef, ref mediaRef) bool {
	key := ref.Hash + "-" + ref.Index
	if _, loaded := scheduled.LoadOrStore(key, struct{}{}); loaded {
		return false
	}
	select {
	case queue <- ref:
		return true
	default:
		scheduled.Delete(key)
		return false
	}
}

func enqueuePriority(queue chan<- mediaRef, ref mediaRef) bool {
	key := ref.Hash + "-" + ref.Index
	if _, loaded := priorityQueued.LoadOrStore(key, struct{}{}); loaded {
		return false
	}
	select {
	case queue <- ref:
		return true
	default:
		priorityQueued.Delete(key)
		return false
	}
}

func enqueueReadAhead(ref mediaRef) bool {
	return enqueueReadAheadTo(readAheadQueue, ref)
}

func enqueueReadAheadTo(queue chan<- mediaRef, ref mediaRef) bool {
	key := ref.Hash + "-" + ref.Index
	if retry, ok := readAheadRetry.Load(key); ok {
		if retryAt, valid := retry.(time.Time); valid && time.Now().Before(retryAt) {
			return false
		}
		readAheadRetry.Delete(key)
	}
	if _, loaded := readAheadReady.LoadOrStore(key, struct{}{}); loaded {
		return false
	}
	select {
	case queue <- ref:
		return true
	default:
		readAheadReady.Delete(key)
		return false
	}
}

func enqueueReadAheadYield(ref mediaRef) bool {
	return enqueueReadAheadYieldTo(readAheadYieldQueue, ref)
}

func enqueueReadAheadYieldTo(queue chan<- mediaRef, ref mediaRef) bool {
	key := ref.Hash + "-" + ref.Index
	if retry, ok := readAheadRetry.Load(key); ok {
		if retryAt, valid := retry.(time.Time); valid && time.Now().Before(retryAt) {
			return false
		}
		readAheadRetry.Delete(key)
	}
	if _, loaded := readAheadYieldReady.LoadOrStore(key, struct{}{}); loaded {
		return false
	}
	select {
	case queue <- ref:
		return true
	default:
		readAheadYieldReady.Delete(key)
		return false
	}
}

func noteReadAheadActivity(ref mediaRef, ctx context.Context) {
	if readAheadCallbacks.ctx.Err() != nil {
		return
	}
	key := ref.Hash + "-" + ref.Index
	for {
		raw, _ := readAheadActivity.LoadOrStore(key, &readAheadActivityState{})
		state := raw.(*readAheadActivityState)
		state.mu.Lock()
		if state.retired && state.active == 0 && !time.Now().Before(state.graceUntil) {
			state.mu.Unlock()
			readAheadActivity.CompareAndDelete(key, state)
			continue
		}
		state.active++
		state.retired = false
		graceUntil := time.Now().Add(readAheadGrace)
		if graceUntil.After(state.graceUntil) {
			state.graceUntil = graceUntil
		}
		state.mu.Unlock()
		if !readAheadCallbacks.scheduleContext("activity-retire", ctx, func() {
			state.mu.Lock()
			if state.active > 0 {
				state.active--
				if state.active == 0 {
					state.graceUntil = time.Now().Add(readAheadGrace)
				}
			}
			state.mu.Unlock()
			retireReadAheadActivity(key, state)
		}) {
			state.mu.Lock()
			state.active--
			state.mu.Unlock()
			retireReadAheadActivity(key, state)
			return
		}
		return
	}
}

func retireReadAheadActivity(key string, state *readAheadActivityState) {
	state.mu.Lock()
	shouldDelete := state.active == 0 && !time.Now().Before(state.graceUntil)
	if shouldDelete {
		state.retired = true
	}
	state.mu.Unlock()
	if shouldDelete {
		readAheadActivity.CompareAndDelete(key, state)
	}
}

func readAheadActive(ref mediaRef) bool {
	key := ref.Hash + "-" + ref.Index
	raw, ok := readAheadActivity.Load(key)
	if !ok {
		return false
	}
	state := raw.(*readAheadActivityState)
	state.mu.Lock()
	active := state.active > 0 || time.Now().Before(state.graceUntil)
	state.mu.Unlock()
	if !active {
		retireReadAheadActivity(key, state)
	}
	return active
}

func watchReadAheadActivity(ctx context.Context, ref mediaRef, cancel context.CancelFunc, inactive *atomic.Bool) func() {
	stop, done := make(chan struct{}), make(chan struct{})
	go func() {
		defer close(done)
		ticker := time.NewTicker(readAheadActivityPoll)
		defer ticker.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-stop:
				return
			case <-ticker.C:
				if !readAheadActive(ref) {
					inactive.Store(true)
					cancel()
					return
				}
			}
		}
	}()
	return func() {
		close(stop)
		<-done
	}
}

func analysisLeaseFor(ref mediaRef) (analysisLease, bool) {
	value, ok := analysisUntil.Load(ref.Hash + "-" + ref.Index)
	if !ok {
		return analysisLease{}, false
	}
	lease, valid := value.(analysisLease)
	if !valid || !time.Now().Before(lease.Until) {
		analysisUntil.CompareAndDelete(ref.Hash+"-"+ref.Index, value)
		return analysisLease{}, false
	}
	return lease, true
}

func scheduleReadAheadResume(ref mediaRef, lease analysisLease, queue chan<- mediaRef) {
	scheduleReadAheadResumeWithLifecycle(ref, lease, queue, readAheadCallbacks)
}

func readAheadFailureDelay(attempt int) time.Duration {
	switch attempt {
	case 1:
		return 5 * time.Second
	case 2:
		return 15 * time.Second
	case 3:
		return time.Minute
	default:
		return 5 * time.Minute
	}
}

func scheduleReadAheadRetry(ref mediaRef, owner *callbackLifecycle, delay time.Duration) {
	if owner.ctx.Err() != nil {
		return
	}
	key := ref.Hash + "-" + ref.Index
	until := time.Now().Add(delay)
	readAheadRetry.Store(key, until)
	owner.scheduleTimer("origin-retry", delay, func() {
		if !readAheadRetry.CompareAndDelete(key, until) {
			return
		}
		if !readAheadActive(ref) {
			readAheadFailures.Delete(key)
			return
		}
		if lease, blocked := analysisLeaseFor(ref); blocked {
			scheduleReadAheadResumeWithLifecycle(ref, lease, readAheadYieldQueue, owner)
			return
		}
		enqueueReadAheadYield(ref)
	})
}

func backoffReadAhead(ref mediaRef, owner *callbackLifecycle) {
	key := ref.Hash + "-" + ref.Index
	attempt := 1
	if value, exists := readAheadFailures.Load(key); exists {
		attempt = min(value.(int)+1, 4)
	}
	readAheadFailures.Store(key, attempt)
	scheduleReadAheadRetry(ref, owner, readAheadFailureDelay(attempt))
}

func scheduleReadAheadResumeWithLifecycle(ref mediaRef, lease analysisLease, queue chan<- mediaRef, owner *callbackLifecycle) {
	if owner.ctx.Err() != nil {
		return
	}
	until := lease.Until
	if !until.After(time.Now()) {
		return
	}
	key := ref.Hash + "-" + ref.Index
	readAheadLeasePause.Store(key, lease)
	owner.scheduleTimer("lease-resume", time.Until(until), func() {
		value, ok := readAheadLeasePause.Load(key)
		if !ok {
			return
		}
		paused, valid := value.(analysisLease)
		if !valid || paused.Token != lease.Token {
			return
		}
		readAheadLeasePause.Delete(key)
		if readAheadActive(ref) {
			enqueueReadAheadTo(queue, ref)
		}
	})
}

func clearReadAheadLeasePause(ref mediaRef, token string) {
	key := ref.Hash + "-" + ref.Index
	value, ok := readAheadLeasePause.Load(key)
	if !ok {
		return
	}
	paused, valid := value.(analysisLease)
	if !valid || paused.Token != token {
		return
	}
	readAheadLeasePause.Delete(key)
}

func prepareAnalysis(ref mediaRef) analysisLease {
	lease := analysisLease{
		Until: time.Now().Add(4 * time.Minute),
		Token: fmt.Sprintf("%d-%d", time.Now().UnixNano(), analysisSequence.Add(1)),
	}
	analysisUntil.Store(ref.Hash+"-"+ref.Index, lease)
	return lease
}

func analysisPending(ref mediaRef) bool {
	key := ref.Hash + "-" + ref.Index
	value, ok := analysisUntil.Load(key)
	if !ok {
		return false
	}
	lease, valid := value.(analysisLease)
	if !valid || !time.Now().Before(lease.Until) {
		analysisUntil.CompareAndDelete(key, value)
		return false
	}
	return true
}

func beginForeground() func() {
	workMu.Lock()
	foregroundWork++
	for cancel := range maintenanceCancels {
		(*cancel)()
	}
	workMu.Unlock()
	return func() {
		workMu.Lock()
		foregroundWork--
		lastForeground = time.Now()
		foregroundQuietUntil = lastForeground.Add(30 * time.Second)
		workMu.Unlock()
	}
}

// viewerIdleSeconds tells the request bridge how long no viewer has needed
// data. A player that already has its whole episode leaves the gateway idle.
func viewerIdleSeconds(now time.Time) int {
	workMu.Lock()
	defer workMu.Unlock()
	if foregroundWork > 0 || syncMapSize(&priorityQueued) > 0 || syncMapSize(&readAheadBusy) > 0 {
		return 0
	}
	return max(int(now.Sub(lastForeground).Seconds()), 0)
}

// startMaintenance admits one maintenance slice. Every admitted slice is
// registered so foreground playback cancels all concurrent maintenance workers.
func startMaintenance() (context.Context, context.CancelFunc, bool) {
	workMu.Lock()
	defer workMu.Unlock()
	if foregroundWork > 0 || time.Now().Before(foregroundQuietUntil) ||
		syncMapSize(&priorityQueued) > 0 || syncMapSize(&readAheadBusy) > 0 {
		return nil, nil, false
	}
	ctx, cancelContext := context.WithCancel(context.Background())
	registered := &cancelContext
	maintenanceCancels[registered] = struct{}{}
	cancel := func() {
		workMu.Lock()
		delete(maintenanceCancels, registered)
		workMu.Unlock()
		cancelContext()
	}
	return ctx, cancel, true
}

func maintenanceWorker() {
	requestStreak := warmStreak{}
	for {
		ref, ok := nextMaintenance(&requestStreak)
		if !ok {
			return
		}
		key := ref.Hash + "-" + ref.Index
		continued := 0
		for {
			if !maintenanceSpaceAvailable() {
				releaseMaintenance(ref)
				break
			}
			if _, resting := restingSources.resting(ref.Hash, time.Now()); resting {
				releaseMaintenance(ref)
				break
			}
			ctx, cancel, ready := startMaintenance()
			if !ready {
				time.Sleep(time.Second)
				continue
			}
			expired := warmMaintenanceSlice(ctx, ref)
			yielded := ctx.Err() != nil
			cancel()
			if yielded {
				log.Printf("maintenance prewarm yielded for %s", key)
			}
			// A source that progressed keeps its torrent peers warm; finishing it
			// beats rotating every partial prefix behind the whole queue.
			if expired && !yielded && continued+1 < maintenanceTurn {
				continued++
				continue
			}
			if (expired || yielded) && requeueMaintenance(ref) {
				break
			}
			releaseMaintenance(ref)
			break
		}
	}
}

func warmMaintenanceSlice(ctx context.Context, ref mediaRef) bool {
	before, beforeErr := maintenanceStoredBytes(ref)
	slice, cancel := context.WithTimeout(ctx, maintenanceSlice)
	defer cancel()
	trace := &maintenanceTrace{firstTry: before == 0 && maintenanceResults.untried(ref)}
	warmContext(context.WithValue(slice, maintenanceTraceKey{}, trace), ref)
	after, afterErr := maintenanceStoredBytes(ref)
	if trace.origin.Load() {
		log.Printf("maintenance turn for %s-%s: first=%t headers=%.1fs gained=%d", ref.Hash, ref.Index,
			trace.firstTry, time.Duration(trace.headerWait.Load()).Seconds(), after-before)
	}
	if trace.origin.Load() && ctx.Err() == nil && beforeErr == nil && afterErr == nil {
		// Exclude capacity and peer-discovery waits before diagnosing a
		// persistently slow source.
		now := time.Now()
		maintenanceResults.record(ref, before, after, now, trace.bodyBudget(now))
		restingSources.record(ref.Hash, after > before, now)
	}
	expired := errors.Is(slice.Err(), context.DeadlineExceeded) && ctx.Err() == nil
	if expired && beforeErr == nil && afterErr == nil && after <= before {
		log.Printf("maintenance made no byte progress for %s-%s; releasing slot for durable retry", ref.Hash, ref.Index)
		return false
	}
	if expired && maintenanceResults.repeatedlySlow(ref) {
		log.Printf("maintenance repeatedly below speed floor for %s-%s; releasing slot for source recovery", ref.Hash, ref.Index)
		return false
	}
	return expired
}

func maintenanceStoredBytes(ref mediaRef) (int64, error) {
	data, _ := cachePaths(ref)
	var total int64
	for _, path := range []string{data, data + ".part", tailPath(ref), tailPath(ref) + ".tmp"} {
		if info, err := os.Stat(path); err == nil {
			total += info.Size()
		} else if !errors.Is(err, os.ErrNotExist) {
			log.Printf("maintenance progress inspection failed for %s: %v", path, err)
			return 0, err
		}
	}
	return total, nil
}

func requeueMaintenance(ref mediaRef) bool {
	queue := maintenanceQueue
	if _, requested := requestWarmOwners.Load(ref.Hash + "-" + ref.Index); requested {
		queue = requestWarmQueue
	} else if _, later := laterWarmOwners.Load(ref.Hash + "-" + ref.Index); later {
		queue = laterWarmQueue
	}
	select {
	case queue <- ref:
		log.Printf("maintenance slice yielded; partial prefix retained for %s-%s", ref.Hash, ref.Index)
		return true
	default:
		log.Printf("maintenance retry queue full for %s-%s; durable caller must retry", ref.Hash, ref.Index)
		return false
	}
}

func maintenanceSpaceAvailable() bool {
	var stat syscall.Statfs_t
	if err := syscall.Statfs(cacheDir, &stat); err != nil {
		log.Printf("maintenance space check failed: %v", err)
		return false
	}
	reserve := envInt64("MAINTENANCE_MIN_FREE_BYTES", 64*1024*1024*1024)
	if stat.Bsize <= 0 || reserve < 0 || prefixBytes < 0 || tailBytes < 0 {
		log.Printf("maintenance space check rejected invalid limits")
		return false
	}
	required := uint64(reserve) + uint64(prefixBytes) + uint64(tailBytes)
	if stat.Bavail*uint64(stat.Bsize) < required {
		log.Printf("maintenance paused to preserve %d bytes of free space", reserve)
		return false
	}
	return true
}

func enqueueMaintenance(ref mediaRef) bool {
	requestWarmMu.Lock()
	defer requestWarmMu.Unlock()
	key := ref.Hash + "-" + ref.Index
	if _, loaded := maintenanceQueued.LoadOrStore(key, struct{}{}); loaded {
		return true
	}
	select {
	case maintenanceQueue <- ref:
		return true
	default:
		maintenanceQueued.Delete(key)
		return false
	}
}

func cachedStatus(ref mediaRef) (cacheMeta, error) {
	// Status polling must not refresh LRU or wait for timestamp writes.
	file, meta, err := loadCacheWithTouch(ref, false)
	if err != nil {
		return cacheMeta{}, err
	}
	file.Close()
	if meta.TailSize > 0 {
		tail, err := loadTailWithTouch(ref, meta, false)
		if err != nil {
			meta.TailSize = 0
		} else {
			tail.Close()
		}
	}
	if meta.HotSize > 0 {
		hot, err := loadHotWithTouch(ref, meta, false)
		if err != nil {
			meta.HotSize = 0
		} else {
			hot.Close()
		}
	}
	return meta, nil
}

func serveCacheMiss(writer http.ResponseWriter) {
	writer.Header().Set("Content-Length", "0")
	writer.Header().Set("X-STRM-Cache", "miss")
	writer.Header().Set("X-STRM-Prefix-Bytes", "0")
	writer.Header().Set("X-STRM-Tail-Bytes", "0")
	writer.Header().Set("X-STRM-Hot-Bytes", "0")
	writer.Header().Set("X-STRM-Metadata-Ready", "false")
	writer.WriteHeader(http.StatusAccepted)
}

func handleCacheControl(writer http.ResponseWriter, request *http.Request, ref mediaRef, media bool) bool {
	if request.Method != http.MethodHead {
		return false
	}
	if request.Header.Get("X-STRM-Cache-Only") == "true" {
		if media {
			if stored, err := maintenanceStoredBytes(ref); err == nil {
				maintenanceResults.headers(writer, ref, stored, time.Now())
			}
			if meta, err := cachedStatus(ref); err == nil {
				serveCachedHead(writer, ref, meta)
				return true
			}
		}
		serveCacheMiss(writer)
		return true
	}
	if !media {
		return false
	}
	key := ref.Hash + "-" + ref.Index
	switch request.Header.Get("X-STRM-Analysis") {
	case "prepare":
		meta, err := cachedStatus(ref)
		if err != nil || (meta.Total > meta.Size && meta.TailSize <= 0) {
			http.Error(writer, "prefix and tail are not cached yet", http.StatusConflict)
			return true
		}
		lease := prepareAnalysis(ref)
		writer.Header().Set("X-STRM-Analysis-Token", lease.Token)
		writer.Header().Set("X-STRM-Analysis-TTL", "240")
		serveCachedHead(writer, ref, meta)
		return true
	case "complete":
		token := request.Header.Get("X-STRM-Analysis-Token")
		if token == "" {
			http.Error(writer, "analysis token required", http.StatusBadRequest)
			return true
		}
		if value, exists := analysisUntil.Load(key); exists {
			lease, valid := value.(analysisLease)
			if !valid || lease.Token != token || !analysisUntil.CompareAndDelete(key, value) {
				http.Error(writer, "analysis lease changed", http.StatusConflict)
				return true
			}
			clearReadAheadLeasePause(ref, token)
			if readAheadActive(ref) {
				enqueueReadAhead(ref)
			}
		} else {
			clearReadAheadLeasePause(ref, token)
		}
		writer.WriteHeader(http.StatusNoContent)
		return true
	}
	if request.Header.Get("X-STRM-Warm") != "maintenance" {
		return false
	}
	if meta, err := cachedStatus(ref); err == nil && (meta.Total <= meta.Size || meta.TailSize > 0) {
		serveCachedHead(writer, ref, meta)
		return true
	}
	now := time.Now()
	if rest, resting := restingSources.resting(ref.Hash, now); resting {
		writer.Header().Set("X-STRM-Warm", "resting")
		writer.Header().Set("X-STRM-Source-Silences", strconv.Itoa(rest.Silences))
		writer.Header().Set("Retry-After", strconv.Itoa(int(rest.Until.Sub(now).Seconds())+1))
		writer.Header().Set("Content-Length", "0")
		writer.WriteHeader(http.StatusAccepted)
		return true
	}
	queued := false
	switch request.Header.Get("X-STRM-Warm-Class") {
	case "request":
		queued = enqueueRequestWarm(ref)
	case "later":
		queued = enqueueLaterWarm(ref)
	default:
		queued = enqueueMaintenance(ref)
	}
	if !queued {
		writer.Header().Set("Retry-After", "30")
		http.Error(writer, "maintenance queue full", http.StatusServiceUnavailable)
		return true
	}
	writer.Header().Set("X-STRM-Warm", "queued")
	writer.Header().Set("Content-Length", "0")
	writer.WriteHeader(http.StatusAccepted)
	return true
}

func readAhead(ref mediaRef) {
	readAheadWithLifecycle(ref, readAheadCallbacks)
}

func readAheadWithLifecycle(ref mediaRef, owner *callbackLifecycle) {
	if owner.ctx.Err() != nil {
		return
	}
	key := ref.Hash + "-" + ref.Index
	continueReadAhead := false
	defer func() {
		if continueReadAhead && owner.ctx.Err() == nil {
			if readAheadYield <= 0 {
				enqueueReadAheadYieldTo(readAheadYieldQueue, ref)
				return
			}
			yieldQueue := readAheadYieldQueue
			owner.scheduleTimer("yield", readAheadYield, func() {
				enqueueReadAheadYieldTo(yieldQueue, ref)
			})
		}
	}()
	defer readAheadReady.Delete(key)
	defer readAheadYieldReady.Delete(key)
	if _, loaded := readAheadBusy.LoadOrStore(key, struct{}{}); loaded {
		return
	}
	defer func() { readAheadBusy.Delete(key) }()
	// Speculative work must not queue behind publication warming or fan out.
	select {
	case backgroundSlots <- struct{}{}:
		defer func() { <-backgroundSlots }()
	default:
		if readAheadActive(ref) {
			scheduleReadAheadRetry(ref, owner, time.Second)
		}
		return
	}

	prefix, meta, err := loadCache(ref)
	if err != nil {
		return
	}
	prefix.Close()
	if meta.Total <= meta.Size {
		return
	}
	if !sameOrigin(meta, ref) {
		return
	}

	path := hotPath(ref)
	committed := meta.HotSize
	if info, statErr := os.Stat(path); statErr == nil {
		if info.Size() < committed {
			committed = 0
			if err := updateMeta(ref, func(current *cacheMeta) {
				current.HotSize = 0
			}); err != nil {
				log.Printf("read-ahead metadata reset failed for %s: %v", key, err)
				return
			}
		}
		if info.Size() != committed {
			if err := os.Truncate(path, committed); err != nil {
				log.Printf("read-ahead truncate failed for %s: %v", key, err)
				return
			}
		}
	} else if !os.IsNotExist(statErr) {
		log.Printf("read-ahead stat failed for %s: %v", key, statErr)
		return
	} else if committed > 0 {
		committed = 0
		if err := updateMeta(ref, func(current *cacheMeta) {
			current.HotSize = 0
		}); err != nil {
			log.Printf("read-ahead missing-file reset failed for %s: %v", key, err)
			return
		}
	}

	limit := min(meta.Total-meta.Size, readAheadBytes)
	if committed >= limit {
		now := time.Now()
		_ = os.Chtimes(path, now, now)
		return
	}
	start := meta.Size + committed
	// One incidental GET must not launch a two-hour, 16 GiB download.
	target := min(limit, committed+readAheadChunk)
	end := meta.Size + target - 1
	ctx, cancel := context.WithTimeout(owner.ctx, readAheadTime)
	defer cancel()
	unregister, allowed := registerSeekAwareReadAhead(ref, cancel)
	if !allowed {
		return
	}
	defer unregister()
	var inactive atomic.Bool
	if _, tracked := readAheadActivity.Load(key); tracked {
		stopActivityWatch := watchReadAheadActivity(ctx, ref, cancel, &inactive)
		defer stopActivityWatch()
	}
	idleTimer := time.AfterFunc(readAheadIdle, cancel)
	defer idleTimer.Stop()
	started := time.Now()
	if lease, blocked := analysisLeaseFor(ref); blocked {
		scheduleReadAheadResumeWithLifecycle(ref, lease, readAheadYieldQueue, owner)
		return
	}
	response, err := fetchOrigin(ctx, http.MethodGet, ref.OriginPath,
		fmt.Sprintf("bytes=%d-%d", start, end))
	if err != nil {
		if owner.ctx.Err() != nil || inactive.Load() || readAheadBlockedBySeek(ref) {
			return
		}
		backoffReadAhead(ref, owner)
		log.Printf("read-ahead failed for %s: %v", key, err)
		return
	}
	defer response.Body.Close()
	rangeStart, rangeEnd, rangeTotal, valid := parseContentRange(response.Header.Get("Content-Range"))
	if response.StatusCode != http.StatusPartialContent || !valid ||
		rangeStart != start || rangeEnd != end || rangeTotal != meta.Total {
		if response.StatusCode == http.StatusTooManyRequests || response.StatusCode >= 500 {
			backoffReadAhead(ref, owner)
		} else {
			scheduleReadAheadRetry(ref, owner, 5*time.Minute)
		}
		log.Printf("read-ahead invalid response for %s: status=%d range=%q",
			key, response.StatusCode, response.Header.Get("Content-Range"))
		return
	}

	file, err := os.OpenFile(path, os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0o640)
	if err != nil {
		log.Printf("read-ahead create failed for %s: %v", key, err)
		return
	}
	buffer := make([]byte, 1024*1024)
	written := int64(0)
	published := committed
	yieldAt := time.Time{}
	var readErr error
	for committed+written < target {
		limit := int64(len(buffer))
		if remaining := target - committed - written; remaining < limit {
			limit = remaining
		}
		n, err := response.Body.Read(buffer[:limit])
		if n > 0 {
			idleTimer.Reset(readAheadIdle)
			if _, writeErr := file.Write(buffer[:n]); writeErr != nil {
				readErr = writeErr
				break
			}
			written += int64(n)
			if readAheadSlice > 0 && yieldAt.IsZero() {
				yieldAt = started.Add(readAheadSlice)
			}
			if committed+written-published >= 4*1024*1024 {
				published = committed + written
				if err := updateMeta(ref, func(current *cacheMeta) {
					if published > current.HotSize {
						current.HotSize = published
					}
				}); err != nil {
					readErr = err
					break
				}
			}
		}
		if !yieldAt.IsZero() && time.Now().After(yieldAt) {
			readErr = context.DeadlineExceeded
			break
		}
		if err != nil {
			if err != io.EOF {
				readErr = err
			}
			break
		}
	}
	closeErr := file.Close()
	finalSize := committed + written
	if finalSize > published {
		if err := updateMeta(ref, func(current *cacheMeta) {
			if finalSize > current.HotSize {
				current.HotSize = finalSize
			}
		}); err != nil && readErr == nil {
			readErr = err
		}
	}
	if closeErr != nil && readErr == nil {
		readErr = closeErr
	}
	elapsed := max(time.Since(started).Seconds(), 0.001)
	speed := float64(written) / 1048576 / elapsed
	yielded := errors.Is(readErr, context.DeadlineExceeded) || errors.Is(readErr, context.Canceled)
	if yielded {
		readErr = nil
	}
	log.Printf("read-ahead %s: %d bytes at %.2f MiB/s, cached=%d/%d, err=%v",
		key, written, speed, finalSize, target, readErr)
	progressed := finalSize > committed
	if progressed {
		readAheadFailures.Delete(key)
	}
	continueReadAhead = readErr == nil && progressed && finalSize < limit && readAheadActive(ref)
	if analysisLease, blocked := analysisLeaseFor(ref); blocked && finalSize < limit {
		continueReadAhead = false
		scheduleReadAheadResumeWithLifecycle(ref, analysisLease, readAheadYieldQueue, owner)
	} else if finalSize < limit && !continueReadAhead && owner.ctx.Err() == nil && !inactive.Load() &&
		readAheadActive(ref) && !readAheadBlockedBySeek(ref) {
		backoffReadAhead(ref, owner)
	}
	evictHot()
}

var libraryScanCursor int

func scanSTRMs() {
	seen := make(map[string]struct{})
	// Staged STRMs are protected from eviction but not bulk-prewarmed.
	referenced := make(map[string]struct{})
	complete := true
	staging := false
	var tailRefs []mediaRef
	var prefixRefs []mediaRef
	firstRefs := make(map[mediaRef]bool)
	var starts []publishedStart
	visit := func(path string, entry os.DirEntry, err error) error {
		if err != nil {
			log.Printf("published prewarm scan failed at %s: %v", path, err)
			complete = false
			return nil
		}
		if entry.IsDir() || entry.Type()&os.ModeSymlink != 0 || !strings.HasSuffix(entry.Name(), ".strm") {
			return nil
		}
		file, err := os.Open(path)
		if err != nil {
			log.Printf("published STRM read failed at %s: %v", path, err)
			complete = false
			return nil
		}
		line, readErr := bufio.NewReader(file).ReadString('\n')
		file.Close()
		if readErr != nil && !errors.Is(readErr, io.EOF) {
			log.Printf("published STRM read failed at %s: %v", path, readErr)
			complete = false
			return nil
		}
		parsed, err := url.Parse(strings.TrimSpace(line))
		if err != nil {
			return nil
		}
		ref, ok := mediaReference(parsed)
		if !ok {
			return nil
		}
		key := ref.Hash + "-" + ref.Index
		referenced[key] = struct{}{}
		if staging {
			return nil
		}
		if _, exists := seen[key]; exists {
			return nil
		}
		seen[key] = struct{}{}
		if file, meta, err := loadCacheWithTouch(ref, false); err == nil {
			starts = append(starts, newPublishedStart(path, ref, meta, file))
			file.Close()
			if meta.Total > meta.Size {
				if tail, tailErr := loadTailWithTouch(ref, meta, false); tailErr == nil {
					tail.Close()
					return nil
				}
				if tailRetryPending(ref) {
					return nil
				}
				tailRefs = append(tailRefs, ref)
			}
			return nil
		}
		prefixRefs = append(prefixRefs, ref)
		firstRefs[ref] = firstEpisodes.MatchString(filepath.Base(path))
		return nil
	}
	for _, category := range libraryFolders {
		staging = category == "_staging"
		if err := filepath.WalkDir(filepath.Join(strmRoot, category), visit); err != nil {
			log.Printf("published prewarm scan failed for %s: %v", category, err)
			complete = false
		}
	}
	if complete && (len(seen) > 0 || cleanEmptyLibrary) {
		evictOrphanCache(referenced)
	} else {
		log.Printf("orphan cache eviction skipped: STRM scan incomplete or empty")
	}
	evictHot()
	trimPrefixes(starts)
	if !limitStarts(starts) {
		prefixRefs = slices.DeleteFunc(prefixRefs, func(ref mediaRef) bool { return !firstRefs[ref] })
	}
	if !maintenanceSpaceAvailable() {
		return
	}
	tailCount := len(tailRefs)
	prefixCount := len(prefixRefs)
	var pending []mediaRef
	for len(tailRefs) > 0 || len(prefixRefs) > 0 {
		if len(tailRefs) > 0 {
			pending = append(pending, tailRefs[0])
			tailRefs = tailRefs[1:]
		}
		if len(prefixRefs) > 0 {
			pending = append(pending, prefixRefs[0])
			prefixRefs = prefixRefs[1:]
		}
	}
	submitted := 0
	if len(pending) > 0 {
		start := libraryScanCursor % len(pending)
		for i := 0; i < min(4, len(pending)); i++ {
			index := (start + i) % len(pending)
			libraryScanCursor = (index + 1) % len(pending)
			if !enqueueMaintenance(pending[index]) {
				log.Printf("published prewarm scan yielded to a full maintenance queue")
				break
			}
			submitted++
		}
	}
	log.Printf("published prewarm scan: %d unique files, %d tails and %d prefixes pending; submitted %d",
		len(seen), tailCount, prefixCount, submitted)
}

func evictHot() {
	entries, err := os.ReadDir(hotCacheDir)
	if err != nil {
		return
	}
	type cachedFile struct {
		path    string
		ref     mediaRef
		size    int64
		modTime time.Time
	}
	var files []cachedFile
	var total int64
	for _, entry := range entries {
		if entry.IsDir() || !strings.HasSuffix(entry.Name(), ".hot") {
			continue
		}
		key := strings.TrimSuffix(entry.Name(), ".hot")
		parts := strings.SplitN(key, "-", 2)
		if len(parts) != 2 || !keyPattern.MatchString(key) {
			continue
		}
		info, infoErr := entry.Info()
		if infoErr != nil {
			continue
		}
		files = append(files, cachedFile{
			path: filepath.Join(hotCacheDir, entry.Name()),
			ref:  mediaRef{Hash: parts[0], Index: parts[1]},
			size: info.Size(), modTime: info.ModTime(),
		})
		total += info.Size()
	}
	sort.Slice(files, func(i, j int) bool { return files[i].modTime.Before(files[j].modTime) })
	for _, file := range files {
		if total <= hotCacheMax && !hotExpired(file.ref, file.modTime) {
			continue
		}
		key := file.ref.Hash + "-" + file.ref.Index
		if cacheKeyInFlight(key) {
			continue
		}
		if err := updateIdleMeta(file.ref, func(current *cacheMeta) {
			current.HotSize = 0
			current.Finished = false
		}); err != nil {
			log.Printf("hot cache eviction metadata failed for %s: %v", key, err)
			continue
		}
		if err := os.Remove(file.path); err == nil {
			total -= file.size
			log.Printf("evicted hot continuation %s", filepath.Base(file.path))
		}
	}
}

func serveGateway(ctx context.Context, server *http.Server, owner *callbackLifecycle) error {
	defer owner.shutdown()
	result := make(chan error, 1)
	go func() { result <- server.ListenAndServe() }()
	select {
	case err := <-result:
		return err
	case <-ctx.Done():
	}
	shutdownCtx, cancel := context.WithTimeout(context.Background(), 25*time.Second)
	defer cancel()
	shutdownErr := server.Shutdown(shutdownCtx)
	if shutdownErr != nil {
		shutdownErr = errors.Join(shutdownErr, server.Close())
	}
	serveErr := <-result
	if errors.Is(serveErr, http.ErrServerClosed) {
		serveErr = nil
	}
	return errors.Join(shutdownErr, serveErr)
}

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	if err := os.MkdirAll(cacheDir, 0o750); err != nil {
		log.Fatal(err)
	}
	if err := os.MkdirAll(hotCacheDir, 0o750); err != nil {
		log.Fatal(err)
	}
	proxy := httputil.NewSingleHostReverseProxy(upstreamURL)
	proxy.ErrorHandler = func(writer http.ResponseWriter, request *http.Request, err error) {
		log.Printf("proxy failed: %v", err)
		http.Error(writer, "TorrServer unavailable", http.StatusBadGateway)
	}

	queue := make(chan mediaRef, 2048)
	priorityQueue := make(chan mediaRef, 128)
	for worker := 0; worker < prewarmWorkers; worker++ {
		go func() {
			for {
				var ref mediaRef
				priority := false
				select {
				case ref = <-priorityQueue:
					priority = true
				default:
					select {
					case ref = <-priorityQueue:
						priority = true
					case ref = <-queue:
					}
				}
				finish := beginForeground()
				warm(ref)
				finish()
				key := ref.Hash + "-" + ref.Index
				if priority {
					priorityQueued.Delete(key)
				} else {
					scheduled.Delete(key)
				}
			}
		}()
	}
	for worker := 0; worker < max(maintenanceWorkers, 1); worker++ {
		go maintenanceWorker()
	}
	readAheadCallbacks.startWorkers(readAheadCount)
	if bulkPrewarm {
		go func() {
			for {
				scanSTRMs()
				time.Sleep(scanInterval)
			}
		}()
	} else {
		log.Printf("bulk library prewarming disabled; workers reserved for request misses")
	}

	handler := http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
		if request.URL.Path == "/healthz" {
			writer.Header().Set("Content-Type", "application/json")
			fmt.Fprintf(writer,
				`{"ok":true,"hits":%d,"misses":%d,"readAheadActive":%d,"backgroundActive":%d,"backgroundLimit":%d,"maintenanceQueued":%d,"requestWarmQueued":%d,"laterWarmQueued":%d,"repairWarmQueued":%d,"viewerIdleSeconds":%d}`,
				cacheHits.Load(), cacheMisses.Load(), syncMapSize(&readAheadBusy),
				len(backgroundSlots), cap(backgroundSlots), syncMapSize(&maintenanceQueued),
				len(requestWarmQueue), len(laterWarmQueue), len(maintenanceQueue),
				viewerIdleSeconds(time.Now()))
			return
		}
		ref, media := mediaReference(request.URL)
		if handleCacheControl(writer, request, ref, media) {
			return
		}
		if media && request.Header.Get("X-STRM-Playback") == "true" {
			key := ref.Hash + "-" + ref.Index
			if value, exists := analysisUntil.Load(key); exists {
				lease, valid := value.(analysisLease)
				if valid && analysisUntil.CompareAndDelete(key, value) {
					clearReadAheadLeasePause(ref, lease.Token)
					if readAheadActive(ref) {
						enqueueReadAhead(ref)
					}
				}
			}
		}
		if media && request.Method == http.MethodGet &&
			request.Header.Get("X-STRM-No-Read-Ahead") != "true" &&
			!analysisPending(ref) {
			noteReadAheadActivity(ref, request.Context())
			finish := beginForeground()
			defer finish()
			if prefix, meta, err := loadCacheWithTouch(ref, false); err == nil {
				prefix.Close()
				resume := prioritizeSeek(request, ref, meta)
				defer resume()
			}
			enqueueReadAhead(ref)
		}
		if media && request.Method == http.MethodHead && request.Header.Get("X-STRM-Warm") == "enqueue" {
			finish := beginForeground()
			defer finish()
			if file, meta, err := loadCache(ref); err == nil {
				file.Close()
				serveCachedHead(writer, ref, meta)
				return
			}
			cacheMisses.Add(1)
			enqueuePriority(priorityQueue, ref)
			writer.WriteHeader(http.StatusAccepted)
			return
		}
		if media && request.Method == http.MethodHead && request.Header.Get("X-STRM-Warm") == "required" {
			finish := beginForeground()
			defer finish()
			if file, meta, err := loadCache(ref); err == nil {
				file.Close()
				serveCachedHead(writer, ref, meta)
				return
			}
			cacheMisses.Add(1)
			warmContext(request.Context(), ref)
			if file, meta, err := loadCache(ref); err == nil {
				file.Close()
				serveCachedHead(writer, ref, meta)
				return
			}
			http.Error(writer, "startup prefix is not cached yet", http.StatusServiceUnavailable)
			return
		}
		if media && request.Method == http.MethodHead {
			file, meta, err := loadCache(ref)
			if err == nil {
				file.Close()
				serveCachedHead(writer, ref, meta)
				return
			}
			cacheMisses.Add(1)
			enqueuePriority(priorityQueue, ref)
		}
		if media && request.Method == http.MethodGet {
			file, meta, err := loadCache(ref)
			if err == nil {
				defer file.Close()
				playback := &playbackWriter{ResponseWriter: writer}
				writer = playback
				defer func() {
					if latest, err := cachedStatus(ref); err == nil {
						notePlaybackEnd(ref, latest, request.Header.Get("Range"), playback.written)
					}
				}()
				if serveCachedRange(writer, request, ref, file, meta) {
					return
				}
			}
			cacheMisses.Add(1)
			enqueuePriority(priorityQueue, ref)
		}
		proxy.ServeHTTP(writer, request)
	})

	server := &http.Server{
		Addr:              listenAddr,
		Handler:           handler,
		ReadHeaderTimeout: 15 * time.Second,
		IdleTimeout:       2 * time.Minute,
	}
	log.Printf("listening on %s, prefix=%d, tail=%d, hot-max=%d, read-ahead=%d, workers=%d, idle-timeout=%s, bulk-prewarm=%t",
		listenAddr, prefixBytes, tailBytes, hotCacheMax, readAheadBytes, readAheadCount,
		readAheadIdle, bulkPrewarm)
	if err := serveGateway(ctx, server, readAheadCallbacks); err != nil {
		log.Fatal(err)
	}
}
