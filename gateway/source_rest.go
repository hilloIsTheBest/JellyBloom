package main

import (
	"sync"
	"time"
)

// A torrent that delivered nothing usually delivers nothing for its other
// files either, so the whole torrent rests instead of each file being tried.
var sourceRestSteps = []time.Duration{3 * time.Minute, 10 * time.Minute, 30 * time.Minute}

type sourceRest struct {
	Until    time.Time
	Silences int
}

type sourceRests struct {
	mu      sync.Mutex
	entries map[string]sourceRest
}

var restingSources = &sourceRests{entries: map[string]sourceRest{}}

func (s *sourceRests) record(hash string, delivered bool, now time.Time) {
	s.mu.Lock()
	defer s.mu.Unlock()
	for other, rest := range s.entries {
		if now.Sub(rest.Until) > 2*time.Hour {
			delete(s.entries, other)
		}
	}
	if delivered {
		delete(s.entries, hash)
		return
	}
	rest := s.entries[hash]
	if now.Before(rest.Until) {
		// Files tried at the same moment are one observation.
		return
	}
	rest.Silences++
	rest.Until = now.Add(sourceRestSteps[min(rest.Silences, len(sourceRestSteps))-1])
	s.entries[hash] = rest
}

func (s *sourceRests) resting(hash string, now time.Time) (sourceRest, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	rest, found := s.entries[hash]
	return rest, found && now.Before(rest.Until)
}
