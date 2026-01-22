package kafka

import (
	"sync"
	"time"
)

// DeduplicationCache prevents processing duplicate events
// Uses in-memory cache with TTL-based cleanup
type DeduplicationCache struct {
	mu      sync.RWMutex
	cache   map[string]time.Time // eventID -> timestamp
	ttl     time.Duration
	stopCh  chan struct{}
	stopped bool
}

// NewDeduplicationCache creates a new deduplication cache
func NewDeduplicationCache(ttl time.Duration) *DeduplicationCache {
	dc := &DeduplicationCache{
		cache:  make(map[string]time.Time),
		ttl:    ttl,
		stopCh: make(chan struct{}),
	}

	// Start cleanup goroutine
	go dc.cleanupLoop()

	return dc
}

// Add adds an event ID to the cache
// Returns true if added, false if already exists
func (dc *DeduplicationCache) Add(eventID string) bool {
	dc.mu.Lock()
	defer dc.mu.Unlock()

	if _, exists := dc.cache[eventID]; exists {
		return false
	}

	dc.cache[eventID] = time.Now()
	return true
}

// Contains checks if an event ID exists in the cache
func (dc *DeduplicationCache) Contains(eventID string) bool {
	dc.mu.RLock()
	defer dc.mu.RUnlock()

	_, exists := dc.cache[eventID]
	return exists
}

// Size returns the current cache size (for monitoring)
func (dc *DeduplicationCache) Size() int {
	dc.mu.RLock()
	defer dc.mu.RUnlock()

	return len(dc.cache)
}

// cleanupLoop periodically removes expired entries
func (dc *DeduplicationCache) cleanupLoop() {
	ticker := time.NewTicker(dc.ttl / 2) // Clean up at half the TTL interval
	defer ticker.Stop()

	for {
		select {
		case <-ticker.C:
			dc.cleanup()
		case <-dc.stopCh:
			return
		}
	}
}

// cleanup removes expired entries
func (dc *DeduplicationCache) cleanup() {
	dc.mu.Lock()
	defer dc.mu.Unlock()

	now := time.Now()
	for eventID, timestamp := range dc.cache {
		if now.Sub(timestamp) > dc.ttl {
			delete(dc.cache, eventID)
		}
	}
}

// Close stops the cleanup goroutine
func (dc *DeduplicationCache) Close() {
	dc.mu.Lock()
	defer dc.mu.Unlock()

	if !dc.stopped {
		close(dc.stopCh)
		dc.stopped = true
	}
}
