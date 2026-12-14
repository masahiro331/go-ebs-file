package ebsfile

import "sync"

var (
	_ Cache[string, []byte] = &mockCache[string, []byte]{}
	_ Cache[int64, []byte]  = &mockCache[int64, []byte]{}
	_ Cache[string, []byte] = &lockedCache[string, []byte]{}
)

// Cache stores the blocks read from a snapshot. A reader serializes its calls
// to the Cache, so a Cache shared by several readers must be safe for
// concurrent use, but one used by a single reader need not be.
type Cache[K comparable, V any] interface {
	// Add cache data
	Add(key K, value V) bool

	// Get returns key's value from the cache
	Get(key K) (value V, ok bool)
}

type mockCache[K comparable, V any] struct{}

func (c *mockCache[K, V]) Add(_ K, _ V) bool {
	return false
}

func (c *mockCache[K, V]) Get(_ K) (v V, ok bool) {
	return
}

// lockedCache serializes the calls to c, because one ReadAt calls the Cache
// from several goroutines.
type lockedCache[K comparable, V any] struct {
	mu sync.Mutex
	c  Cache[K, V]
}

func (l *lockedCache[K, V]) Add(key K, value V) bool {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.c.Add(key, value)
}

func (l *lockedCache[K, V]) Get(key K) (V, bool) {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.c.Get(key)
}
