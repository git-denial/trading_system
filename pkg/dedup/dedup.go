package dedup

import (
	"sync"
	"time"
)

const numShards = 64

type node struct {
	key       string
	expiresAt time.Time
	prev      *node
	next      *node
}

type shard struct {
	mu      sync.Mutex
	maxSize int
	entries map[string]*node
	head    *node // Oldest item
	tail    *node // Newest item
}

// Cache provides thread-safe, low-latency, sharded TTL deduplication with O(1) operations.
type Cache struct {
	shards [numShards]*shard
	ttl    time.Duration
}

// New creates a sharded dedup cache.
func New(ttl time.Duration, maxSize int) *Cache {
	if ttl <= 0 {
		ttl = 15 * time.Minute
	}
	if maxSize <= 0 {
		maxSize = 100000
	}

	shardMaxSize := maxSize / numShards
	if shardMaxSize < 16 {
		shardMaxSize = 16
	}

	c := &Cache{
		ttl: ttl,
	}

	for i := 0; i < numShards; i++ {
		c.shards[i] = &shard{
			maxSize: shardMaxSize,
			entries: make(map[string]*node, shardMaxSize),
		}
	}

	return c
}

// fast FNV-1a hash for string keys
func getShardIndex(key string) uint32 {
	var h uint32 = 2166136261
	for i := 0; i < len(key); i++ {
		h ^= uint32(key[i])
		h *= 16777619
	}
	return h % numShards
}

// CheckOrSet returns true if the key is already present and not expired (a duplicate).
// Returns false if new, immediately storing it. Operates in O(1) time.
func (c *Cache) CheckOrSet(key string) bool {
	if key == "" {
		return false
	}

	s := c.shards[getShardIndex(key)]
	now := time.Now()

	s.mu.Lock()
	defer s.mu.Unlock()

	// 1. O(1) eviction of expired entries from the head (oldest)
	s.evictExpired(now)

	// 2. Check existence
	if _, exists := s.entries[key]; exists {
		return true // Duplicate found
		
	}

	// 3. O(1) eviction if capacity is reached (remove oldest head)
	if len(s.entries) >= s.maxSize {
		if s.head != nil {
			s.removeNode(s.head)
		}
	}

	// 4. Insert new node at tail
	newNode := &node{
		key:       key,
		expiresAt: now.Add(c.ttl),
	}
	s.appendTail(newNode)
	s.entries[key] = newNode

	return false
}

// Check returns true if key exists and is not expired without marking it.
func (c *Cache) Check(key string) bool {
	if key == "" {
		return false
	}
	s := c.shards[getShardIndex(key)]
	now := time.Now()

	s.mu.Lock()
	defer s.mu.Unlock()

	if n, exists := s.entries[key]; exists {
		if now.Before(n.expiresAt) {
			return true
		}
		s.removeNode(n)
	}
	return false
}

// Set explicitly marks a key as processed (use after successful publishing/persistence).
func (c *Cache) Set(key string) {
	if key == "" {
		return
	}
	s := c.shards[getShardIndex(key)]
	now := time.Now()

	s.mu.Lock()
	defer s.mu.Unlock()

	s.evictExpired(now)

	if n, exists := s.entries[key]; exists {
		s.removeNode(n)
	}

	if len(s.entries) >= s.maxSize {
		s.removeNode(s.head)
	}

	newNode := &node{
		key:       key,
		expiresAt: now.Add(c.ttl),
	}
	s.appendTail(newNode)
	s.entries[key] = newNode
}

// Remove explicitly removes a key (useful for rollbacks on error).
func (c *Cache) Remove(key string) {
	if key == "" {
		return
	}
	s := c.shards[getShardIndex(key)]

	s.mu.Lock()
	defer s.mu.Unlock()

	if n, exists := s.entries[key]; exists {
		s.removeNode(n)
	}
}

// --- Internal O(1) Doubly Linked List Operations ---

func (s *shard) evictExpired(now time.Time) {
	// Since entries are added in chronological order, s.head is always the oldest.
	for s.head != nil && !now.Before(s.head.expiresAt) {
		s.removeNode(s.head)
	}
}

func (s *shard) removeNode(n *node) {
	delete(s.entries, n.key)

	if n.prev != nil {
		n.prev.next = n.next
	} else {
		s.head = n.next
	}

	if n.next != nil {
		n.next.prev = n.prev
	} else {
		s.tail = n.prev
	}

	n.prev = nil
	n.next = nil
}

func (s *shard) appendTail(n *node) {
	if s.tail == nil {
		s.head = n
		s.tail = n
		return
	}
	s.tail.next = n
	n.prev = s.tail
	s.tail = n
}
