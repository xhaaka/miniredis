package main

import (
	"container/list"
	"hash/fnv"
	"sync"
	"sync/atomic"
	"time"
)

//Task
//Implement a thread-safe in-memory key-value store.
//Acceptance criteria
//
//Set(key string, value any) stores a value
//Get(key string) (any, bool) retrieves it, returns false if missing
//Delete(key string) removes a key
//Safe for concurrent use from multiple goroutines
//Has basic unit tests including concurrent access
//
//Constraints
//
//No external packages
//Do not use sync.Map — use a plain map with explicit locking
//Must pass go test -race
//
//What to think about before coding
//
//What kind of lock do you need — and why not just sync.Mutex?
//What should Get return if the key doesn't exist?
//How do you test concurrent safety without just hoping it works?

var _ cacheI = (*Cache)(nil)

type shard struct {
	memory    map[string]*list.Element
	list      *list.List
	mutex     sync.Mutex
	done      chan struct{}
	capacity  int
	hits      int64
	misses    int64
	evictions int64
}

type CacheStats struct {
	Hits        int64
	Misses      int64
	Evictions   int64
	CurrentSize int64
}

type Cache struct {
	shards []*shard
	n      int
}

type Value struct {
	key       string
	v         any
	expiresAt time.Time
}

type cacheI interface {
	Set(key string, value any, ttl time.Duration)
	Get(key string) (any, bool)
	Delete(key string)
	Close()
	Stats() CacheStats
}

type options struct {
	capacity        int
	shards          int
	cleanupInterval time.Duration
}

type Option func(*options)

func main() {
	c := NewCache(WithCapacity(10), WithShards(2))
	c.Set("key", "key", 0)
}

func NewCache(opts ...Option) *Cache {
	o := &options{
		capacity:        100,
		shards:          16,
		cleanupInterval: time.Second,
	}

	for _, opt := range opts {
		opt(o)
	}

	if o.capacity < o.shards {
		panic("capacity must be >= shards")
	}

	cache := &Cache{
		shards: make([]*shard, 0, o.shards),
		n:      o.shards,
	}

	for range o.shards {
		c := &shard{
			list:     list.New(),
			done:     make(chan struct{}),
			capacity: o.capacity / o.shards,
			memory:   make(map[string]*list.Element),
		}

		go func() {
			ticker := time.NewTicker(o.cleanupInterval)
			defer ticker.Stop()

			for {
				select {
				case <-ticker.C:
					c.cleanup()
				case <-c.done:
					return // stop goroutine
				}
			}
		}()

		cache.shards = append(cache.shards, c)
	}

	return cache
}

func (c *Cache) getShard(key string) *shard {
	hash := fnv.New32a()
	hash.Write([]byte(key))
	return c.shards[int(hash.Sum32()&uint32(c.n-1))]
}

func (c *Cache) Set(key string, value any, ttl time.Duration) {
	sh := c.getShard(key)

	sh.mutex.Lock()
	defer sh.mutex.Unlock()

	t := time.Now().Add(ttl)
	if ttl == 0 {
		t = time.Time{}
	}

	// если ключ уже есть — обнови значение и перемести в начало
	if elem, ok := sh.memory[key]; ok {
		elem.Value = &Value{
			key:       key,
			expiresAt: t,
			v:         value,
		}
		sh.list.MoveToFront(elem)
		return
	}

	// если достигли capacity — вытесни LRU (Back)
	if sh.list.Len() >= sh.capacity {
		tail := sh.list.Back()
		delete(sh.memory, tail.Value.(*Value).key)
		sh.list.Remove(tail)
		sh.evictions++
	}

	sh.list.PushFront(&Value{
		key:       key,
		expiresAt: t,
		v:         value,
	})
	sh.memory[key] = sh.list.Front()
}

func (c *Cache) Get(key string) (any, bool) {
	sh := c.getShard(key)
	sh.mutex.Lock()
	defer sh.mutex.Unlock()

	elem, ok := sh.memory[key]
	if !ok {
		sh.misses++
		return nil, false
	}

	val := elem.Value.(*Value)

	// проверь TTL
	// если истёк — удали из map и list, верни false
	if !val.expiresAt.IsZero() && time.Now().After(val.expiresAt) {
		delete(sh.memory, elem.Value.(*Value).key)
		sh.list.Remove(elem)
		sh.misses++
		return nil, false
	}

	sh.hits++
	sh.list.MoveToFront(elem)
	return val.v, true
	// перемести в начало
	// верни значение
}

func (c *Cache) Delete(key string) {
	sh := c.getShard(key)
	sh.mutex.Lock()
	defer sh.mutex.Unlock()
	elem, ok := sh.memory[key]
	if !ok {
		return
	}

	sh.list.Remove(elem)
	delete(sh.memory, key)
}

func (c *Cache) Close() {
	for _, sh := range c.shards {
		close(sh.done)
	}
}

func (sh *shard) cleanup() {

	sh.mutex.Lock()
	defer sh.mutex.Unlock()
	for k, elem := range sh.memory {
		val := elem.Value.(*Value)
		if !val.expiresAt.IsZero() && val.expiresAt.Before(time.Now()) {
			sh.list.Remove(elem)
			delete(sh.memory, k)
		}
	}
}

func WithCapacity(capacity int) Option {
	if capacity <= 0 {
		panic("capacity must be greater than zero")
	}

	return func(o *options) {
		o.capacity = capacity
	}
}

func WithShards(shards int) Option {
	if shards < 1 || shards&(shards-1) != 0 {
		panic("shards must be power of 2")
	}
	return func(o *options) {
		o.shards = shards
	}
}

func WithCleanupInterval(cleanupInterval time.Duration) Option {
	return func(o *options) {
		o.cleanupInterval = cleanupInterval
	}
}

func (c *Cache) Stats() CacheStats {
	var stats CacheStats

	for _, sh := range c.shards {
		stats.Hits += atomic.LoadInt64(&sh.hits)
		stats.Misses += atomic.LoadInt64(&sh.misses)
		stats.Evictions += atomic.LoadInt64(&sh.evictions)
		stats.CurrentSize += +int64(len(sh.memory))
	}
	return stats
}
