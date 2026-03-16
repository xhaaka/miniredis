package main

import (
	"fmt"
	"sync/atomic"
	"testing"
	"time"
)

func TestTTLExpiry(t *testing.T) {
	c := NewCache(WithCapacity(1), WithShards(1))

	c.Set("key", "50ms", time.Duration(time.Millisecond*50))

	time.Sleep(time.Millisecond * 100)

	_, ok := c.Get("key")
	if ok {
		t.Fatal("key should not exist")
	}
}

func TestTTLNoExpiry(t *testing.T) {
	c := NewCache(WithCapacity(1), WithShards(1))
	c.Set("key", "exists", 0)
	time.Sleep(time.Millisecond * 100)
	v, ok := c.Get("key")
	if !ok {
		t.Fatal("key should  exist")
	}

	if v != "exists" {
		t.Fatal("key should be exists")
	}
}

func TestClose(t *testing.T) {
	c := NewCache(WithCapacity(1), WithShards(1))
	defer func() {
		if r := recover(); r == nil {
			t.Fatal("Close() called twice and didn't panic")
		}
	}()
	c.Close()
	c.Close()
}

func TestLRUEviction(t *testing.T) {
	c := NewCache(WithCapacity(1), WithShards(1))

	c.Set("key", "test", 0)
	c.Set("key2", "test", 0)

	_, ok := c.Get("key")
	if ok {
		t.Fatal("key should not exist")
	}

	_, ok = c.Get("key2")
	if !ok {
		t.Fatal("key2 should exist")
	}
}

func TestLRUGetUpdatesOrder(t *testing.T) {
	c := NewCache(WithCapacity(2), WithShards(1))

	c.Set("a", "test", 0)
	c.Set("b", "test", 0)
	c.Get("a")
	c.Set("c", "test", 0)

	_, ok := c.Get("b")
	if ok {
		t.Fatal("b should have been evicted")
	}

	_, ok = c.Get("a")
	if !ok {
		t.Fatal("a should still exist")
	}

	_, ok = c.Get("c")
	if !ok {
		t.Fatal("c should exist")
	}
}

func BenchmarkCacheSharded(b *testing.B) {
	c := NewCache(WithCapacity(1000), WithShards(16))
	var i atomic.Int64
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			n := i.Add(1)
			key := fmt.Sprintf("key-%d", n%100) // 100 разных ключей
			if n%2 == 0 {
				c.Set(key, n, 0)
			} else {
				c.Get(key)
			}
		}
	})
}

func BenchmarkCacheSingleShard(b *testing.B) {
	c := NewCache(WithCapacity(1000), WithShards(1))
	var i atomic.Int64
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			n := i.Add(1)
			key := fmt.Sprintf("key-%d", n%100) // 100 разных ключей
			if n%2 == 0 {
				c.Set(key, n, 0)
			} else {
				c.Get(key)
			}
		}
	})
}

func TestStats(t *testing.T) {
	c := NewCache(WithCapacity(1), WithShards(1))

	c.Set("a", "test", 0)
	c.Get("a")
	c.Get("nonexistant")
	c.Set("evict a", "test", 0)

	if c.Stats().Hits != 1 {
		t.Fatal("should be exactly one hit")
	}

	if c.Stats().Misses != 1 {
		t.Fatal("should be exactly one miss")
	}

	if c.Stats().Evictions != 1 {
		t.Fatal("should be exactly one eviction")
	}

	if c.Stats().CurrentSize != 1 {
		t.Fatal("should be exactly current size == 1")
	}
}
