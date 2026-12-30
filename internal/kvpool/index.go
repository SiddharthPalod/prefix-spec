package kvpool

import (
	"container/list"
	"fmt"
	"sync"
	"time"
)

// Entry tracks a prefix hash's current tier, owning worker, and Tier-2 artifact name.
type Entry struct {
	PrefixHash   uint64
	Tier         Tier
	WorkerID     string
	ArtifactName string
	SizeBytes    int64
	LastUsed     time.Time
	PinnedUntil  time.Time
	lruElem      *list.Element
}

// Index is a thread-safe global metadata registry mapping prefix block hashes to KV tiers.
type Index struct {
	mu         sync.RWMutex
	entries    map[uint64]*Entry
	lru        *list.List
	maxEntries int
	ttl        time.Duration
}

// NewIndex creates a bounded Index with LRU eviction and freshness TTL.
func NewIndex(maxEntries int, ttl time.Duration) *Index {
	if maxEntries <= 0 {
		maxEntries = 4096
	}
	if ttl <= 0 {
		ttl = 30 * time.Minute
	}
	return &Index{
		entries:    make(map[uint64]*Entry),
		lru:        list.New(),
		maxEntries: maxEntries,
		ttl:        ttl,
	}
}

// Lookup finds the deepest matching prefix hash in hashes and returns a copy of the Entry
// along with the 1-based matched block count.
func (idx *Index) Lookup(hashes []uint64) (Entry, int) {
	if len(hashes) == 0 {
		return Entry{Tier: TierMiss}, 0
	}

	now := time.Now()
	idx.mu.RLock()
	defer idx.mu.RUnlock()

	for i := len(hashes) - 1; i >= 0; i-- {
		e, ok := idx.entries[hashes[i]]
		if !ok {
			continue
		}
		if now.Sub(e.LastUsed) > idx.ttl && now.After(e.PinnedUntil) {
			continue
		}
		return *e, i + 1
	}
	return Entry{Tier: TierMiss}, 0
}

// Upsert inserts or updates metadata for prefixHash and refreshes its LRU position and lease.
func (idx *Index) Upsert(prefixHash uint64, tier Tier, workerID, artifact string, sizeBytes int64, lease time.Duration) {
	if prefixHash == 0 {
		return
	}
	if artifact == "" {
		artifact = fmt.Sprintf("kv_%x.bin", prefixHash)
	}

	now := time.Now()
	idx.mu.Lock()
	defer idx.mu.Unlock()

	if e, ok := idx.entries[prefixHash]; ok {
		e.Tier = tier
		e.WorkerID = workerID
		e.ArtifactName = artifact
		if sizeBytes > 0 {
			e.SizeBytes = sizeBytes
		}
		e.LastUsed = now
		if lease > 0 {
			e.PinnedUntil = now.Add(lease)
		}
		idx.lru.MoveToFront(e.lruElem)
		return
	}

	e := &Entry{
		PrefixHash:   prefixHash,
		Tier:         tier,
		WorkerID:     workerID,
		ArtifactName: artifact,
		SizeBytes:    sizeBytes,
		LastUsed:     now,
	}
	if lease > 0 {
		e.PinnedUntil = now.Add(lease)
	}
	e.lruElem = idx.lru.PushFront(e)
	idx.entries[prefixHash] = e
	idx.evictExcessLocked(now)
}

// DemoteWorker marks all TierHotGPU entries owned by workerID as TierCPU so surviving
// Tier-2 artifacts can be hydrated onto other healthy workers after a restart or failure.
func (idx *Index) DemoteWorker(workerID string) {
	if workerID == "" {
		return
	}
	idx.mu.Lock()
	defer idx.mu.Unlock()
	for _, e := range idx.entries {
		if e.WorkerID == workerID && e.Tier == TierHotGPU {
			e.Tier = TierCPU
			e.WorkerID = ""
		}
	}
}

// DemotePrefix demotes a single prefixHash from TierHotGPU on workerID to TierCPU
// when evicted from the worker's hot GPU slot cache.
func (idx *Index) DemotePrefix(prefixHash uint64, workerID string) {
	if prefixHash == 0 || workerID == "" {
		return
	}
	idx.mu.Lock()
	defer idx.mu.Unlock()
	if e, ok := idx.entries[prefixHash]; ok && e.WorkerID == workerID && e.Tier == TierHotGPU {
		e.Tier = TierCPU
		e.WorkerID = ""
	}
}

// MarkOffloaded records the persisted Tier-2 artifact size for prefixHash without
// demoting an entry that is still hot on workerID.
func (idx *Index) MarkOffloaded(prefixHash uint64, workerID, artifact string, sizeBytes int64, lease time.Duration) {
	if prefixHash == 0 || sizeBytes <= 0 {
		return
	}
	if artifact == "" {
		artifact = fmt.Sprintf("kv_%x.bin", prefixHash)
	}
	now := time.Now()
	idx.mu.Lock()
	defer idx.mu.Unlock()
	if e, ok := idx.entries[prefixHash]; ok {
		e.ArtifactName = artifact
		e.SizeBytes = sizeBytes
		e.LastUsed = now
		if lease > 0 {
			e.PinnedUntil = now.Add(lease)
		}
		idx.lru.MoveToFront(e.lruElem)
		return
	}
	e := &Entry{
		PrefixHash:   prefixHash,
		Tier:         TierCPU,
		ArtifactName: artifact,
		SizeBytes:    sizeBytes,
		LastUsed:     now,
	}
	if lease > 0 {
		e.PinnedUntil = now.Add(lease)
	}
	e.lruElem = idx.lru.PushFront(e)
	idx.entries[prefixHash] = e
	idx.evictExcessLocked(now)
}

// Len returns the number of entries currently tracked.
func (idx *Index) Len() int {
	idx.mu.RLock()
	defer idx.mu.RUnlock()
	return len(idx.entries)
}

func (idx *Index) evictExcessLocked(now time.Time) {
	for len(idx.entries) > idx.maxEntries {
		var victim *Entry
		for elem := idx.lru.Back(); elem != nil; elem = elem.Prev() {
			cand := elem.Value.(*Entry)
			if now.After(cand.PinnedUntil) {
				victim = cand
				break
			}
		}
		if victim == nil {
			back := idx.lru.Back()
			if back == nil {
				return
			}
			victim = back.Value.(*Entry)
		}
		idx.lru.Remove(victim.lruElem)
		delete(idx.entries, victim.PrefixHash)
	}
}
