package radix

import (
	"container/list"
	"sync"
	"time"
)

type workerEdge struct {
	lastSeen time.Time
}

type node struct {
	hash     uint64
	parent   *node
	children map[uint64]*node
	workers  map[string]*workerEdge
	lruElem  *list.Element
}

// Tree is a thread-safe, LRU-bounded prefix trie mapping block-hash chains to worker affinity.
type Tree struct {
	mu       sync.RWMutex
	root     *node
	lru      *list.List
	maxNodes int
	ttl      time.Duration
	nodes    int
}

// NewTree creates a Tree bounded to maxNodes entries with an optional freshness TTL.
func NewTree(maxNodes int, ttl time.Duration) *Tree {
	if maxNodes <= 0 {
		maxNodes = 4096
	}
	if ttl <= 0 {
		ttl = 10 * time.Minute
	}
	return &Tree{
		root: &node{
			children: make(map[uint64]*node),
			workers:  make(map[string]*workerEdge),
		},
		lru:      list.New(),
		maxNodes: maxNodes,
		ttl:      ttl,
	}
}

// Insert records or refreshes workerID affinity along the block-hash chain hashes.
func (t *Tree) Insert(hashes []uint64, workerID string) {
	if len(hashes) == 0 || workerID == "" {
		return
	}

	now := time.Now()
	t.mu.Lock()
	defer t.mu.Unlock()

	cur := t.root
	for _, h := range hashes {
		child, ok := cur.children[h]
		if !ok {
			child = &node{
				hash:     h,
				parent:   cur,
				children: make(map[uint64]*node),
				workers:  make(map[string]*workerEdge),
			}
			cur.children[h] = child
			child.lruElem = t.lru.PushFront(child)
			t.nodes++
		} else if child.lruElem != nil {
			t.lru.MoveToFront(child.lruElem)
		}

		if edge, exists := child.workers[workerID]; exists {
			edge.lastSeen = now
		} else {
			child.workers[workerID] = &workerEdge{lastSeen: now}
		}
		cur = child
	}

	t.evictExcessLocked()
}

// Match walks the longest matching prefix of hashes and returns matched block counts per worker.
func (t *Tree) Match(hashes []uint64) map[string]int {
	if len(hashes) == 0 {
		return nil
	}

	now := time.Now()
	t.mu.RLock()
	defer t.mu.RUnlock()

	matched := make(map[string]int)
	cur := t.root
	for depth, h := range hashes {
		child, ok := cur.children[h]
		if !ok {
			break
		}
		for w, edge := range child.workers {
			if now.Sub(edge.lastSeen) <= t.ttl {
				matched[w] = depth + 1
			}
		}
		cur = child
	}
	return matched
}

// RemoveWorker purges all cached prefix edges for workerID (e.g., on worker failure or reset).
func (t *Tree) RemoveWorker(workerID string) {
	if workerID == "" {
		return
	}
	t.mu.Lock()
	defer t.mu.Unlock()

	for elem := t.lru.Front(); elem != nil; elem = elem.Next() {
		n := elem.Value.(*node)
		delete(n.workers, workerID)
	}
}

// RemoveWorkerPrefix removes workerID affinity along hashes and any orphaned
// descendant turns under the same leading block.
func (t *Tree) RemoveWorkerPrefix(hashes []uint64, workerID string) {
	if len(hashes) == 0 || workerID == "" {
		return
	}
	t.mu.Lock()
	defer t.mu.Unlock()

	if rootChild, ok := t.root.children[hashes[0]]; ok {
		t.removeWorkerSubtreeLocked(rootChild, workerID)
	}
}

func (t *Tree) removeWorkerSubtreeLocked(n *node, workerID string) {
	delete(n.workers, workerID)
	for _, child := range n.children {
		t.removeWorkerSubtreeLocked(child, workerID)
	}
}

// Len returns the number of prefix nodes currently stored in the tree.
func (t *Tree) Len() int {
	t.mu.RLock()
	defer t.mu.RUnlock()
	return t.nodes
}

func (t *Tree) evictExcessLocked() {
	for t.nodes > t.maxNodes {
		back := t.lru.Back()
		if back == nil {
			return
		}
		n := back.Value.(*node)
		t.lru.Remove(back)
		if n.parent != nil {
			delete(n.parent.children, n.hash)
		}
		// Remove any orphaned subtree nodes beneath n as well.
		t.nodes -= t.removeSubtreeLocked(n)
	}
}

func (t *Tree) removeSubtreeLocked(n *node) int {
	removed := 1
	for _, child := range n.children {
		if child.lruElem != nil {
			t.lru.Remove(child.lruElem)
		}
		removed += t.removeSubtreeLocked(child)
	}
	n.children = nil
	n.workers = nil
	return removed
}
