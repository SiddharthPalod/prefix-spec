package radix

import (
	"fmt"
	"sync"
	"testing"
	"time"
)

func TestHashBlocksSharedPrefix(t *testing.T) {
	shared := "one two three four five six seven eight"
	h1 := HashBlocks(shared+" nine ten", 4)
	h2 := HashBlocks(shared+" eleven twelve", 4)

	if len(h1) != 3 || len(h2) != 3 {
		t.Fatalf("expected 3 blocks, got %d and %d", len(h1), len(h2))
	}
	if h1[0] != h2[0] || h1[1] != h2[1] {
		t.Fatalf("expected first 2 prefix blocks to match, got %v vs %v", h1, h2)
	}
	if h1[2] == h2[2] {
		t.Fatalf("expected diverging 3rd block hash")
	}
}

func TestTreeLongestMatchAndEviction(t *testing.T) {
	tree := NewTree(4, time.Minute)
	h1 := HashBlocks("a b c d e f", 2) // 3 blocks
	tree.Insert(h1, "w1")

	hQuery := HashBlocks("a b c d x y", 2) // matches first 2 blocks
	matched := tree.Match(hQuery)
	if matched["w1"] != 2 {
		t.Fatalf("expected 2 matched blocks for w1, got %d", matched["w1"])
	}

	// Insert another 3-block chain (total > maxNodes=4) to trigger LRU eviction
	h2 := HashBlocks("1 2 3 4 5 6", 2)
	tree.Insert(h2, "w2")
	if tree.Len() > 4 {
		t.Fatalf("expected tree.Len() <= 4 after eviction, got %d", tree.Len())
	}
}

func TestTreeRemoveWorkerAndConcurrency(t *testing.T) {
	tree := NewTree(1000, time.Minute)
	var wg sync.WaitGroup
	for i := 0; i < 16; i++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			h := HashBlocks(fmt.Sprintf("sys prompt block %d extra tokens", id%4), 2)
			w := fmt.Sprintf("w%d", id%2)
			tree.Insert(h, w)
			_ = tree.Match(h)
		}(i)
	}
	wg.Wait()

	tree.RemoveWorker("w0")
	h := HashBlocks("sys prompt block 0 extra tokens", 2)
	if m := tree.Match(h); m["w0"] != 0 {
		t.Fatalf("expected w0 to be purged, got matched=%d", m["w0"])
	}
}

func TestTreeTTLExpiryAndEmptyPrompt(t *testing.T) {
	if hashes := HashBlocks("   \n\t  ", 4); hashes != nil {
		t.Fatalf("expected nil hashes for whitespace prompt, got %v", hashes)
	}

	tree := NewTree(100, 15*time.Millisecond)
	h := HashBlocks("alpha beta gamma delta", 2)
	tree.Insert(h, "w1")

	if m := tree.Match(h); m["w1"] != 2 {
		t.Fatalf("expected immediate match=2, got %d", m["w1"])
	}

	time.Sleep(30 * time.Millisecond)
	if m := tree.Match(h); m["w1"] != 0 {
		t.Fatalf("expected expired TTL match=0, got %d", m["w1"])
	}
}
