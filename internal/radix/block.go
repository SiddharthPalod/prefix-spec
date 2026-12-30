package radix

import (
	"hash/fnv"
	"strings"
)

// DefaultBlockSize is the default number of whitespace-delimited tokens per prefix block.
const DefaultBlockSize = 16

// HashBlocks splits prompt into fixed-size blocks and returns a chained 64-bit FNV-1a
// hash for each block so identical prefixes yield identical hash chains.
func HashBlocks(prompt string, blockSize int) []uint64 {
	if blockSize <= 0 {
		blockSize = DefaultBlockSize
	}
	tokens := strings.Fields(prompt)
	if len(tokens) == 0 {
		return nil
	}

	numBlocks := (len(tokens) + blockSize - 1) / blockSize
	hashes := make([]uint64, 0, numBlocks)

	var prev uint64 = 14695981039346656037 // FNV-1a offset basis
	for start := 0; start < len(tokens); start += blockSize {
		end := start + blockSize
		if end > len(tokens) {
			end = len(tokens)
		}
		h := fnv.New64a()
		var buf [8]byte
		for i := 0; i < 8; i++ {
			buf[i] = byte(prev >> (i * 8))
		}
		_, _ = h.Write(buf[:])
		for i := start; i < end; i++ {
			_, _ = h.Write([]byte(tokens[i]))
			_, _ = h.Write([]byte{' '})
		}
		prev = h.Sum64()
		hashes = append(hashes, prev)
	}
	return hashes
}
