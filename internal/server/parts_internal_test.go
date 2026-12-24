package server

import (
	"math/rand/v2"
	"testing"

	"github.com/CefasDb/cefasdb/internal/derived"
	"github.com/CefasDb/cefasdb/internal/placement"
	pebble "github.com/CefasDb/cefasdb/internal/storage/adapter/pebble"
)

// TestFirstPage takes the first rows of tables that the hashes of their keys spread over
// some parts. The first page of each part must nearly always do, and not have much more.
func TestFirstPage(t *testing.T) {
	half := placement.TokenRange{Start: 1 << 63}
	quarter := placement.TokenRange{Start: 1 << 62, End: 1 << 63}
	eighths := []placement.TokenRange{{End: 1 << 61}, {Start: 1 << 61, End: 1 << 62}}
	byRange := func(ranges ...[]placement.TokenRange) (parts []pebble.Part) {
		for _, r := range ranges {
			parts = append(parts, pebble.Part{Ranges: r})
		}
		return parts
	}
	var byNumber []pebble.Part
	for i := range uint64(9) {
		byNumber = append(byNumber, pebble.Part{Owns: func(token uint64) bool { return token%9 == i }})
	}
	for name, of := range map[string]struct {
		within placement.TokenRange
		parts  []pebble.Part
	}{
		"one part":        {parts: byRange([]placement.TokenRange{{}})},
		"unequal parts":   {parts: byRange([]placement.TokenRange{half}, []placement.TokenRange{quarter}, eighths[:1], eighths[1:])},
		"several ranges":  {parts: byRange([]placement.TokenRange{half, eighths[0]}, []placement.TokenRange{quarter, eighths[1]})},
		"a half of all":   {within: placement.TokenRange{End: 1 << 63}, parts: byRange([]placement.TokenRange{quarter}, eighths)},
		"parts by number": {parts: byNumber},
	} {
		q := ordered{within: of.within}
		for _, limit := range []int{1, 2, 10, 50, 500, 3000} {
			pages := make([]int, len(of.parts))
			read := 0
			for i, part := range of.parts {
				pages[i] = q.firstPage(part, len(of.parts), limit)
				read += pages[i]
			}
			if most := min(2*limit+3*len(pages), limit*len(pages)); read > most {
				t.Errorf("%s: the first pages for %d rows have %d, want at most %d", name, limit, read, most)
			}
			rng := rand.New(rand.NewPCG(uint64(limit), 7))
			reads := min(400, 100_000/limit)
			again := 0
			for range reads {
				got := make([]int, len(pages))
				for n := 1; n <= limit; {
					token := rng.Uint64()
					if !of.within.Contains(token) {
						continue
					}
					for i, part := range of.parts {
						// The rows after the last one of a page can be those of this part.
						if part.Has(token) {
							if got[i]++; got[i] == pages[i] && n < limit {
								again++
								n = limit
							}
						}
					}
					n++
				}
			}
			if again > reads/10 {
				t.Errorf("%s: %d of %d reads of %d rows need a second page", name, again, reads, limit)
			}
		}
	}

	sums := ordered{table: &derived.Table{}}
	if n := sums.firstPage(byNumber[0], 9, 50); n != 50 {
		t.Errorf("the first page of rows that all parts add to has %d, want 50", n)
	}
}
