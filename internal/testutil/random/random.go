// Package random lets a longer test run try what the usual one, which has to end within the
// time limit of the CI, leaves out:
//
//	CEFAS_TEST_SEED=7 CEFAS_TEST_ROUNDS=4 go test -race -timeout 60m ./internal/server
package random

import (
	"os"
	"strconv"
)

// Seed returns the seed for a random test: CEFAS_TEST_SEED, or 1.
func Seed() uint64 { return setting("CEFAS_TEST_SEED") }

// Rounds returns how many rounds a random test makes: CEFAS_TEST_ROUNDS times as many as
// usual.
func Rounds(usual int) int { return usual * int(setting("CEFAS_TEST_ROUNDS")) }

// Seeds returns the seeds of a random test that has several: Rounds(usual), and others for each
// CEFAS_TEST_SEED.
func Seeds(usual int) []uint64 {
	seeds := make([]uint64, Rounds(usual))
	for i := range seeds {
		seeds[i] = (Seed()-1)*uint64(len(seeds)) + uint64(i)
	}
	return seeds
}

// Case says whether to try the case i. A usual run tries one of n, and the seed says which.
func Case(i, n int) bool { return (i+int(Seed()))%n < Rounds(1) }

func setting(name string) uint64 {
	if value, err := strconv.ParseUint(os.Getenv(name), 10, 32); err == nil && value > 0 {
		return value
	}
	return 1
}
