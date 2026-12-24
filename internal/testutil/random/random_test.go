package random

import "testing"

func TestSettings(t *testing.T) {
	for _, tc := range []struct {
		seed, rounds string
		wantSeed     uint64
		wantRounds   int
	}{{"", "", 1, 3}, {"7", "4", 7, 12}, {"x", "0", 1, 3}} {
		t.Setenv("CEFAS_TEST_SEED", tc.seed)
		t.Setenv("CEFAS_TEST_ROUNDS", tc.rounds)
		if seed, rounds := Seed(), Rounds(3); seed != tc.wantSeed || rounds != tc.wantRounds {
			t.Errorf("with %+v the seed is %d, and there are %d rounds", tc, seed, rounds)
		}
		if seeds := Seeds(3); len(seeds) != tc.wantRounds || seeds[0] != (tc.wantSeed-1)*uint64(tc.wantRounds) || seeds[1] != seeds[0]+1 {
			t.Errorf("with %+v the seeds are %v", tc, seeds)
		}
		cases := 0
		for i := range 12 {
			if Case(i, 6) {
				cases++
			}
		}
		if want := 2 * tc.wantRounds / 3; cases != want {
			t.Errorf("with %+v there are %d of 12 cases, want %d", tc, cases, want)
		}
	}
}
