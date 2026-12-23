package placement

import (
	"errors"
	"fmt"
	"math"
	"os"
	"path/filepath"
	"reflect"
	"slices"
	"sync"
	"testing"
)

func TestTokenRangeSets(t *testing.T) {
	const top = math.MaxUint64
	tokens := []uint64{0, 1, 9, 10, 11, 19, 20, 21, 29, 30, 31, top - 1, top}
	ranges := []TokenRange{{}, {Start: 7, End: 7}, {End: 10}, {Start: 10, End: 30}, {Start: 20}, {Start: 20, End: 10}, {Start: top}, {Start: top, End: 1}, {Start: 10, End: 11}}
	has := func(set []TokenRange, token uint64) int {
		n := 0
		for _, r := range set {
			if r.Contains(token) {
				n++
			}
		}
		return n
	}
	for _, a := range ranges {
		for _, token := range tokens {
			if got := has(a.Unwrap(), token); (got == 1) != a.Contains(token) || got > 1 {
				t.Errorf("Unwrap(%v) = %v: %d ranges have token %d", a, a.Unwrap(), got, token)
			}
		}
		for _, b := range ranges {
			both := IntersectTokenRanges([]TokenRange{a}, []TokenRange{b})
			for _, r := range both {
				if r.Start > r.End && r.End != 0 {
					t.Errorf("%v of %v and %v goes past the end of the token space", r, a, b)
				}
			}
			for _, token := range tokens {
				want := 0
				if a.Contains(token) && b.Contains(token) {
					want = 1
				}
				if got := has(both, token); got != want {
					t.Errorf("%v and %v = %v: %d ranges have token %d, want %d", a, b, both, got, token, want)
				}
			}
		}
	}
	whole := []TokenRange{{}}
	parts := []TokenRange{{End: 10}, {Start: 10}}
	if got := IntersectTokenRanges(parts, whole); !slices.Equal(got, parts) {
		t.Errorf("parts of the whole space = %v, want %v", got, parts)
	}
}

// TestCatalogStaysAsItIs passes one catalog to everything that reads one, at the
// same time. None may change it, not even to bring it into its normal form.
func TestCatalogStaysAsItIs(t *testing.T) {
	cat := PlacementCatalog{
		Shards: []ShardPlacement{
			{ID: 1, Ranges: []TokenRange{{Start: 1 << 63}}, Voters: []string{"n2", "n1"}, LeaderHint: "n9"},
			{ID: 0, Ranges: []TokenRange{{End: 1 << 63}}, Voters: []string{"n2", "n1"}, NonVoters: []string{"n4", "n3"}},
		},
		Nodes: map[string]NodeDescriptor{"n1": {Capacity: NodeCapacity{Tags: []string{"b", "a"}}}, "n2": {}},
	}
	want := cat.Clone()
	path := filepath.Join(t.TempDir(), "placement.json")
	var readers sync.WaitGroup
	for _, read := range []func() error{
		func() error { return ValidatePlacement(cat) },
		func() error { _, err := EncodePlacement(cat); return err },
		func() error { return SavePlacementFile(path, cat) },
		func() error { BackfillLeaderHints(cat); return nil },
		func() error { AuditPlacementCatalog(cat, PlacementAuditRequest{}); return nil },
		func() error {
			_, err := BuildPlacementPlan(cat, PlacementPlanRequest{Operation: PlacementOperationSplit, ShardID: 1})
			return err
		},
	} {
		for range 2 {
			readers.Go(func() {
				if err := read(); err != nil {
					t.Error(err)
				}
			})
		}
	}
	readers.Wait()
	if !reflect.DeepEqual(cat, want) {
		t.Fatalf("the catalog is now %+v, it was %+v", cat, want)
	}
	files, err := os.ReadDir(filepath.Dir(path))
	if err != nil || len(files) != 1 {
		t.Fatalf("files %v, error %v, want only the placement", files, err)
	}
	if info, err := os.Stat(path); err != nil || info.Mode().Perm() != 0o644 {
		t.Fatalf("the file has the mode %v, error %v", info.Mode(), err)
	}
}

// TestNewShardSharesAVoter plans moves out of shards whose voters are only a part of
// the nodes.
func TestNewShardSharesAVoter(t *testing.T) {
	peers := map[string]string{}
	for i := range 8 {
		peers[fmt.Sprintf("n%d", i)] = "x"
	}
	cat := DefaultPlacementWithReplicationFactor(6, "n0", peers, nil, NodeCapacity{}, PlacementStrategyTokenRange, 3)
	half := func(rng TokenRange) (start, end uint64) { return rng.Start, midpointToken(rng) }
	for id := uint32(1); id < 6; id++ {
		source := cat.Shards[id]
		start, end := half(source.Ranges[0])
		for _, req := range []PlacementPlanRequest{
			{Operation: PlacementOperationSplit, ShardID: id},
			{Operation: PlacementOperationRangeMove, ShardID: id, RangeStart: &start, RangeEnd: &end},
		} {
			plan, err := BuildPlacementPlan(cat, req)
			if err != nil {
				t.Fatal(err)
			}
			if voters := plan.After.Shards[6].Voters; len(voters) != 3 || !slices.Contains(voters, source.LeaderHint) {
				t.Errorf("%s of shard %d: voters %v without the hinted leader %s", req.Operation, id, voters, source.LeaderHint)
			}

			var others []string
			for node := range peers {
				if !slices.Contains(source.Voters, node) {
					others = append(others, node)
				}
			}
			req.TargetVoters = others[:3]
			if _, err := BuildPlacementPlan(cat, req); !errors.Is(err, ErrInvalidPlacementPlan) {
				t.Errorf("%s of shard %d with voters %v to %v: error %v", req.Operation, id, source.Voters, req.TargetVoters, err)
			}
			req.TargetVoters = append(others[:2:2], source.Voters[1])
			if _, err := BuildPlacementPlan(cat, req); err != nil {
				t.Errorf("%s of shard %d with voters %v to %v: %v", req.Operation, id, source.Voters, req.TargetVoters, err)
			}

			// Another voter does it if the hinted leader is not to get more shards.
			req.TargetVoters = nil
			drained := cat.Clone()
			node := drained.Nodes[source.LeaderHint]
			node.State = NodeStateDraining
			drained.Nodes[source.LeaderHint] = node
			plan, err = BuildPlacementPlan(drained, req)
			if err != nil {
				t.Fatal(err)
			}
			if voters := plan.After.Shards[6].Voters; slices.Contains(voters, source.LeaderHint) ||
				!slices.ContainsFunc(voters, func(id string) bool { return slices.Contains(source.Voters, id) }) {
				t.Errorf("%s of shard %d while %s drains: voters %v", req.Operation, id, source.LeaderHint, voters)
			}
		}
	}
}

func TestGaps(t *testing.T) {
	for _, c := range []struct {
		ranges, want []TokenRange
	}{
		{nil, []TokenRange{{0, 0}}},
		{[]TokenRange{{0, 0}}, nil},
		{[]TokenRange{{5, 5}}, nil},
		{[]TokenRange{{10, 20}}, []TokenRange{{0, 10}, {20, 0}}},
		{[]TokenRange{{0, 20}}, []TokenRange{{20, 0}}},
		{[]TokenRange{{20, 0}}, []TokenRange{{0, 20}}},
		{[]TokenRange{{30, 40}, {10, 20}}, []TokenRange{{0, 10}, {20, 30}, {40, 0}}},
		{[]TokenRange{{10, 20}, {20, 30}}, []TokenRange{{0, 10}, {30, 0}}},
		{[]TokenRange{{10, 40}, {20, 30}}, []TokenRange{{0, 10}, {40, 0}}},
		{[]TokenRange{{40, 10}}, []TokenRange{{10, 40}}},
		{[]TokenRange{{40, 10}, {10, 40}}, nil},
	} {
		if got := Gaps(c.ranges); !slices.Equal(got, c.want) {
			t.Errorf("the gaps of %v are %v, want %v", c.ranges, got, c.want)
		}
	}
}
