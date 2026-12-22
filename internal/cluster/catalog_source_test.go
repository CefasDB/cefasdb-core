package cluster

import (
	"context"
	"errors"
	"io"
	"path/filepath"
	"sync"
	"testing"

	"github.com/CefasDb/cefasdb/internal/catalog"
	"github.com/CefasDb/cefasdb/internal/placement"
	"github.com/CefasDb/cefasdb/internal/storage"
	pebble "github.com/CefasDb/cefasdb/internal/storage/adapter/pebble"
	"github.com/CefasDb/cefasdb/pkg/types"
)

// TestRowsMoveWhateverTheirShardKnowsOfTheTable moves rows from a shard whose
// catalog lacks a table and has an old descriptor of another one. Only shard 0
// has the real catalog.
func TestRowsMoveWhateverTheirShardKnowsOfTheTable(t *testing.T) {
	ctx := context.Background()
	half := uint64(1) << 63
	quarter := half + half/2
	moves := map[string]struct {
		plan     placement.PlacementPlanRequest
		finalize func(*Manager) error
		stopOnce func(t *testing.T)
	}{
		"split": {
			plan: placement.PlacementPlanRequest{Operation: placement.PlacementOperationSplit, ShardID: 1},
			finalize: func(m *Manager) error {
				_, err := m.FinalizeSplit(ctx, SplitFinalizeRequest{ParentShardID: 1, ChildShardID: 2})
				return err
			},
			stopOnce: func(t *testing.T) {
				stopped := false
				setSplitFinalizeHook(t, func(phase SplitFinalizePhase, _ SplitFinalizeState) error {
					if phase != SplitFinalizePhasePublished || stopped {
						return nil
					}
					stopped = true
					return errors.New("stop before the cleanup")
				})
			},
		},
		"range move": {
			plan: placement.PlacementPlanRequest{Operation: placement.PlacementOperationRangeMove, ShardID: 1, RangeStart: &half, RangeEnd: &quarter},
			finalize: func(m *Manager) error {
				_, err := m.FinalizeRangeMove(ctx, RangeMoveFinalizeRequest{SourceShardID: 1, TargetShardID: 2})
				return err
			},
			stopOnce: func(t *testing.T) {
				stopped := false
				setRangeMoveFinalizeHook(t, func(phase RangeMoveFinalizePhase, _ RangeMoveFinalizeState) error {
					if phase != RangeMoveFinalizePhasePublished || stopped {
						return nil
					}
					stopped = true
					return errors.New("stop before the cleanup")
				})
			},
		},
	}
	for name, move := range moves {
		for _, interrupted := range []bool{false, true} {
			if interrupted {
				name += ", interrupted"
			}
			t.Run(name, func(t *testing.T) {
				mgr, err := Open(ctx, Config{Root: t.TempDir(), Shards: 2, SelfID: "n1", LogOutput: io.Discard})
				if err != nil {
					t.Fatal(err)
				}
				defer mgr.Close()
				shard0, _ := mgr.Shard(0)
				source, _ := mgr.Shard(1)
				cat, err := catalog.New(shard0.Storage)
				if err != nil {
					t.Fatal(err)
				}
				sourceCat, err := catalog.New(source.Storage)
				if err != nil {
					t.Fatal(err)
				}
				if err := sourceCat.Create(types.TableDescriptor{Name: "changed", KeySchema: types.KeySchema{PK: "id"}}); err != nil {
					t.Fatal(err)
				}
				tables := []types.TableDescriptor{{Name: "changed"}, {Name: "unknown"}}
				for i := range tables {
					tables[i].KeySchema = types.KeySchema{PK: "id"}
					tables[i].GSIs = []types.GSIDescriptor{{Name: "by_status", KeySchema: types.KeySchema{PK: "status"}}}
					if err := cat.Create(tables[i]); err != nil {
						t.Fatal(err)
					}
				}

				plan, err := mgr.PlanPlacement(move.plan)
				if err != nil {
					t.Fatal(err)
				}
				key := types.Item{"id": sAttrResume(keyInRangeForResume(t, plan.After.Shards[2].Ranges[0]))}
				for _, td := range tables {
					row := types.Item{"id": key["id"], "status": sAttrResume("open")}
					if err := source.Storage.PutItemWith(td, row, pebble.PutOptions{}); err != nil {
						t.Fatal(err)
					}
				}
				if _, err := mgr.ApplyPlacement(ctx, placement.PlacementApplyRequest{Plan: plan}); err != nil {
					t.Fatal(err)
				}
				if interrupted {
					move.stopOnce(t)
					if move.finalize(mgr) == nil {
						t.Fatal("the hook did not stop the first attempt")
					}
				}
				if err := move.finalize(mgr); err != nil {
					t.Fatal(err)
				}

				target, _ := mgr.Shard(2)
				targetCat, err := catalog.New(target.Storage)
				if err != nil {
					t.Fatal(err)
				}
				for _, td := range tables {
					if got, err := targetCat.Describe(td.Name); err != nil || len(got.GSIs) != 1 {
						t.Errorf("table %s: the new shard has the descriptor %+v, error %v", td.Name, got, err)
					}
					for sh, want := range map[*Shard]int{source: 0, target: 1} {
						_, err := sh.Storage.GetItem(td.Name, td.KeySchema, key)
						if err != nil && !errors.Is(err, types.ErrItemNotFound) {
							t.Fatal(err)
						}
						if (err == nil) != (want == 1) {
							t.Errorf("table %s, shard %d: row found = %v, want %v", td.Name, sh.ID, err == nil, want == 1)
						}
						if got := countKeysForResume(t, sh.Storage, func() ([]byte, []byte) { return storage.PrefixGSIByPK(td.Name, "by_status", []byte("open")) }); got != want {
							t.Errorf("table %s, shard %d has %d index entries, want %d", td.Name, sh.ID, got, want)
						}
					}
				}
			})
		}
	}
}

// TestRefreshPlacementOnlyGoesForward refreshes from many requests while another
// node publishes placements, which reach this one through shard 0.
func TestRefreshPlacementOnlyGoesForward(t *testing.T) {
	path := filepath.Join(t.TempDir(), "placement.json")
	mgr, err := Open(context.Background(), Config{Root: t.TempDir(), Shards: 2, SelfID: "n1", PlacementPath: path, LogOutput: io.Discard})
	if err != nil {
		t.Fatal(err)
	}
	defer mgr.Close()
	shard0, _ := mgr.Shard(0)
	plan, err := mgr.PlanPlacement(placement.PlacementPlanRequest{Operation: placement.PlacementOperationSplit, ShardID: 1})
	if err != nil {
		t.Fatal(err)
	}
	next := plan.After

	done := make(chan struct{})
	var requests sync.WaitGroup
	for range 8 {
		requests.Go(func() {
			for last := uint64(0); ; {
				select {
				case <-done:
					return
				default:
				}
				if err := mgr.RefreshPlacement(); err != nil {
					t.Error(err)
					return
				}
				epoch := mgr.RoutingEpoch()
				if epoch < last {
					t.Errorf("the placement went from epoch %d back to %d", last, epoch)
					return
				}
				last = epoch
			}
		})
	}
	for range 40 {
		raw, err := placement.EncodePlacement(next)
		if err != nil {
			t.Fatal(err)
		}
		if err := shard0.Storage.Set(placementSystemKey, raw); err != nil {
			t.Fatal(err)
		}
		if err := mgr.RefreshPlacement(); err != nil {
			t.Fatal(err)
		}
		if got := mgr.RoutingEpoch(); got != next.Epoch {
			t.Fatalf("epoch %d after a refresh, want %d", got, next.Epoch)
		}
		next = placement.NextCatalog(next)
	}
	close(done)
	requests.Wait()

	// The other node finishes the split: a scatter read must include the new
	// shard at once.
	if got, err := mgr.ReadShards(0); err != nil || len(got) != 2 {
		t.Fatalf("%d shards to read during the split (error: %v), want 2", len(got), err)
	}
	next.Shards[1].State, next.Shards[2].State = placement.ShardStateActive, placement.ShardStateActive
	next.Shards[1].Ranges[0].End = next.Shards[2].Ranges[0].Start
	raw, err := placement.EncodePlacement(next)
	if err != nil {
		t.Fatal(err)
	}
	if err := shard0.Storage.Set(placementSystemKey, raw); err != nil {
		t.Fatal(err)
	}
	if got, err := mgr.ReadShards(0); err != nil || len(got) != 3 {
		t.Fatalf("%d shards to read after the split (error: %v), want 3", len(got), err)
	}
	saved, err := placement.LoadPlacementFile(path)
	if err != nil {
		t.Fatal(err)
	}
	if saved.Epoch != mgr.RoutingEpoch() {
		t.Errorf("the placement file has epoch %d, want %d", saved.Epoch, mgr.RoutingEpoch())
	}
}
