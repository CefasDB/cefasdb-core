package cluster

import (
	"context"
	"errors"
	"fmt"
	"io"
	"path/filepath"
	"reflect"
	"sync"
	"testing"

	"github.com/CefasDb/cefasdb/internal/catalog"
	"github.com/CefasDb/cefasdb/internal/placement"
	"github.com/CefasDb/cefasdb/pkg/types"
)

// TestRowsMoveWhateverTheirShardKnowsOfTheTable moves rows from a shard whose
// catalog lacks a table and has an old descriptor of another one. Only shard 0
// has the real catalog.
func TestRowsMoveWhateverTheirShardKnowsOfTheTable(t *testing.T) {
	for _, mv := range movers() {
		for _, interrupted := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s, interrupted %v", mv.name, interrupted), func(t *testing.T) {
				m := openShards(t, 2)
				source, _ := m.Shard(1)
				sourceCat, err := catalog.New(source.Storage)
				if err != nil {
					t.Fatal(err)
				}
				if err := sourceCat.Create(types.TableDescriptor{Name: "changed", KeySchema: types.KeySchema{PK: "id"}}); err != nil {
					t.Fatal(err)
				}
				tables := []*testRows{newTestRows(t, "changed", m), newTestRows(t, "unknown", m)}
				_, to := mv.start(t, m, 1)
				for _, rows := range tables {
					rows.change(t, 1)
				}
				if interrupted {
					m.testStep = func(step string) error {
						if step == phasePublished {
							return errors.New("stop before the cleanup")
						}
						return nil
					}
					if _, err := mv.finalize(m, 1, to, 0); err == nil {
						t.Fatal("the hook did not stop the first attempt")
					}
					m.testStep = nil
				}
				if _, err := mv.finalize(m, 1, to, 0); err != nil {
					t.Fatal(err)
				}

				target, _ := m.Shard(to)
				targetCat, err := catalog.New(target.Storage)
				if err != nil {
					t.Fatal(err)
				}
				shard0, _ := m.Shard(0)
				cat, err := catalog.New(shard0.Storage)
				if err != nil {
					t.Fatal(err)
				}
				if got, want := targetCat.List(), cat.List(); len(want) != 2 || !reflect.DeepEqual(got, want) {
					t.Errorf("the new shard has the tables %+v, want %+v", got, want)
				}
				for _, rows := range tables {
					rows.check(t, "after the move")
					rows.checkStores(t, "after the move")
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

	saved, err := placement.LoadPlacementFile(path)
	if err != nil {
		t.Fatal(err)
	}
	if saved.Epoch != mgr.RoutingEpoch() {
		t.Errorf("the placement file has epoch %d, want %d", saved.Epoch, mgr.RoutingEpoch())
	}
}
