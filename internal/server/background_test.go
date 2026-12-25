package server

import (
	"context"
	"fmt"
	"testing"
	"time"

	pebble "github.com/CefasDb/cefasdb/internal/storage/adapter/pebble"
	"github.com/CefasDb/cefasdb/pkg/types"
)

// scheduledViews makes a table with some rows and views that are always due.
func scheduledViews(t *testing.T, c *core, rows int) {
	t.Helper()
	td := types.TableDescriptor{Name: "base", KeySchema: types.KeySchema{PK: "pk"}}
	if err := c.cat.Create(td); err != nil {
		t.Fatal(err)
	}
	for i := range 2 {
		if _, err := c.cat.CreateView(types.MaterializedViewDescriptor{
			Name: fmt.Sprintf("view%d", i), BaseTable: "base", KeySchema: types.KeySchema{PK: "v", SK: "pk"},
			RefreshPolicy: types.RefreshPolicy{Mode: types.RefreshModeScheduled, IntervalSeconds: 1},
		}); err != nil {
			t.Fatal(err)
		}
	}
	for i := range rows {
		item := types.Item{"pk": {T: types.AttrS, S: fmt.Sprint(i)}, "v": {T: types.AttrS, S: fmt.Sprint(i % 7)}}
		if err := c.putItem(context.Background(), td, item, pebble.PutOptions{}); err != nil {
			t.Fatal(err)
		}
	}
}

// TestStoreClosesDuringARefresh closes a store while the scheduler refreshes its
// views.
func TestStoreClosesDuringARefresh(t *testing.T) {
	for round := range 12 {
		srv, _ := fastFixture(t)
		scheduledViews(t, &srv.core, 2000)
		scheduler := newMVScheduler(srv, time.Millisecond)
		scheduler.Start()
		time.Sleep(time.Duration(round) * 2 * time.Millisecond)
		start := time.Now()
		if round%2 == 0 {
			scheduler.Stop()
			scheduler.Stop()
		}
		if err := srv.db.Close(); err != nil {
			t.Fatal(err)
		}
		scheduler.Stop()
		if d := time.Since(start); d > 2*time.Second {
			t.Errorf("closing took %v", d)
		}
	}
}

// TestSchedulerRefreshes checks that the views get their rows.
func TestSchedulerRefreshes(t *testing.T) {
	srv, cleanup := fastFixture(t)
	defer cleanup()
	scheduledViews(t, &srv.core, 100)
	scheduler := newMVScheduler(srv, time.Millisecond)
	scheduler.Start()
	defer scheduler.Stop()
	for deadline := time.Now().Add(10 * time.Second); ; time.Sleep(5 * time.Millisecond) {
		done := true
		for _, mv := range srv.cat.ListViews("") {
			done = done && mv.Status == types.MVStatusActive && mv.LastRefreshAtUnix > 0
		}
		if done {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("views: %+v", srv.cat.ListViews(""))
		}
	}
	for _, view := range []string{"view0", "view1"} {
		if rows, err := srv.allItems(context.Background(), view); err != nil || len(rows) != 100 {
			t.Errorf("%s has %d rows, error %v", view, len(rows), err)
		}
	}
}

type follower struct{ Cluster }

func (follower) IsLeader() bool         { return false }
func (follower) LeaderHTTPAddr() string { return "http://leader" }

// TestOnlyTheLeaderRefreshes: the other nodes could not record a refresh.
func TestOnlyTheLeaderRefreshes(t *testing.T) {
	srv, cleanup := fastFixture(t)
	defer cleanup()
	scheduledViews(t, &srv.core, 1)
	scheduler := newMVScheduler(srv, time.Hour)
	if n := len(scheduler.due()); n != 2 {
		t.Errorf("%d views are due without a cluster, want 2", n)
	}
	srv.cluster = follower{}
	if n := len(scheduler.due()); n != 0 {
		t.Errorf("%d views are due on a follower, want none", n)
	}
}

// TestChangesArePatient: a change waits a while for a shard to have a leader. If leaders begin
// a long rebuild and do not end it, the next ones may try, but not for ever.
func TestChangesArePatient(t *testing.T) {
	for each, want := range map[time.Duration]int{ // how long an attempt takes, and how many there are
		time.Second:              11,
		leaderWait + time.Second: 6,
	} {
		wait, now, attempts := patience{}, time.Now(), 0
		for more := true; more && attempts < 100; attempts++ {
			began := now
			now = now.Add(each)
			more = wait.lasts(began, now)
		}
		if attempts != want {
			t.Errorf("%d attempts of %s, want %d", attempts, each, want)
		}
	}
}
