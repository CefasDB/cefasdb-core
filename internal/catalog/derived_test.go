package catalog_test

import (
	"errors"
	"testing"

	"github.com/CefasDb/cefasdb/internal/catalog"
	"github.com/CefasDb/cefasdb/internal/derived"
	"github.com/CefasDb/cefasdb/pkg/types"
)

// TestResumeAsksForARebuild: a view or an index that was paused lacks some writes. Only a
// rebuild that begins after the pause makes up for them.
func TestResumeAsksForARebuild(t *testing.T) {
	c := openCat(t)
	if err := c.Create(types.TableDescriptor{Name: "events", KeySchema: types.KeySchema{PK: "id"}}); err != nil {
		t.Fatal(err)
	}
	if _, err := c.CreateView(types.MaterializedViewDescriptor{
		Name: "eager", BaseTable: "events", KeySchema: types.KeySchema{PK: "owner", SK: "id"}, RefreshPolicy: types.RefreshPolicy{Mode: types.RefreshModeEager},
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := c.CreateGlobalIndex(types.GlobalIndexDescriptor{Name: "index", BaseTable: "events", IndexedColumn: "owner"}); err != nil {
		t.Fatal(err)
	}
	pauseView := func(name string) error {
		_, err := c.ChangeView(name, func(mv *types.MaterializedViewDescriptor) error {
			mv.Status = types.MVStatusPaused
			return nil
		})
		return err
	}
	pauseIndex := func(name string) error { _, err := c.PauseGlobalIndex(name); return err }
	resumeIndex := func(name string) error { _, err := c.ResumeGlobalIndex(name); return err }

	for name, of := range map[string]struct{ pause, resume func(string) error }{
		"eager": {pauseView, c.ResumeView},
		"index": {pauseIndex, resumeIndex},
	} {
		start := func() *derived.Table {
			started, err := c.StartRebuild(name)
			if err != nil {
				t.Fatalf("start a rebuild of %s: %v", name, err)
			}
			return started
		}
		end := func(started *derived.Table, failed error) {
			if err := c.EndRebuild(started, 0, failed); err != nil && !errors.Is(err, catalog.NoChange) {
				t.Fatalf("end a rebuild of %s: %v", name, err)
			}
		}
		want := func(when string, built, live bool) {
			t.Helper()
			now, ok := c.DerivedTable(name)
			if !ok || now.Live != live || (now.Built > 0) != built || now.Built > now.Generation {
				t.Errorf("%s %s: %+v, want built %v, live %v", name, when, now, built, live)
			}
		}
		do := func(change func(string) error) {
			if err := change(name); err != nil {
				t.Fatalf("%s: %v", name, err)
			}
		}

		want("when it is new", false, true)
		end(start(), errors.New("the shard is down"))
		want("after a rebuild that failed", false, true)
		end(start(), nil)
		want("after a rebuild", true, true)
		first, second := start(), start()
		end(first, nil)
		if now, _ := c.DerivedTable(name); now.Built >= first.Generation {
			t.Errorf("%s: the rebuild %d counts although %d began after it", name, first.Generation, second.Generation)
		}
		end(second, nil)

		do(of.pause)
		want("during a pause", true, false)
		early := start()
		do(of.resume)
		want("after the pause", false, true)
		end(early, nil)
		want("after the end of a rebuild that began before the resume", false, true)
		end(start(), nil)
		want("after the next rebuild", true, true)

		do(of.resume)
		want("after a resume without a pause", true, true)
	}
}

// TestCompleteIsOfTheFirstBuild: a replica that has the rows of the first build does not have
// to wait for those of a later one.
func TestCompleteIsOfTheFirstBuild(t *testing.T) {
	c := openCat(t)
	if err := c.Create(types.TableDescriptor{Name: "events", KeySchema: types.KeySchema{PK: "id"}}); err != nil {
		t.Fatal(err)
	}
	if _, err := c.CreateViewUnbuilt(types.MaterializedViewDescriptor{
		Name: "view", BaseTable: "events", KeySchema: types.KeySchema{PK: "owner", SK: "id"}, RefreshPolicy: types.RefreshPolicy{Mode: types.RefreshModeEager},
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := c.CreateGlobalIndex(types.GlobalIndexDescriptor{Name: "index", BaseTable: "events", IndexedColumn: "owner"}); err != nil {
		t.Fatal(err)
	}
	for _, name := range []string{"view", "index"} {
		var first uint64
		for i, failed := range []error{errors.New("a shard is down"), nil, nil} {
			started, err := c.StartRebuild(name)
			if err != nil {
				t.Fatal(err)
			}
			complete, err := c.Tick()
			if err != nil {
				t.Fatal(err)
			}
			if complete <= started.Generation || c.Clock() != complete {
				t.Errorf("%s: a tick after the rebuild %d is %d, and the clock says %d", name, started.Generation, complete, c.Clock())
			}
			if err := c.EndRebuild(started, complete, failed); err != nil {
				t.Fatal(err)
			}
			if i == 1 {
				first = complete
			}
			if now, _ := c.DerivedTable(name); now.Complete != first {
				t.Errorf("%s after the rebuild %d (error %v): complete %d, want %d", name, i, failed, now.Complete, first)
			}
		}
	}
}
