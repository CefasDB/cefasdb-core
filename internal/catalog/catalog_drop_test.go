package catalog_test

import (
	"encoding/json"
	"errors"
	"testing"
	"time"

	"github.com/CefasDb/cefasdb/internal/catalog"
	"github.com/CefasDb/cefasdb/internal/storage"
	pebble "github.com/CefasDb/cefasdb/internal/storage/adapter/pebble"
	"github.com/CefasDb/cefasdb/pkg/types"
)

var dropKS = types.KeySchema{PK: "id", SK: "sk"}

func dropRow(id string) types.Item {
	return types.Item{"id": {T: types.AttrS, S: id}, "sk": {T: types.AttrS, S: "1"}}
}

// A dropped table's rows go with it: a table created later under the same
// name starts empty.
func TestDropDeletesTheTableRows(t *testing.T) {
	c, db := openCatWithDB(t)
	td := types.TableDescriptor{Name: "x", KeySchema: dropKS}
	if err := c.Create(td); err != nil {
		t.Fatal(err)
	}
	if err := db.PutItemWith(td, dropRow("old-owner"), pebble.PutOptions{}); err != nil {
		t.Fatal(err)
	}
	if err := c.Drop("x"); err != nil {
		t.Fatal(err)
	}
	if err := c.Create(td); err != nil {
		t.Fatalf("create after drop: %v", err)
	}
	if got, err := db.GetItem("x", dropKS, dropRow("old-owner")); !errors.Is(err, types.ErrItemNotFound) {
		t.Fatalf("recreated table returns %v, %v; want ErrItemNotFound", got, err)
	}
}

// A name with '/' would put the table's keys inside another table's range.
func TestCreateRefusesSlashInName(t *testing.T) {
	c := openCat(t)
	if err := c.Create(types.TableDescriptor{Name: "a/p", KeySchema: dropKS}); err == nil {
		t.Fatal("Create accepted a table name with '/'")
	}
}

// putLegacyDescriptor stores a descriptor the way an older release did,
// before names were checked, and reloads the catalog.
func putLegacyDescriptor(t *testing.T, db *pebble.DB, td types.TableDescriptor) *catalog.Catalog {
	t.Helper()
	raw, err := json.Marshal(td)
	if err != nil {
		t.Fatal(err)
	}
	if err := db.Set(storage.KeyCatalog(td.Name), raw); err != nil {
		t.Fatal(err)
	}
	c, err := catalog.New(db)
	if err != nil {
		t.Fatal(err)
	}
	return c
}

// When another table's keys share the range, Drop keeps the rows rather
// than delete them too, and the name cannot be reused while they remain.
func TestDropKeepsRowsOfASharedRange(t *testing.T) {
	c, db := openCatWithDB(t)
	a := types.TableDescriptor{Name: "a", KeySchema: dropKS}
	if err := c.Create(a); err != nil {
		t.Fatal(err)
	}
	legacy := types.TableDescriptor{Name: "a/p", KeySchema: dropKS}
	c = putLegacyDescriptor(t, db, legacy)
	if !c.TableRangeShared("a") || !c.TableRangeShared("a/p") {
		t.Fatal("TableRangeShared does not see the legacy table")
	}
	if err := db.PutItemWith(a, dropRow("in-a"), pebble.PutOptions{}); err != nil {
		t.Fatal(err)
	}
	if err := c.Drop("a"); err != nil {
		t.Fatal(err)
	}
	if has, err := db.TableHasData("a"); err != nil || !has {
		t.Fatalf("TableHasData(a) = %v, %v; want the rows kept", has, err)
	}
	if err := c.Create(a); err == nil {
		t.Fatal("Create reused a name whose dropped rows remain")
	}
}

// CDC custody keys of table v live at cefas/t/vcdc-custody/..., the range
// of a table named "vcdc-custody".
func TestTableRangeSharedWithCustodyKeys(t *testing.T) {
	c := openCat(t)
	for _, name := range []string{"v", "vcdc-custody"} {
		if err := c.Create(types.TableDescriptor{Name: name, KeySchema: dropKS}); err != nil {
			t.Fatal(err)
		}
	}
	if !c.TableRangeShared("vcdc-custody") {
		t.Fatal("TableRangeShared(vcdc-custody) = false with table v present")
	}
	if c.TableRangeShared("v") {
		t.Fatal("TableRangeShared(v) = true")
	}
}

// TestInUse: who deletes the rows of a dropped table must not delete those of what has its
// name now, or whose keys are in the same range.
func TestInUse(t *testing.T) {
	_, db := openCatWithDB(t)
	c := putLegacyDescriptor(t, db, types.TableDescriptor{Name: "logs/old", KeySchema: dropKS})
	if err := c.Create(types.TableDescriptor{Name: "events", KeySchema: dropKS}); err != nil {
		t.Fatal(err)
	}
	if _, err := c.CreateGlobalIndex(types.GlobalIndexDescriptor{Name: "index", BaseTable: "events", IndexedColumn: "v"}); err != nil {
		t.Fatal(err)
	}
	if _, err := c.CreateView(types.MaterializedViewDescriptor{Name: "view", BaseTable: "events", KeySchema: types.KeySchema{PK: "v"}}); err != nil {
		t.Fatal(err)
	}
	if c.InUse("events") {
		t.Error("a table is in use before anyone can know it")
	}
	c.Clock()
	for name, want := range map[string]bool{"events": true, "index": true, "view": true, "logs": true, "eventscdc-custody": true, "event": false, "old": false} {
		if got := c.InUse(name); got != want {
			t.Errorf("%s is in use: %v, want %v", name, got, want)
		}
	}
	// A change of the catalog can wait for the one who asks.
	_, err := c.ChangeTable("events", func(*types.TableDescriptor) error {
		answer := make(chan bool, 1)
		go func() { answer <- c.InUse("events") }()
		select {
		case in := <-answer:
			if !in {
				t.Error("the table is not in use during a change of it")
			}
		case <-time.After(5 * time.Second):
			t.Error("the answer waits for the end of a change")
		}
		return catalog.NoChange
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := c.Drop("events"); err != nil {
		t.Fatal(err)
	}
	c.Clock()
	for _, name := range []string{"events", "index", "view"} {
		if c.InUse(name) {
			t.Errorf("%s is in use after the drop", name)
		}
	}
}

// TestRowsLeft: the rows of a later drop can be left when those of an earlier one are gone.
func TestRowsLeft(t *testing.T) {
	c := openCat(t)
	drop := func(drop func(name string) error) (at uint64) {
		t.Helper()
		if err := c.Create(types.TableDescriptor{Name: "x", KeySchema: dropKS}); err != nil {
			t.Fatal(err)
		}
		if err := drop("x"); err != nil {
			t.Fatal(err)
		}
		at, err := c.RowsLeft("x")
		if err != nil {
			t.Fatal(err)
		}
		return at
	}
	first, second := drop(c.DropSharded), drop(c.DropSharded)
	if first == 0 || second <= first {
		t.Errorf("the drops were at %d and %d", first, second)
	}
	for _, step := range []struct{ cleared, want uint64 }{{first, second}, {second, 0}, {second, 0}} {
		if err := c.RowsCleared("x", step.cleared); err != nil {
			t.Fatal(err)
		}
		if left, err := c.RowsLeft("x"); err != nil || left != step.want {
			t.Errorf("after the rows of the drop at %d are gone, those of %d are left (%v), want %d", step.cleared, left, err, step.want)
		}
	}
	if at := drop(c.Drop); at != 0 {
		t.Errorf("a store has rows after a drop at %d, but there is no other shard", at)
	}
}
