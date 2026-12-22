package catalog_test

import (
	"encoding/json"
	"errors"
	"testing"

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
