package replication

import (
	"bytes"
	"io"
	"slices"
	"testing"

	cpebble "github.com/CefasDb/cefasdb/internal/storage/adapter/pebble"
	"github.com/CefasDb/cefasdb/pkg/types"
)

// TestFSMRestoreRebuildsMemoryTables installs a snapshot on a replica whose
// memory table is loaded. Reads must return the rows of the snapshot, and the
// table must stay in memory.
func TestFSMRestoreRebuildsMemoryTables(t *testing.T) {
	td := types.TableDescriptor{
		Name:         "cache",
		StorageClass: types.StorageClassMemory,
		KeySchema:    types.KeySchema{PK: "id", SK: "seq"},
	}
	open := func(v string, seqs ...string) *cpebble.DB {
		db, err := cpebble.Open(cpebble.Options{Path: t.TempDir()})
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = db.Close() })
		for _, seq := range seqs {
			item := types.Item{"id": {T: types.AttrS, S: "p"}, "seq": {T: types.AttrS, S: seq}, "v": {T: types.AttrS, S: v}}
			if err := db.PutItemWith(td, item, cpebble.PutOptions{}); err != nil {
				t.Fatal(err)
			}
		}
		return db
	}
	src, dst := open("new", "1", "2"), open("old", "1", "3")
	snap := src.Raw().NewSnapshot()
	defer snap.Close()
	var buf bytes.Buffer
	if err := writeSnapshot(&buf, snap); err != nil {
		t.Fatal(err)
	}
	if err := newFSM(dst.Raw(), dst).Restore(io.NopCloser(&buf)); err != nil {
		t.Fatal(err)
	}
	items, err := dst.QueryByPK(td.Name, td.KeySchema, types.AttributeValue{T: types.AttrS, S: "p"}, 0)
	if err != nil {
		t.Fatal(err)
	}
	var got []string
	for _, it := range items {
		got = append(got, it["seq"].S+"="+it["v"].S)
	}
	if want := []string{"1=new", "2=new"}; !slices.Equal(got, want) {
		t.Fatalf("after the snapshot: %v, want %v", got, want)
	}
	if got, want := dst.MemoryTableFootprint(td.Name), src.MemoryTableFootprint(td.Name); got != want || got == 0 {
		t.Fatalf("footprint = %d, want %d", got, want)
	}
}
