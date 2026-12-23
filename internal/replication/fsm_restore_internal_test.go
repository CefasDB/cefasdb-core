package replication

import (
	"bytes"
	"errors"
	"io"
	"testing"

	cpebble "github.com/CefasDb/cefasdb/internal/storage/adapter/pebble"
	"github.com/CefasDb/cefasdb/pkg/types"
)

// TestFSMRestoreThatFails breaks off the installation of a snapshot. The store then
// has a part of the rows: no read may take it for all of them, until another
// snapshot is there.
func TestFSMRestoreThatFails(t *testing.T) {
	td := types.TableDescriptor{Name: "rows", KeySchema: types.KeySchema{PK: "id"}}
	row := func(id, v string) types.Item {
		return types.Item{"id": {T: types.AttrS, S: id}, "v": {T: types.AttrS, S: v}}
	}
	ids := []string{"a", "b", "c", "d"}
	open := func(v string) *cpebble.DB {
		db, err := cpebble.Open(cpebble.Options{Path: t.TempDir()})
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = db.Close() })
		for _, id := range ids {
			if err := db.PutItemWith(td, row(id, v), cpebble.PutOptions{}); err != nil {
				t.Fatal(err)
			}
		}
		return db
	}
	src, dst := open("new"), open("old")
	snap := src.Raw().NewSnapshot()
	defer snap.Close()
	var buf bytes.Buffer
	if err := writeSnapshot(&buf, snap); err != nil {
		t.Fatal(err)
	}
	broken := errors.New("the connection breaks")
	f := newFSM(dst.Raw(), dst)
	if err := f.Restore(io.NopCloser(io.MultiReader(bytes.NewReader(buf.Bytes()[:buf.Len()/2]), brokenReader{broken}))); !errors.Is(err, broken) {
		t.Fatalf("restore half a snapshot: error %v", err)
	}
	for _, id := range ids {
		if item, err := dst.GetItem(td.Name, td.KeySchema, row(id, "")); !errors.Is(err, cpebble.ErrLoading) {
			t.Errorf("read %s after the failure: %v, error %v", id, item, err)
		}
	}
	if rows, err := dst.ScanTable(td.Name, 0); !errors.Is(err, cpebble.ErrLoading) {
		t.Errorf("scan after the failure: %d rows, error %v", len(rows), err)
	}
	if err := f.Restore(io.NopCloser(&buf)); err != nil {
		t.Fatal(err)
	}
	for _, id := range ids {
		if item, err := dst.GetItem(td.Name, td.KeySchema, row(id, "")); err != nil || item["v"].S != "new" {
			t.Errorf("read %s after the next snapshot: %v, error %v", id, item, err)
		}
	}
}

type brokenReader struct{ err error }

func (r brokenReader) Read([]byte) (int, error) { return 0, r.err }
