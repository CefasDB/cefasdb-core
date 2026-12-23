package pebble_test

import (
	"errors"
	"fmt"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	pebbledb "github.com/cockroachdb/pebble"

	"github.com/CefasDb/cefasdb/internal/storage"
	"github.com/CefasDb/cefasdb/internal/storage/adapter/pebble"
	"github.com/CefasDb/cefasdb/pkg/types"
)

func loadEvents(t *testing.T, db *pebble.DB, class string, sortKeys ...string) types.TableDescriptor {
	t.Helper()
	td := types.TableDescriptor{
		Name:         "events",
		KeySchema:    types.KeySchema{PK: "id", SK: "ts"},
		StorageClass: class,
		GSIs:         []types.GSIDescriptor{{Name: "by_kind", KeySchema: types.KeySchema{PK: "kind", SK: "ts"}}},
	}
	for _, ts := range sortKeys {
		item := types.Item{"id": sAttr("a"), "ts": sAttr(ts), "kind": sAttr("k")}
		if err := db.PutItemWith(td, item, pebble.PutOptions{}); err != nil {
			t.Fatal(err)
		}
	}
	return td
}

func numbered(n int) []string {
	keys := make([]string, n)
	for i := range keys {
		keys[i] = fmt.Sprintf("%05d", i)
	}
	return keys
}

// A read hands over rows in the order asked for, and no row after the one
// that stops it.
func TestVisitOrderAndStop(t *testing.T) {
	for _, class := range []string{types.StorageClassDisk, types.StorageClassMemory} {
		db := openTestDB(t)
		td := loadEvents(t, db, class, numbered(50)...)
		for source, read := range map[string]func(pebble.KeyRange, pebble.RowVisitor) error{
			"partition": func(r pebble.KeyRange, visit pebble.RowVisitor) error {
				return db.VisitPartition(td.Name, td.KeySchema, sAttr("a"), r, visit)
			},
			"index": func(r pebble.KeyRange, visit pebble.RowVisitor) error {
				return db.VisitGSI(td, "by_kind", sAttr("k"), r, visit)
			},
		} {
			for _, tc := range []struct {
				r    pebble.KeyRange
				want string
			}{
				{pebble.KeyRange{}, "00000 00001 00002"},
				{pebble.KeyRange{Desc: true}, "00049 00048 00047"},
				{pebble.KeyRange{Low: sAttr("00048")}, "00048 00049"},
				{pebble.KeyRange{Low: sAttr("00010"), High: sAttr("00020"), Desc: true}, "00019 00018 00017"},
				{pebble.KeyRange{High: sAttr("00002"), Desc: true}, "00001 00000"},
				{pebble.KeyRange{Low: sAttr("00020"), High: sAttr("00010")}, ""},
			} {
				var got []string
				err := read(tc.r, func(_, row []byte) (bool, error) {
					ts, _, err := storage.DecodeAttr(row, "ts")
					got = append(got, ts.S)
					return len(got) < 3, err
				})
				if err != nil || strings.Join(got, " ") != tc.want {
					t.Errorf("%s %s %+v: got %v, %v; want %s", class, source, tc.r, got, err, tc.want)
				}
			}
			boom := errors.New("boom")
			if err := read(pebble.KeyRange{}, func(_, _ []byte) (bool, error) { return true, boom }); !errors.Is(err, boom) {
				t.Errorf("%s %s: err = %v, want the visitor's", class, source, err)
			}
		}
	}
}

// The index key is the sort key followed by a hash, so its bounds alone lose
// the last row of an inclusive range and add rows the range excludes.
func TestGSIRangeIsExact(t *testing.T) {
	db := openTestDB(t)
	td := loadEvents(t, db, "", append(numbered(30), "b", "ba", "c")...)
	for _, tc := range []struct{ low, high, want string }{
		{"00007", "00007\x00", "00007"},
		{"00007", "00009\x00", "00007 00008 00009"},
		{"00028\x00", "00029\x00", "00029"},
		{"b", "b\x00", "b"},
		{"0002", "0002\xff", "00020 00021 00022 00023 00024 00025 00026 00027 00028 00029"},
	} {
		items, err := db.QueryByGSI(td, "by_kind", sAttr("k"), pebble.QueryOptions{SKLow: sAttr(tc.low), SKHigh: sAttr(tc.high)})
		if err != nil {
			t.Fatal(err)
		}
		var got []string
		for _, item := range items {
			got = append(got, item["ts"].S)
		}
		if strings.Join(got, " ") != tc.want {
			t.Errorf("[%q, %q) = %v, want %s", tc.low, tc.high, got, tc.want)
		}
	}
}

// A row that an index read cannot decode fails the read, whatever the index
// projects. Leaving it out would give a short result without a sign of it.
func TestGSIReadFailsOnABrokenRow(t *testing.T) {
	for name, projection := range map[string]types.IndexProjection{
		"KEYS_ONLY":                       {},
		"INCLUDE without the index's key": {Mode: "INCLUDE", Include: []string{"note"}},
	} {
		t.Run(name, func(t *testing.T) {
			db := openTestDB(t)
			td := types.TableDescriptor{
				Name:      "events",
				KeySchema: types.KeySchema{PK: "id"},
				GSIs:      []types.GSIDescriptor{{Name: "by_kind", KeySchema: types.KeySchema{PK: "kind"}, Projection: projection}},
			}
			for _, id := range []string{"a", "b", "c"} {
				if err := db.PutItemWith(td, types.Item{"id": sAttr(id), "kind": sAttr("k"), "note": sAttr("n")}, pebble.PutOptions{}); err != nil {
					t.Fatal(err)
				}
			}
			read := func() (int, error) {
				rows, err := db.QueryByGSI(td, "by_kind", sAttr("k"), pebble.QueryOptions{})
				return len(rows), err
			}
			if n, err := read(); n != 3 || err != nil {
				t.Fatalf("read %d rows, error %v, want 3", n, err)
			}
			if err := db.Delete(storage.KeyPrimary(td.Name, []byte("a"), nil)); err != nil {
				t.Fatal(err)
			}
			if n, err := read(); n != 2 || err != nil {
				t.Fatalf("without a primary row: read %d rows, error %v, want 2", n, err)
			}
			if err := db.Set(storage.KeyPrimary(td.Name, []byte("b"), nil), []byte{0xff}); err != nil {
				t.Fatal(err)
			}
			if n, err := read(); err == nil {
				t.Errorf("with a broken primary row: read %d rows and no error", n)
			}
		})
	}
}

// With a single lane worker, a short read must not wait for the end of the
// long read ahead of it.
func TestLongReadSharesTheLane(t *testing.T) {
	db, err := pebble.Open(pebble.Options{Path: t.TempDir(), Lanes: pebble.LaneOptions{Mode: pebble.LaneModeOn, ReadWorkers: 1}})
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	td := loadEvents(t, db, "", numbered(5000)...)
	started, shortDone := make(chan struct{}), make(chan error, 1)
	go func() {
		<-started
		_, err := db.QueryByPK(td.Name, td.KeySchema, sAttr("a"), 1)
		shortDone <- err
	}()
	rows := 0
	err = db.VisitPartition(td.Name, td.KeySchema, sAttr("a"), pebble.KeyRange{}, func(_, _ []byte) (bool, error) {
		if rows++; rows == 1 {
			close(started)
		}
		time.Sleep(100 * time.Microsecond)
		select {
		case err := <-shortDone:
			return false, err
		default:
			return true, nil
		}
	})
	if err != nil {
		t.Fatal(err)
	}
	if rows == 5000 {
		t.Fatal("the short read waited for the whole long read")
	}
}

// Close must wait until a read in flight has let go of its iterator, and the
// read must not go on to the end first.
func TestCloseStopsReads(t *testing.T) {
	for _, mode := range []string{pebble.LaneModeOff, pebble.LaneModeOn} {
		db, err := pebble.Open(pebble.Options{Path: t.TempDir(), Lanes: pebble.LaneOptions{Mode: mode}})
		if err != nil {
			t.Fatal(err)
		}
		td := loadEvents(t, db, "", numbered(5000)...)
		var rows atomic.Int64
		started, readErr := make(chan struct{}), make(chan error, 1)
		go func() {
			readErr <- db.VisitPartition(td.Name, td.KeySchema, sAttr("a"), pebble.KeyRange{}, func(_, _ []byte) (bool, error) {
				if rows.Add(1) == 1 {
					close(started)
				}
				time.Sleep(100 * time.Microsecond)
				return true, nil
			})
		}()
		<-started
		if err := db.Close(); err != nil {
			t.Errorf("lanes %s: Close: %v", mode, err)
		}
		if err := <-readErr; !errors.Is(err, pebbledb.ErrClosed) || rows.Load() == 5000 {
			t.Errorf("lanes %s: read ended with %v after %d rows, want ErrClosed", mode, err, rows.Load())
		}
	}
}

// TestInvertedRange: a client may ask for the sort keys between 5 and 1. There are none,
// but Pebble does not take such bounds: where one of its files has the deletion of a
// table, a build with the race detector stops the process.
func TestInvertedRange(t *testing.T) {
	path := t.TempDir()
	db, err := pebble.Open(pebble.Options{Path: path})
	if err != nil {
		t.Fatal(err)
	}
	td := loadEvents(t, db, "", numbered(9)...)
	if err := db.DeleteTableData(td.Name); err != nil {
		t.Fatal(err)
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	if db, err = pebble.Open(pebble.Options{Path: path}); err != nil { // writes the log to a file
		t.Fatal(err)
	}
	defer db.Close()
	for _, desc := range []bool{false, true} {
		for _, r := range []pebble.KeyRange{
			{Low: sAttr("00005"), High: sAttr("00001"), Desc: desc},
			{Low: sAttr("00005"), High: sAttr("00005"), Desc: desc},
			{Low: sAttr("9"), Desc: desc},
			{High: sAttr("0"), Desc: desc},
		} {
			for name, visit := range map[string]func(pebble.RowVisitor) error{
				"table": func(v pebble.RowVisitor) error { return db.VisitPartition(td.Name, td.KeySchema, sAttr("a"), r, v) },
				"index": func(v pebble.RowVisitor) error { return db.VisitGSI(td, "by_kind", sAttr("k"), r, v) },
			} {
				rows := 0
				if err := visit(func(_, _ []byte) (bool, error) { rows++; return true, nil }); err != nil || rows > 0 {
					t.Errorf("%s, %+v: %d rows, error %v", name, r, rows, err)
				}
			}
		}
	}
}
