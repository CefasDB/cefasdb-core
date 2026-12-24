package replication

import (
	"bytes"
	"fmt"
	"testing"

	"github.com/cockroachdb/pebble"
	"github.com/cockroachdb/pebble/vfs"
	hraft "github.com/hashicorp/raft"

	"github.com/CefasDb/cefasdb/internal/storage"
)

func TestQuorumSyncSurvivesUnsyncedStateLoss(t *testing.T) {
	t.Parallel()
	fs := vfs.NewStrictMem()
	open := func() *pebble.DB {
		t.Helper()
		db, err := pebble.Open("raft", &pebble.Options{FS: fs})
		if err != nil {
			t.Fatal(err)
		}
		return db
	}
	db := open()
	// The WAL can only be recovered if its directory entry is durable too.
	if err := syncStoreDir(fs, ""); err != nil {
		t.Fatal(err)
	}
	control, votes := newRaftStores(db, false)
	if control.write.Sync || votes.write.Sync {
		t.Fatal("changed default durability")
	}
	logs, stable := newRaftStores(db, true)
	if !logs.write.Sync || !stable.write.Sync {
		t.Fatal("voter left unsynced")
	}
	if err := logs.StoreLog(&hraft.Log{Index: 1, Term: 1, Data: []byte("one")}); err != nil {
		t.Fatal(err)
	}
	if err := logs.StoreLogs([]*hraft.Log{{Index: 2, Term: 2}, {Index: 3, Term: 2}}); err != nil {
		t.Fatal(err)
	}
	if err := logs.DeleteRange(3, 3); err != nil {
		t.Fatal(err)
	}
	if err := stable.SetUint64([]byte("CurrentTerm"), 2); err != nil {
		t.Fatal(err)
	}
	if err := stable.Set([]byte("LastVoteCand"), []byte("peer")); err != nil {
		t.Fatal(err)
	}
	fs.SetIgnoreSyncs(true)
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	fs.ResetToSyncedState()
	fs.SetIgnoreSyncs(false)

	db = open()
	defer func() { _ = db.Close() }()
	logs, stable = newRaftStores(db, true)
	if term, err := stable.GetUint64([]byte("CurrentTerm")); err != nil || term != 2 {
		t.Fatalf("term=%d err=%v", term, err)
	}
	if vote, err := stable.Get([]byte("LastVoteCand")); err != nil || string(vote) != "peer" {
		t.Fatalf("vote=%s err=%v", vote, err)
	}
	if end, err := logs.LastIndex(); err != nil || end != 2 {
		t.Fatalf("end=%d err=%v", end, err)
	}
	var entry hraft.Log
	if err := logs.GetLog(1, &entry); err != nil || string(entry.Data) != "one" {
		t.Fatalf("entry=%v err=%v", entry, err)
	}
}

// TestCrashLeavesWhatOthersRelyOn: without quorum sync, a crash takes the last entries of the
// log, but not one that other shards rely on, nor what decides who can lead, nor those before it.
func TestCrashLeavesWhatOthersRelyOn(t *testing.T) {
	t.Parallel()
	entry := func(index uint64, extensions []byte, keys ...string) *hraft.Log {
		b := openMemPebble(t).NewBatch()
		defer b.Close()
		for _, key := range keys {
			if err := b.Set([]byte(key), []byte("value"), nil); err != nil {
				t.Fatal(err)
			}
		}
		return &hraft.Log{Index: index, Term: 3, Data: bytes.Clone(b.Repr()), Extensions: extensions}
	}
	known := string(storage.KeyCatalogKnown())
	for _, c := range []struct {
		name string
		last *hraft.Log
		want uint64 // the last entry after the crash
	}{
		{"a row", entry(3, nil, "row"), 0},
		{"in a term", entry(3, inTerm(3), "row"), 3},
		{"what the leader knows of the catalog", entry(3, inTerm(3), known), 0},
		{"that and more", entry(3, inTerm(3), known, "row"), 3},
		{"more and that", entry(3, inTerm(3), "row", known), 3},
		{"no batch", &hraft.Log{Index: 3, Term: 3, Data: []byte("?"), Extensions: inTerm(3)}, 3},
		{"a change of the members", &hraft.Log{Index: 3, Term: 3, Type: hraft.LogConfiguration, Data: []byte("?")}, 3},
		{"the first entry of a leader", &hraft.Log{Index: 3, Term: 3, Type: hraft.LogNoop}, 3},
		{"a barrier", &hraft.Log{Index: 3, Term: 3, Type: hraft.LogBarrier}, 0},
	} {
		for _, together := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s/together %v", c.name, together), func(t *testing.T) {
				fs := vfs.NewStrictMem()
				open := func() *pebble.DB {
					t.Helper()
					db, err := pebble.Open("raft", &pebble.Options{FS: fs})
					if err != nil {
						t.Fatal(err)
					}
					return db
				}
				db := open()
				if err := syncStoreDir(fs, ""); err != nil {
					t.Fatal(err)
				}
				logs, _ := newRaftStores(db, false)
				entries := []*hraft.Log{entry(1, nil, "row"), entry(2, nil, "row"), c.last, entry(4, nil, "row")}
				if !together {
					for _, one := range entries {
						if err := logs.StoreLog(one); err != nil {
							t.Fatal(err)
						}
					}
				} else if err := logs.StoreLogs(entries); err != nil {
					t.Fatal(err)
				}
				fs.SetIgnoreSyncs(true)
				if err := db.Close(); err != nil {
					t.Fatal(err)
				}
				fs.ResetToSyncedState()
				fs.SetIgnoreSyncs(false)
				db = open()
				defer func() { _ = db.Close() }()
				logs, _ = newRaftStores(db, false)
				want := c.want
				if together && want > 0 {
					want = 4
				}
				if last, err := logs.LastIndex(); err != nil || last != want {
					t.Errorf("the log ends with entry %d (%v), want %d", last, err, want)
				}
			})
		}
	}
}
