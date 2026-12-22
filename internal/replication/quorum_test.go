package replication

import (
	"testing"

	"github.com/cockroachdb/pebble"
	"github.com/cockroachdb/pebble/vfs"
	hraft "github.com/hashicorp/raft"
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
