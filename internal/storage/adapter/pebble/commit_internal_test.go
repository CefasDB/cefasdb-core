package pebble

import (
	"fmt"
	"testing"

	pebbledb "github.com/cockroachdb/pebble"
	"github.com/cockroachdb/pebble/vfs"
)

// TestCommitsTogether merges commits, of which one or none has to survive a crash.
func TestCommitsTogether(t *testing.T) {
	for _, syncs := range [][]bool{{false, false}, {true, false}, {false, true}, {false, true, false}} {
		t.Run(fmt.Sprint(syncs), func(t *testing.T) {
			fs := vfs.NewStrictMem()
			open := func() *pebbledb.DB {
				t.Helper()
				raw, err := pebbledb.Open("store", &pebbledb.Options{FS: fs})
				requireLockTestSuccess(t, err)
				return raw
			}
			raw := open()
			root, err := fs.OpenDir("")
			requireLockTestSuccess(t, err)
			requireLockTestSuccess(t, root.Sync())
			db := &DB{db: raw, commitCh: make(chan *commitReq, len(syncs)), stopCh: make(chan struct{}), stopped: make(chan struct{})}
			survive := false
			var reqs []*commitReq
			for i, sync := range syncs {
				survive = survive || sync
				b := raw.NewBatch()
				requireLockTestSuccess(t, b.Set(fmt.Appendf(nil, "key-%d", i), nil, nil))
				reqs = append(reqs, &commitReq{batch: b, sync: sync, done: make(chan error, 1)})
				db.commitCh <- reqs[i]
			}
			go db.commitLoop()
			for _, r := range reqs {
				requireLockTestSuccess(t, <-r.done)
				requireLockTestSuccess(t, r.batch.Close())
			}
			fs.SetIgnoreSyncs(true)
			close(db.stopCh)
			<-db.stopped
			requireLockTestSuccess(t, raw.Close())
			fs.ResetToSyncedState()
			fs.SetIgnoreSyncs(false)

			raw = open()
			defer func() { requireLockTestSuccess(t, raw.Close()) }()
			for i := range syncs {
				_, closer, err := raw.Get(fmt.Appendf(nil, "key-%d", i))
				if err == nil {
					requireLockTestSuccess(t, closer.Close())
				}
				if (err == nil) != survive {
					t.Errorf("after the crash, key %d is there: %v (%v), want %v", i, err == nil, err, survive)
				}
			}
		})
	}
}
