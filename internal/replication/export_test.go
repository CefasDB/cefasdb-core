package replication

// These are for the tests of package replication_test, which can use the packages that use this one.

// LosesRowsForTest makes the store need the rows of another node, as if nothing on its disk led to them.
func (d *DB) LosesRowsForTest() {
	f := d.fsm
	f.mu.Lock()
	defer f.mu.Unlock()
	f.lost(f.seen.index)
	f.replacing()
	f.last.lacks = true
	f.helpless.Store(f.cuts.Load())
}

// NeedsRowsForTest says whether the store still does.
func (d *DB) NeedsRowsForTest() bool { return d.fsm.needsRows() }

// WaitUntilForTest is waitUntil.
var WaitUntilForTest = waitUntil
