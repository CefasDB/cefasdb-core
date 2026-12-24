package cluster

import (
	"context"
	"errors"
	"fmt"
	"reflect"
	"slices"
	"time"

	"github.com/CefasDb/cefasdb/internal/catalog"
	"github.com/CefasDb/cefasdb/internal/derived"
	"github.com/CefasDb/cefasdb/internal/placement"
	craft "github.com/CefasDb/cefasdb/internal/replication"
	"github.com/CefasDb/cefasdb/internal/storage"
	pebble "github.com/CefasDb/cefasdb/internal/storage/adapter/pebble"
)

// The phases of a split and of a range move, in order. Each one is saved on
// shard 0 before it begins.
const (
	phaseCopying    = "copying"
	phaseCopied     = "copied"
	phaseVerified   = "verified"
	phasePublishing = "publishing"
	phasePublished  = "published"
	phaseCleanup    = "cleanup"
	phaseDone       = "done"

	phaseVerifyFailed = "verify_failed"
)

// A handover gives a token range, with its rows, to a new shard while the old one
// serves requests for it:
//
//  1. It copies the rows, and then those that changed meanwhile, again and again,
//     until few are left. Writes that are faster than the copy wait for it.
//  2. It holds the writes to the range for a moment, copies the last changes, and
//     writes the ownership records: that of the new shard, then that of the old one.
//  3. It publishes the placement, and deletes the rows from the old shard.
//
// The record of the old shard is the turning point. Until then the old shard has
// every row, so a handover that stops can start again. After it the new shard has
// them, and only step 3 is left, for the placement that is in the record.
//
// This node must lead both shards and shard 0. It may stop to at any moment, so
// each record counts only in the term in which the node saw all the writes that
// come before it.
type handover struct {
	m       *Manager
	c       *change
	key     []byte // where shard 0 has its state
	timeout time.Duration

	fromID, toID uint32
	last         attempt
	// plan returns the range and the placement that the handover leads to, if it
	// can start from the current one.
	plan func(epoch uint64) (placement.TokenRange, placement.PlacementCatalog, error)
	save func(phase string) error // on shard 0

	from, to         *Shard
	fromTerm, toTerm uint64
	rng              placement.TokenRange
	after            placement.PlacementCatalog
	publishing       uint64 // the epoch of after, once a record may have it
	watch            *pebble.RangeWatch
	tables           []pebble.MovedTable // those that the new shard has so far
	moved            moved
}

// attempt is what shard 0 has of an earlier attempt.
type attempt struct {
	phase                   string
	beforeEpoch, afterEpoch uint64
	rng                     placement.TokenRange
}

// moved is what a handover has done.
type moved struct {
	rows, catalogKeys, deleted int64
	verification               SplitVerification
	failure                    string
}

// begin saves the phase that a handover enters.
func (h *handover) begin(phase string) error {
	if err := h.save(phase); err != nil {
		return err
	}
	return h.m.atStep(phase)
}

// atStep lets a test stop a handover, or do something else, between its steps.
func (m *Manager) atStep(step string) error {
	if m.testStep == nil {
		return nil
	}
	return m.testStep(step)
}

// lead waits until this node leads both shards. A new shard may still be choosing
// its first leader, and other leaders are handing over the lead (see gatherLeads).
func (h *handover) lead(ctx context.Context) error {
	until := time.Now().Add(h.timeout)
	for _, one := range []struct {
		id   uint32
		sh   **Shard
		term *uint64
	}{{h.fromID, &h.from, &h.fromTerm}, {h.toID, &h.to, &h.toTerm}} {
		sh, ok := h.m.Shard(one.id)
		if !ok || sh.Storage == nil {
			return h.passOn(ctx, one.id, until)
		}
		*one.sh = sh
		for {
			term, err := h.m.lead(ctx, sh, h.timeout)
			if err == nil {
				*one.term = term
				break
			}
			if ctx.Err() != nil || time.Now().After(until) {
				return h.leadError(sh, err)
			}
			select {
			case <-ctx.Done():
			case <-time.After(20 * time.Millisecond):
			}
		}
	}
	return nil
}

// passOn waits until another node leads shard 0, since this one has no replica of a
// shard, and returns the error that sends the client there.
func (h *handover) passOn(ctx context.Context, shard uint32, until time.Time) error {
	for time.Now().Before(until) && ctx.Err() == nil {
		if err := h.c.stillLeads(ctx, h.timeout); err != nil {
			return err
		}
		time.Sleep(20 * time.Millisecond)
	}
	return placement.InvalidPlan("shard %d is not open on this node", shard)
}

// ErrLeadsApart means that no node led the shards 0, the old and the new one long
// enough to move the rows. Another attempt goes on from there.
var ErrLeadsApart = errors.New("cluster: one node must lead all the shards of a split or a range move: try again")

// leadError hides that err may be a pebble.NotLeaderError: a client that goes to
// the leader of this shard may find that another node leads shard 0.
func (h *handover) leadError(sh *Shard, err error) error {
	return fmt.Errorf("%w: the shards are 0, %d and %d; this node is %q, and shard %d has the leader %q (%v)",
		ErrLeadsApart, h.fromID, h.toID, h.m.cfg.SelfID, sh.ID, leaderOf(sh), err)
}

// sealed reports whether an earlier attempt got past the turning point.
func (h *handover) sealed() bool { return !h.from.Storage.Ownership().Overlaps(h.rng) }

// run does the handover, or what an earlier attempt left of it.
func (h *handover) run(ctx context.Context, expectedEpoch uint64) error {
	stale := func(known uint64) error {
		if expectedEpoch == 0 || expectedEpoch == h.c.before.Epoch || expectedEpoch == known {
			return nil
		}
		return &StaleRouteError{ClientEpoch: expectedEpoch, CurrentEpoch: h.c.before.Epoch}
	}
	switch h.last.phase {
	case phaseDone:
		return stale(h.last.beforeEpoch)
	case phasePublishing, phasePublished, phaseCleanup:
		h.rng = h.last.rng
		if err := h.lead(ctx); err != nil {
			return err
		}
		if h.sealed() || h.c.published >= h.last.afterEpoch {
			if err := stale(h.last.beforeEpoch); err != nil {
				return err
			}
			return h.finish(ctx)
		}
	}

	// A record of an earlier attempt can be on some replicas of the new shard. So
	// that nobody takes it for the one of this attempt, each has its own epoch.
	epoch := max(h.c.before.Epoch, h.last.afterEpoch) + 1
	rng, after, err := h.plan(epoch)
	if err != nil {
		return err
	}
	after.Epoch = epoch
	after.UpdatedAtUnix = time.Now().Unix()
	after.Shards[h.toID].Fence = epoch
	after.Normalize()
	if err := placement.ValidatePlacement(after); err != nil {
		return err
	}
	if err := h.c.finished(h.key); err != nil {
		return err
	}
	h.rng, h.after, h.moved = rng, after, moved{}
	if err := h.lead(ctx); err != nil {
		return err
	}
	if h.sealed() {
		return placement.InvalidPlan("shard %d has already given the range to another shard", h.fromID)
	}
	if err := h.move(ctx); err != nil {
		return err
	}
	return h.finish(ctx)
}

// finish does what is left after the turning point.
func (h *handover) finish(ctx context.Context) error {
	if record := h.from.Storage.Ownership(); record.Epoch() > h.c.published {
		if err := h.c.publish(record.Placement); err != nil {
			return err
		}
	}
	if err := h.begin(phasePublished); err != nil {
		return err
	}
	return h.cleanup(ctx)
}

func (h *handover) move(ctx context.Context) error {
	if err := h.begin(phaseCopying); err != nil {
		return err
	}
	if err := h.empty(h.c.shard0.Storage); err != nil {
		return fmt.Errorf("prepare shard %d: %w", h.to.ID, err)
	}
	h.watch = h.from.Storage.WatchRange(h.rng)
	defer h.watch.Stop()
	if err := h.copyMost(ctx); err != nil {
		return fmt.Errorf("copy token range: %w", err)
	}
	from, to, err := h.snapshots(ctx)
	if err != nil {
		return err
	}
	defer from.Close()
	defer to.Close()
	if err := h.begin(phaseCopied); err != nil {
		return err
	}
	if err := h.verify(ctx, from, to); err != nil {
		h.moved.failure = err.Error()
		return errors.Join(err, h.save(phaseVerifyFailed))
	}
	if err := h.begin(phaseVerified); err != nil {
		return err
	}
	if err := h.copyMost(ctx); err != nil {
		return fmt.Errorf("copy token range: %w", err)
	}
	h.publishing = h.after.Epoch
	if err := h.begin(phasePublishing); err != nil {
		return err
	}
	return h.seal(ctx)
}

// empty leaves the new shard with no rows, and with the table descriptors of
// another store, if any. The record comes first: a replica of the shard that lags
// behind knows then that it has no rows.
func (h *handover) empty(descriptors *pebble.DB) (err error) {
	if err := h.own(h.to, h.c.before, h.toTerm); err != nil {
		return err
	}
	if err := h.to.Storage.ClearTables(); err != nil {
		return err
	}
	h.moved.catalogKeys, err = replaceCatalog(descriptors, h.to.Storage)
	return err
}

// own gives a shard the record of what it has under a placement.
func (h *handover) own(sh *Shard, cat placement.PlacementCatalog, term uint64) error {
	record, err := pebble.NewOwnership(sh.ID, cat)
	if err != nil {
		return err
	}
	return inTerm(sh, sh.Storage.SetOwnership(record, term))
}

// inTerm returns the error of a write that is only for the leader of a term.
func inTerm(sh *Shard, err error) error {
	if errors.Is(err, craft.ErrNotLeader) || errors.Is(err, pebble.ErrNotLeader) {
		return leaderChanged(sh, err)
	}
	return err
}

// stillLeads returns an error unless this node has led both shards since lead.
func (h *handover) stillLeads(ctx context.Context) error {
	for sh, since := range map[*Shard]uint64{h.from: h.fromTerm, h.to: h.toTerm} {
		term, err := h.m.lead(ctx, sh, h.timeout)
		if err == nil && term != since {
			err = craft.ErrTermChanged
		}
		if err != nil {
			return leaderChanged(sh, err)
		}
	}
	return nil
}

// leaderChanged hides what err is, like leadError.
func leaderChanged(sh *Shard, err error) error {
	return fmt.Errorf("%w: the leader of shard %d changed (%v)", ErrLeadsApart, sh.ID, err)
}

// fewRows can be copied while the writes wait: they are a single Raft entry.
const fewRows = 512

// copyMost copies until few rows are left. Each round lets at most half as many
// rows change as it copies, so the next one is shorter, however fast the writes are.
func (h *handover) copyMost(ctx context.Context) error {
	defer h.watch.Limit(0)
	for range 40 {
		h.watch.Limit(fewRows / 4)
		if n, err := h.copyChanges(ctx); err != nil || n <= fewRows {
			return err
		}
	}
	return nil // the tables keep changing
}

// copyChanges makes the rows of the range on the new shard those that the old one
// has, and returns how many rows it had to compare. It looks only at the changes
// since the last call, except in tables that are new, or were dropped or changed.
func (h *handover) copyChanges(ctx context.Context) (rows int64, err error) {
	keys, emptied := h.watch.Take()
	byTable := make(map[string][]string)
	for _, key := range keys {
		table, _ := storage.TableFromKey([]byte(key))
		byTable[table] = append(byTable[table], key)
	}
	tables, err := h.catalogTables()
	if err != nil {
		return 0, err
	}
	done := h.tables
	h.tables = nil
	for _, td := range done {
		same := slices.ContainsFunc(tables, func(now pebble.MovedTable) bool { return sameTable(now, td) })
		if same && !slices.Contains(emptied, td.Name) {
			h.tables = append(h.tables, td)
		} else if err := h.to.Storage.ClearTable(td); err != nil {
			return 0, err
		}
	}
	for _, td := range h.tables {
		for some := range slices.Chunk(byTable[td.Name], fewRows) {
			if _, err := h.to.Storage.CopyRows(ctx, h.from.Storage, td, some); err != nil {
				return rows, err
			}
			if err := h.m.atStep("some copied"); err != nil {
				return rows, err
			}
			h.watch.Copied(len(some))
			rows += int64(len(some))
		}
	}
	h.watch.Limit(0) // the copy of a whole table can take long
	for _, td := range tables {
		if slices.ContainsFunc(h.tables, func(kept pebble.MovedTable) bool { return kept.Name == td.Name }) {
			continue
		}
		n, _, err := h.to.Storage.CopyRange(ctx, h.from.Storage, td, h.rng)
		if err != nil {
			return rows, err
		}
		h.tables = append(h.tables, td)
		rows += n
	}
	return rows, nil
}

// sameTable reports whether what the rows of a table give to its indexes and to the
// derived tables is the same.
func sameTable(a, b pebble.MovedTable) bool {
	return reflect.DeepEqual(a.TableDescriptor, b.TableDescriptor) &&
		slices.EqualFunc(a.Derived, b.Derived, func(x, y *derived.Table) bool { return x.Name == y.Name && x.Since() == y.Since() })
}

// catalogTables returns the tables of the cluster. Only shard 0 has them all: the
// other shards get copies of the descriptors on a best-effort basis, so they can
// lack a table, or have the descriptor of a dropped one with the same name.
func (h *handover) catalogTables() (tables []pebble.MovedTable, err error) {
	cat, err := catalog.New(h.c.shard0.Storage)
	if err != nil {
		return nil, fmt.Errorf("load catalog: %w", err)
	}
	for _, td := range cat.List() {
		if !pebble.TableNameSafe(td.Name) {
			return nil, placement.InvalidPlan("table %q: the name contains '/', so its rows cannot be told apart from other tables'", td.Name)
		}
		tables = append(tables, cat.Moved(td))
	}
	return tables, nil
}

// hold makes the writes to the range wait until release runs, and the changes of
// tables. When it returns, the new shard has all the rows.
func (h *handover) hold(ctx context.Context) (release func(), err error) {
	h.m.tables.Lock()
	release = h.m.tables.Unlock
	if err = h.copyMost(ctx); err == nil { // the lock can take long
		resume := h.from.Storage.HoldRange(h.rng)
		release = func() {
			resume()
			h.m.tables.Unlock()
		}
		_, err = h.copyChanges(ctx)
	}
	if err != nil {
		release()
		return nil, fmt.Errorf("copy token range: %w", err)
	}
	return release, nil
}

// snapshots returns snapshots of the range on both shards that have the same rows.
func (h *handover) snapshots(ctx context.Context) (from, to *pebble.RangeSnapshot, err error) {
	release, err := h.hold(ctx)
	if err != nil {
		return nil, nil, err
	}
	defer release()
	if err := h.m.atStep("held"); err != nil {
		return nil, nil, err
	}
	return h.from.Storage.SnapshotRange(h.rng), h.to.Storage.SnapshotRange(h.rng), nil
}

func (h *handover) verify(ctx context.Context, from, to *pebble.RangeSnapshot) error {
	v := &h.moved.verification
	var err error
	if v.ParentCount, v.ParentChecksum, err = from.Digest(ctx, h.tables); err != nil {
		return fmt.Errorf("digest of shard %d: %w", h.from.ID, err)
	}
	if v.ChildCount, v.ChildChecksum, err = to.Digest(ctx, h.tables); err != nil {
		return fmt.Errorf("digest of shard %d: %w", h.to.ID, err)
	}
	h.moved.rows = v.ChildCount
	v.Verified = v.ParentCount == v.ChildCount && v.ParentChecksum == v.ChildChecksum
	if !v.Verified {
		// Another leader may have taken writes between the copy and the snapshots.
		if err := h.stillLeads(ctx); err != nil {
			return err
		}
		return placement.InvalidPlan("verification failed: shard %d has count/checksum %d/%d, shard %d has %d/%d",
			h.from.ID, v.ParentCount, v.ParentChecksum, h.to.ID, v.ChildCount, v.ChildChecksum)
	}
	return nil
}

// seal takes the range from the old shard. The writes to it wait meanwhile.
func (h *handover) seal(ctx context.Context) error {
	release, err := h.hold(ctx)
	if err != nil {
		return err
	}
	defer release()
	if err := h.c.stillLeads(ctx, h.timeout); err != nil {
		return err
	}
	// The next leaders of the new shard must know the derived tables that the copy filled. This
	// node also leads shard 0, so it knows every change that the log of the old shard notes.
	if err := inTerm(h.to, h.to.Storage.NoteCatalog()); err != nil {
		return err
	}
	if err := h.own(h.to, h.after, h.toTerm); err != nil {
		return err
	}
	if err := h.m.atStep("granted"); err != nil {
		return err
	}
	if err := h.own(h.from, h.after, h.fromTerm); err != nil {
		return err
	}
	if err := h.m.follow(h.after); err != nil {
		return err
	}
	return h.m.atStep("sealed")
}

// cleanup deletes the rows of the range from the old shard, once the placement is
// published.
func (h *handover) cleanup(ctx context.Context) error {
	if err := h.begin(phaseCleanup); err != nil {
		return err
	}
	if !h.sealed() {
		// A version without ownership records published the placement.
		if err := h.own(h.to, h.c.before, h.toTerm); err != nil {
			return err
		}
		if err := h.own(h.from, h.c.before, h.fromTerm); err != nil {
			return err
		}
		if !h.sealed() {
			return placement.InvalidPlan("the placement still gives shard %d a part of the range that moved to shard %d", h.from.ID, h.to.ID)
		}
	}
	tables, err := h.catalogTables()
	if err != nil {
		return err
	}
	for _, td := range tables {
		n, err := h.from.Storage.DropRange(ctx, td, h.rng)
		h.moved.deleted += n
		if err != nil {
			return fmt.Errorf("delete the rows that moved to shard %d: %w", h.to.ID, err)
		}
	}
	if err := inTerm(h.from, h.from.Storage.Persist(h.fromTerm)); err != nil {
		return err
	}
	return h.begin(phaseDone)
}

// replaceCatalog makes the table descriptors of dst those of src, or none without
// src.
func replaceCatalog(src, dst *pebble.DB) (n int64, err error) {
	lower, upper := storage.PrefixCatalog()
	b := dst.Batch()
	defer b.Close()
	if err := b.DeleteRange(lower, upper, nil); err != nil {
		return 0, err
	}
	if src != nil {
		it, err := src.Iter(lower, upper)
		if err != nil {
			return 0, err
		}
		defer it.Close()
		for ok := it.First(); ok; ok = it.Next() {
			if err := b.Set(it.Key(), it.Value(), nil); err != nil {
				return 0, err
			}
			n++
		}
		if err := it.Error(); err != nil {
			return 0, err
		}
	}
	return n, dst.CommitBatch(b)
}

// LockTables keeps the tables of the catalog as they are for a split or a range
// move, until unlock: a request that changes one, or its copies on the shards,
// holds it meanwhile.
func (m *Manager) LockTables() (unlock func()) {
	m.tables.RLock()
	return m.tables.RUnlock
}
