package pebble

import (
	"context"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"strconv"
	"time"

	"github.com/CefasDb/cefasdb/internal/storage"

	pebbledb "github.com/cockroachdb/pebble"

	"github.com/CefasDb/cefasdb/pkg/types"
)

type ChangeOp string

const (
	ChangePut    ChangeOp = "put"
	ChangeDelete ChangeOp = "delete"
)

type ChangeEventName string

const (
	ChangeEventInsert ChangeEventName = "INSERT"
	ChangeEventModify ChangeEventName = "MODIFY"
	ChangeEventRemove ChangeEventName = "REMOVE"
)

type ChangeRecord struct {
	Index          uint64          `json:"index"`
	SequenceNumber string          `json:"sequenceNumber,omitempty"`
	UnixNano       int64           `json:"unixNano"`
	Op             ChangeOp        `json:"op"`
	Table          string          `json:"table"`
	Key            types.Item      `json:"key,omitempty"`
	Item           types.Item      `json:"item,omitempty"`
	StreamRecord   bool            `json:"streamRecord,omitempty"`
	EventName      ChangeEventName `json:"eventName,omitempty"`
	OldItem        types.Item      `json:"oldItem,omitempty"`
	NewItem        types.Item      `json:"newItem,omitempty"`
	StreamViewType string          `json:"streamViewType,omitempty"`
	SizeBytes      int64           `json:"sizeBytes,omitempty"`
	// Idempotency markers (#524). BatchID is unique per
	// BatchWriteItem invocation; SeqInBatch is the 0-indexed
	// position within that batch. Single-op mutations get a
	// per-call BatchID and SeqInBatch=0. OpKind exposes the
	// INSERT / MODIFY / REMOVE classification independently of
	// the EventName field (which only fires when stream view
	// is set on the table). Zero values on legacy records mean
	// "unknown batch" / "unknown kind" for forward-compat reads.
	BatchID             string `json:"batchId,omitempty"`
	SeqInBatch          int32  `json:"seqInBatch,omitempty"`
	OpKind              string `json:"opKind,omitempty"`
	PayloadKey          string `json:"payloadKey,omitempty"`
	PayloadExpiresAt    int64  `json:"payloadExpiresAt,omitempty"`
	OldPayloadExpiresAt int64  `json:"oldPayloadExpiresAt,omitempty"`
	PayloadImages       uint8  `json:"payloadImages,omitempty"`
	nativeDescriptor    *types.TableDescriptor
}

// StreamRetentionStats is the persisted retention state for one table stream.
// OldestSequence is the first readable stream sequence. Sequences below it were
// physically removed by the CDC retention cleaner and are considered trimmed.
type StreamRetentionStats struct {
	Table            string `json:"table"`
	OldestSequence   uint64 `json:"oldestSequence,omitempty"`
	NewestSequence   uint64 `json:"newestSequence,omitempty"`
	RetainedBytes    int64  `json:"retainedBytes,omitempty"`
	RecordsAppended  uint64 `json:"recordsAppended,omitempty"`
	RecordsTrimmed   uint64 `json:"recordsTrimmed,omitempty"`
	LastTrimUnixNano int64  `json:"lastTrimUnixNano,omitempty"`
}

const maxUnixNano = int64(1<<63 - 1)

func (d *DB) shouldAppendChangeRecord(td types.TableDescriptor) bool {
	switch d.changeLogMode {
	case ChangeLogModeOff:
		return false
	case ChangeLogModeStreamsOnly:
		return td.StreamSpecification != nil && td.StreamSpecification.StreamEnabled
	default:
		return true
	}
}

// LogsStreams reports whether the change log has the changes of the tables with a stream.
func (d *DB) LogsStreams() bool { return d.changeLogMode != ChangeLogModeOff }

func (d *DB) appendChangeRecord(b *pebbledb.Batch, rec ChangeRecord) (ChangeRecord, error) {
	if rec.Table == "" {
		return rec, fmt.Errorf("change record table required")
	}
	if rec.UnixNano == 0 {
		rec.Index, rec.UnixNano = d.allocateChangeSequence()
	} else {
		// A caller-supplied timestamp (test fixtures backdating records)
		// is kept and does not take part in the ordering clamp. Production
		// writers, the TTL reaper included, leave it zero.
		rec.Index = d.changeIndex.Add(1)
	}
	rec, err := d.writeChangeRecord(b, rec)
	if err != nil {
		return rec, err
	}
	if rec.StreamRecord {
		d.trackStreamTable(rec.Table)
	}
	return rec, nil
}

// allocateChangeSequence assigns the next change sequence together with its
// timestamp. Both are taken under changeAllocMu and the timestamp is clamped
// to be non-decreasing, so within this process timestamps never decrease in
// sequence order whatever the concurrency. Time-bounded changelog scans
// (point-in-time restore by timestamp) stop at the first record newer than
// their target and rely on that order. The stamp is taken at allocation, not
// when the record was planned, so a slow planner (the TTL reaper) cannot
// carry an older timestamp past a later-allocated sequence.
func (d *DB) allocateChangeSequence() (uint64, int64) {
	d.changeAllocMu.Lock()
	defer d.changeAllocMu.Unlock()
	index := d.changeIndex.Add(1)
	now := d.changeNow()
	if now < d.lastChangeUnixNano {
		now = d.lastChangeUnixNano
	}
	d.lastChangeUnixNano = now
	return index, now
}

func (d *DB) changeNow() int64 {
	if d.changeClock != nil {
		return d.changeClock()
	}
	return time.Now().UnixNano()
}

// writeChangeRecord writes rec at its already-assigned Index. It has no
// side effects outside b, so the TTL reaper can size a record before it
// allocates the sequence.
func (d *DB) writeChangeRecord(b *pebbledb.Batch, rec ChangeRecord) (ChangeRecord, error) {
	if rec.StreamRecord {
		rec.SequenceNumber = strconv.FormatUint(rec.Index, 10)
	}
	if rec.UnixNano == 0 {
		rec.UnixNano = time.Now().UnixNano()
	}
	if rec.StreamRecord && rec.SizeBytes == 0 {
		rec.SizeBytes = estimateChangeRecordSize(rec)
	}
	if err := persistNativeImages(b, &rec); err != nil {
		return rec, fmt.Errorf("native image custody: %w", err)
	}
	raw, err := encodeChangeRecord(nil, rec)
	if err != nil {
		return rec, fmt.Errorf("encode change record: %w", err)
	}
	if err := b.Set(storage.KeyChangeLog(rec.Index), raw, nil); err != nil {
		return rec, err
	}
	if err := d.persistChangeHighWater(b, rec.Index); err != nil {
		return rec, err
	}
	if expireUnixNano, ok := d.changeLogExpireUnixNano(rec); ok {
		if err := b.Set(storage.KeyChangeLogExpiration(expireUnixNano, rec.Index), nil, nil); err != nil {
			return rec, err
		}
	}
	return rec, nil
}

func (d *DB) persistChangeHighWater(b *pebbledb.Batch, index uint64) error {
	var buf [8]byte
	binary.BigEndian.PutUint64(buf[:], index)
	return b.Set(storage.ChangeCounterKey, buf[:], nil)
}

func (d *DB) streamRetentionForTable(table string) time.Duration {
	retention := d.streamRetention.Retention
	if d.streamRetentionResolver != nil {
		if secs := d.streamRetentionResolver(table); secs > 0 {
			retention = time.Duration(secs) * time.Second
		}
	}
	return retention
}

func (d *DB) changeLogExpireUnixNano(rec ChangeRecord) (int64, bool) {
	retention := d.streamRetentionForTable(rec.Table)
	if retention <= 0 || rec.UnixNano <= 0 {
		return 0, false
	}
	delta := int64(retention)
	if rec.UnixNano > maxUnixNano-delta {
		return maxUnixNano, true
	}
	return rec.UnixNano + delta, true
}

func newChangeRecord(td types.TableDescriptor, op ChangeOp, key, oldItem, newItem types.Item) ChangeRecord {
	rec := ChangeRecord{
		Op:     op,
		Table:  td.Name,
		Key:    cloneChangeItem(key),
		OpKind: deriveOpKind(op, oldItem),
	}
	if len(td.TextIndexes) > 0 {
		rec.nativeDescriptor = &td
	}
	if op == ChangePut {
		rec.Item = cloneChangeItem(newItem)
	}
	applyStreamRecordFields(td, &rec, oldItem, newItem)
	return rec
}

// deriveOpKind classifies the mutation independently of streams view
// — INSERT when a put had no prior, MODIFY when it replaced an
// existing row, REMOVE for deletes. The values match
// ChangeEventName so consumers reading either field see the same
// classification (#524).
func deriveOpKind(op ChangeOp, oldItem types.Item) string {
	switch op {
	case ChangePut:
		if oldItem == nil {
			return string(ChangeEventInsert)
		}
		return string(ChangeEventModify)
	case ChangeDelete:
		return string(ChangeEventRemove)
	}
	return ""
}

// nextBatchID returns a unique-per-call identifier for a batch of
// change records. The value is monotonic per-process (atomic
// counter) and tagged with the wall-clock nanosecond so that
// post-restart batches do not collide with pre-restart ones. Used
// to tag every ChangeRecord produced by a single BatchWriteItem
// invocation so consumers can dedup retried events (#524).
func (d *DB) nextBatchID() string {
	return fmt.Sprintf("%d-%d", time.Now().UnixNano(), d.batchSeqCounter.Add(1))
}

func applyStreamRecordFields(td types.TableDescriptor, rec *ChangeRecord, oldItem, newItem types.Item) {
	if td.StreamSpecification == nil || !td.StreamSpecification.StreamEnabled {
		return
	}
	view := types.NormalizeStreamViewType(td.StreamSpecification.StreamViewType)
	if view == "" {
		view = types.StreamViewTypeNewAndOldImages
	}
	if !types.IsValidStreamViewType(view) {
		return
	}

	switch rec.Op {
	case ChangePut:
		if oldItem == nil {
			rec.EventName = ChangeEventInsert
		} else {
			rec.EventName = ChangeEventModify
		}
	case ChangeDelete:
		if oldItem == nil {
			return
		}
		rec.EventName = ChangeEventRemove
	default:
		return
	}
	if streamRecordIncludesOldImage(view, rec.EventName) {
		rec.OldItem = cloneChangeItem(oldItem)
	}
	if streamRecordIncludesNewImage(view, rec.EventName) {
		rec.NewItem = cloneChangeItem(newItem)
	}
	// DELTA_IMAGE (#522): when an UpdateItem touches only a subset
	// of columns, emit just those columns in NewItem. INSERT keeps
	// the full row (no diff target); DELETE keeps key only and
	// returns early above without populating NewItem.
	if view == types.StreamViewTypeDeltaImage && rec.EventName == ChangeEventModify {
		rec.NewItem = deltaImageItem(oldItem, newItem)
	}
	rec.StreamRecord = true
	rec.StreamViewType = view
}

func streamRecordIncludesOldImage(view string, event ChangeEventName) bool {
	if event == ChangeEventInsert {
		return false
	}
	switch view {
	case types.StreamViewTypeOldImage, types.StreamViewTypeNewAndOldImages:
		return true
	}
	return false
}

func streamRecordIncludesNewImage(view string, event ChangeEventName) bool {
	if event == ChangeEventRemove {
		return false
	}
	switch view {
	case types.StreamViewTypeNewImage,
		types.StreamViewTypeNewAndOldImages,
		types.StreamViewTypeDeltaImage:
		// DELTA_IMAGE on INSERT keeps the full new image (handled in
		// the standard path); the MODIFY override happens after, in
		// applyStreamRecordFields, replacing the full image with the
		// diff.
		return true
	}
	return false
}

// deltaImageItem returns only the attributes that differ between
// oldItem and newItem (#522). Equality is value-shape-aware: any
// difference in T / S / N / B / SS / NS / BS / L / M / Vec /
// BOOL / NULL marks the attribute as changed. The returned map
// always carries no fields beyond the changed ones — the consumer
// reconstructs the rest from prior state upstream.
func deltaImageItem(oldItem, newItem types.Item) types.Item {
	if newItem == nil {
		return nil
	}
	if oldItem == nil {
		// No prior — every attribute is "new". This branch is
		// defensive; INSERT short-circuits before this function
		// runs (handled in the caller).
		return cloneChangeItem(newItem)
	}
	out := types.Item{}
	for k, nv := range newItem {
		if ov, ok := oldItem[k]; !ok || !attributeValuesEqual(ov, nv) {
			out[k] = cloneChangeAttr(nv)
		}
	}
	// Attribute removed in the new image — record a Null-typed
	// marker so consumers know to drop it.
	for k := range oldItem {
		if _, ok := newItem[k]; !ok {
			out[k] = types.AttributeValue{T: types.AttrNull}
		}
	}
	return out
}

// attributeValuesEqual compares two AttributeValue records for
// "no observable change". Aliased into the same package so it can
// stay decoupled from the protobuf wire shape.
func attributeValuesEqual(a, b types.AttributeValue) bool {
	if a.T != b.T {
		return false
	}
	if a.S != b.S || a.N != b.N || a.BOOL != b.BOOL {
		return false
	}
	if !bytesEqual(a.B, b.B) {
		return false
	}
	if !stringSlicesEqual(a.SS, b.SS) || !stringSlicesEqual(a.NS, b.NS) {
		return false
	}
	if !byteSlicesEqual(a.BS, b.BS) {
		return false
	}
	if len(a.L) != len(b.L) {
		return false
	}
	for i := range a.L {
		if !attributeValuesEqual(a.L[i], b.L[i]) {
			return false
		}
	}
	if len(a.M) != len(b.M) {
		return false
	}
	for k, av := range a.M {
		bv, ok := b.M[k]
		if !ok || !attributeValuesEqual(av, bv) {
			return false
		}
	}
	if !float64SlicesEqual(a.Vec, b.Vec) {
		return false
	}
	return true
}

func bytesEqual(a, b []byte) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i] != b[i] {
			return false
		}
	}
	return true
}

func stringSlicesEqual(a, b []string) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i] != b[i] {
			return false
		}
	}
	return true
}

func byteSlicesEqual(a, b [][]byte) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if !bytesEqual(a[i], b[i]) {
			return false
		}
	}
	return true
}

func float64SlicesEqual(a, b []float64) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i] != b[i] {
			return false
		}
	}
	return true
}

// estimateChangeRecordSize returns a cheap O(n) estimate of the serialized
// stream-payload byte count without allocating an intermediate buffer.
// Used on the hot write path to populate ChangeRecord.SizeBytes before the
// single json.Marshal happens. The estimate is within ~5% of the exact
// JSON length for typical DynamoDB-shaped items; consumers reading
// SizeBytes (DynamoDB Streams API parity) get a stable, monotonic value
// they can budget against without paying a second marshal per write.
func estimateChangeRecordSize(rec ChangeRecord) int64 {
	const fieldOverhead = 16 // braces, commas, quotes, separators
	s := int64(fieldOverhead)
	s += int64(len(rec.SequenceNumber) + len(rec.EventName) + len(rec.Table) + len(rec.StreamViewType))
	s += estimateItemSize(rec.Key)
	s += estimateItemSize(rec.OldItem)
	s += estimateItemSize(rec.NewItem)
	return s
}

func estimateItemSize(item types.Item) int64 {
	if len(item) == 0 {
		return 0
	}
	var s int64 = 2 // {}
	for k, v := range item {
		s += int64(len(k)) + 4 // "k":
		s += estimateAttrSize(v)
		s++ // ,
	}
	return s
}

func estimateAttrSize(v types.AttributeValue) int64 {
	s := int64(8) // {"T":N,...}
	s += int64(len(v.S) + len(v.N) + len(v.B))
	for _, ss := range v.SS {
		s += int64(len(ss)) + 3
	}
	for _, ns := range v.NS {
		s += int64(len(ns)) + 3
	}
	for _, bs := range v.BS {
		s += int64(len(bs)) + 3
	}
	for _, lv := range v.L {
		s += estimateAttrSize(lv)
	}
	for k, mv := range v.M {
		s += int64(len(k)) + 4
		s += estimateAttrSize(mv)
	}
	s += int64(len(v.Vec)) * 9
	return s
}

func approximateChangeRecordSize(rec ChangeRecord) int64 {
	return estimateChangeRecordSize(rec)
}

func cloneChangeItem(in types.Item) types.Item {
	if in == nil {
		return nil
	}
	out := make(types.Item, len(in))
	for k, v := range in {
		out[k] = cloneChangeAttr(v)
	}
	return out
}

func cloneChangeAttr(in types.AttributeValue) types.AttributeValue {
	out := in
	if in.B != nil {
		out.B = append([]byte(nil), in.B...)
	}
	if in.SS != nil {
		out.SS = append([]string(nil), in.SS...)
	}
	if in.NS != nil {
		out.NS = append([]string(nil), in.NS...)
	}
	if in.BS != nil {
		out.BS = make([][]byte, len(in.BS))
		for i := range in.BS {
			out.BS[i] = append([]byte(nil), in.BS[i]...)
		}
	}
	if in.L != nil {
		out.L = make([]types.AttributeValue, len(in.L))
		for i := range in.L {
			out.L[i] = cloneChangeAttr(in.L[i])
		}
	}
	if in.M != nil {
		out.M = make(map[string]types.AttributeValue, len(in.M))
		for k, v := range in.M {
			out.M[k] = cloneChangeAttr(v)
		}
	}
	if in.Vec != nil {
		out.Vec = append([]float64(nil), in.Vec...)
	}
	return out
}

// loadPersistedChangeIndex reads ChangeCounterKey or returns 0 when absent.
// May trail the true MAX(KeyChangeLog) by up to one commit window after
// a crash because the counter is written from inside batches the caller
// owns; seedChangeIndex covers that gap with a key-range scan.
func (d *DB) loadPersistedChangeIndex() (uint64, error) {
	raw, err := d.getNoLane(storage.ChangeCounterKey)
	if errors.Is(err, ErrNotFound) {
		return 0, nil
	}
	if err != nil {
		return 0, err
	}
	if len(raw) != 8 {
		return 0, fmt.Errorf("invalid change counter length %d", len(raw))
	}
	return binary.BigEndian.Uint64(raw), nil
}

// scanMaxChangeIndex walks the changelog prefix backwards and returns the
// largest known index, or 0 if the changelog is empty. Used in Open to
// recover from a stale ChangeCounterKey after an unclean shutdown.
func (d *DB) scanMaxChangeIndex() (uint64, error) {
	lower, upper := storage.PrefixChangeLog()
	it, err := d.iterNoLane(lower, upper)
	if err != nil {
		return 0, err
	}
	defer it.Close()
	if !it.Last() {
		return 0, it.Error()
	}
	key := it.Key()
	idx, err := storage.ChangeLogIndexFromKey(key)
	if err != nil {
		return 0, fmt.Errorf("decode change log key: %w", err)
	}
	return idx, nil
}

// seedChangeIndex initialises d.changeIndex on Open. Takes the larger of
// the persisted counter and a tail scan so a crash that lost the counter
// write cannot produce overlapping indexes on the next append.
func (d *DB) seedChangeIndex() error {
	persisted, err := d.loadPersistedChangeIndex()
	if err != nil {
		return err
	}
	scanned, err := d.scanMaxChangeIndex()
	if err != nil {
		return err
	}
	if scanned > persisted {
		persisted = scanned
	}
	d.changeIndex.Store(persisted)
	return nil
}

// ReseedChangeIndex raises the in-memory allocator to the persisted state
// after the store was repopulated underneath it (Raft snapshot install). It
// never lowers the allocator.
func (d *DB) ReseedChangeIndex() error {
	persisted, err := d.loadPersistedChangeIndex()
	if err != nil {
		return err
	}
	scanned, err := d.scanMaxChangeIndex()
	if err != nil {
		return err
	}
	if scanned > persisted {
		persisted = scanned
	}
	for prior := d.changeIndex.Load(); persisted > prior; prior = d.changeIndex.Load() {
		if d.changeIndex.CompareAndSwap(prior, persisted) {
			break
		}
	}
	return nil
}

func (d *DB) CurrentChangeIndex() (uint64, error) {
	return d.changeIndex.Load(), nil
}

// SettledChangeIndex returns an index after which every new record comes, and whose write
// and those of all records before it are over.
func (d *DB) SettledChangeIndex() uint64 {
	index := d.changeIndex.Load()
	d.waitForWrites() // a write has its row locked from before it gets an index
	return index
}

// ApplyStreamRetention runs one bounded physical CDC retention pass, then
// returns the persisted trim state for table. It is safe to call explicitly;
// the background loop uses the same cleaner path.
func (d *DB) ApplyStreamRetention(table string, now time.Time) (StreamRetentionStats, error) {
	if table == "" {
		return StreamRetentionStats{}, fmt.Errorf("stream retention table required")
	}
	if now.IsZero() {
		now = time.Now()
	}
	if _, err := d.applyExpiredChangeLogRetention(now); err != nil {
		return StreamRetentionStats{}, err
	}
	return d.StreamRetentionStats(table)
}

// StreamRetentionStats returns the latest persisted logical retention state.
// Missing state means no records have been physically trimmed for the table
// yet; callers must not backfill by scanning the full changelog.
func (d *DB) StreamRetentionStats(table string) (StreamRetentionStats, error) {
	if table == "" {
		return StreamRetentionStats{}, fmt.Errorf("stream retention table required")
	}
	if stats, ok, err := d.loadStreamRetentionState(table); err != nil || ok {
		if err != nil {
			return stats, err
		}
		current, currentErr := d.CurrentChangeIndex()
		if currentErr != nil {
			return StreamRetentionStats{}, currentErr
		}
		if current > stats.NewestSequence {
			stats.NewestSequence = current
		}
		return stats, nil
	}
	current, err := d.CurrentChangeIndex()
	if err != nil {
		return StreamRetentionStats{}, err
	}
	return StreamRetentionStats{Table: table, NewestSequence: current}, nil
}

// PreviewStreamRetention returns the persisted trim state without doing cleanup.
// Read paths intentionally avoid retention work so GetRecords/GetShardIterator
// cannot turn into a changelog scan under load.
func (d *DB) PreviewStreamRetention(table string, now time.Time) (StreamRetentionStats, error) {
	if table == "" {
		return StreamRetentionStats{}, fmt.Errorf("stream retention table required")
	}
	_ = now
	return d.StreamRetentionStats(table)
}

// ListStreamRetentionStats returns every persisted table stream retention
// snapshot. It is intentionally read-only so metrics collection cannot mutate
// application data.
func (d *DB) ListStreamRetentionStats() ([]StreamRetentionStats, error) {
	lower, upper := storage.PrefixStreamRetention()
	it, err := d.Iter(lower, upper)
	if err != nil {
		return nil, err
	}
	defer it.Close()
	var out []StreamRetentionStats
	for valid := it.First(); valid; valid = it.Next() {
		var stats StreamRetentionStats
		if err := json.Unmarshal(append([]byte(nil), it.Value()...), &stats); err != nil {
			return nil, fmt.Errorf("decode stream retention state at %x: %w", it.Key(), err)
		}
		out = append(out, stats)
	}
	if err := it.Error(); err != nil {
		return nil, err
	}
	return out, nil
}

func (d *DB) loadStreamRetentionState(table string) (StreamRetentionStats, bool, error) {
	raw, err := d.Get(storage.KeyStreamRetention(table))
	if errors.Is(err, ErrNotFound) {
		return StreamRetentionStats{}, false, nil
	}
	if err != nil {
		return StreamRetentionStats{}, false, err
	}
	var stats StreamRetentionStats
	if err := json.Unmarshal(raw, &stats); err != nil {
		return StreamRetentionStats{}, false, fmt.Errorf("decode stream retention state: %w", err)
	}
	return stats, true, nil
}

type expiredChangeLogEntry struct {
	expireKey []byte
	index     uint64
	rawBytes  int64
	record    ChangeRecord
	hasRecord bool
}

type streamTrimUpdate struct {
	trimmed       uint64
	newestDeleted uint64
	bytesDeleted  int64
}

func (d *DB) applyExpiredChangeLogRetention(now time.Time) (int, error) {
	if now.IsZero() {
		now = time.Now()
	}
	if d.repl != nil && !d.repl.IsLeader() {
		return 0, nil
	}
	if _, err := d.expireNativeImages(now); err != nil {
		return 0, err
	}
	before := now.UnixNano()
	if before < maxUnixNano {
		before++
	}
	lower, upper := storage.PrefixChangeLogExpirationBefore(before)
	it, err := d.Iter(lower, upper)
	if err != nil {
		return 0, err
	}
	defer it.Close()

	limit := d.streamRetention.BatchSize
	if limit <= 0 {
		limit = DefaultStreamRetentionCleanupBatch
	}
	expired := make([]expiredChangeLogEntry, 0, minInt(limit, 1024))
	for valid := it.First(); valid && len(expired) < limit; valid = it.Next() {
		expireKey := append([]byte(nil), it.Key()...)
		_, index, ok := storage.ParseChangeLogExpirationKey(expireKey)
		if !ok {
			continue
		}
		entry := expiredChangeLogEntry{
			expireKey: expireKey,
			index:     index,
		}
		raw, err := d.getNoLane(storage.KeyChangeLog(index))
		if err != nil && !errors.Is(err, ErrNotFound) {
			return 0, err
		}
		if raw != nil {
			rec, err := decodeChangeRecord(raw)
			if err != nil {
				return 0, fmt.Errorf("decode expired change record at index %d: %w", index, err)
			}
			entry.record = rec
			entry.rawBytes = int64(len(raw))
			entry.hasRecord = true
		}
		expired = append(expired, entry)
	}
	if err := it.Error(); err != nil {
		return 0, err
	}
	if len(expired) == 0 {
		return 0, nil
	}

	b := d.Batch()
	defer b.Close()
	updates := map[string]streamTrimUpdate{}
	for _, entry := range expired {
		if err := b.Delete(entry.expireKey, nil); err != nil {
			return 0, err
		}
		if !entry.hasRecord {
			continue
		}
		if err := b.Delete(storage.KeyChangeLog(entry.index), nil); err != nil {
			return 0, err
		}
		if err := deleteNativeRecordPayload(b, entry.record); err != nil {
			return 0, err
		}
		if entry.record.StreamRecord && entry.record.Table != "" {
			u := updates[entry.record.Table]
			u.trimmed++
			if entry.record.Index > u.newestDeleted {
				u.newestDeleted = entry.record.Index
			}
			u.bytesDeleted += entry.rawBytes
			updates[entry.record.Table] = u
		}
	}
	if err := d.persistStreamTrimUpdates(b, updates, now); err != nil {
		return 0, err
	}
	if err := d.CommitBatch(b); err != nil {
		return 0, err
	}
	return len(expired), nil
}

func (d *DB) persistStreamTrimUpdates(b *pebbledb.Batch, updates map[string]streamTrimUpdate, now time.Time) error {
	for table, update := range updates {
		if update.trimmed == 0 {
			continue
		}
		stats, _, err := d.loadStreamRetentionState(table)
		if err != nil {
			return err
		}
		stats.Table = table
		if floor := update.newestDeleted + 1; floor > stats.OldestSequence {
			stats.OldestSequence = floor
		}
		if update.newestDeleted > stats.NewestSequence {
			stats.NewestSequence = update.newestDeleted
		}
		stats.RecordsTrimmed += update.trimmed
		if stats.RecordsAppended < stats.RecordsTrimmed {
			stats.RecordsAppended = stats.RecordsTrimmed
		}
		if update.bytesDeleted >= stats.RetainedBytes {
			stats.RetainedBytes = 0
		} else {
			stats.RetainedBytes -= update.bytesDeleted
		}
		stats.LastTrimUnixNano = now.UnixNano()
		raw, err := json.Marshal(stats)
		if err != nil {
			return fmt.Errorf("marshal stream retention state: %w", err)
		}
		if err := b.Set(storage.KeyStreamRetention(table), raw, nil); err != nil {
			return err
		}
	}
	return nil
}

func minInt(a, b int) int {
	if a < b {
		return a
	}
	return b
}

// ChangeRecordsAfter exposes changeRecordsAfter for FAST refresh
// consumers that need to drain the changelog for a single base
// table since a cursor.
func (d *DB) ChangeRecordsAfter(table string, fromExclusive, toInclusive uint64, untilUnixNano int64) ([]ChangeRecord, error) {
	return d.changeRecordsAfter(table, fromExclusive, toInclusive, untilUnixNano)
}

// ScanCDC returns every changelog record for table within the
// inclusive [fromIndex, toIndex] window (0,0 means "all"), bounded
// by limit. Used by the CDC queryable-table alias (#523) so a
// Scan / Query against "<table>_cdc" sees the raw changelog as
// rows. The result is naturally ordered by Index (monotonic).
func (d *DB) ScanCDC(table string, fromIndex, toIndex uint64, limit int) ([]ChangeRecord, error) {
	if table == "" {
		return nil, fmt.Errorf("cdc scan: table required")
	}
	if limit <= 0 {
		limit = 1000
	}
	from := fromIndex
	if from > 0 {
		from -= 1 // changeRecordsAfter excludes the lower bound
	}
	all, err := d.changeRecordsAfter(table, from, toIndex, 0)
	if err != nil {
		return nil, err
	}
	if len(all) > limit {
		all = all[:limit]
	}
	return all, nil
}

func (d *DB) changeRecordsAfter(table string, fromExclusive, toInclusive uint64, untilUnixNano int64) ([]ChangeRecord, error) {
	return d.changeRecordsAfterCtx(context.Background(), table, fromExclusive, toInclusive, untilUnixNano)
}

func (d *DB) changeRecordsAfterCtx(ctx context.Context, table string, fromExclusive, toInclusive uint64, untilUnixNano int64) ([]ChangeRecord, error) {
	return d.changeRecordsRange(ctx, table, fromExclusive, toInclusive, untilUnixNano, false)
}

// changeRecordsThroughCtx returns the records of table in
// (fromExclusive, toInclusive], stopping at untilUnixNano like
// changeRecordsAfter. Unlike changeRecordsAfter, which stops a native table
// at the committed watermark, it first waits (bounded by ctx and wait) for
// the watermark to reach toInclusive and fails with ErrReadUnavailable
// rather than return a range cut short. Point-in-time restore uses it so an
// in-flight native write below its target is never silently dropped.
func (d *DB) changeRecordsThroughCtx(ctx context.Context, table string, fromExclusive, toInclusive uint64, untilUnixNano int64, wait time.Duration) ([]ChangeRecord, error) {
	if toInclusive == 0 || toInclusive <= fromExclusive {
		return nil, nil
	}
	td, err := d.visibilityDescriptor(table)
	if err != nil {
		return nil, err
	}
	if len(td.TextIndexes) > 0 {
		if err := d.waitNativeStreamWatermark(ctx, toInclusive, wait); err != nil {
			return nil, err
		}
	}
	return d.changeRecordsRange(ctx, table, fromExclusive, toInclusive, untilUnixNano, true)
}

// changeRecordsRange scans the changelog of table. For a native table the
// scan is capped at the committed watermark; with exact set, a watermark
// below toInclusive is an error instead of a silent cap.
func (d *DB) changeRecordsRange(ctx context.Context, table string, fromExclusive, toInclusive uint64, untilUnixNano int64, exact bool) ([]ChangeRecord, error) {
	bound, fenced, err := d.nativeStreamReadBound(ctx, table)
	if err != nil {
		return nil, err
	}
	if fenced && exact && toInclusive > bound {
		return nil, &ReadWaitError{Cause: fmt.Errorf("native-stream watermark %d is below the requested change index %d", bound, toInclusive)}
	}
	if fenced {
		if bound <= fromExclusive {
			return nil, nil
		}
		if toInclusive == 0 || toInclusive > bound {
			toInclusive = bound
		}
	}
	// The snapshot is taken after the watermark and the barrier: every
	// native sequence <= bound has committed and is therefore visible to it.
	snap := d.db.NewSnapshot()
	defer snap.Close()
	lower := storage.KeyChangeLog(fromExclusive + 1)
	_, upperAll := storage.PrefixChangeLog()
	upper := upperAll
	if toInclusive > 0 {
		upper = storage.KeyChangeLog(toInclusive + 1)
	}
	it, err := snap.NewIter(&pebbledb.IterOptions{LowerBound: lower, UpperBound: upper})
	if err != nil {
		return nil, err
	}
	defer it.Close()

	var out []ChangeRecord
	for valid := it.First(); valid; valid = it.Next() {
		rec, err := decodeChangeRecord(it.Value())
		if err != nil {
			return nil, fmt.Errorf("decode change record at %x: %w", it.Key(), err)
		}
		if rec.Table != table {
			continue
		}
		if untilUnixNano > 0 && rec.UnixNano > untilUnixNano {
			break
		}
		if err := d.resolveNativeImages(snap, &rec, time.Now()); err != nil {
			return nil, err
		}
		out = append(out, rec)
	}
	if err := it.Error(); err != nil {
		return nil, err
	}
	for i := range out {
		hideExpiredNativeImages(&out[i], time.Now())
	}
	return out, nil
}

// StreamRecords returns stream-enabled change records for table starting at
// fromSequence. nextSequence is the next changelog sequence a caller should use
// even when records from other tables or non-stream writes are skipped.
func (d *DB) StreamRecords(table string, fromSequence, toSequence uint64, limit int, maxBytes int64) ([]ChangeRecord, uint64, error) {
	return d.StreamRecordsCtx(context.Background(), table, fromSequence, toSequence, limit, maxBytes)
}

// StreamRecordsCtx is StreamRecords bounded by ctx. For native tables the
// scan stops at the committed watermark, so nextSequence never passes a
// native sequence that is allocated but not committed; it never waits for
// writers, only for the read barrier.
func (d *DB) StreamRecordsCtx(ctx context.Context, table string, fromSequence, toSequence uint64, limit int, maxBytes int64) ([]ChangeRecord, uint64, error) {
	bound, fenced, err := d.nativeStreamReadBound(ctx, table)
	if err != nil {
		return nil, fromSequence, err
	}
	snap := d.db.NewSnapshot()
	defer snap.Close()
	if fromSequence == 0 {
		fromSequence = 1
	}
	if fenced {
		if bound < fromSequence {
			if err := d.checkStreamTrimmed(table, fromSequence); err != nil {
				return nil, fromSequence, err
			}
			return nil, fromSequence, nil
		}
		if toSequence == 0 || toSequence > bound {
			toSequence = bound
		}
	}
	if err := d.checkStreamTrimmed(table, fromSequence); err != nil {
		return nil, fromSequence, err
	}
	if limit <= 0 {
		limit = 1000
	}
	lower := storage.KeyChangeLog(fromSequence)
	_, upperAll := storage.PrefixChangeLog()
	upper := upperAll
	if toSequence > 0 {
		upper = storage.KeyChangeLog(toSequence + 1)
	}
	it, err := snap.NewIter(&pebbledb.IterOptions{LowerBound: lower, UpperBound: upper})
	if err != nil {
		return nil, fromSequence, err
	}
	defer it.Close()

	nextSequence := fromSequence
	var out []ChangeRecord
	var bytes int64
	var scanned int
	var scannedBytes int64
	for valid := it.First(); valid; valid = it.Next() {
		raw := it.Value()
		scanned++
		scannedBytes += int64(len(raw))
		if scanned > 10000 || (scannedBytes > 8<<20 && scanned > 1) {
			break
		}
		rec, err := decodeChangeRecord(raw)
		if err != nil {
			return nil, nextSequence, fmt.Errorf("decode change record at %x: %w", it.Key(), err)
		}
		if rec.Table != table || !rec.StreamRecord {
			if rec.Index >= nextSequence {
				nextSequence = rec.Index + 1
			}
			continue
		}
		if err := d.resolveNativeImages(snap, &rec, time.Now()); err != nil {
			return nil, nextSequence, err
		}
		recBytes := int64(len(raw))
		if rec.PayloadKey != "" {
			recBytes = estimateChangeRecordSize(rec)
		}
		if maxBytes > 0 && len(out) > 0 && bytes+recBytes > maxBytes {
			break
		}
		out = append(out, rec)
		bytes += recBytes
		if rec.Index >= nextSequence {
			nextSequence = rec.Index + 1
		}
		if len(out) >= limit {
			break
		}
	}
	if err := it.Error(); err != nil {
		return nil, nextSequence, err
	}
	for i := range out {
		hideExpiredNativeImages(&out[i], time.Now())
	}
	return out, nextSequence, nil
}

func (d *DB) checkStreamTrimmed(table string, fromSequence uint64) error {
	stats, ok, err := d.loadStreamRetentionState(table)
	if err != nil {
		return err
	}
	if ok && stats.OldestSequence > 0 && fromSequence < stats.OldestSequence {
		return types.ErrStreamTrimmed
	}
	return nil
}
