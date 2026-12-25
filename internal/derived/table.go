// Package derived makes the rows that a row of a table gives to the materialized views
// and the global indexes of the table.
package derived

import (
	"bytes"
	"cmp"
	"fmt"
	"reflect"
	"time"

	"github.com/CefasDb/cefasdb/internal/storage"
	"github.com/CefasDb/cefasdb/pkg/types"
)

// Table is a materialized view or a global index.
type Table struct {
	types.Derivation
	Name string
	Base string // the table that its rows come from
	// Keys are the key attributes of its rows. Those of an index have the sort key of the
	// base table besides, and their order is that of the base rows' keys.
	Keys types.KeySchema
	// Live tables follow every write of the base table. The rows of the others change in a
	// refresh.
	Live  bool
	Index bool
	// Sums are the attributes that add up what the base rows with the same key have. Only
	// the views with aggregations have any.
	Sums []string

	// Unique says that hardly any two base rows give a row with the same key: only those
	// with keys that are equal numbers, like 1 and 1.0.
	Unique bool

	base         types.KeySchema
	all          bool // the rows have every attribute of their base row
	attributes   []string
	aggregations []types.MaterializedViewAggregation
}

// View returns a view as a derived table.
func View(mv types.MaterializedViewDescriptor, base types.KeySchema) *Table {
	t := &Table{
		Derivation:   mv.Derivation,
		Name:         mv.Name,
		Base:         mv.BaseTable,
		Keys:         mv.KeySchema,
		Live:         mv.RefreshPolicy.Mode == types.RefreshModeEager && mv.Status != types.MVStatusPaused,
		base:         base,
		all:          len(mv.ProjectedAttributes) == 0,
		attributes:   append([]string{mv.KeySchema.PK, mv.KeySchema.SK}, mv.ProjectedAttributes...),
		aggregations: mv.Aggregations,
	}
	for _, a := range mv.Aggregations {
		t.Sums = append(t.Sums, a.TargetAttribute)
	}
	has := func(name string) bool { return name == "" || name == t.Keys.PK || name == t.Keys.SK }
	t.Unique = len(t.Sums) == 0 && has(base.PK) && has(base.SK)
	return t
}

// Index returns a global index as a derived table.
func Index(gi types.GlobalIndexDescriptor, base types.KeySchema) *Table {
	return &Table{
		Derivation: gi.Derivation,
		Name:       gi.Name,
		Base:       gi.BaseTable,
		Keys:       types.KeySchema{PK: gi.IndexedColumn, SK: base.PK},
		Live:       !gi.Paused,
		Index:      true,
		base:       base,
		Unique:     true,
		attributes: append([]string{gi.IndexedColumn, base.PK, base.SK}, gi.ProjectedColumns...),
	}
}

func (t *Table) String() string {
	if t.Index {
		return "global index " + t.Name
	}
	return "materialized view " + t.Name
}

// Filled reports whether the table can have rows: those of a view that is refreshed only
// now and then come with the first refresh.
func (t *Table) Filled() bool { return t.Live || t.Built > 0 || t.Generation > t.Created }

// Since returns the first generation whose rows count. Those of an earlier version do not,
// so before the end of its first build that is the generation of the build.
func (t *Table) Since() uint64 {
	if t.Created == 0 {
		return t.Generation
	}
	return t.Created
}

// Op changes what one base row gives to one row of a derived table.
type Op struct {
	*Table
	Key  []byte // of the row, after storage.KeyDerived
	Base []byte // see storage.BaseRow
	Row  []byte // the encoded row; nil takes away what the base row gave
}

// Value returns what the store has for the row.
func (o Op) Value() storage.Derived {
	return storage.Derived{Generation: o.Generation, Time: time.Now().UnixNano(), Base: o.Base, Row: o.Row}
}

// slots is how many rows share the work of adding up the sums of a key. A write locks
// one of them until it is committed, so that many writes can change the same sums at a
// time. A reader adds the slots up.
const slots = 16

// row is what a base row gives to a derived table.
type row struct {
	key, base []byte
	item      types.Item
}

// row returns nil if the base row lacks a key attribute.
func (t *Table) row(from types.Item) (*row, error) {
	pk, err := storage.AttrCanonicalBytes(from[t.base.PK])
	if err != nil {
		return nil, fmt.Errorf("base key %q: %w", t.base.PK, err)
	}
	var sk []byte
	if t.base.SK != "" {
		if sk, err = storage.SortKey(t.base, from[t.base.SK]); err != nil {
			return nil, fmt.Errorf("base key %q: %w", t.base.SK, err)
		}
	}
	r := &row{base: storage.BaseRow(pk, sk)}
	names := []string{t.Keys.PK, t.Keys.SK}
	if t.Index || t.Keys.SK == "" {
		names = names[:1]
	}
	for _, name := range names {
		v, ok := from[name]
		if !ok {
			return nil, nil
		}
		if r.key, err = storage.AppendOrdered(r.key, v); err != nil {
			return nil, fmt.Errorf("key attribute %q: %w", name, err)
		}
	}
	switch {
	case t.Index:
		r.key = append(storage.AppendEscaped(r.key, pk), sk...)
	case len(t.Sums) > 0:
		r.key = append(r.key, r.base[7]%slots)
	default:
		r.key = append(r.key, r.base...)
	}
	r.item = t.project(from)
	return r, nil
}

func (t *Table) project(from types.Item) types.Item {
	if t.all && len(t.Sums) == 0 {
		return from
	}
	out := types.Item{}
	if len(t.Sums) == 0 {
		for _, name := range t.attributes {
			if v, ok := from[name]; ok {
				out[name] = v
			}
		}
		return out
	}
	out[t.Keys.PK] = from[t.Keys.PK]
	if t.Keys.SK != "" {
		out[t.Keys.SK] = from[t.Keys.SK]
	}
	for _, a := range t.aggregations {
		if a.Function == types.MVAggregationCount {
			out[a.TargetAttribute] = types.AttributeValue{T: types.AttrN, N: "1"}
		} else if v := from[a.SourceAttribute]; numeric(v) == nil {
			out[a.TargetAttribute] = v
		}
	}
	return out
}

func numeric(v types.AttributeValue) error {
	if v.T != types.AttrN {
		return storage.ErrNotNumber
	}
	_, err := storage.ParseNumber(v.N)
	return err
}

// Accepts returns why the base table must not get a row, or nil.
func (t *Table) Accepts(base types.Item) error {
	r, err := t.row(base)
	for _, a := range t.aggregations {
		if r == nil || err != nil {
			break
		}
		if v := base[a.SourceAttribute]; a.Function == types.MVAggregationSum && v.T != types.AttrNull {
			if err = numeric(v); err != nil {
				err = fmt.Errorf("SUM(%s): %w", a.SourceAttribute, err)
			}
		}
	}
	if err != nil {
		return fmt.Errorf("%s: %w", t, err)
	}
	return nil
}

// Changes returns what a change of a base row changes in the table, which can be nothing.
// before or after is nil if there was or is no row. A row that the table does not accept
// gives nothing, or no number to a SUM: it can be older than the table.
func (t *Table) Changes(before, after types.Item) (ops []Op, err error) {
	var was, now *row
	if before != nil {
		was, _ = t.row(before)
	}
	if after != nil {
		now, _ = t.row(after)
	}
	if was != nil && (now == nil || !bytes.Equal(was.key, now.key)) {
		ops = append(ops, Op{Table: t, Key: was.key, Base: was.base})
		was = nil
	}
	// A row that did not change can still be missing: before the first rebuild, and in a
	// table that is refreshed now and then if the base row had expired by then.
	if now == nil || was != nil && t.Live && t.Built > 0 && reflect.DeepEqual(was.item, now.item) {
		return ops, nil
	}
	encoded, err := storage.EncodeItem(now.item)
	if err != nil {
		return nil, fmt.Errorf("%s: %w", t, err)
	}
	return append(ops, Op{Table: t, Key: now.key, Base: now.base, Row: encoded}), nil
}

// Group returns the part of a stored row's key that a reader sees. Several rows can have
// the same one: see Merger.
func (t *Table) Group(key []byte, row storage.Derived) []byte {
	switch {
	case t.Index:
		return key
	case len(t.Sums) > 0:
		return key[:max(len(key)-1, 0)]
	}
	return key[:max(len(key)-len(row.Base), 0)]
}

// After returns the first key that the rows after one can have, in key order.
func (t *Table) After(group []byte) []byte {
	if t.Index { // a key can be the start of another one
		return append(bytes.Clone(group), 0)
	}
	return storage.PrefixEnd(group)
}

// Merger makes one row of those with the same key, from several base rows or shards. It
// adds up sums. Of other rows it takes the newest.
type Merger struct {
	Table *Table
	Visit func(key []byte, row storage.Derived) (more bool, err error)

	key []byte
	row storage.Derived
	sum types.Item // the decoded row, once there is something to add
	has bool
}

// Add takes a row, which it copies. Those with the same key must come one after the other,
// and End after the last one.
func (m *Merger) Add(key []byte, row storage.Derived) (more bool, err error) {
	if m.has && bytes.Equal(key, m.key) {
		if len(m.Table.Sums) > 0 {
			return true, m.add(row)
		}
		if cmp.Or(cmp.Compare(row.Time, m.row.Time), bytes.Compare(row.Base, m.row.Base)) > 0 {
			m.row = row.Clone()
		}
		return true, nil
	}
	if more, err := m.end(); err != nil || !more {
		return false, err
	}
	m.key, m.row, m.sum, m.has = append(m.key[:0], key...), row.Clone(), nil, true
	return true, nil
}

func (m *Merger) add(row storage.Derived) (err error) {
	if m.sum == nil {
		if m.sum, err = storage.DecodeItem(m.row.Row); err != nil {
			return err
		}
	}
	more, err := storage.DecodeItem(row.Row)
	if err != nil {
		return err
	}
	for _, name := range m.Table.Sums {
		m.sum[name] = storage.AddNumbers(m.sum[name], more[name], types.AttributeValue{})
	}
	m.row.Time = max(m.row.Time, row.Time)
	return nil
}

func (m *Merger) end() (more bool, err error) {
	if !m.has {
		return true, nil
	}
	m.has = false
	if m.sum != nil {
		if m.row.Row, err = storage.EncodeItem(m.sum); err != nil {
			return false, err
		}
	}
	return m.Visit(m.key, m.row)
}

// End visits the last row, if there is one. The Merger can take other rows then.
func (m *Merger) End() (more bool, err error) { return m.end() }

// Row returns the bounds of the key of the row of a view with some key attributes.
func (t *Table) Row(key types.Item) (lower, upper []byte, err error) {
	for _, name := range []string{t.Keys.PK, t.Keys.SK} {
		if name == "" {
			continue
		}
		v, ok := key[name]
		if !ok {
			return nil, nil, fmt.Errorf("%w: %q", types.ErrMissingKey, name)
		}
		if lower, err = storage.AppendOrdered(lower, v); err != nil {
			return nil, nil, fmt.Errorf("key attribute %q: %w", name, err)
		}
	}
	return lower, storage.PrefixEnd(lower), nil
}

// BasePK returns the partition key of the base rows that can give rows with some key
// attributes, if those say it. Then one shard has them all. A number does not: equal ones
// can be several partition keys.
func (t *Table) BasePK(key types.Item) (types.AttributeValue, bool) {
	v, ok := key[t.base.PK]
	return v, ok && v.T != types.AttrN && (t.Keys.PK == t.base.PK || t.Keys.SK == t.base.PK)
}

// KeysOfBase reports whether the key of a base row tells which row it gives, whatever its
// other attributes are.
func (t *Table) KeysOfBase() bool {
	of := func(name string) bool { return name == "" || name == t.base.PK || name == t.base.SK }
	return of(t.Keys.PK) && of(t.Keys.SK)
}

// Bounds returns the bounds of the keys of a partition in a range of sort keys. Within must
// still accept each row.
func (t *Table) Bounds(pk types.AttributeValue, r storage.KeyRange) (lower, upper []byte, err error) {
	lower, err = storage.AppendOrdered(nil, pk)
	if err != nil {
		return nil, nil, fmt.Errorf("PK %q: %w", t.Keys.PK, err)
	}
	upper = storage.PrefixEnd(lower)
	if t.Index || !r.Bounded() {
		return lower, upper, nil // an index has the text of the keys, which numbers do not sort by
	}
	if t.Keys.SK == "" {
		return nil, nil, fmt.Errorf("%s has no sort key", t)
	}
	low, high, err := r.OrderedKeys()
	if err != nil {
		return nil, nil, fmt.Errorf("SK %q: %w", t.Keys.SK, err)
	}
	if high != nil {
		upper = append(bytes.Clone(lower), high...)
	}
	return append(lower, low...), upper, nil
}

// Within reports whether a row is in a range of sort keys. That of an index is the
// partition key of the base row.
func (t *Table) Within(row types.Item, r storage.KeyRange) bool {
	return !t.Index || r.Has(row[t.Keys.SK])
}
