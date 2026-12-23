package server_test

import (
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"math/big"
	"math/rand/v2"
	"net/http"
	"regexp"
	"slices"
	"strings"
	"testing"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/CefasDb/cefasdb/internal/server"
	cefassql "github.com/CefasDb/cefasdb/internal/sql"
	"github.com/CefasDb/cefasdb/internal/storage"
	"github.com/CefasDb/cefasdb/pkg/encoding/ddbjson"
	cefaspb "github.com/CefasDb/cefasdb/pkg/protocol"
	"github.com/CefasDb/cefasdb/pkg/types"
)

// A derivedModel knows the rows of some tables, because every write goes through it. So it
// knows what every read of their views, global indexes and plugin indexes must return.
type derivedModel struct {
	nodes   []*multiRaftServerNode
	rng     *rand.Rand
	tables  []*modelTable
	views   []*modelView
	indexes []*modelIndex
	plugins []*modelPlugin
	exact   bool           // no answer may be behind, not only those of strong reads
	behind  bool           // every answer may
	expires bool           // some items expire at once, and a sweep deletes them soon
	used    map[string]int // calls by API
	compare int            // answers that were compared
	history []string       // of the writes and of what else happened
}

// note adds something to the history.
func (m *derivedModel) note(format string, args ...any) {
	m.history = append(m.history, time.Now().Format("05.000 ")+fmt.Sprintf(format, args...))
}

var shownID = regexp.MustCompile(`id=(\w+);`)

// fail ends the test, with the history of the row that the error is about.
func (m *derivedModel) fail(t *testing.T, what string, err error) {
	t.Helper()
	for _, node := range m.nodes {
		if node.log != nil {
			t.Logf("%s: %s\n%s", node.id, node.leads(), node.log)
		}
	}
	id := shownID.FindStringSubmatch(err.Error())
	for _, line := range m.history {
		if !strings.Contains(line, "=") || id != nil && strings.Contains(line, id[0]) {
			t.Log(line)
		}
	}
	t.Fatalf("%s: %v", what, err)
}

type modelTable struct {
	name   string
	keys   types.KeySchema
	class  string // storage class
	key    func(rng *rand.Rand) types.Item
	values map[string]func(rng *rand.Rand) types.AttributeValue
	rows   map[string]types.Item // by shownKey
	odd    bool                  // some rows have vectors that no index takes
}

type modelView struct {
	name    string
	base    *modelTable
	keys    types.KeySchema
	project []string // nil: every attribute
	count   string   // the attributes of a view with aggregations
	sums    map[string]string
	asked   bool         // changes only in a refresh
	paused  bool         // does not change
	frozen  []types.Item // of such a view: the base rows that it has the rows of
	unknown bool         // or later ones, after a change of the shards
}

type modelIndex struct {
	name    string
	base    *modelTable
	column  string
	project []string
	paused  bool
	frozen  []types.Item
}

const (
	expired = "1000000000"
	future  = "9000000000"
)

func str(v string) types.AttributeValue { return types.AttributeValue{T: types.AttrS, S: v} }
func num(v string) types.AttributeValue { return types.AttributeValue{T: types.AttrN, N: v} }

// show writes an item, or some attributes of it, so that equal items look the same.
func show(item types.Item, attributes ...string) string {
	if len(attributes) == 0 {
		attributes = slices.Sorted(maps.Keys(item))
	}
	var out strings.Builder
	for _, name := range attributes {
		if v, ok := item[name]; name != "" && ok {
			text := v.S
			switch v.T {
			case types.AttrN:
				if r, ok := new(big.Rat).SetString(v.N); ok {
					text = "#" + r.RatString()
				}
			case types.AttrVec:
				text = fmt.Sprint(v.Vec)
			case types.AttrM:
				text = "{" + show(v.M) + "}"
			}
			fmt.Fprintf(&out, "%s=%s;", name, text)
		}
	}
	return out.String()
}

func (t *modelTable) shownKey(item types.Item) string { return show(item, t.keys.PK, t.keys.SK) }

func (t *modelTable) all() []types.Item { return slices.Collect(maps.Values(t.rows)) }

func only(item types.Item, attributes ...string) types.Item {
	out := types.Item{}
	for _, name := range attributes {
		if v, ok := item[name]; ok {
			out[name] = v
		}
	}
	return out
}

// newDerivedModel creates tables with views and global indexes of every kind. The rows of
// a table can be there before those.
func newDerivedModel(t *testing.T, seed uint64, expires bool, class string, nodes ...*multiRaftServerNode) *derivedModel {
	t.Helper()
	m := &derivedModel{nodes: nodes, rng: rand.New(rand.NewPCG(seed, 11)), used: map[string]int{}, expires: expires, exact: len(nodes) == 1 && !expires}
	one := func(prefix string, n int) func(*rand.Rand) types.AttributeValue {
		return func(rng *rand.Rand) types.AttributeValue { return str(fmt.Sprintf("%s%d", prefix, rng.IntN(n))) }
	}
	number := func(rng *rand.Rand) types.AttributeValue {
		if rng.IntN(3) == 0 {
			return num(fmt.Sprintf("%d.%d", rng.IntN(40)-20, 1+rng.IntN(9)))
		}
		return num(fmt.Sprint(rng.IntN(400) - 200))
	}
	values := map[string]func(*rand.Rand) types.AttributeValue{
		"owner": func(rng *rand.Rand) types.AttributeValue {
			if rng.IntN(8) == 0 {
				return num(fmt.Sprint(rng.IntN(2))) // not the owner "0" or "1"
			}
			return str(fmt.Sprint(rng.IntN(3)))
		},
		"kind":  one("k'", 3),
		"email": one("mail ", 6),
		"n":     number,
		"v":     one("v", 1000),
		"exp": func(rng *rand.Rand) types.AttributeValue {
			if m.expires && rng.IntN(5) == 0 {
				return num(expired)
			}
			return num(future)
		},
		"emb": func(rng *rand.Rand) types.AttributeValue {
			return vector(float64(rng.IntN(4)-1), float64(rng.IntN(4)-1), float64(rng.IntN(4)-1))
		},
		"loc": func(rng *rand.Rand) types.AttributeValue { return place(randomPlace(rng)) },
	}
	events := &modelTable{name: "events", keys: types.KeySchema{PK: "id"}, values: values, rows: map[string]types.Item{},
		key: func(rng *rand.Rand) types.Item { return types.Item{"id": str(fmt.Sprintf("e%d", rng.IntN(40)))} }}
	notes := &modelTable{name: "notes", keys: types.KeySchema{PK: "id", SK: "at"}, class: class, values: values, rows: map[string]types.Item{},
		key: func(rng *rand.Rand) types.Item {
			return types.Item{"id": str(fmt.Sprintf("n%d", rng.IntN(8))), "at": num(fmt.Sprint(rng.IntN(9) - 4))}
		}}
	m.tables = []*modelTable{events, notes}
	m.views = []*modelView{
		{name: "events_by_owner", base: events, keys: types.KeySchema{PK: "owner", SK: "id"}},
		{name: "events_by_kind", base: events, keys: types.KeySchema{PK: "kind"}, project: []string{"v"}},
		{name: "events_by_n", base: events, keys: types.KeySchema{PK: "kind", SK: "n"}, project: []string{"v", "email"}},
		{name: "events_reversed", base: events, keys: types.KeySchema{PK: "id", SK: "n"}},
		{name: "events_totals", base: events, keys: types.KeySchema{PK: "owner"}, count: "items", sums: map[string]string{"total": "n"}},
		{name: "events_asked", base: events, keys: types.KeySchema{PK: "owner", SK: "id"}, asked: true},
		{name: "notes_by_owner", base: notes, keys: types.KeySchema{PK: "owner", SK: "at"}},
		{name: "notes_totals", base: notes, keys: types.KeySchema{PK: "kind", SK: "owner"}, count: "items", sums: map[string]string{"total": "n", "again": "n"}},
		{name: "notes_by_id", base: notes, keys: types.KeySchema{PK: "id"}, count: "items"},
	}
	m.indexes = []*modelIndex{
		{name: "events_email", base: events, column: "email", project: []string{"v", "owner"}},
		{name: "events_n", base: events, column: "n"},
		{name: "notes_email", base: notes, column: "email", project: []string{"n"}},
	}
	m.plugins = newModelPlugins(events, notes)
	for _, table := range m.tables {
		m.createTable(t, table)
	}
	return m
}

func (m *derivedModel) createTable(t *testing.T, table *modelTable) {
	t.Helper()
	m.once(t, "create "+table.name, codes.AlreadyExists, func(n *multiRaftServerNode) error {
		_, err := n.server.CreateTable(context.Background(), &cefaspb.CreateTableRequest{Descriptor_: &cefaspb.TableDescriptor{
			Name: table.name, KeySchema: &cefaspb.KeySchema{Pk: table.keys.PK, Sk: table.keys.SK}, TtlAttribute: "exp", StorageClass: table.class,
		}})
		return err
	})
}

// client returns a model of rows of the same tables that nobody else writes. They have keys
// of their own, but share the rest with those of others.
func (m *derivedModel) client(name string, seed uint64) *derivedModel {
	c := &derivedModel{nodes: m.nodes, rng: rand.New(rand.NewPCG(seed, 5)), used: map[string]int{}}
	for _, table := range m.tables {
		own := *table
		own.rows = map[string]types.Item{}
		own.key = func(rng *rand.Rand) types.Item {
			key := table.key(rng)
			key[table.keys.PK] = str(name + "-" + key[table.keys.PK].S)
			return key
		}
		c.tables = append(c.tables, &own)
	}
	of := func(table *modelTable) *modelTable { return c.tables[slices.Index(m.tables, table)] }
	for _, v := range m.views {
		own := *v
		own.base = of(v.base)
		c.views = append(c.views, &own)
	}
	for _, x := range m.indexes {
		own := *x
		own.base = of(x.base)
		c.indexes = append(c.indexes, &own)
	}
	for _, x := range m.plugins {
		own := *x
		own.base = of(x.base)
		c.plugins = append(c.plugins, &own)
	}
	return c
}

// add makes the rows of a client those of the model too.
func (m *derivedModel) add(c *derivedModel) {
	for i, table := range m.tables {
		maps.Copy(table.rows, c.tables[i].rows)
	}
	for api, n := range c.used {
		m.used[api] += n
	}
	m.compare += c.compare
}

// onLeader runs do on one node after another, until one can do it.
func (m *derivedModel) onLeader(t *testing.T, what string, do func(n *multiRaftServerNode) error) *multiRaftServerNode {
	t.Helper()
	m.note("%s", what)
	var err error
	for deadline := time.Now().Add(30 * time.Second); time.Now().Before(deadline); time.Sleep(5 * time.Millisecond) {
		for _, node := range m.nodes {
			if err = do(node); err == nil {
				m.note("%s: done on %s", what, node.id)
				return node
			}
			if !strings.Contains(err.Error(), "not leader") {
				m.note("%s on %s: %v", what, node.id, err)
			}
			if !notNow(err) && !notYet(err) {
				m.fail(t, what+" on "+node.id, err)
			}
		}
	}
	m.fail(t, what, err)
	return nil
}

// once is onLeader for what can be done only one time: a leader that loses the lead may
// do it and return an error all the same. Then the next one returns done.
func (m *derivedModel) once(t *testing.T, what string, done codes.Code, do func(n *multiRaftServerNode) error) {
	t.Helper()
	tried := false
	m.onLeader(t, what, func(n *multiRaftServerNode) error {
		err := do(n)
		if tried && status.Code(err) == done {
			return nil
		}
		tried = true
		return err
	})
}

func (m *derivedModel) createDerived(t *testing.T) {
	t.Helper()
	for _, v := range m.views {
		m.createView(t, v)
	}
	for _, x := range m.indexes {
		m.createIndex(t, x)
	}
	for _, x := range m.plugins {
		m.createPlugin(t, x)
	}
}

func (m *derivedModel) createView(t *testing.T, v *modelView) {
	t.Helper()
	desc := &cefaspb.MaterializedViewDescriptor{Name: v.name, BaseTable: v.base.name,
		KeySchema: &cefaspb.KeySchema{Pk: v.keys.PK, Sk: v.keys.SK}, ProjectedAttributes: v.project,
		RefreshPolicy: &cefaspb.RefreshPolicy{Mode: cefaspb.RefreshPolicy_EAGER}}
	if v.asked {
		desc.RefreshPolicy.Mode, v.frozen = cefaspb.RefreshPolicy_ON_DEMAND, nil
	}
	if v.count != "" {
		desc.Aggregations = append(desc.Aggregations, &cefaspb.MaterializedViewAggregation{Function: cefaspb.MaterializedViewAggregation_COUNT, TargetAttribute: v.count})
	}
	for target, source := range v.sums {
		desc.Aggregations = append(desc.Aggregations, &cefaspb.MaterializedViewAggregation{Function: cefaspb.MaterializedViewAggregation_SUM, SourceAttribute: source, TargetAttribute: target})
	}
	m.once(t, "create "+v.name, codes.AlreadyExists, func(n *multiRaftServerNode) error {
		_, err := n.server.CreateMaterializedView(context.Background(), &cefaspb.CreateMaterializedViewRequest{Descriptor_: desc})
		return err
	})
	if v.paused = false; !v.asked {
		m.refresh(t, v) // waits for the first build
	}
}

func (m *derivedModel) createIndex(t *testing.T, x *modelIndex) {
	t.Helper()
	m.once(t, "create "+x.name, codes.AlreadyExists, func(n *multiRaftServerNode) error {
		_, err := n.server.CreateGlobalIndex(context.Background(), &cefaspb.CreateGlobalIndexRequest{Descriptor_: &cefaspb.GlobalIndexDescriptor{
			Name: x.name, BaseTable: x.base.name, IndexedColumn: x.column, ProjectedColumns: x.project,
		}})
		return err
	})
	x.paused = false
	m.rebuildIndex(t, x)
}

func (m *derivedModel) dropView(t *testing.T, v *modelView) {
	t.Helper()
	m.once(t, "drop "+v.name, codes.NotFound, func(n *multiRaftServerNode) error {
		_, err := n.server.DropMaterializedView(context.Background(), &cefaspb.DropMaterializedViewRequest{Name: v.name})
		return err
	})
}

func (m *derivedModel) dropIndex(t *testing.T, x *modelIndex) {
	t.Helper()
	m.once(t, "drop "+x.name, codes.NotFound, func(n *multiRaftServerNode) error {
		_, err := n.server.DropGlobalIndex(context.Background(), &cefaspb.DropGlobalIndexRequest{Name: x.name})
		return err
	})
}

// again replaces a view and an index by others with the same names, or a table by an empty
// one, which takes its views and indexes with it.
func (m *derivedModel) again(t *testing.T) {
	t.Helper()
	if m.rng.IntN(3) == 0 {
		table := m.tables[m.rng.IntN(len(m.tables))]
		m.once(t, "drop "+table.name, codes.NotFound, func(n *multiRaftServerNode) error {
			_, err := n.server.DropTable(context.Background(), &cefaspb.DropTableRequest{Name: table.name})
			return err
		})
		clear(table.rows)
		table.odd = false
		m.createTable(t, table)
		for range 10 {
			m.do(t, "PutItem", table, m.randomOps("PutItem", table))
		}
		for _, v := range m.views {
			if v.base == table {
				m.createView(t, v)
			}
		}
		for _, x := range m.indexes {
			if x.base == table {
				m.createIndex(t, x)
			}
		}
		for _, x := range m.plugins {
			if x.base == table {
				m.createPlugin(t, x)
			}
		}
		return
	}
	v := m.views[m.rng.IntN(len(m.views))]
	m.dropView(t, v)
	if v.count == "" {
		v.project = [][]string{nil, {"v"}, {"n", "kind"}}[m.rng.IntN(3)]
	}
	for range m.rng.IntN(5) {
		m.write(t)
	}
	m.createView(t, v)
	x := m.indexes[m.rng.IntN(len(m.indexes))]
	m.dropIndex(t, x)
	x.column = []string{"email", "n", "owner"}[m.rng.IntN(3)]
	m.createIndex(t, x)
}

// pause pauses a view and an index during some writes. Then they catch up.
func (m *derivedModel) pause(t *testing.T) {
	t.Helper()
	v, x := m.views[m.rng.IntN(len(m.views))], m.indexes[m.rng.IntN(len(m.indexes))]
	m.onLeader(t, "pause "+v.name, func(n *multiRaftServerNode) error {
		_, err := n.server.PauseMaterializedView(context.Background(), &cefaspb.PauseMaterializedViewRequest{Name: v.name})
		return err
	})
	m.onLeader(t, "pause "+x.name, func(n *multiRaftServerNode) error {
		_, err := n.server.PauseGlobalIndex(context.Background(), &cefaspb.PauseGlobalIndexRequest{Name: x.name})
		return err
	})
	if !v.asked {
		v.paused, v.frozen = true, v.base.all()
	}
	x.paused, x.frozen = true, x.base.all()
	for range 20 {
		m.write(t)
	}
	m.check(t, 0.1)
	m.onLeader(t, "resume "+v.name, func(n *multiRaftServerNode) error {
		_, err := n.server.ResumeMaterializedView(context.Background(), &cefaspb.ResumeMaterializedViewRequest{Name: v.name})
		return err
	})
	m.onLeader(t, "resume "+x.name, func(n *multiRaftServerNode) error {
		_, err := n.server.ResumeGlobalIndex(context.Background(), &cefaspb.ResumeGlobalIndexRequest{Name: x.name})
		return err
	})
	v.paused, x.paused = false, false
	// They are rebuilt without a request.
	now := *m
	now.exact, now.behind = false, true
	for _, node := range m.nodes {
		now.checkView(t, node, v, func() bool { return false })
		now.checkIndex(t, node, x, func() bool { return false })
	}
}

func (m *derivedModel) refresh(t *testing.T, v *modelView) {
	t.Helper()
	if v.asked && m.expires {
		for _, node := range m.nodes { // until a sweep, the items that expired are there
			m.checkTable(t, node, v.base, "Scan")
		}
	}
	m.onLeader(t, "refresh "+v.name, func(n *multiRaftServerNode) error {
		_, err := n.server.RefreshMaterializedView(context.Background(), &cefaspb.RefreshMaterializedViewRequest{Name: v.name})
		return err
	})
	if v.asked {
		v.frozen, v.unknown = v.base.all(), false
	}
}

func (m *derivedModel) rebuildIndex(t *testing.T, x *modelIndex) {
	t.Helper()
	m.onLeader(t, "rebuild "+x.name, func(n *multiRaftServerNode) error {
		_, err := n.server.RebuildGlobalIndex(context.Background(), &cefaspb.RebuildGlobalIndexRequest{Name: x.name})
		return err
	})
}

// ---------- what the reads must return ----------

// rowsOf returns the rows that a view has with some base rows. If several base rows give
// one with the same key, a reader sees one of them: they come one after another.
func (v *modelView) rowsOf(base []types.Item) map[string][]types.Item {
	out := map[string][]types.Item{}
	sums := map[string]map[string]*big.Rat{}
	for _, item := range base {
		if _, ok := item[v.keys.PK]; !ok {
			continue
		}
		if _, ok := item[v.keys.SK]; !ok && v.keys.SK != "" {
			continue
		}
		key := show(item, v.keys.PK, v.keys.SK)
		switch {
		case v.count != "":
			if sums[key] == nil {
				sums[key] = map[string]*big.Rat{v.count: {}}
				for target := range v.sums {
					sums[key][target] = new(big.Rat)
				}
				out[key] = []types.Item{only(item, v.keys.PK, v.keys.SK)}
			}
			sums[key][v.count].Add(sums[key][v.count], big.NewRat(1, 1))
			for target, source := range v.sums {
				if n, ok := new(big.Rat).SetString(item[source].N); ok {
					sums[key][target].Add(sums[key][target], n)
				}
			}
		case v.project != nil:
			out[key] = append(out[key], only(item, append([]string{v.keys.PK, v.keys.SK}, v.project...)...))
		default:
			out[key] = append(out[key], item)
		}
	}
	for key, all := range sums {
		for target, sum := range all {
			out[key][0][target] = num(sum.FloatString(3))
		}
	}
	return out
}

func (v *modelView) expected() map[string][]types.Item {
	if v.asked || v.paused {
		return v.rowsOf(v.frozen)
	}
	return v.rowsOf(v.base.all())
}

// wrongAnswer is an answer that differs from what the model expects.
type wrongAnswer struct{ error }

func wrong(err error) error {
	if err != nil {
		err = wrongAnswer{err}
	}
	return err
}

// same compares the rows that a view answers with. The zeros that the last item of a group
// leaves are not there for the model.
func (v *modelView) same(got []types.Item, want map[string][]types.Item, wantLen int) error {
	seen := map[string]bool{}
	var previous types.Item
	for _, item := range got {
		if v.count != "" {
			if n, ok := new(big.Rat).SetString(item[v.count].N); ok && n.Sign() == 0 {
				continue
			}
		}
		key := show(item, v.keys.PK, v.keys.SK)
		if seen[key] {
			return fmt.Errorf("the row %s is there twice", key)
		}
		seen[key] = true
		if !slices.ContainsFunc(want[key], func(w types.Item) bool { return show(w) == show(item) }) {
			return fmt.Errorf("the row is %s, want one of %v", show(item), want[key])
		}
		if previous != nil && v.keys.SK != "" && show(previous, v.keys.PK) == show(item, v.keys.PK) {
			if order, err := storage.CompareOrdered(previous[v.keys.SK], item[v.keys.SK]); err != nil || order >= 0 {
				return fmt.Errorf("the row %s comes after %s, error %v", key, show(previous, v.keys.PK, v.keys.SK), err)
			}
		}
		previous = item
	}
	if len(seen) != wantLen {
		missing := slices.DeleteFunc(slices.Sorted(maps.Keys(want)), func(key string) bool { return seen[key] })
		return fmt.Errorf("%d rows, want %d; some that are missing: %.300v", len(seen), wantLen, missing)
	}
	return nil
}

// within keeps the rows of a partition with a sort key in [low, high), where null is no
// bound, and returns how many of them there are up to a limit.
func within(rows map[string][]types.Item, keys types.KeySchema, pk, low, high types.AttributeValue, limit int) (map[string][]types.Item, int) {
	out := map[string][]types.Item{}
	for key, all := range rows {
		if show(all[0], keys.PK) == show(types.Item{keys.PK: pk}) && between(all[0][keys.SK], low, high) {
			out[key] = all
		}
	}
	if limit > 0 && limit < len(out) {
		return out, limit
	}
	return out, len(out)
}

func between(v, low, high types.AttributeValue) bool {
	for _, bound := range []struct {
		v     types.AttributeValue
		above bool
	}{{low, true}, {high, false}} {
		if bound.v.T == types.AttrNull {
			continue
		}
		if order, err := storage.CompareOrdered(v, bound.v); err != nil || v.T != bound.v.T || (order >= 0) != bound.above {
			return false
		}
	}
	return true
}

// ---------- writes ----------

type modelOp struct {
	key    types.Item
	item   types.Item // nil: delete
	merges bool       // only changes the attributes that item has
}

// modelWrites are the APIs that write to a table. can says what they are for.
var modelWrites = map[string]struct {
	many, delete, merge bool // merge: only for a row that exists
	do                  func(n *multiRaftServerNode, table *modelTable, ops []modelOp) error
}{
	"PutItem": {do: func(n *multiRaftServerNode, table *modelTable, ops []modelOp) error {
		_, err := n.server.PutItem(context.Background(), &cefaspb.PutItemRequest{Table: table.name, Item: toPB(ops[0].item)})
		return err
	}},
	"UpdateItem": {merge: true, do: func(n *multiRaftServerNode, table *modelTable, ops []modelOp) error {
		values := pbItem{}
		set := assignments(table, ops[0], func(name string, v types.AttributeValue) string {
			values[":"+name] = attrPB(v)
			return ":" + name
		})
		_, err := n.server.UpdateItem(context.Background(), &cefaspb.UpdateItemRequest{Table: table.name, Key: toPB(ops[0].key),
			UpdateExpression: "SET " + set, ExpressionAttributeValues: values})
		return err
	}},
	"DeleteItem": {delete: true, do: func(n *multiRaftServerNode, table *modelTable, ops []modelOp) error {
		_, err := n.server.DeleteItem(context.Background(), &cefaspb.DeleteItemRequest{Table: table.name, Key: toPB(ops[0].key)})
		return err
	}},
	"BatchWriteItem": {many: true, delete: true, do: func(n *multiRaftServerNode, table *modelTable, ops []modelOp) error {
		req := &cefaspb.BatchWriteItemRequest{Table: table.name}
		for _, op := range ops {
			if op.item == nil {
				req.Ops = append(req.Ops, &cefaspb.BatchWriteOp{Kind: cefaspb.BatchWriteOp_KIND_DELETE, Key: toPB(op.key)})
			} else {
				req.Ops = append(req.Ops, &cefaspb.BatchWriteOp{Kind: cefaspb.BatchWriteOp_KIND_PUT, Item: toPB(op.item)})
			}
		}
		_, err := n.server.BatchWriteItem(context.Background(), req)
		return err
	}},
	"TransactWriteItems": {delete: true, do: func(n *multiRaftServerNode, table *modelTable, ops []modelOp) error {
		op := &cefaspb.TransactWriteOp{Op: &cefaspb.TransactWriteOp_Delete_{Delete: &cefaspb.TransactWriteOp_Delete{Table: table.name, Key: toPB(ops[0].key)}}}
		if ops[0].item != nil {
			op.Op = &cefaspb.TransactWriteOp_Put_{Put: &cefaspb.TransactWriteOp_Put{Table: table.name, Item: toPB(ops[0].item)}}
		}
		_, err := n.server.TransactWriteItems(context.Background(), &cefaspb.TransactWriteItemsRequest{Ops: []*cefaspb.TransactWriteOp{op}})
		return err
	}},
	"AtomicUpdate": {merge: true, do: func(n *multiRaftServerNode, table *modelTable, ops []modelOp) error {
		req := &cefaspb.AtomicUpdateRequest{Table: table.name, Key: toPB(ops[0].key)}
		for name := range table.values {
			if v, ok := ops[0].item[name]; ok {
				req.Actions = append(req.Actions, &cefaspb.AtomicAction{Kind: cefaspb.AtomicActionKind_ATOMIC_SET, Attribute: name, Value: attrPB(v)})
			}
		}
		_, err := server.NewAtomicServer(n.server).AtomicUpdate(context.Background(), req)
		return err
	}},
	"SQL INSERT": {do: func(n *multiRaftServerNode, table *modelTable, ops []modelOp) error {
		return n.sql(insertSQL(table, ops[0]))
	}},
	"SQL UPDATE": {merge: true, do: func(n *multiRaftServerNode, table *modelTable, ops []modelOp) error {
		return n.sql(updateSQL(table, ops[0]))
	}},
	"SQL DELETE": {delete: true, do: func(n *multiRaftServerNode, table *modelTable, ops []modelOp) error {
		return n.sql(deleteSQL(table, ops[0]))
	}},
	"HTTP PutItem": {do: func(n *multiRaftServerNode, table *modelTable, ops []modelOp) error {
		return post(n.http, "/v1/PutItem", toJSON(map[string]any{"table": table.name, "item": ddbjson.EncodeItem(ops[0].item)}), nil)
	}},
	"HTTP DeleteItem": {delete: true, do: func(n *multiRaftServerNode, table *modelTable, ops []modelOp) error {
		return post(n.http, "/v1/DeleteItem", toJSON(map[string]any{"table": table.name, "key": ddbjson.EncodeItem(ops[0].key)}), nil)
	}},
	"HTTP BatchWriteItem": {many: true, delete: true, do: func(n *multiRaftServerNode, table *modelTable, ops []modelOp) error {
		var all []map[string]any
		for _, op := range ops {
			if op.item == nil {
				all = append(all, map[string]any{"op": "delete", "key": ddbjson.EncodeItem(op.key)})
			} else {
				all = append(all, map[string]any{"op": "put", "item": ddbjson.EncodeItem(op.item)})
			}
		}
		return post(n.http, "/v1/BatchWriteItem", toJSON(map[string]any{"table": table.name, "ops": all}), nil)
	}},
	"HTTP SQL INSERT": {do: func(n *multiRaftServerNode, table *modelTable, ops []modelOp) error {
		return post(n.http, "/v1/Sql", sqlBody(insertSQL(table, ops[0])), nil)
	}},
	"HTTP SQL UPDATE": {merge: true, do: func(n *multiRaftServerNode, table *modelTable, ops []modelOp) error {
		return post(n.http, "/v1/Sql", sqlBody(updateSQL(table, ops[0])), nil)
	}},
	"HTTP SQL DELETE": {delete: true, do: func(n *multiRaftServerNode, table *modelTable, ops []modelOp) error {
		return post(n.http, "/v1/Sql", sqlBody(deleteSQL(table, ops[0])), nil)
	}},
}

func (n *multiRaftServerNode) sql(stmt string) error {
	_, err := n.server.Sql(context.Background(), &cefaspb.SqlRequest{Query: stmt})
	return err
}

func literal(v types.AttributeValue) string {
	out, err := cefassql.LiteralFromAttr(v)
	if err != nil {
		panic(err)
	}
	return out
}

func assignments(table *modelTable, op modelOp, value func(name string, v types.AttributeValue) string) string {
	var out []string
	for _, name := range slices.Sorted(maps.Keys(table.values)) {
		if v, ok := op.item[name]; ok {
			out = append(out, name+" = "+value(name, v))
		}
	}
	return strings.Join(out, ", ")
}

func where(keys types.KeySchema, key types.Item) string {
	out := keys.PK + " = " + literal(key[keys.PK])
	if keys.SK != "" {
		out += " AND " + keys.SK + " = " + literal(key[keys.SK])
	}
	return out
}

func insertSQL(table *modelTable, op modelOp) string {
	names := slices.Sorted(maps.Keys(op.item))
	var values []string
	for _, name := range names {
		values = append(values, literal(op.item[name]))
	}
	return fmt.Sprintf("INSERT INTO %s (%s) VALUES (%s)", table.name, strings.Join(names, ", "), strings.Join(values, ", "))
}

func updateSQL(table *modelTable, op modelOp) string {
	set := assignments(table, op, func(_ string, v types.AttributeValue) string { return literal(v) })
	return fmt.Sprintf("UPDATE %s SET %s WHERE %s", table.name, set, where(table.keys, op.key))
}

func deleteSQL(table *modelTable, op modelOp) string {
	return fmt.Sprintf("DELETE FROM %s WHERE %s", table.name, where(table.keys, op.key))
}

// randomOps returns what a write through an API does to a table.
func (m *derivedModel) randomOps(api string, table *modelTable) []modelOp {
	can := modelWrites[api]
	n := 1
	if can.many {
		n += m.rng.IntN(5) // some have the same key
	}
	puts := api != "DeleteItem" && !strings.HasSuffix(api, "DELETE") && api != "HTTP DeleteItem"
	ops := make([]modelOp, n)
	for i := range ops {
		op := modelOp{key: table.key(m.rng), merges: can.merge}
		if can.merge && len(table.rows) > 0 {
			key := one(m.rng, table.rows)
			op.key = only(table.rows[key], table.keys.PK, table.keys.SK)
		}
		if !puts || can.delete && m.rng.IntN(3) == 0 {
			ops[i] = op
			continue
		}
		op.item = types.Item{}
		if !can.merge {
			maps.Copy(op.item, op.key)
		}
		for name, value := range table.values {
			if m.rng.IntN(5) > 0 {
				op.item[name] = value(m.rng)
			}
		}
		if table.odd && m.rng.IntN(15) == 0 {
			op.item["emb"] = vector(1, 2)
		}
		if strings.Contains(api, "SQL") || api == "UpdateItem" {
			delete(op.item, "loc") // SQL cannot write a map
		}
		if can.merge && len(op.item) == 0 {
			op.item["v"] = table.values["v"](m.rng)
		}
		ops[i] = op
	}
	return ops
}

// write makes a random write through a random API.
func (m *derivedModel) write(t *testing.T) {
	t.Helper()
	table := m.tables[m.rng.IntN(len(m.tables))]
	api := one(m.rng, modelWrites)
	if modelWrites[api].merge && len(table.rows) == 0 {
		api = "PutItem"
	}
	m.do(t, api, table, m.randomOps(api, table))
}

func (m *derivedModel) do(t *testing.T, api string, table *modelTable, ops []modelOp) {
	t.Helper()
	m.used[api]++
	what := api + " of " + table.name
	for _, op := range ops {
		if op.item == nil {
			what += ", delete " + show(op.key)
		} else if op.merges {
			what += ", change " + show(op.key) + " to " + show(op.item)
		} else {
			what += ", put " + show(op.item)
		}
	}
	m.onLeader(t, what, func(n *multiRaftServerNode) error {
		// A batch for several leaders is done when each of them has had its turn.
		err := modelWrites[api].do(n, table, ops)
		if len(ops) > 1 && err != nil && notNow(err) {
			return m.eachAlone(api, table, ops)
		}
		return err
	})
	table.apply(ops)
}

// eachAlone writes the ops of a batch in smaller ones, each on the node that takes it.
func (m *derivedModel) eachAlone(api string, table *modelTable, ops []modelOp) (err error) {
	for _, op := range ops {
		for _, n := range m.nodes {
			if err = modelWrites[api].do(n, table, []modelOp{op}); err == nil || !notNow(err) {
				break
			}
		}
		if err != nil {
			return err
		}
	}
	return nil
}

func (table *modelTable) apply(ops []modelOp) {
	for _, op := range ops {
		key := table.shownKey(op.key)
		switch {
		case op.item == nil:
			delete(table.rows, key)
		case op.merges:
			row := maps.Clone(table.rows[key])
			maps.Copy(row, op.item)
			table.rows[key] = row
		default:
			table.rows[key] = op.item
		}
		if table.rows[key]["exp"].N == expired {
			delete(table.rows, key)
		}
	}
}

// ---------- reads ----------

// modelKeyReads return the rows of a table or a view with some keys.
var modelKeyReads = map[string]func(n *multiRaftServerNode, table string, keys types.KeySchema, all []types.Item) ([]types.Item, error){
	"GetItem": func(n *multiRaftServerNode, table string, _ types.KeySchema, all []types.Item) (out []types.Item, err error) {
		for _, key := range all {
			got, err := n.server.GetItem(context.Background(), &cefaspb.GetItemRequest{Table: table, Key: toPB(key)})
			if err != nil {
				return nil, err
			}
			if got.GetFound() {
				out = append(out, fromPB(got.GetItem()))
			}
		}
		return out, nil
	},
	"strong GetItem": func(n *multiRaftServerNode, table string, _ types.KeySchema, all []types.Item) (out []types.Item, err error) {
		for _, key := range all {
			got, err := n.server.GetItem(context.Background(), &cefaspb.GetItemRequest{Table: table, Key: toPB(key), Consistency: cefaspb.Consistency_CONSISTENCY_STRONG})
			if err != nil {
				return nil, err
			}
			if got.GetFound() {
				out = append(out, fromPB(got.GetItem()))
			}
		}
		return out, nil
	},
	"BatchGetItem": func(n *multiRaftServerNode, table string, _ types.KeySchema, all []types.Item) ([]types.Item, error) {
		req := &cefaspb.BatchGetItemRequest{Table: table}
		for _, key := range all {
			req.Keys = append(req.Keys, &cefaspb.KeyMap{Attributes: toPB(key)})
		}
		got, err := n.server.BatchGetItem(context.Background(), req)
		return fromPBs(got.GetItems()), err
	},
	"TransactGetItems": func(n *multiRaftServerNode, table string, _ types.KeySchema, all []types.Item) (out []types.Item, err error) {
		for some := range slices.Chunk(all, 20) {
			req := &cefaspb.TransactGetItemsRequest{}
			for _, key := range some {
				req.Items = append(req.Items, &cefaspb.TransactGet{Table: table, Key: toPB(key)})
			}
			got, err := n.server.TransactGetItems(context.Background(), req)
			if err != nil {
				return nil, err
			}
			out = append(out, fromPBs(got.GetItems())...)
		}
		return out, nil
	},
	"SQL": func(n *multiRaftServerNode, table string, keys types.KeySchema, all []types.Item) (out []types.Item, err error) {
		for _, key := range all {
			got, err := n.server.Sql(context.Background(), &cefaspb.SqlRequest{Query: "SELECT * FROM " + table + " WHERE " + where(keys, key)})
			if err != nil {
				return nil, err
			}
			out = append(out, fromPBs(got.GetRows())...)
		}
		return out, nil
	},
	"HTTP GetItem": func(n *multiRaftServerNode, table string, _ types.KeySchema, all []types.Item) (out []types.Item, err error) {
		for _, key := range all {
			var got struct{ Item ddbjson.Item }
			if err := post(n.http, "/v1/GetItem", toJSON(map[string]any{"table": table, "key": ddbjson.EncodeItem(key)}), &got); err != nil {
				var status *statusError
				if errors.As(err, &status) && status.code == http.StatusNotFound {
					continue
				}
				return nil, err
			}
			out = append(out, fromDDB(got.Item)...)
		}
		return out, nil
	},
	"HTTP BatchGetItem": func(n *multiRaftServerNode, table string, _ types.KeySchema, all []types.Item) ([]types.Item, error) {
		var keys []any
		for _, key := range all {
			keys = append(keys, ddbjson.EncodeItem(key))
		}
		var got struct {
			Items []ddbjson.Item
		}
		err := post(n.http, "/v1/BatchGetItem", toJSON(map[string]any{"table": table, "keys": keys}), &got)
		return fromDDB(got.Items...), err
	},
}

// modelQueries return the rows of a partition of a view, or of an index of a table.
var modelQueries = map[string]func(n *multiRaftServerNode, table, index string, keys types.KeySchema, pk, low, high types.AttributeValue, limit int) ([]types.Item, error){
	"Query": func(n *multiRaftServerNode, table, index string, _ types.KeySchema, pk, low, high types.AttributeValue, limit int) ([]types.Item, error) {
		return n.query(table, index, pk, low, high, limit, cefaspb.Consistency_CONSISTENCY_EVENTUAL)
	},
	"strong Query": func(n *multiRaftServerNode, table, index string, _ types.KeySchema, pk, low, high types.AttributeValue, limit int) ([]types.Item, error) {
		return n.query(table, index, pk, low, high, limit, cefaspb.Consistency_CONSISTENCY_STRONG)
	},
	"HTTP Query": func(n *multiRaftServerNode, table, index string, _ types.KeySchema, pk, low, high types.AttributeValue, limit int) ([]types.Item, error) {
		req := map[string]any{"table": table, "indexName": index, "pkValue": ddbjson.FromAttr(pk), "limit": limit}
		if low.T != types.AttrNull {
			req["skLow"] = ddbjson.FromAttr(low)
		}
		if high.T != types.AttrNull {
			req["skHigh"] = ddbjson.FromAttr(high)
		}
		var got struct {
			Items []ddbjson.Item
		}
		err := post(n.http, "/v1/Query", toJSON(req), &got)
		return fromDDB(got.Items...), err
	},
	"SQL": func(n *multiRaftServerNode, table, index string, keys types.KeySchema, pk, low, high types.AttributeValue, limit int) ([]types.Item, error) {
		if index != "" {
			return nil, errNotForSQL
		}
		got, err := n.server.Sql(context.Background(), &cefaspb.SqlRequest{Query: partitionSQL(table, keys, pk, low, high, limit)})
		return fromPBs(got.GetRows()), err
	},
	"HTTP SQL": func(n *multiRaftServerNode, table, index string, keys types.KeySchema, pk, low, high types.AttributeValue, limit int) ([]types.Item, error) {
		if index != "" {
			return nil, errNotForSQL
		}
		var got struct {
			Rows []ddbjson.Item
		}
		err := post(n.http, "/v1/Sql", sqlBody(partitionSQL(table, keys, pk, low, high, limit)), &got)
		return fromDDB(got.Rows...), err
	},
}

var errNotForSQL = errors.New("SQL does not read global indexes")

func partitionSQL(table string, keys types.KeySchema, pk, low, high types.AttributeValue, limit int) string {
	stmt := "SELECT * FROM " + table + " WHERE " + keys.PK + " = " + literal(pk)
	if low.T != types.AttrNull {
		stmt += " AND " + keys.SK + " >= " + literal(low)
	}
	if high.T != types.AttrNull {
		stmt += " AND " + keys.SK + " < " + literal(high)
	}
	if limit > 0 {
		stmt += fmt.Sprintf(" LIMIT %d", limit)
	}
	return stmt
}

func (n *multiRaftServerNode) query(table, index string, pk, low, high types.AttributeValue, limit int, consistency cefaspb.Consistency) ([]types.Item, error) {
	req := &cefaspb.QueryRequest{Table: table, IndexName: index, PkValue: attrPB(pk), Limit: int32(limit), Consistency: consistency}
	if low.T != types.AttrNull {
		req.SkLow = attrPB(low)
	}
	if high.T != types.AttrNull {
		req.SkHigh = attrPB(high)
	}
	out := &itemStream{}
	err := n.server.Query(req, out)
	return fromPBs(out.items), err
}

// modelScans return every row of a table or a view.
var modelScans = map[string]func(n *multiRaftServerNode, table string) ([]types.Item, error){
	"Scan": func(n *multiRaftServerNode, table string) ([]types.Item, error) {
		out := &itemStream{}
		err := n.server.Scan(&cefaspb.ScanRequest{Table: table}, out)
		return fromPBs(out.items), err
	},
	"SQL scan": func(n *multiRaftServerNode, table string) ([]types.Item, error) {
		got, err := n.server.Sql(context.Background(), &cefaspb.SqlRequest{Query: "SELECT * FROM " + table + " ALLOW SCAN LIMIT 100000"})
		return fromPBs(got.GetRows()), err
	},
	"HTTP SQL scan": func(n *multiRaftServerNode, table string) ([]types.Item, error) {
		var got struct {
			Rows []ddbjson.Item
		}
		err := post(n.http, "/v1/Sql", sqlBody("SELECT * FROM "+table+" ALLOW SCAN LIMIT 100000"), &got)
		return fromDDB(got.Rows...), err
	},
}

// soon checks an answer, again and again while it can be one of a node that is behind, or
// that refuses the request for now.
func (m *derivedModel) soon(t *testing.T, api, what string, check func() error) {
	t.Helper()
	for deadline := time.Now().Add(30 * time.Second); ; time.Sleep(5 * time.Millisecond) {
		err := check()
		if err == nil {
			return
		}
		final := time.Now().After(deadline)
		if errors.As(err, new(wrongAnswer)) {
			final = final || m.exact || strings.HasPrefix(api, "strong") && !m.expires && !m.behind
		} else {
			final = final || !notNow(err) && !notYet(err)
		}
		if final {
			m.fail(t, api+" of "+what, err)
		}
	}
}

// check compares what every node answers. share is how many of the checks it makes.
func (m *derivedModel) check(t *testing.T, share float64) {
	t.Helper()
	skip := func() bool { return m.rng.Float64() >= share }
	for _, node := range m.nodes {
		for _, table := range m.tables {
			for api := range modelScans {
				if !skip() {
					m.checkTable(t, node, table, api)
				}
			}
		}
		for _, v := range m.views {
			m.checkView(t, node, v, skip)
		}
		for _, x := range m.indexes {
			m.checkIndex(t, node, x, skip)
		}
		for _, x := range m.plugins {
			m.checkPlugin(t, node, x, skip)
		}
	}
}

// checkTable compares the rows of a base table.
func (m *derivedModel) checkTable(t *testing.T, node *multiRaftServerNode, table *modelTable, api string) {
	t.Helper()
	m.used[api]++
	m.soon(t, api, fmt.Sprintf("%s on %s", table.name, node.id), func() error {
		got, err := modelScans[api](node, table.name)
		if err != nil {
			return err
		}
		want := map[string][]types.Item{}
		for key, row := range table.rows {
			want[key] = []types.Item{row}
		}
		return wrong((&modelView{keys: table.keys}).sameUnordered(got, want))
	})
}

// sameUnordered is same for rows of several partitions, which come in any order.
func (v *modelView) sameUnordered(got []types.Item, want map[string][]types.Item) error {
	slices.SortStableFunc(got, func(a, b types.Item) int {
		order, _ := storage.CompareOrdered(a[v.keys.SK], b[v.keys.SK])
		return cmp.Or(strings.Compare(show(a, v.keys.PK), show(b, v.keys.PK)), order)
	})
	return v.same(got, want, len(want))
}

func (m *derivedModel) checkView(t *testing.T, node *multiRaftServerNode, v *modelView, skip func() bool) {
	t.Helper()
	if v.unknown {
		return
	}
	want := v.expected()
	// Every row, and some that do not exist.
	var all []types.Item
	for _, rows := range want {
		all = append(all, only(rows[0], v.keys.PK, v.keys.SK))
	}
	for range 3 {
		key := types.Item{v.keys.PK: str("nobody")}
		if v.keys.SK != "" {
			key[v.keys.SK] = num("99999")
		}
		all = append(all, key)
	}
	for api, read := range modelKeyReads {
		if skip() {
			continue
		}
		keys := all
		if len(keys) > 12 && api != "BatchGetItem" { // one call for each
			start := m.rng.IntN(len(keys) - 11)
			keys = keys[start : start+12]
		}
		some := map[string][]types.Item{}
		for _, key := range keys {
			if rows := want[show(key, v.keys.PK, v.keys.SK)]; rows != nil {
				some[show(key, v.keys.PK, v.keys.SK)] = rows
			}
		}
		m.used[api]++
		m.compare++
		m.soon(t, api, fmt.Sprintf("%s on %s", v.name, node.id), func() error {
			got, err := read(node, v.name, v.keys, keys)
			if err != nil {
				return err
			}
			return wrong(v.sameUnordered(got, some))
		})
	}
	partitions := map[string]types.AttributeValue{"": str("nobody")}
	for _, rows := range want {
		partitions[show(rows[0], v.keys.PK)] = rows[0][v.keys.PK]
	}
	for api := range modelQueries {
		for _, pk := range partitions {
			if !skip() {
				m.checkQuery(t, node, v, want, api, pk)
			}
		}
	}
	for api, scan := range modelScans {
		if skip() {
			continue
		}
		m.used[api]++
		m.compare++
		m.soon(t, api, fmt.Sprintf("%s on %s", v.name, node.id), func() error {
			got, err := scan(node, v.name)
			if err != nil {
				return err
			}
			return wrong(v.sameUnordered(got, want))
		})
	}
}

// checkQuery compares some rows of a partition of a view.
func (m *derivedModel) checkQuery(t *testing.T, node *multiRaftServerNode, v *modelView, want map[string][]types.Item, api string, pk types.AttributeValue) {
	t.Helper()
	var low, high types.AttributeValue
	limit := 0
	if v.keys.SK != "" {
		low, high = m.bounds(want, v.keys)
	}
	if v.count == "" && m.rng.IntN(2) == 0 { // a limit counts the zeros too
		limit = 1 + m.rng.IntN(6)
	}
	some, n := within(want, v.keys, pk, low, high, limit)
	m.used[api]++
	m.compare++
	m.soon(t, api, fmt.Sprintf("%s where %s = %v and %s in [%v, %v) limit %d on %s", v.name, v.keys.PK, pk, v.keys.SK, low, high, limit, node.id), func() error {
		got, err := modelQueries[api](node, v.name, "", v.keys, pk, low, high, limit)
		if err != nil {
			return err
		}
		if n < len(some) {
			if err := first(got, some, v.keys, n); err != nil {
				return wrong(err)
			}
		}
		return wrong(v.same(got, some, n))
	})
}

// first checks that a limited answer has the first rows of a partition.
func first(got []types.Item, all map[string][]types.Item, keys types.KeySchema, n int) error {
	var sorts []types.AttributeValue
	for _, rows := range all {
		sorts = append(sorts, rows[0][keys.SK])
	}
	slices.SortFunc(sorts, func(a, b types.AttributeValue) int {
		order, _ := storage.CompareOrdered(a, b)
		return order
	})
	for i, item := range got {
		if i >= n || show(types.Item{"": {}, keys.SK: item[keys.SK]}, keys.SK) != show(types.Item{keys.SK: sorts[i]}, keys.SK) {
			return fmt.Errorf("row %d has the sort key %v, want %v", i, item[keys.SK], sorts[min(i, len(sorts)-1)])
		}
	}
	return nil
}

// bounds returns sort keys around those of some rows, or null.
func (m *derivedModel) bounds(rows map[string][]types.Item, keys types.KeySchema) (low, high types.AttributeValue) {
	pick := func() types.AttributeValue {
		if len(rows) == 0 || m.rng.IntN(3) == 0 {
			return types.AttributeValue{}
		}
		return rows[one(m.rng, rows)][0][keys.SK]
	}
	low, high = pick(), pick()
	if low.T != high.T && low.T != types.AttrNull && high.T != types.AttrNull {
		high = types.AttributeValue{}
	}
	return low, high
}

func (m *derivedModel) checkIndex(t *testing.T, node *multiRaftServerNode, x *modelIndex, skip func() bool) {
	t.Helper()
	base := x.base.all()
	if x.paused {
		base = x.frozen
	}
	values := map[string]types.AttributeValue{"": str("nobody")}
	for _, row := range base {
		if v, ok := row[x.column]; ok {
			values[show(row, x.column)] = v
		}
	}
	for api := range modelQueries {
		if strings.Contains(api, "SQL") {
			continue
		}
		for _, value := range values {
			if !skip() {
				m.checkEntries(t, node, x, base, api, value)
			}
		}
	}
}

// checkEntries compares the entries of an index for a value.
func (m *derivedModel) checkEntries(t *testing.T, node *multiRaftServerNode, x *modelIndex, base []types.Item, api string, value types.AttributeValue) {
	t.Helper()
	want, ids := map[string]string{}, []string{}
	for _, row := range base {
		if v, ok := row[x.column]; ok && show(types.Item{x.column: v}) == show(types.Item{x.column: value}) {
			want[x.base.shownKey(row)] = show(only(row, append([]string{x.column, x.base.keys.PK, x.base.keys.SK}, x.project...)...))
			ids = append(ids, row[x.base.keys.PK].S)
		}
	}
	slices.Sort(ids)
	limit := 0
	if m.rng.IntN(2) == 0 {
		limit = 1 + m.rng.IntN(4)
	}
	n := len(want)
	if limit > 0 {
		n = min(n, limit)
	}
	m.used[api]++
	m.compare++
	m.soon(t, api, fmt.Sprintf("%s for %v limit %d on %s", x.name, value, limit, node.id), func() error {
		got, err := modelQueries[api](node, x.base.name, x.name, types.KeySchema{}, value, types.AttributeValue{}, types.AttributeValue{}, limit)
		if err != nil {
			return err
		}
		seen := map[string]bool{}
		for i, item := range got {
			key := x.base.shownKey(item)
			if show(item) != want[key] || seen[key] || i >= n || item[x.base.keys.PK].S != ids[i] {
				return wrong(fmt.Errorf("entry %d is %s, want %q, seen before: %v; the ids are %v", i, show(item), want[key], seen[key], ids))
			}
			seen[key] = true
		}
		if len(got) != n {
			return wrong(fmt.Errorf("%d entries, want %d", len(got), n))
		}
		return nil
	})
}

// ---------- encodings ----------

func attrPB(v types.AttributeValue) *cefaspb.AttributeValue {
	switch v.T {
	case types.AttrN:
		return &cefaspb.AttributeValue{Value: &cefaspb.AttributeValue_N{N: v.N}}
	case types.AttrVec:
		return pbVec(v.Vec...)
	case types.AttrM:
		return &cefaspb.AttributeValue{Value: &cefaspb.AttributeValue_M{M: &cefaspb.Map{Values: toPB(v.M)}}}
	}
	return pbString(v.S)
}

func toPB(item types.Item) pbItem {
	out := pbItem{}
	for name, v := range item {
		out[name] = attrPB(v)
	}
	return out
}

func fromPB(item pbItem) types.Item {
	out := types.Item{}
	for name, v := range item {
		switch v.GetValue().(type) {
		case *cefaspb.AttributeValue_N:
			out[name] = num(v.GetN())
		case *cefaspb.AttributeValue_V:
			out[name] = vector(v.GetV().GetValues()...)
		case *cefaspb.AttributeValue_M:
			out[name] = types.AttributeValue{T: types.AttrM, M: fromPB(v.GetM().GetValues())}
		default:
			out[name] = str(v.GetS())
		}
	}
	return out
}

func fromPBs(items []*cefaspb.Item) (out []types.Item) {
	for _, item := range items {
		if len(item.GetAttributes()) > 0 {
			out = append(out, fromPB(item.GetAttributes()))
		}
	}
	return out
}

func fromDDB(items ...ddbjson.Item) (out []types.Item) {
	for _, item := range items {
		if len(item) == 0 {
			continue
		}
		row, err := ddbjson.DecodeItem(item)
		if err != nil {
			panic(err)
		}
		out = append(out, row)
	}
	return out
}

func toJSON(v any) string {
	out, err := json.Marshal(v)
	if err != nil {
		panic(err)
	}
	return string(out)
}
