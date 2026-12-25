package server_test

import (
	"context"
	"encoding/binary"
	"fmt"
	"maps"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/CefasDb/cefasdb/internal/server"
	"github.com/CefasDb/cefasdb/internal/storage"
	pebble "github.com/CefasDb/cefasdb/internal/storage/adapter/pebble"
	cefaspb "github.com/CefasDb/cefasdb/pkg/protocol"
)

// ddlStep changes the catalog. What it changed shows in the answers of check. That holds
// until another step has the same subject, or ends it.
type ddlStep struct {
	name, subject string
	do            func(s *server.GRPCServer) error
	check         func(s *server.GRPCServer) (got, want any, err error)
	ends          []string
}

// TestEveryNodeKnowsEachChange makes one change of the catalog after another, each of them
// on another node, and then asks every node about all that was changed so far.
func TestEveryNodeKnowsEachChange(t *testing.T) {
	t.Parallel()
	c := newTestCluster(t, 3, 2, 3, false)
	ctx := context.Background()
	table := func(pk string, items ...string) func(s *server.GRPCServer) (any, any, error) {
		return func(s *server.GRPCServer) (any, any, error) {
			got, err := s.DescribeTable(ctx, &cefaspb.DescribeTableRequest{Name: "events"})
			if err != nil {
				return nil, nil, err
			}
			out := &itemStream{}
			err = s.Scan(&cefaspb.ScanRequest{Table: "events"}, out)
			has := []string{got.GetDescriptor_().GetKeySchema().GetPk()}
			for _, item := range out.items {
				has = append(has, item.GetAttributes()[pk].GetS())
			}
			return fmt.Sprint(has), fmt.Sprint(append([]string{pk}, items...)), err
		}
	}
	ttl := func(want string) func(s *server.GRPCServer) (any, any, error) {
		return func(s *server.GRPCServer) (any, any, error) {
			got, err := s.DescribeTimeToLive(ctx, &cefaspb.DescribeTimeToLiveRequest{TableName: "events"})
			return got.GetStatus() + " " + got.GetAttributeName(), want, err
		}
	}
	stream := func(want bool) func(s *server.GRPCServer) (any, any, error) {
		return func(s *server.GRPCServer) (any, any, error) {
			got, err := s.DescribeTable(ctx, &cefaspb.DescribeTableRequest{Name: "events"})
			return got.GetDescriptor_().GetStreamSpecification().GetStreamEnabled(), want, err
		}
	}
	view := func(want string) func(s *server.GRPCServer) (any, any, error) {
		return func(s *server.GRPCServer) (any, any, error) {
			got, err := s.DescribeMaterializedView(ctx, &cefaspb.DescribeMaterializedViewRequest{Name: "by_owner"})
			return got.GetDescriptor_().GetStatus(), want, err
		}
	}
	index := func(paused bool) func(s *server.GRPCServer) (any, any, error) {
		return func(s *server.GRPCServer) (any, any, error) {
			got, err := s.DescribeGlobalIndex(ctx, &cefaspb.DescribeGlobalIndexRequest{Name: "owners"})
			return got.GetDescriptor_().GetPaused(), paused, err
		}
	}
	level := func(shares int32) func(s *server.GRPCServer) (any, any, error) {
		return func(s *server.GRPCServer) (any, any, error) {
			got, err := s.ListServiceLevels(ctx, &cefaspb.ListServiceLevelsRequest{})
			i := slices.IndexFunc(got.GetServiceLevels(), func(l *cefaspb.ServiceLevelDescriptor) bool { return l.GetName() == "gold" })
			if i < 0 {
				return int32(0), shares, err
			}
			return got.GetServiceLevels()[i].GetShares(), shares, err
		}
	}
	names := func(want ...string) func(s *server.GRPCServer) (any, any, error) {
		return func(s *server.GRPCServer) (any, any, error) {
			tables, err1 := s.ListTables(ctx, &cefaspb.ListTablesRequest{})
			views, err2 := s.ListMaterializedViews(ctx, &cefaspb.ListMaterializedViewsRequest{})
			indexes, err3 := s.ListGlobalIndexes(ctx, &cefaspb.ListGlobalIndexesRequest{})
			got := []string{}
			for _, x := range tables.GetTables() {
				got = append(got, x.GetName())
			}
			for _, x := range views.GetViews() {
				got = append(got, x.GetName())
			}
			for _, x := range indexes.GetIndexes() {
				got = append(got, x.GetName())
			}
			for _, err := range []error{err1, err2, err3} {
				if err != nil {
					return nil, nil, err
				}
			}
			return fmt.Sprint(got), fmt.Sprint(want), nil
		}
	}
	create := func(name, pk string) func(s *server.GRPCServer) error {
		return func(s *server.GRPCServer) error {
			_, err := s.CreateTable(ctx, &cefaspb.CreateTableRequest{Descriptor_: &cefaspb.TableDescriptor{Name: name, KeySchema: &cefaspb.KeySchema{Pk: pk}}})
			return err
		}
	}
	liveFor := func(attribute string, on bool) func(s *server.GRPCServer) error {
		return func(s *server.GRPCServer) error {
			_, err := s.UpdateTimeToLive(ctx, &cefaspb.UpdateTimeToLiveRequest{TableName: "events", TimeToLiveSpecification: &cefaspb.TimeToLiveSpecification{Enabled: on, AttributeName: attribute}})
			return err
		}
	}
	steps := []ddlStep{
		{name: "create a table", subject: "table", do: create("events", "id"), check: table("id")},
		{name: "set a TTL", subject: "ttl", do: liveFor("exp", true), check: ttl("ENABLED exp")},
		{name: "enable the stream", subject: "stream", do: func(s *server.GRPCServer) error {
			_, err := s.UpdateStreamSpecification(ctx, &cefaspb.UpdateStreamSpecificationRequest{TableName: "events", StreamSpecification: &cefaspb.StreamSpecification{StreamEnabled: true, StreamViewType: "KEYS_ONLY"}})
			return err
		}, check: stream(true)},
		{name: "create a global index", subject: "index", do: func(s *server.GRPCServer) error {
			_, err := s.CreateGlobalIndex(ctx, &cefaspb.CreateGlobalIndexRequest{Descriptor_: &cefaspb.GlobalIndexDescriptor{Name: "owners", BaseTable: "events", IndexedColumn: "owner"}})
			return err
		}, check: index(false)},
		{name: "move the TTL", subject: "ttl", do: liveFor("until", true), check: ttl("ENABLED until")},
		{name: "create a view", subject: "view", do: func(s *server.GRPCServer) error {
			_, err := s.CreateMaterializedView(ctx, &cefaspb.CreateMaterializedViewRequest{Descriptor_: &cefaspb.MaterializedViewDescriptor{
				Name: "by_owner", BaseTable: "events", KeySchema: &cefaspb.KeySchema{Pk: "owner", Sk: "id"}, RefreshPolicy: &cefaspb.RefreshPolicy{Mode: cefaspb.RefreshPolicy_EAGER},
			}})
			return err
		}, check: view("active")},
		{name: "create a service level", subject: "level", do: func(s *server.GRPCServer) error {
			_, err := s.CreateServiceLevel(ctx, &cefaspb.CreateServiceLevelRequest{Descriptor_: &cefaspb.ServiceLevelDescriptor{Name: "gold", Shares: 100}})
			return err
		}, check: level(100)},
		{name: "pause the view", subject: "view", do: func(s *server.GRPCServer) error {
			_, err := s.PauseMaterializedView(ctx, &cefaspb.PauseMaterializedViewRequest{Name: "by_owner"})
			return err
		}, check: view("paused")},
		{name: "pause the index", subject: "index", do: func(s *server.GRPCServer) error {
			_, err := s.PauseGlobalIndex(ctx, &cefaspb.PauseGlobalIndexRequest{Name: "owners"})
			return err
		}, check: index(true)},
		{name: "change the service level", subject: "level", do: func(s *server.GRPCServer) error {
			_, err := s.AlterServiceLevel(ctx, &cefaspb.AlterServiceLevelRequest{Descriptor_: &cefaspb.ServiceLevelDescriptor{Name: "gold", Shares: 300}})
			return err
		}, check: level(300)},
		{name: "create another table", subject: "names", do: create("other", "id"), check: names("events", "other", "by_owner", "owners")},
		{name: "resume the view", subject: "view", do: func(s *server.GRPCServer) error {
			_, err := s.ResumeMaterializedView(ctx, &cefaspb.ResumeMaterializedViewRequest{Name: "by_owner"})
			return err
		}, check: view("active")},
		{name: "end the TTL", subject: "ttl", do: liveFor("until", false), check: ttl("DISABLED ")},
		{name: "drop the index", subject: "names", ends: []string{"index"}, do: func(s *server.GRPCServer) error {
			_, err := s.DropGlobalIndex(ctx, &cefaspb.DropGlobalIndexRequest{Name: "owners"})
			return err
		}, check: names("events", "other", "by_owner")},
		{name: "drop the other table", subject: "names", do: func(s *server.GRPCServer) error {
			_, err := s.DropTable(ctx, &cefaspb.DropTableRequest{Name: "other"})
			return err
		}, check: names("events", "by_owner")},
	}

	checks := map[string]ddlStep{}
	run := func(i int, step ddlStep) {
		t.Helper()
		leader := c.nodes[i%len(c.nodes)]
		c.lead(t, 0, leader)
		for _, node := range c.nodes { // the others know that it is not for them, whatever their catalogs say
			if node == leader {
				continue
			}
			switch err := step.do(node.server); {
			case waitShardLeader(t, c.nodes, 0) != leader: // it changed meanwhile
			case err == nil:
				t.Errorf("%s: %s does it, but %s leads", step.name, node.id, leader.id)
			case !notNow(err):
				t.Errorf("%s: %s says %v, want that it does not lead", step.name, node.id, err)
			}
		}
		done := false
		for deadline := time.Now().Add(20 * time.Second); !done; time.Sleep(10 * time.Millisecond) {
			err := step.do(waitShardLeader(t, c.nodes, 0).server)
			switch {
			case err == nil:
				done = true
			case !notNow(err) || time.Now().After(deadline):
				t.Fatalf("%s: %v", step.name, err)
			}
		}
		for _, subject := range step.ends {
			delete(checks, subject)
		}
		checks[step.subject] = step
		for _, subject := range slices.Sorted(maps.Keys(checks)) {
			before := checks[subject]
			for _, node := range c.nodes {
				var got, want any
				var err error
				for deadline := time.Now().Add(5 * time.Second); time.Now().Before(deadline); time.Sleep(5 * time.Millisecond) {
					if got, want, err = before.check(node.server); err == nil && got == want {
						break
					}
				}
				if err != nil || got != want {
					t.Fatalf("after %q, %s does not know of %q: it says %v (%v), want %v", step.name, node.id, before.name, got, err, want)
				}
			}
		}
	}
	for i, step := range steps {
		run(i, step)
	}

	// The same name again, for a table with another key.
	c.put(t, pbItem{"id": pbString("old")})
	run(1, ddlStep{name: "drop the table", subject: "table", ends: []string{"ttl", "stream", "view", "names"}, do: func(s *server.GRPCServer) error {
		_, err := s.DropTable(ctx, &cefaspb.DropTableRequest{Name: "events"})
		return err
	}, check: func(s *server.GRPCServer) (any, any, error) {
		_, err := s.DescribeTable(ctx, &cefaspb.DescribeTableRequest{Name: "events"})
		return status.Code(err), codes.NotFound, nil
	}})
	run(2, ddlStep{name: "create the table again", subject: "table", do: create("events", "owner"), check: table("owner")})
	run(0, ddlStep{name: "look at the new table", subject: "names", do: create("last", "id"), check: names("events", "last")})
	c.put(t, pbItem{"owner": pbString("new")})
	run(1, ddlStep{name: "set a TTL on the new table", subject: "table", do: liveFor("exp", true), check: table("owner", "new")})
}

// TestTablesOfAnUpgrade creates tables while a node runs an earlier version, while it is down
// and after its upgrade. Until every node has said that it knows them, the keys of a new table
// are not in the order of the values: the node of the earlier version would not find them.
func TestTablesOfAnUpgrade(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	c := newTestCluster(t, 3, 2, 3, false)
	catalogStore := func() *pebble.DB {
		sh, _ := waitShardLeader(t, c.nodes, 0).manager.Shard(0)
		return sh.Storage
	}
	learns := func(what string) {
		t.Helper()
		// The leader of shard 0 asks the nodes every second until all have answered, and gives them a second each
		// time. On a slow computer a node that has just started can be late many times in a row.
		for deadline := time.Now().Add(45 * time.Second); time.Now().Before(deadline); time.Sleep(10 * time.Millisecond) {
			db := catalogStore()
			if db.ReadBarrierCtx(ctx, time.Second) != nil { // a new leader can still have what forget took
				continue
			}
			if known, err := db.Has(storage.KeyUpgraded()); known && err == nil {
				return
			}
		}
		t.Fatalf("%s does not learn that every node is upgraded", what)
	}
	forget := func() { // like a cluster whose tables an earlier version made
		t.Helper()
		if err := catalogStore().Delete(storage.KeyUpgraded()); err != nil {
			t.Fatal(err)
		}
	}
	// create returns whether the keys of a new table are ordered. Every node says the same, and
	// reads its rows in that order.
	create := func(name string) bool {
		t.Helper()
		desc := &cefaspb.TableDescriptor{Name: name, KeySchema: &cefaspb.KeySchema{Pk: "id", Sk: "at", Ordered: true}, // what a client says does not count
			Lsis: []*cefaspb.LSIDescriptor{{Name: "by_n", Sk: "n"}}}
		c.anywhere(t, "create "+name, func(n *multiRaftServerNode) error {
			_, err := n.server.CreateTable(ctx, &cefaspb.CreateTableRequest{Descriptor_: desc})
			return err
		})
		c.anywhere(t, "set a TTL on "+name, func(n *multiRaftServerNode) error { // no change of a table changes its keys
			_, err := n.server.UpdateTimeToLive(ctx, &cefaspb.UpdateTimeToLiveRequest{TableName: name, TimeToLiveSpecification: &cefaspb.TimeToLiveSpecification{Enabled: true, AttributeName: "exp"}})
			return err
		})
		for _, at := range []string{"9", "10", "-1", "-2"} {
			item := pbItem{"id": pbString("a"), "at": attrPB(num(at)), "n": attrPB(num(at))}
			c.anywhere(t, "put "+at, func(n *multiRaftServerNode) error {
				_, err := n.server.PutItem(ctx, &cefaspb.PutItemRequest{Table: name, Item: item})
				return err
			})
		}
		ordered := false
		for i, node := range c.nodes {
			if c.stops[node] == nil {
				continue
			}
			got, err := node.server.DescribeTable(ctx, &cefaspb.DescribeTableRequest{Name: name})
			for deadline := time.Now().Add(10 * time.Second); err != nil; time.Sleep(5 * time.Millisecond) {
				if !notYet(err) && !notNow(err) || time.Now().After(deadline) { // a node that was just started can still load its rows
					t.Fatal(err)
				}
				got, err = node.server.DescribeTable(ctx, &cefaspb.DescribeTableRequest{Name: name})
			}
			if says := got.GetDescriptor_().GetKeySchema().GetOrdered(); i > 0 && says != ordered {
				t.Fatalf("%s says that %s is ordered: %v, but another node: %v", node.id, name, says, ordered)
			} else {
				ordered = says
			}
			rec := httptest.NewRecorder()
			node.http.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/v1/tables/"+name, nil))
			if says := strings.Contains(rec.Body.String(), `"ordered":true`); rec.Code != http.StatusOK || says != ordered {
				t.Errorf("over HTTP, %s describes %s as %s", node.id, name, rec.Body)
			}
			want := "-1 -2 10 9"
			if ordered {
				want = "-2 -1 9 10"
			}
			for _, index := range []string{"", "by_n"} {
				var rows string
				for deadline := time.Now().Add(10 * time.Second); rows != want && time.Now().Before(deadline); time.Sleep(5 * time.Millisecond) {
					items, err := node.query(modelQuery{table: name, index: index, pk: str("a")}, cefaspb.Consistency_CONSISTENCY_EVENTUAL)
					var all []string
					for _, item := range items {
						all = append(all, item["at"].N)
					}
					if rows = strings.Join(all, " "); err != nil {
						rows = err.Error()
					}
				}
				if rows != want {
					t.Errorf("%s has the rows %s in %s, index %q, want %s", node.id, rows, name, index, want)
				}
			}
		}
		return ordered
	}

	learns("a new cluster")
	node := c.nodes[1]
	if waitShardLeader(t, c.nodes, 0) == node {
		c.lead(t, 0, c.nodes[0])
	}
	c.stop(node)
	forget()
	if !create("first") { // no node can have made another table
		t.Errorf("the keys of the first table are not ordered while %s is not up yet", node.id)
	}
	c.start(t, node)
	if waitShardLeader(t, c.nodes, 0) == node {
		c.lead(t, 0, c.nodes[0])
	}
	node.older.Store(true)
	forget()
	if create("during") {
		t.Errorf("the keys of a table are ordered, but %s runs an earlier version", node.id)
	}
	view := &cefaspb.MaterializedViewDescriptor{Name: "sorted", BaseTable: "during", KeySchema: &cefaspb.KeySchema{Pk: "id", Sk: "at"}, RefreshPolicy: &cefaspb.RefreshPolicy{Mode: cefaspb.RefreshPolicy_EAGER}}
	c.anywhere(t, "create a view", func(n *multiRaftServerNode) error {
		_, err := n.server.CreateMaterializedView(ctx, &cefaspb.CreateMaterializedViewRequest{Descriptor_: view})
		return err
	})
	refresh := func() error {
		_, err := waitShardLeader(t, c.nodes, 0).server.RefreshMaterializedView(ctx, &cefaspb.RefreshMaterializedViewRequest{Name: "sorted"})
		return err
	}
	refused := func(why string) {
		t.Helper()
		for deadline := time.Now().Add(10 * time.Second); ; time.Sleep(20 * time.Millisecond) { // the leader has to connect to the node again
			err := refresh()
			if err == nil {
				t.Fatalf("a view was built, but node %s%s", node.id, why)
			}
			if status.Code(err) == codes.FailedPrecondition && strings.Contains(err.Error(), "node "+node.id+why) {
				return
			}
			if time.Now().After(deadline) {
				t.Fatalf("a refresh says %v, want that node %s%s", err, node.id, why)
			}
		}
	}
	refused(" runs an earlier version")
	c.stop(node)
	refused(" does not answer")
	node.older.Store(false)
	if create("without_a_node") {
		t.Errorf("the keys of a table are ordered, but nobody knows what version %s runs", node.id)
	}
	c.start(t, node)
	for i := 0; !create(fmt.Sprintf("after_%d", i)); i++ {
		if i == 50 {
			t.Fatal("after the upgrade the keys of new tables are still not ordered")
		}
		time.Sleep(100 * time.Millisecond) // until the leader has a connection to the node again
	}

	// The way out for a table that keeps its keys: a view that has the rows in the right order.
	c.anywhere(t, "build the view", func(*multiRaftServerNode) error { return refresh() })
	for name, want := range map[string]string{"during": "9", "sorted": "9 10"} {
		var rows []string
		items, err := c.nodes[0].query(modelQuery{table: name, pk: str("a"), in: storage.KeyRange{Low: num("5")}}, cefaspb.Consistency_CONSISTENCY_EVENTUAL)
		for _, item := range items {
			rows = append(rows, item["at"].N)
		}
		if got := strings.Join(rows, " "); got != want || err != nil {
			t.Errorf("the rows from 5 on are %s in %s, %v, want %s", got, name, err, want)
		}
	}

	forget()
	c.lead(t, 0, c.nodes[2]) // a new leader looks soon, one that stays does each 30 s
	learns("a cluster after its upgrade")
	c.stop(node)
	if !create("last") {
		t.Errorf("the keys of a table are not ordered while %s is down, but it said before that it knows them", node.id)
	}
}

// TestViewsDuringAnUpgrade creates views and an index while a node runs an earlier version,
// whose writes do not change them. Nobody gets an answer that lacks rows: there is none before
// the first build, which begins by itself once that node is upgraded.
func TestViewsDuringAnUpgrade(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	c := newTestCluster(t, 3, 2, 3, false)
	createEvents(t, c)
	c.lead(t, 0, c.nodes[0])
	shard0, _ := c.nodes[0].manager.Shard(0)
	for deadline := time.Now().Add(15 * time.Second); ; time.Sleep(10 * time.Millisecond) {
		if known, err := shard0.Storage.Has(storage.KeyUpgraded()); known && err == nil {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("the cluster does not learn that every node is upgraded")
		}
	}
	c.nodes[1].older.Store(true)
	if err := shard0.Storage.Delete(storage.KeyUpgraded()); err != nil {
		t.Fatal(err)
	}
	want := map[string]string{}
	put := func(from, to int) {
		for i := from; i < to; i++ {
			id := fmt.Sprintf("u%d", i)
			c.put(t, eventItem("o", id, "1"))
			want[id] = "1"
		}
	}
	put(0, 20)
	c.lead(t, 1, c.nodes[1])
	begin := time.Now()
	createEventViews(t, c)
	if took := time.Since(begin); took > 4*time.Second {
		t.Errorf("the changes take %s: they wait for the leader of shard 1, but it is of an earlier version", took)
	}
	// Nobody waits for the catalog of an earlier version. And the reads below ask each node directly, so they do not
	// wait for its catalog as a request over gRPC does: on a slow computer a node did not know the index yet.
	for until := time.Now().Add(10 * time.Second); time.Now().Before(until); time.Sleep(time.Millisecond) {
		newest := c.nodes[0].cat.Clock()
		for _, node := range c.nodes {
			newest = max(newest, node.cat.Clock())
		}
		if !slices.ContainsFunc(c.nodes, func(n *multiRaftServerNode) bool { return n.cat.Clock() < newest }) {
			break
		}
	}
	put(20, 40)
	for _, node := range c.nodes {
		reads := map[string]func() error{
			eventsView: func() error {
				_, err := valuesOf(node, eventsView, "", "o", cefaspb.Consistency_CONSISTENCY_EVENTUAL)
				return err
			},
			eventsIndex: func() error {
				_, err := valuesOf(node, "events", eventsIndex, "o", cefaspb.Consistency_CONSISTENCY_EVENTUAL)
				return err
			},
			eventsCount: func() error {
				_, err := node.server.GetItem(ctx, &cefaspb.GetItemRequest{Table: eventsCount, Key: pbItem{"owner": pbString("o")}})
				return err
			},
			"a scan of " + eventsView: func() error {
				return node.server.Scan(&cefaspb.ScanRequest{Table: eventsView}, &itemStream{})
			},
		}
		for name, read := range reads {
			if err := read(); status.Code(err) != codes.Unavailable {
				t.Errorf("%s answers a read of %s before it is built: error %v", node.id, name, err)
			}
		}
	}
	c.nodes[1].older.Store(false)
	c.derive(t, "the upgrade of the last node", "o", want)
}

// TestNodeBehindTheFirstBuild: the catalog is on shard 0. So a node can know that a view is
// complete while its replica of another shard still lacks rows, which it does not answer
// without. Here that replica gets nothing any more just as the first build begins.
func TestNodeBehindTheFirstBuild(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	c := newTestCluster(t, 3, 2, 3, false)
	createEvents(t, c)
	want := map[string]string{}
	for i := range 40 {
		id := fmt.Sprintf("b%d", i)
		c.put(t, eventItem("o", id, "1"))
		want[id] = "1"
	}
	leader, older, behind := c.nodes[0], c.nodes[1], c.nodes[2]
	for shard := range uint32(2) {
		c.lead(t, shard, leader)
	}

	view := func(desc *cefaspb.MaterializedViewDescriptor) func() error {
		desc.BaseTable, desc.RefreshPolicy = "events", &cefaspb.RefreshPolicy{Mode: cefaspb.RefreshPolicy_EAGER}
		return func() error {
			_, err := leader.server.CreateMaterializedView(ctx, &cefaspb.CreateMaterializedViewRequest{Descriptor_: desc})
			return err
		}
	}
	builds := []struct {
		name    string
		upgrade bool // one node runs an earlier version when the view is created
		create  func() error
		query   *cefaspb.QueryRequest
		rows    int
	}{
		{"by_owner", false, view(&cefaspb.MaterializedViewDescriptor{Name: "by_owner", KeySchema: &cefaspb.KeySchema{Pk: "owner", Sk: "id"}}),
			&cefaspb.QueryRequest{Table: "by_owner", PkValue: pbString("o")}, len(want)},
		{"count", false, view(&cefaspb.MaterializedViewDescriptor{Name: "count", KeySchema: &cefaspb.KeySchema{Pk: "owner"}, Aggregations: []*cefaspb.MaterializedViewAggregation{
			{Function: cefaspb.MaterializedViewAggregation_COUNT, TargetAttribute: "items"},
		}}), &cefaspb.QueryRequest{Table: "count", PkValue: pbString("o")}, 1},
		{"index", false, func() error {
			_, err := leader.server.CreateGlobalIndex(ctx, &cefaspb.CreateGlobalIndexRequest{Descriptor_: &cefaspb.GlobalIndexDescriptor{Name: "index", BaseTable: "events", IndexedColumn: "owner"}})
			return err
		}, &cefaspb.QueryRequest{Table: "events", IndexName: "index", PkValue: pbString("o")}, len(want)},
		{"upgraded", true, view(&cefaspb.MaterializedViewDescriptor{Name: "upgraded", KeySchema: &cefaspb.KeySchema{Pk: "owner", Sk: "id"}}),
			&cefaspb.QueryRequest{Table: "upgraded", PkValue: pbString("o")}, len(want)},
	}

	type hold struct {
		view string
		over chan struct{}
	}
	var held atomic.Pointer[hold]
	shard1, _ := behind.manager.Shard(1)
	shard1.Storage.OnApply(func(notes []pebble.KeyChange) {
		if h := held.Load(); h != nil && len(notes) > 0 {
			building, ok := leader.cat.DerivedTable(h.view)
			if ok && building.Generation > building.Created && binary.BigEndian.Uint64(notes[0].Value) >= building.Generation {
				<-h.over
			}
		}
	}, storage.KeyCatalogKnown())

	for _, b := range builds {
		if b.upgrade {
			older.older.Store(true)
			shard0, _ := leader.manager.Shard(0)
			if err := shard0.Storage.Delete(storage.KeyUpgraded()); err != nil {
				t.Fatal(err)
			}
		}
		h := &hold{b.name, make(chan struct{})}
		held.Store(h)
		goOn := sync.OnceFunc(func() {
			held.Store(nil)
			close(h.over)
		})
		defer goOn()
		if err := b.create(); err != nil {
			t.Fatal(err)
		}
		older.older.Store(false)
		for deadline := time.Now().Add(20 * time.Second); ; time.Sleep(5 * time.Millisecond) {
			if built, ok := behind.cat.DerivedTable(b.name); ok && built.Built > 0 {
				break
			}
			if time.Now().After(deadline) {
				t.Fatalf("%s does not hear that %s is built", behind.id, b.name)
			}
		}
		read := func(n *multiRaftServerNode, wait time.Duration) (int, error) {
			ctx, cancel := context.WithTimeout(ctx, wait)
			defer cancel()
			out := &itemStream{ctx: ctx}
			err := n.server.Query(b.query, out)
			return len(out.items), err
		}
		if n, err := read(behind, 200*time.Millisecond); err == nil {
			t.Errorf("%s answers a query of %s with %d rows, but its replica of shard 1 lacks some", behind.id, b.name, n)
		}
		goOn()
		for _, n := range c.nodes {
			if rows, err := read(n, 5*time.Second); err != nil || rows != b.rows {
				t.Errorf("%s has %d rows of %s, error %v, want %d", n.id, rows, b.name, err, b.rows)
			}
		}
	}
}

// TestNodeWithoutAnAddress: nobody can ask a node what version it runs if the leader has no
// gRPC address of it. So it can be an earlier one, until the configuration has the address.
func TestNodeWithoutAnAddress(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	c := newTestCluster(t, 3, 2, 3, false)
	last := c.nodes[2]
	restart := func(change func(addrs map[string]string)) (leader *multiRaftServerNode) {
		t.Helper()
		for _, node := range c.nodes {
			c.stop(node)
		}
		for _, node := range c.nodes {
			node.cfg.PeerGRPCAddrs = maps.Clone(node.cfg.PeerGRPCAddrs)
			change(node.cfg.PeerGRPCAddrs)
			c.start(t, node)
		}
		c.lead(t, 0, c.nodes[0])
		c.lead(t, 1, c.nodes[0])
		return c.nodes[0]
	}
	create := func(node *multiRaftServerNode, name string) (ordered bool) {
		t.Helper()
		resp, err := node.server.CreateTable(ctx, &cefaspb.CreateTableRequest{Descriptor_: &cefaspb.TableDescriptor{Name: name, KeySchema: &cefaspb.KeySchema{Pk: "id", Sk: "at"}}})
		if err != nil {
			t.Fatal(err)
		}
		return resp.GetDescriptor_().GetKeySchema().GetOrdered()
	}
	c.anywhere(t, "create a table", func(n *multiRaftServerNode) error {
		_, err := n.server.CreateTable(ctx, &cefaspb.CreateTableRequest{Descriptor_: &cefaspb.TableDescriptor{Name: "events", KeySchema: &cefaspb.KeySchema{Pk: "id"}}})
		return err
	})
	shard0, _ := c.nodes[0].manager.Shard(0)
	c.lead(t, 0, c.nodes[0])
	if err := shard0.Storage.Delete(storage.KeyUpgraded()); err != nil {
		t.Fatal(err)
	}
	addr := last.grpcAddr
	leader := restart(func(addrs map[string]string) { delete(addrs, last.id) })
	if create(leader, "without") {
		t.Errorf("the keys of a table are ordered, but nobody can ask %s for its version", last.id)
	}
	c.lead(t, 1, last)
	begin := time.Now()
	if _, err := leader.server.CreateMaterializedView(ctx, &cefaspb.CreateMaterializedViewRequest{Descriptor_: &cefaspb.MaterializedViewDescriptor{
		Name: "owners", BaseTable: "events", KeySchema: &cefaspb.KeySchema{Pk: "owner", Sk: "id"}, RefreshPolicy: &cefaspb.RefreshPolicy{Mode: cefaspb.RefreshPolicy_EAGER},
	}}); err != nil {
		t.Fatal(err)
	}
	if took := time.Since(begin); took > 4*time.Second {
		t.Errorf("a change takes %s: it waits for the leader of shard 1, but nobody can ask that", took)
	}
	_, err := leader.server.RefreshMaterializedView(ctx, &cefaspb.RefreshMaterializedViewRequest{Name: "owners"})
	if want := "node " + last.id + " has no address in cluster.grpcPeers"; status.Code(err) != codes.FailedPrecondition || !strings.Contains(err.Error(), want) {
		t.Errorf("a refresh says %v, want that %s", err, want)
	}
	leader = restart(func(addrs map[string]string) { addrs[last.id] = addr })
	for i := 0; !create(leader, fmt.Sprintf("with_%d", i)); i++ {
		if i == 50 {
			t.Fatal("the keys of new tables are still not ordered, although every node has an address")
		}
		time.Sleep(100 * time.Millisecond) // until the leader has a connection to the node
	}
}

// TestTTLReachesEveryShard sets a TTL in both ways. The sweep of each shard follows it.
func TestTTLReachesEveryShard(t *testing.T) {
	t.Parallel()
	c := newTestCluster(t, 3, 4, 3, true)
	ctx := context.Background()
	const rows = 40
	for api, set := range map[string]func(n *multiRaftServerNode, table string) error{
		"gRPC": func(n *multiRaftServerNode, table string) error {
			_, err := n.server.UpdateTimeToLive(ctx, &cefaspb.UpdateTimeToLiveRequest{TableName: table, TimeToLiveSpecification: &cefaspb.TimeToLiveSpecification{Enabled: true, AttributeName: "exp"}})
			return err
		},
		"HTTP": func(n *multiRaftServerNode, table string) error {
			return post(n.http, "/v1/UpdateTimeToLive", fmt.Sprintf(`{"table":%q,"attributeName":"exp","enabled":true}`, table), nil)
		},
	} {
		table := "sessions_" + api
		c.anywhere(t, "create "+table, func(n *multiRaftServerNode) error {
			_, err := n.server.CreateTable(ctx, &cefaspb.CreateTableRequest{Descriptor_: &cefaspb.TableDescriptor{Name: table, KeySchema: &cefaspb.KeySchema{Pk: "id"}}})
			return err
		})
		done := 0
		for _, node := range c.nodes { // one leads, the others say that they do not
			err := set(node, table)
			for deadline := time.Now().Add(10 * time.Second); err != nil && notYet(err) && time.Now().Before(deadline); time.Sleep(5 * time.Millisecond) {
				err = set(node, table)
			}
			if err == nil {
				done++
			} else if !notNow(err) {
				t.Fatalf("%s: a TTL on %s: %v", api, node.id, err)
			}
		}
		if done == 0 {
			t.Fatalf("%s: no node sets a TTL", api)
		}
		for _, node := range c.nodes {
			for _, sh := range node.manager.Shards() {
				if !sh.Raft.IsLeader() {
					continue
				}
				// A later leader has to know the change, even if this one never writes a row.
				if known, err := sh.Storage.Get(storage.KeyCatalogKnown()); err != nil || len(known) != 8 || binary.BigEndian.Uint64(known) < node.cat.Clock() {
					t.Errorf("%s: shard %d requires the catalog as of %x, %v; the change is %d", api, sh.ID, known, err, node.cat.Clock())
				}
			}
		}
		for i := range rows {
			exp := "1" // long ago
			if i%4 == 0 {
				exp = "9999999999"
			}
			item := pbItem{"id": pbString(fmt.Sprintf("s%d", i)), "exp": attrPB(num(exp))}
			c.anywhere(t, "put a row", func(n *multiRaftServerNode) error {
				_, err := n.server.PutItem(ctx, &cefaspb.PutItemRequest{Table: table, Item: item})
				return err
			})
		}
		for _, node := range c.nodes {
			left := -1
			for deadline := time.Now().Add(20 * time.Second); left != rows/4 && time.Now().Before(deadline); time.Sleep(20 * time.Millisecond) {
				stream := &itemStream{}
				if err := node.server.Scan(&cefaspb.ScanRequest{Table: table}, stream); err != nil {
					t.Fatal(err)
				}
				left = len(stream.items)
			}
			if left != rows/4 {
				t.Errorf("%s: %s has %d rows after the sweeps, want %d", api, node.id, left, rows/4)
			}
		}
	}
}

// TestTTLWhileAShardElects sets a TTL just after the leader of a shard is gone. The next one
// can be a node that does not have the change yet, so the log of the shard must say it.
func TestTTLWhileAShardElects(t *testing.T) {
	t.Parallel()
	c := newTestCluster(t, 3, 2, 3, false)
	c.lead(t, 0, c.nodes[0])
	c.lead(t, 1, c.nodes[1])
	c.createTable(t, &cefaspb.TableDescriptor{Name: "sessions", KeySchema: &cefaspb.KeySchema{Pk: "id"}})
	gone := make(chan struct{})
	go func() {
		defer close(gone)
		c.stop(c.nodes[1])
	}()
	old, _ := c.nodes[1].manager.Shard(1)
	for old.Raft.IsLeader() {
		time.Sleep(time.Millisecond)
	}
	begin := time.Now()
	_, err := c.nodes[0].server.UpdateTimeToLive(context.Background(), &cefaspb.UpdateTimeToLiveRequest{
		TableName: "sessions", TimeToLiveSpecification: &cefaspb.TimeToLiveSpecification{Enabled: true, AttributeName: "exp"}})
	if err != nil {
		t.Fatal(err)
	}
	if took := time.Since(begin); took > 4*time.Second {
		t.Errorf("the change takes %s, although the shard has a leader again", took)
	}
	<-gone
	left := []*multiRaftServerNode{c.nodes[0], c.nodes[2]}
	next, _ := waitShardLeader(t, left, 1).manager.Shard(1)
	if _, err := next.Storage.LeadTerm(); err != nil {
		t.Fatal(err)
	}
	known, err := next.Storage.Get(storage.KeyCatalogKnown())
	if want := c.nodes[0].cat.Clock(); err != nil || binary.BigEndian.Uint64(known) < want {
		t.Errorf("shard 1 requires the catalog as of %x (%v), but the TTL came with change %d", known, err, want)
	}
}

// TestChangesWaitForTheCatalog asks a node for its part of a change that it does not know of
// yet. It must not build a view as that was before, or delete the rows of a newer table.
func TestChangesWaitForTheCatalog(t *testing.T) {
	t.Parallel()
	c := newTestCluster(t, 1, 2, 0, false)
	createEvents(t, c)
	createEventViews(t, c)
	node := c.nodes[0]
	for _, req := range []*cefaspb.ChangePartRequest{
		{Change: cefaspb.ChangePartRequest_CHANGE_UNSPECIFIED},
		{Change: cefaspb.ChangePartRequest_CHANGE_BUILD, Table: eventsView},
		{Change: cefaspb.ChangePartRequest_CHANGE_FORGET, Table: "dropped"},
		{Change: cefaspb.ChangePartRequest_CHANGE_CLEAR, Table: "dropped"},
	} {
		req.ShardId, req.Clock = 1, node.cat.Clock()+uint64(time.Hour) // the views still change now
		ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
		if _, err := node.server.ChangePart(ctx, req); err == nil {
			t.Errorf("a node whose catalog is at %d does %v", node.cat.Clock(), req)
		}
		cancel()
		if req.Clock = node.cat.Clock(); req.GetChange() == cefaspb.ChangePartRequest_CHANGE_BUILD {
			view, _ := node.cat.DerivedTable(req.GetTable())
			req.Clock = view.Generation
		}
		if _, err := node.server.ChangePart(context.Background(), req); err != nil {
			t.Errorf("%v: %v", req, err)
		}
	}
}

// TestChangesAnswerInTime changes tables while the only replica of some rows is down. A client
// with a short deadline still learns that its change is made: only the wait for the others
// ends sooner.
func TestChangesAnswerInTime(t *testing.T) {
	t.Parallel()
	c := newTestCluster(t, 3, 4, 1, false)
	table := func(name string) *cefaspb.CreateTableRequest {
		return &cefaspb.CreateTableRequest{Descriptor_: &cefaspb.TableDescriptor{Name: name, KeySchema: &cefaspb.KeySchema{Pk: "id"}}}
	}
	c.createTable(t, table("events").Descriptor_) // and every node has said that it is upgraded
	shard, _ := c.nodes[0].manager.Shard(1)
	down := c.nodes[slices.IndexFunc(c.nodes, func(n *multiRaftServerNode) bool { return n.id == shard.Voters[0] })]
	node := c.nodes[slices.IndexFunc(c.nodes, func(n *multiRaftServerNode) bool { return n != down })]
	c.lead(t, 0, node)
	c.stop(down)
	for _, change := range []struct {
		name string
		do   func(context.Context) error
	}{
		{"create a table", func(ctx context.Context) error {
			_, err := node.server.CreateTable(ctx, table("more"))
			return err
		}},
		{"set a TTL", func(ctx context.Context) error {
			_, err := node.server.UpdateTimeToLive(ctx, &cefaspb.UpdateTimeToLiveRequest{
				TableName: "events", TimeToLiveSpecification: &cefaspb.TimeToLiveSpecification{Enabled: true, AttributeName: "exp"}})
			return err
		}},
		{"create a view", func(ctx context.Context) error {
			_, err := node.server.CreateMaterializedView(ctx, &cefaspb.CreateMaterializedViewRequest{Descriptor_: &cefaspb.MaterializedViewDescriptor{
				Name: "events_by_owner", BaseTable: "events", KeySchema: &cefaspb.KeySchema{Pk: "owner", Sk: "id"}, RefreshPolicy: &cefaspb.RefreshPolicy{Mode: cefaspb.RefreshPolicy_EAGER}}})
			return err
		}},
		{"drop a table", func(ctx context.Context) error {
			_, err := node.server.DropTable(ctx, &cefaspb.DropTableRequest{Name: "more"})
			return err
		}},
	} {
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		if err := change.do(ctx); err != nil || ctx.Err() != nil {
			t.Errorf("%s: %v, and the client has the answer in time: %v", change.name, err, ctx.Err() == nil)
		}
		cancel()
	}
}

// TestRecreatedTable drops a table and creates one with the same name and an index, and
// writes to it at once, through every node. No write may take it for the dropped one.
func TestRecreatedTable(t *testing.T) {
	t.Parallel()
	c := newTestCluster(t, 3, 4, 3, false)
	ctx := context.Background()
	const rows = 30
	for round := range 4 {
		desc := &cefaspb.TableDescriptor{Name: "events", KeySchema: &cefaspb.KeySchema{Pk: "id"}}
		if round%2 == 1 {
			desc.Gsis = []*cefaspb.GSIDescriptor{{Name: "by_owner", KeySchema: &cefaspb.KeySchema{Pk: "owner"}}}
		}
		c.anywhere(t, "create the table", func(n *multiRaftServerNode) error {
			_, err := n.server.CreateTable(ctx, &cefaspb.CreateTableRequest{Descriptor_: desc})
			return err
		})
		for i := range rows {
			item := eventItem("o", fmt.Sprintf("e%d", i), "v")
			put := func(n *multiRaftServerNode) error {
				_, err := n.server.PutItem(ctx, &cefaspb.PutItemRequest{Table: "events", Item: item})
				return err
			}
			first := c.nodes[i%len(c.nodes)]
			if err := put(first); err == nil {
				continue
			} else if !notNow(err) { // every node knows the table
				t.Fatalf("round %d: put %d on %s: %v", round, i, first.id, err)
			}
			c.anywhere(t, "put a row", put)
		}
		for _, node := range c.nodes {
			if len(desc.GetGsis()) == 0 {
				continue
			}
			var got map[string]string
			for deadline := time.Now().Add(10 * time.Second); len(got) != rows && time.Now().Before(deadline); time.Sleep(5 * time.Millisecond) { // a follower can be behind
				var err error
				if got, err = valuesOf(node, "events", "by_owner", "o", cefaspb.Consistency_CONSISTENCY_EVENTUAL); err != nil {
					t.Fatal(err)
				}
			}
			if len(got) != rows {
				t.Errorf("round %d: the index on %s has %d of %d rows", round, node.id, len(got), rows)
			}
		}
		c.anywhere(t, "drop the table", func(n *multiRaftServerNode) error {
			_, err := n.server.DropTable(ctx, &cefaspb.DropTableRequest{Name: "events"})
			return err
		})
	}
}
