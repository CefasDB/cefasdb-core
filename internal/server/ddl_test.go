package server_test

import (
	"context"
	"fmt"
	"maps"
	"slices"
	"testing"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/CefasDb/cefasdb/internal/server"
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
