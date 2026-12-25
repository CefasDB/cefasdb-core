package server_test

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"maps"
	"net"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protoreflect"
	"google.golang.org/protobuf/types/dynamicpb"

	"github.com/CefasDb/cefasdb/internal/catalog"
	"github.com/CefasDb/cefasdb/internal/plugin/builtin/bandit"
	"github.com/CefasDb/cefasdb/internal/plugin/builtin/radix"
	"github.com/CefasDb/cefasdb/internal/server"
	"github.com/CefasDb/cefasdb/internal/storage"
	pebble "github.com/CefasDb/cefasdb/internal/storage/adapter/pebble"
	"github.com/CefasDb/cefasdb/pkg/plugin"
	cefaspb "github.com/CefasDb/cefasdb/pkg/protocol"
)

// startedNode is a node with one store, as the server program starts it.
type startedNode struct {
	cefaspb.CefasClient
	conn *grpc.ClientConn
	mux  *http.ServeMux
}

func startNode(t *testing.T, db *pebble.DB) startedNode {
	t.Helper()
	cat, err := catalog.Open(db)
	if err != nil {
		t.Fatal(err)
	}
	mux := http.NewServeMux()
	server.New(db, cat).Routes(mux)
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	handler := server.NewGRPCServer(db, cat, nil)
	t.Cleanup(handler.StopMVScheduler)
	plugins := plugin.NewRegistry() // the default one keeps the store of the first server
	if err := errors.Join(plugins.Register(bandit.NewPlugin()), plugins.Register(radix.NewPlugin())); err != nil {
		t.Fatal(err)
	}
	handler.AttachPluginRegistry(plugins)
	srv := grpc.NewServer(server.WaitForCatalog(cat)...)
	cefaspb.RegisterCefasServer(srv, handler)
	cefaspb.RegisterReplicaServer(srv, handler)
	server.RegisterAtomic(srv, handler)
	go func() { _ = srv.Serve(ln) }()
	t.Cleanup(srv.Stop)
	conn, err := grpc.NewClient(ln.Addr().String(), grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = conn.Close() })
	return startedNode{cefaspb.NewCefasClient(conn), conn, mux}
}

func (n startedNode) http(ctx context.Context, method, path, body string) (code int, answer string) {
	rec := httptest.NewRecorder()
	n.mux.ServeHTTP(rec, httptest.NewRequestWithContext(ctx, method, path, strings.NewReader(body)))
	return rec.Code, rec.Body.String()
}

// call makes a call without any arguments, and returns its status.
func (n startedNode) call(ctx context.Context, method protoreflect.MethodDescriptor) error {
	name := fmt.Sprintf("/%s/%s", method.Parent().FullName(), method.Name())
	in, out := dynamicpb.NewMessage(method.Input()), dynamicpb.NewMessage(method.Output())
	if !method.IsStreamingServer() {
		return n.conn.Invoke(ctx, name, in, out)
	}
	stream, err := n.conn.NewStream(ctx, &grpc.StreamDesc{ServerStreams: true}, name)
	if err != nil {
		return err
	}
	if err := errors.Join(stream.SendMsg(in), stream.CloseSend()); err != nil {
		return err
	}
	if err := stream.RecvMsg(out); !errors.Is(err, io.EOF) {
		return err
	}
	return nil
}

// questions are requests whose answers show whether a node knows everything.
func (n startedNode) questions() map[string]func(context.Context) (string, error) {
	json := func(answer proto.Message, err error) (string, error) {
		if err != nil {
			return "", err
		}
		return strings.ReplaceAll(protojson.Format(answer), " ", ""), nil // it adds spaces at random
	}
	stream := func(from grpc.ServerStreamingClient[cefaspb.Item], err error) (string, error) {
		var all []string
		for err == nil {
			var item *cefaspb.Item
			if item, err = from.Recv(); err == nil {
				one, _ := json(item, nil)
				all = append(all, one)
			}
		}
		if !errors.Is(err, io.EOF) {
			return "", err
		}
		slices.Sort(all)
		return strings.Join(all, "\n"), nil
	}
	overHTTP := func(method, path, body string) func(context.Context) (string, error) {
		return func(ctx context.Context) (string, error) {
			code, answer := n.http(ctx, method, path, body)
			if code == http.StatusServiceUnavailable {
				return "", status.Error(codes.Unavailable, answer)
			}
			return fmt.Sprint(code, " ", answer), nil
		}
	}
	return map[string]func(context.Context) (string, error){
		"tables": func(ctx context.Context) (string, error) {
			return json(n.ListTables(ctx, &cefaspb.ListTablesRequest{}))
		},
		"table": func(ctx context.Context) (string, error) {
			return json(n.DescribeTable(ctx, &cefaspb.DescribeTableRequest{Name: "events"}))
		},
		"no table": func(ctx context.Context) (string, error) {
			_, err := n.DescribeTable(ctx, &cefaspb.DescribeTableRequest{Name: "nothing"})
			if status.Code(err) == codes.NotFound {
				return "not found", nil
			}
			return "", err
		},
		"view": func(ctx context.Context) (string, error) {
			return json(n.DescribeMaterializedView(ctx, &cefaspb.DescribeMaterializedViewRequest{Name: "view"}))
		},
		"views": func(ctx context.Context) (string, error) {
			return json(n.ListMaterializedViews(ctx, &cefaspb.ListMaterializedViewsRequest{}))
		},
		"index": func(ctx context.Context) (string, error) {
			return json(n.DescribeGlobalIndex(ctx, &cefaspb.DescribeGlobalIndexRequest{Name: "index"}))
		},
		"indexes": func(ctx context.Context) (string, error) {
			return json(n.ListGlobalIndexes(ctx, &cefaspb.ListGlobalIndexesRequest{}))
		},
		"levels": func(ctx context.Context) (string, error) {
			return json(n.ListServiceLevels(ctx, &cefaspb.ListServiceLevelsRequest{}))
		},
		"streams": func(ctx context.Context) (string, error) {
			return json(n.ListStreams(ctx, &cefaspb.ListStreamsRequest{}))
		},
		"backups": func(ctx context.Context) (string, error) {
			return json(n.ListBackups(ctx, &cefaspb.ListBackupsRequest{}))
		},
		"plugin index": func(ctx context.Context) (string, error) {
			return json(n.DescribeIndex(ctx, &cefaspb.DescribeIndexRequest{Table: "events", Name: "near"}))
		},
		"bandit": func(ctx context.Context) (string, error) {
			return json(n.BanditDescribe(ctx, &cefaspb.BanditDescribeRequest{BanditId: "ads"}))
		},
		"row": func(ctx context.Context) (string, error) {
			return json(n.GetItem(ctx, &cefaspb.GetItemRequest{Table: "events", Key: pbItem{"owner": pbString("o"), "id": pbString("e1")}}))
		},
		"rows": func(ctx context.Context) (string, error) {
			return stream(n.Scan(ctx, &cefaspb.ScanRequest{Table: "events"}))
		},
		"rows of the view": func(ctx context.Context) (string, error) {
			return stream(n.Query(ctx, &cefaspb.QueryRequest{Table: "view", PkValue: pbString("1")}))
		},
		"statement": func(ctx context.Context) (string, error) {
			return json(n.Sql(ctx, &cefaspb.SqlRequest{Query: "SELECT * FROM events WHERE owner = 'o'"}))
		},
		"statement without a table": func(ctx context.Context) (string, error) {
			_, err := n.Sql(ctx, &cefaspb.SqlRequest{Query: "SELECT * FROM nothing WHERE owner = 'o'"})
			if status.Code(err) == codes.InvalidArgument {
				return err.Error(), nil
			}
			return "", err
		},
		"HTTP tables":                    overHTTP("GET", "/v1/tables", ""),
		"HTTP table":                     overHTTP("GET", "/v1/tables/events", ""),
		"HTTP no table":                  overHTTP("GET", "/v1/tables/nothing", ""),
		"HTTP row":                       overHTTP("POST", "/v1/GetItem", `{"table":"events","key":{"owner":{"t":"S","v":"o"},"id":{"t":"S","v":"e1"}}}`),
		"HTTP streams":                   overHTTP("POST", "/v1/ListStreams", `{}`),
		"HTTP statement":                 overHTTP("POST", "/v1/Sql", `{"query":"SELECT * FROM events WHERE owner = 'o'"}`),
		"HTTP statement without a table": overHTTP("POST", "/v1/Sql", `{"query":"SELECT * FROM nothing WHERE owner = 'o'"}`),
		"HTTP compaction":                overHTTP("POST", "/v1/admin/compact", `{"table":"nothing"}`),
	}
}

func (n startedNode) answers(t *testing.T) map[string]string {
	t.Helper()
	all := map[string]string{}
	for what, ask := range n.questions() {
		answer, err := ask(t.Context())
		if err != nil {
			t.Fatalf("%s: %v", what, err)
		}
		all[what] = answer
	}
	return all
}

// TestRequestsWaitForTheCatalog starts a node whose store does not have all its rows yet, as
// after a crash. Every request waits, but those that an operator needs to see what is wrong,
// and those of other nodes. Later, a snapshot replaces the store of the running node. Then it
// answers what it still knows, or says that it cannot answer.
func TestRequestsWaitForTheCatalog(t *testing.T) {
	db, err := pebble.Open(pebble.Options{Path: t.TempDir()})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Close() })
	first := startNode(t, db)
	ctx := t.Context()
	must := func(_ any, err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	must(first.CreateTable(ctx, &cefaspb.CreateTableRequest{Descriptor_: &cefaspb.TableDescriptor{
		Name: "events", KeySchema: &cefaspb.KeySchema{Pk: "owner", Sk: "id"},
		StreamSpecification: &cefaspb.StreamSpecification{StreamEnabled: true, StreamViewType: "NEW_IMAGE"},
	}}))
	must(first.CreateMaterializedView(ctx, &cefaspb.CreateMaterializedViewRequest{Descriptor_: &cefaspb.MaterializedViewDescriptor{
		Name: "view", BaseTable: "events", KeySchema: &cefaspb.KeySchema{Pk: "v", Sk: "id"}, RefreshPolicy: &cefaspb.RefreshPolicy{Mode: cefaspb.RefreshPolicy_EAGER},
	}}))
	must(first.CreateGlobalIndex(ctx, &cefaspb.CreateGlobalIndexRequest{Descriptor_: &cefaspb.GlobalIndexDescriptor{Name: "index", BaseTable: "events", IndexedColumn: "v"}}))
	must(first.CreateServiceLevel(ctx, &cefaspb.CreateServiceLevelRequest{Descriptor_: &cefaspb.ServiceLevelDescriptor{Name: "gold", Shares: 5}}))
	must(first.CreateIndex(ctx, &cefaspb.CreateIndexRequest{Descriptor_: &cefaspb.PluginIndexDescriptor{Table: "events", Name: "near", PluginName: "radix", PluginConfig: []byte(`{"field":"v"}`)}}))
	must(first.BanditCreate(ctx, &cefaspb.BanditCreateRequest{BanditId: "ads", Arms: []*cefaspb.BanditArmSpec{{ArmId: "a"}, {ArmId: "b"}}}))
	for i := range 6 {
		must(first.PutItem(ctx, &cefaspb.PutItemRequest{Table: "events", Item: eventItem("o", fmt.Sprintf("e%d", i), fmt.Sprint(i%2))}))
	}
	must(first.CreateBackup(ctx, &cefaspb.CreateBackupRequest{Name: "b"}))
	want := first.answers(t)
	for what, answer := range want {
		if len(answer) < 5 {
			t.Errorf("%s: %q says nothing", what, answer)
		}
	}

	raw := db.Raw()
	lower, upper := []byte(storage.Namespace), []byte("cefas0")
	whole := map[string][]byte{}
	it, err := raw.NewIter(nil)
	must(it, err)
	for ok := it.SeekGE(lower); ok && bytes.Compare(it.Key(), upper) < 0; ok = it.Next() {
		whole[string(it.Key())] = bytes.Clone(it.Value())
	}
	if err := errors.Join(it.Error(), it.Close()); err != nil {
		t.Fatal(err)
	}
	keys := slices.Sorted(maps.Keys(whole))
	load := func(keys []string) {
		t.Helper()
		b := raw.NewBatch()
		defer b.Close()
		if err := b.DeleteRange(lower, upper, nil); err != nil {
			t.Fatal(err)
		}
		for _, key := range keys {
			if err := b.Set([]byte(key), whole[key], nil); err != nil {
				t.Fatal(err)
			}
		}
		if err := b.Commit(nil); err != nil {
			t.Fatal(err)
		}
	}
	// A part of a snapshot has the clock of the catalog before the views and the indexes.
	part := keys[:slices.Index(keys, string(storage.KeyCatalogClock()))+1]

	db.StoreReplacing()
	load(part)
	node := startNode(t, db)
	if code, answer := node.http(ctx, "GET", "/v1/cluster/status", ""); code != http.StatusOK {
		t.Errorf("the status of the cluster: %d %s", code, answer)
	}

	soon := func() context.Context {
		ctx, cancel := context.WithTimeout(ctx, 300*time.Millisecond)
		t.Cleanup(cancel)
		return ctx
	}
	waits := func(err error) bool {
		return slices.Contains([]codes.Code{codes.Unavailable, codes.DeadlineExceeded}, status.Code(err))
	}
	var all sync.WaitGroup
	answersAtOnce := []string{"ClusterStatus", "AddVoter", "RemoveServer", "ListSnapshots", "StreamChanges"}
	services, methods := cefaspb.File_cefas_proto.Services(), 0
	for i := range services.Len() {
		for j := range services.Get(i).Methods().Len() {
			method := services.Get(i).Methods().Get(j)
			methods++
			atOnce := services.Get(i).Name() == "Replica" || slices.Contains(answersAtOnce, string(method.Name()))
			all.Go(func() {
				if err := node.call(soon(), method); waits(err) == atOnce {
					t.Errorf("%s: %v", method.Name(), err)
				}
			})
		}
	}
	if methods < 80 {
		t.Errorf("only %d methods", methods)
	}
	for _, path := range []string{
		"tables", "tables/events", "ListStreams", "DescribeStream", "GetShardIterator", "GetRecords", "PutItem", "GetItem", "DeleteItem",
		"Query", "TextQuery", "TextAggregate", "UpdateTimeToLive", "BatchWriteItem", "BatchGetItem", "SpatialQuery", "Sql", "PartiQL",
		"RestoreTableFromBackup", "DeleteBackup", "ApplyBackupRetention", "admin/compact", "cluster/placement/plan", "cluster/placement/apply",
		"cluster/placement/audit", "cluster/placement/split/finalize", "cluster/placement/split/rollback", "cluster/placement/range-move/finalize",
	} {
		all.Go(func() {
			if code, answer := node.http(soon(), "POST", "/v1/"+path, "{}"); code != http.StatusServiceUnavailable || !strings.Contains(answer, "loading") {
				t.Errorf("%s: %d %s", path, code, answer)
			}
		})
	}
	for _, path := range []string{"/livez", "/startupz", "/raftz", "/v1/Health", "/v1/cluster/AddVoter", "/v1/cluster/RemoveServer"} {
		all.Go(func() {
			if code, answer := node.http(soon(), "POST", path, "{}"); strings.Contains(answer, "loading") {
				t.Errorf("%s: %d %s", path, code, answer)
			}
		})
	}
	all.Wait()
	if t.Failed() {
		return
	}

	var over atomic.Bool
	for what, ask := range node.questions() {
		all.Go(func() {
			answer, err := ask(ctx)
			if err != nil || answer != want[what] || !over.Load() {
				t.Errorf("%s: %s, %v; want %s (the store has all its rows: %v)", what, answer, err, want[what], over.Load())
			}
		})
	}
	time.Sleep(50 * time.Millisecond)
	load(keys)
	over.Store(true)
	if err := db.StoreReplaced(); err != nil {
		t.Fatal(err)
	}
	all.Wait()
	if t.Failed() {
		return
	}

	db.StoreReplacing()
	load(part)
	var answered atomic.Int32
	for what, ask := range node.questions() {
		all.Go(func() {
			answer, err := ask(soon())
			switch {
			case err == nil && answer == want[what]:
				answered.Add(1)
			case !waits(err):
				t.Errorf("%s, while a snapshot replaces the store: %s, %v; want %s", what, answer, err, want[what])
			}
		})
	}
	all.Wait()
	if n := int(answered.Load()); n == 0 || n == len(want) {
		t.Errorf("while a snapshot replaces the store, %d of %d requests have an answer", n, len(want))
	}
	load(keys)
	if err := db.StoreReplaced(); err != nil {
		t.Fatal(err)
	}
	if now := node.answers(t); !maps.Equal(now, want) {
		t.Errorf("at the end the node says %v, want %v", now, want)
	}
}
