package server_test

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"slices"
	"strings"
	"testing"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/CefasDb/cefasdb/internal/server"
	"github.com/CefasDb/cefasdb/pkg/encoding/ddbjson"
	cefaspb "github.com/CefasDb/cefasdb/pkg/protocol"
	"github.com/CefasDb/cefasdb/pkg/types"
)

// conditionalWrites change the item of the table "acc" if its version meets a condition, such
// as "<" and 10.
var conditionalWrites = map[string]func(n *multiRaftServerNode, op, number string) error{
	"PutItem": func(n *multiRaftServerNode, op, number string) error {
		_, err := n.server.PutItem(context.Background(), &cefaspb.PutItemRequest{Table: "acc", Item: accItem("7"), Condition: "version " + op + " :v", Binds: pbItem{"v": attrPB(num(number))}})
		return err
	},
	"DeleteItem": func(n *multiRaftServerNode, op, number string) error {
		_, err := n.server.DeleteItem(context.Background(), &cefaspb.DeleteItemRequest{Table: "acc", Key: itemKey("a"), Condition: "version " + op + " :v", Binds: pbItem{"v": attrPB(num(number))}})
		return err
	},
	"UpdateItem": func(n *multiRaftServerNode, op, number string) error {
		_, err := n.server.UpdateItem(context.Background(), &cefaspb.UpdateItemRequest{Table: "acc", Key: itemKey("a"), UpdateExpression: "SET version = :next",
			ConditionExpression: "version " + op + " :v", ExpressionAttributeValues: pbItem{":v": attrPB(num(number)), ":next": attrPB(num("7"))}})
		return err
	},
	"AtomicUpdate": func(n *multiRaftServerNode, op, number string) error {
		_, err := server.NewAtomicServer(n.server).AtomicUpdate(context.Background(), &cefaspb.AtomicUpdateRequest{Table: "acc", Key: itemKey("a"), Condition: "version " + op + " :v", Binds: pbItem{"v": attrPB(num(number))},
			Actions: []*cefaspb.AtomicAction{{Kind: cefaspb.AtomicActionKind_ATOMIC_SET, Attribute: "version", Value: attrPB(num("7"))}}})
		return err
	},
	"TransactWriteItems, put": func(n *multiRaftServerNode, op, number string) error {
		_, err := n.server.TransactWriteItems(context.Background(), &cefaspb.TransactWriteItemsRequest{Ops: []*cefaspb.TransactWriteOp{{
			Op:                  &cefaspb.TransactWriteOp_Put_{Put: &cefaspb.TransactWriteOp_Put{Table: "acc", Item: accItem("7")}},
			ConditionExpression: "version " + op + " :v", Binds: pbItem{":v": attrPB(num(number))},
		}}})
		return err
	},
	"TransactWriteItems, check": func(n *multiRaftServerNode, op, number string) error {
		_, err := n.server.TransactWriteItems(context.Background(), &cefaspb.TransactWriteItemsRequest{Ops: []*cefaspb.TransactWriteOp{{
			Op:                  &cefaspb.TransactWriteOp_ConditionCheck_{ConditionCheck: &cefaspb.TransactWriteOp_ConditionCheck{Table: "acc", Key: itemKey("a")}},
			ConditionExpression: "version " + op + " :v", Binds: pbItem{":v": attrPB(num(number))},
		}}})
		return err
	},
	"SQL UPDATE": func(n *multiRaftServerNode, op, number string) error {
		return n.sql("UPDATE acc SET version = 7 WHERE id = 'a' IF version " + op + " " + number)
	},
	"SQL DELETE": func(n *multiRaftServerNode, op, number string) error {
		return n.sql("DELETE FROM acc WHERE id = 'a' IF version " + op + " " + number)
	},
	"HTTP PutItem": func(n *multiRaftServerNode, op, number string) error {
		return post(n.http, "/v1/PutItem", toJSON(map[string]any{"table": "acc", "item": ddbjson.EncodeItem(types.Item{"id": str("a"), "version": num("7")}),
			"condition": "version " + op + " :v", "binds": ddbjson.EncodeItem(types.Item{"v": num(number)})}), nil)
	},
	"HTTP DeleteItem": func(n *multiRaftServerNode, op, number string) error {
		return post(n.http, "/v1/DeleteItem", toJSON(map[string]any{"table": "acc", "key": ddbjson.EncodeItem(types.Item{"id": str("a")}),
			"condition": "version " + op + " :v", "binds": ddbjson.EncodeItem(types.Item{"v": num(number)})}), nil)
	},
	"HTTP SQL UPDATE": func(n *multiRaftServerNode, op, number string) error {
		return post(n.http, "/v1/Sql", sqlBody("UPDATE acc SET version = 7 WHERE id = 'a' IF version "+op+" "+number), nil)
	},
}

func accItem(version string) pbItem {
	return pbItem{"id": pbString("a"), "version": attrPB(num(version))}
}

// accFilters return the rows of the table "acc" whose version meets a condition.
var accFilters = map[string]func(n *multiRaftServerNode, op, number string) (int, error){
	"Scan": func(n *multiRaftServerNode, op, number string) (int, error) {
		out := &itemStream{}
		err := n.server.Scan(&cefaspb.ScanRequest{Table: "acc", FilterExpression: "version " + op + " :v", Binds: pbItem{":v": attrPB(num(number))}}, out)
		return len(out.items), err
	},
	"SQL": func(n *multiRaftServerNode, op, number string) (int, error) {
		got, err := n.server.Sql(context.Background(), &cefaspb.SqlRequest{Query: "SELECT * FROM acc WHERE id = 'a' AND version " + op + " " + number})
		return len(got.GetRows()), err
	},
	"SQL scan": func(n *multiRaftServerNode, op, number string) (int, error) {
		got, err := n.server.Sql(context.Background(), &cefaspb.SqlRequest{Query: "SELECT * FROM acc ALLOW SCAN WHERE version " + op + " " + number + " LIMIT 10"})
		return len(got.GetRows()), err
	},
}

// TestConditionsCompareNumbers writes under conditions on a number, as those who count the
// versions of an item do. As texts, 9 is after 10.
func TestConditionsCompareNumbers(t *testing.T) {
	for _, topology := range []struct{ nodes, shards int }{{0, 0}, {1, 2}} {
		c := newTestCluster(t, topology.nodes, topology.shards, 0, false)
		n := c.nodes[0]
		if _, err := n.server.CreateTable(context.Background(), &cefaspb.CreateTableRequest{Descriptor_: &cefaspb.TableDescriptor{Name: "acc", KeySchema: &cefaspb.KeySchema{Pk: "id"}}}); err != nil {
			t.Fatal(err)
		}
		for _, tc := range []struct {
			version, op, number string
			want                bool
		}{
			{"9", "<", "10", true}, {"10", "<", "9", false}, {"9", ">=", "10", false}, {"100", ">=", "20", true}, {"100", "<=", "20", false},
			{"1.0", "=", "1", true}, {"1", "<>", "1.00", false}, {"1e2", "=", "100", true}, {"-5", "<", "-3", true}, {"-3", "<", "-5", false},
			{"9007199254740993", ">", "9007199254740992", true}, {"9007199254740993", "=", "9007199254740992", false},
		} {
			put := func() {
				t.Helper()
				if _, err := n.server.PutItem(context.Background(), &cefaspb.PutItemRequest{Table: "acc", Item: accItem(tc.version)}); err != nil {
					t.Fatal(err)
				}
			}
			for api, write := range conditionalWrites {
				put()
				err := write(n, tc.op, tc.number)
				var refused *statusError
				failed := status.Code(err) == codes.FailedPrecondition || errors.As(err, &refused) && refused.code == http.StatusPreconditionFailed
				if tc.want && err != nil || !tc.want && !failed {
					t.Errorf("%d nodes, %s if %s %s %s: %v, want success: %v", topology.nodes, api, tc.version, tc.op, tc.number, err, tc.want)
				}
			}
			put()
			for api, find := range accFilters {
				rows, err := find(n, tc.op, tc.number)
				if err != nil || (rows == 1) != tc.want {
					t.Errorf("%d nodes, %s where %s %s %s: %d rows, %v, want one: %v", topology.nodes, api, tc.version, tc.op, tc.number, rows, err, tc.want)
				}
			}
		}
	}
}

// TestOneRowWrittenInTwoWays writes a number that is a sort key in several ways. It is one row
// for every API, and a transaction may not write it twice.
func TestOneRowWrittenInTwoWays(t *testing.T) {
	ctx := context.Background()
	n := newTestCluster(t, 0, 0, 0, false).nodes[0]
	if _, err := n.server.CreateTable(ctx, &cefaspb.CreateTableRequest{Descriptor_: &cefaspb.TableDescriptor{Name: "notes", KeySchema: &cefaspb.KeySchema{Pk: "id", Sk: "at"}}}); err != nil {
		t.Fatal(err)
	}
	put := func(at, v string) *cefaspb.TransactWriteOp {
		return &cefaspb.TransactWriteOp{Op: &cefaspb.TransactWriteOp_Put_{Put: &cefaspb.TransactWriteOp_Put{Table: "notes", Item: pbItem{"id": pbString("a"), "at": attrPB(num(at)), "v": pbString(v)}}}}
	}
	for _, at := range []string{"1.0", "10e-1", "+1"} {
		if _, err := n.server.TransactWriteItems(ctx, &cefaspb.TransactWriteItemsRequest{Ops: []*cefaspb.TransactWriteOp{put("1", "x"), put("2", "y"), put(at, "z")}}); status.Code(err) != codes.InvalidArgument || !strings.Contains(err.Error(), "same item as ops[0]") {
			t.Errorf("a transaction wrote the rows 1 and %s: %v", at, err)
		}
	}
	rows := func() []string {
		t.Helper()
		items, err := n.query(modelQuery{table: "notes", pk: str("a")}, cefaspb.Consistency_CONSISTENCY_STRONG)
		if err != nil {
			t.Fatal(err)
		}
		var out []string
		for _, item := range items {
			out = append(out, item["at"].N+"="+item["v"].S)
		}
		return out
	}
	if got := rows(); len(got) > 0 {
		t.Errorf("a refused transaction wrote %v", got)
	}
	if _, err := n.server.TransactWriteItems(ctx, &cefaspb.TransactWriteItemsRequest{Ops: []*cefaspb.TransactWriteOp{put("1", "x"), put("10", "y"), put("9", "z")}}); err != nil {
		t.Fatal(err)
	}
	if err := n.sql("INSERT INTO notes (id, at, v) VALUES ('a', 1.0, 'again')"); err != nil {
		t.Fatal(err)
	}
	if got, want := rows(), []string{"1.0=again", "9=z", "10=y"}; !slices.Equal(got, want) {
		t.Errorf("the rows are %v, want %v", got, want)
	}

	// What is no number is no sort key.
	item := pbItem{"id": pbString("a"), "at": attrPB(num("ten"))}
	for api, write := range map[string]func() error{
		"PutItem": func() error {
			_, err := n.server.PutItem(ctx, &cefaspb.PutItemRequest{Table: "notes", Item: item})
			return err
		},
		"GetItem": func() error {
			_, err := n.server.GetItem(ctx, &cefaspb.GetItemRequest{Table: "notes", Key: item})
			return err
		},
		"DeleteItem": func() error {
			_, err := n.server.DeleteItem(ctx, &cefaspb.DeleteItemRequest{Table: "notes", Key: item})
			return err
		},
		"BatchWriteItem": func() error {
			_, err := n.server.BatchWriteItem(ctx, &cefaspb.BatchWriteItemRequest{Table: "notes", Ops: []*cefaspb.BatchWriteOp{{Kind: cefaspb.BatchWriteOp_KIND_PUT, Item: item}}})
			return err
		},
		"BatchGetItem": func() error {
			_, err := n.server.BatchGetItem(ctx, &cefaspb.BatchGetItemRequest{Table: "notes", Keys: []*cefaspb.KeyMap{{Attributes: item}}})
			return err
		},
		"TransactWriteItems": func() error {
			_, err := n.server.TransactWriteItems(ctx, &cefaspb.TransactWriteItemsRequest{Ops: []*cefaspb.TransactWriteOp{{Op: &cefaspb.TransactWriteOp_Put_{Put: &cefaspb.TransactWriteOp_Put{Table: "notes", Item: item}}}}})
			return err
		},
		"TransactGetItems": func() error {
			_, err := n.server.TransactGetItems(ctx, &cefaspb.TransactGetItemsRequest{Items: []*cefaspb.TransactGet{{Table: "notes", Key: item}}})
			return err
		},
		"UpdateItem": func() error {
			_, err := n.server.UpdateItem(ctx, &cefaspb.UpdateItemRequest{Table: "notes", Key: item, UpdateExpression: "SET v = :v", ExpressionAttributeValues: pbItem{":v": pbString("x")}})
			return err
		},
		"AtomicUpdate": func() error {
			_, err := server.NewAtomicServer(n.server).AtomicUpdate(ctx, &cefaspb.AtomicUpdateRequest{Table: "notes", Key: item, Actions: []*cefaspb.AtomicAction{{Kind: cefaspb.AtomicActionKind_ATOMIC_SET, Attribute: "v", Value: pbString("x")}}})
			return err
		},
		"Query": func() error {
			return n.server.Query(&cefaspb.QueryRequest{Table: "notes", PkValue: pbString("a"), SkLow: item["at"]}, &itemStream{})
		},
	} {
		if err := write(); status.Code(err) != codes.InvalidArgument {
			t.Errorf("%s with the sort key %q: %v", api, "ten", err)
		}
	}
	body := toJSON(map[string]any{"table": "notes", "item": ddbjson.EncodeItem(types.Item{"id": str("a"), "at": num("ten")}), "key": ddbjson.EncodeItem(types.Item{"id": str("a"), "at": num("ten")}),
		"pkValue": ddbjson.FromAttr(str("a")), "skLow": ddbjson.FromAttr(num("ten"))})
	for _, path := range []string{"PutItem", "GetItem", "DeleteItem", "Query"} {
		var refused *statusError
		if err := post(n.http, "/v1/"+path, body, nil); !errors.As(err, &refused) || refused.code != http.StatusBadRequest {
			t.Errorf("HTTP %s with the sort key %q: %v", path, "ten", err)
		}
	}
	if got := rows(); len(got) != 3 {
		t.Errorf("the rows are %v", fmt.Sprint(got))
	}
}
