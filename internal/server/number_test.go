package server_test

import (
	"context"
	"errors"
	"net/http"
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
