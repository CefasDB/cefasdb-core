package server_test

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"

	"github.com/CefasDb/cefasdb/internal/server"
	cefaspb "github.com/CefasDb/cefasdb/pkg/protocol"
)

// The functions below write and read the items of the table "events" through each
// API of a node. An item has the key id and the attributes v and owner; the index
// by_owner sorts the items of an owner by id.

var ownedEvents = &cefaspb.TableDescriptor{
	Name:      "events",
	KeySchema: &cefaspb.KeySchema{Pk: "id"},
	Gsis:      []*cefaspb.GSIDescriptor{{Name: "by_owner", KeySchema: &cefaspb.KeySchema{Pk: "owner", Sk: "id"}}},
}

// statusError is a failed HTTP request.
type statusError struct {
	code int
	body string
}

func (e *statusError) Error() string { return fmt.Sprintf("HTTP status %d: %s", e.code, e.body) }

func post(mux *http.ServeMux, path, body string, out any) error {
	rec := httptest.NewRecorder()
	mux.ServeHTTP(rec, httptest.NewRequest(http.MethodPost, path, strings.NewReader(body)))
	if rec.Code != http.StatusOK {
		return &statusError{rec.Code, rec.Body.String()}
	}
	if out == nil {
		return nil
	}
	return json.Unmarshal(rec.Body.Bytes(), out)
}

type pbItem = map[string]*cefaspb.AttributeValue

func eventItem(owner, id, v string) pbItem {
	return pbItem{"id": pbString(id), "owner": pbString(owner), "v": pbString(v)}
}

// eventWrites store an item, whether it exists or not. UpdateItem does nothing when
// it does not.
var eventWrites = map[string]func(n *multiRaftServerNode, owner, id, v string) error{
	"PutItem": func(n *multiRaftServerNode, owner, id, v string) error {
		_, err := n.server.PutItem(context.Background(), &cefaspb.PutItemRequest{Table: "events", Item: eventItem(owner, id, v)})
		return err
	},
	"UpdateItem": func(n *multiRaftServerNode, owner, id, v string) error {
		_, err := n.server.UpdateItem(context.Background(), &cefaspb.UpdateItemRequest{
			Table: "events", Key: itemKey(id), UpdateExpression: "SET v = :v, owner = :owner",
			ExpressionAttributeValues: pbItem{":v": pbString(v), ":owner": pbString(owner)},
		})
		return err
	},
	"BatchWriteItem": func(n *multiRaftServerNode, owner, id, v string) error {
		_, err := n.server.BatchWriteItem(context.Background(), &cefaspb.BatchWriteItemRequest{Table: "events", Ops: []*cefaspb.BatchWriteOp{
			{Kind: cefaspb.BatchWriteOp_KIND_PUT, Item: eventItem(owner, id, v)},
		}})
		return err
	},
	"TransactWriteItems": func(n *multiRaftServerNode, owner, id, v string) error {
		_, err := n.server.TransactWriteItems(context.Background(), &cefaspb.TransactWriteItemsRequest{Ops: []*cefaspb.TransactWriteOp{
			{Op: &cefaspb.TransactWriteOp_Put_{Put: &cefaspb.TransactWriteOp_Put{Table: "events", Item: eventItem(owner, id, v)}}},
		}})
		return err
	},
	"AtomicUpdate": func(n *multiRaftServerNode, owner, id, v string) error {
		_, err := server.NewAtomicServer(n.server).AtomicUpdate(context.Background(), &cefaspb.AtomicUpdateRequest{Table: "events", Key: itemKey(id), Actions: []*cefaspb.AtomicAction{
			{Kind: cefaspb.AtomicActionKind_ATOMIC_SET, Attribute: "v", Value: pbString(v)},
			{Kind: cefaspb.AtomicActionKind_ATOMIC_SET, Attribute: "owner", Value: pbString(owner)},
		}})
		return err
	},
	"SQL INSERT": func(n *multiRaftServerNode, owner, id, v string) error {
		_, err := n.server.Sql(context.Background(), &cefaspb.SqlRequest{Query: insertEvent(owner, id, v)})
		return err
	},
	"HTTP PutItem": func(n *multiRaftServerNode, owner, id, v string) error {
		return post(n.http, "/v1/PutItem", fmt.Sprintf(`{"table":"events","item":{"id":{"S":%q},"owner":{"S":%q},"v":{"S":%q}}}`, id, owner, v), nil)
	},
	"HTTP BatchWriteItem": func(n *multiRaftServerNode, owner, id, v string) error {
		return post(n.http, "/v1/BatchWriteItem", fmt.Sprintf(`{"table":"events","ops":[{"op":"put","item":{"id":{"S":%q},"owner":{"S":%q},"v":{"S":%q}}}]}`, id, owner, v), nil)
	},
	"HTTP SQL INSERT": func(n *multiRaftServerNode, owner, id, v string) error {
		return post(n.http, "/v1/Sql", sqlBody(insertEvent(owner, id, v)), nil)
	},
}

func insertEvent(owner, id, v string) string {
	return fmt.Sprintf("INSERT INTO events (id, owner, v) VALUES ('%s', '%s', '%s')", id, owner, v)
}

func sqlBody(stmt string) string {
	body, _ := json.Marshal(map[string]string{"query": stmt})
	return string(body)
}

// eventDeletes delete an item, whether it exists or not.
var eventDeletes = map[string]func(n *multiRaftServerNode, id string) error{
	"DeleteItem": func(n *multiRaftServerNode, id string) error {
		_, err := n.server.DeleteItem(context.Background(), &cefaspb.DeleteItemRequest{Table: "events", Key: itemKey(id)})
		return err
	},
	"BatchWriteItem": func(n *multiRaftServerNode, id string) error {
		_, err := n.server.BatchWriteItem(context.Background(), &cefaspb.BatchWriteItemRequest{Table: "events", Ops: []*cefaspb.BatchWriteOp{
			{Kind: cefaspb.BatchWriteOp_KIND_DELETE, Key: itemKey(id)},
		}})
		return err
	},
	"TransactWriteItems": func(n *multiRaftServerNode, id string) error {
		_, err := n.server.TransactWriteItems(context.Background(), &cefaspb.TransactWriteItemsRequest{Ops: []*cefaspb.TransactWriteOp{
			{Op: &cefaspb.TransactWriteOp_Delete_{Delete: &cefaspb.TransactWriteOp_Delete{Table: "events", Key: itemKey(id)}}},
		}})
		return err
	},
	"SQL DELETE": func(n *multiRaftServerNode, id string) error {
		_, err := n.server.Sql(context.Background(), &cefaspb.SqlRequest{Query: "DELETE FROM events WHERE id = '" + id + "'"})
		return err
	},
	"HTTP DeleteItem": func(n *multiRaftServerNode, id string) error {
		return post(n.http, "/v1/DeleteItem", fmt.Sprintf(`{"table":"events","key":{"id":{"S":%q}}}`, id), nil)
	},
	"HTTP BatchWriteItem": func(n *multiRaftServerNode, id string) error {
		return post(n.http, "/v1/BatchWriteItem", fmt.Sprintf(`{"table":"events","ops":[{"op":"delete","key":{"id":{"S":%q}}}]}`, id), nil)
	},
	"HTTP SQL DELETE": func(n *multiRaftServerNode, id string) error {
		return post(n.http, "/v1/Sql", sqlBody("DELETE FROM events WHERE id = '"+id+"'"), nil)
	},
}

// itemStream collects what a streaming call sends.
type itemStream struct {
	grpc.ServerStream
	ctx   context.Context // or nil
	items []*cefaspb.Item
}

func (s *itemStream) Context() context.Context {
	if s.ctx == nil {
		return context.Background()
	}
	return s.ctx
}

func (*itemStream) SetHeader(metadata.MD) error { return nil }
func (s *itemStream) Send(item *cefaspb.Item) error {
	s.items = append(s.items, item)
	return nil
}

type httpItem = map[string]struct{ S, N string }

func pbValue(items ...pbItem) (string, bool, error) {
	if len(items) == 0 || len(items[0]) == 0 {
		return "", false, nil
	}
	if len(items) > 1 {
		return "", false, fmt.Errorf("%d items with one key: %v", len(items), items)
	}
	return items[0]["v"].GetS(), true, nil
}

func pbItems(in []*cefaspb.Item) (out []pbItem) {
	for _, item := range in {
		out = append(out, item.GetAttributes())
	}
	return out
}

func httpValue(items ...httpItem) (string, bool, error) {
	if len(items) == 0 || len(items[0]) == 0 {
		return "", false, nil
	}
	if len(items) > 1 {
		return "", false, fmt.Errorf("%d items with one key: %v", len(items), items)
	}
	return items[0]["v"].S, true, nil
}

// eventReads return the attribute v of an item, and whether there is one.
var eventReads = map[string]func(n *multiRaftServerNode, id string) (string, bool, error){
	"GetItem": func(n *multiRaftServerNode, id string) (string, bool, error) {
		return readEvent(n, id, cefaspb.Consistency_CONSISTENCY_EVENTUAL)
	},
	"Query": func(n *multiRaftServerNode, id string) (string, bool, error) {
		out := &itemStream{}
		if err := n.server.Query(&cefaspb.QueryRequest{Table: "events", PkValue: pbString(id)}, out); err != nil {
			return "", false, err
		}
		return pbValue(pbItems(out.items)...)
	},
	"BatchGetItem": func(n *multiRaftServerNode, id string) (string, bool, error) {
		got, err := n.server.BatchGetItem(context.Background(), &cefaspb.BatchGetItemRequest{Table: "events", Keys: []*cefaspb.KeyMap{{Attributes: itemKey(id)}}})
		if err != nil {
			return "", false, err
		}
		return pbValue(pbItems(got.GetItems())...)
	},
	"TransactGetItems": func(n *multiRaftServerNode, id string) (string, bool, error) {
		got, err := n.server.TransactGetItems(context.Background(), &cefaspb.TransactGetItemsRequest{Items: []*cefaspb.TransactGet{{Table: "events", Key: itemKey(id)}}})
		if err != nil {
			return "", false, err
		}
		return pbValue(pbItems(got.GetItems())...)
	},
	"SQL SELECT": func(n *multiRaftServerNode, id string) (string, bool, error) {
		got, err := n.server.Sql(context.Background(), &cefaspb.SqlRequest{Query: "SELECT * FROM events WHERE id = '" + id + "'"})
		if err != nil {
			return "", false, err
		}
		return pbValue(pbItems(got.GetRows())...)
	},
	"HTTP GetItem": func(n *multiRaftServerNode, id string) (string, bool, error) {
		return readEventOverHTTP(n, id, "eventual")
	},
	"HTTP Query": func(n *multiRaftServerNode, id string) (string, bool, error) {
		var got struct{ Items []httpItem }
		if err := post(n.http, "/v1/Query", fmt.Sprintf(`{"table":"events","pkValue":{"S":%q}}`, id), &got); err != nil {
			return "", false, err
		}
		return httpValue(got.Items...)
	},
	"HTTP BatchGetItem": func(n *multiRaftServerNode, id string) (string, bool, error) {
		var got struct{ Items []httpItem }
		if err := post(n.http, "/v1/BatchGetItem", fmt.Sprintf(`{"table":"events","keys":[{"id":{"S":%q}}]}`, id), &got); err != nil {
			return "", false, err
		}
		return httpValue(got.Items...)
	},
	"HTTP SQL SELECT": func(n *multiRaftServerNode, id string) (string, bool, error) {
		var got struct{ Rows []httpItem }
		if err := post(n.http, "/v1/Sql", sqlBody("SELECT * FROM events WHERE id = '"+id+"'"), &got); err != nil {
			return "", false, err
		}
		return httpValue(got.Rows...)
	},
}

func readEvent(n *multiRaftServerNode, id string, consistency cefaspb.Consistency) (string, bool, error) {
	got, err := n.server.GetItem(context.Background(), &cefaspb.GetItemRequest{Table: "events", Key: itemKey(id), Consistency: consistency})
	if err != nil {
		return "", false, err
	}
	return pbValue(got.GetItem())
}

func readEventOverHTTP(n *multiRaftServerNode, id, consistency string) (string, bool, error) {
	var got struct {
		Found bool
		Item  httpItem
	}
	if err := post(n.http, "/v1/GetItem", fmt.Sprintf(`{"table":"events","key":{"id":{"S":%q}},"consistency":%q}`, id, consistency), &got); err != nil {
		return "", false, err
	}
	return got.Item["v"].S, got.Found, nil
}

// eventLists return the attribute v of every item of an owner, by id.
var eventLists = map[string]func(n *multiRaftServerNode, owner string) (map[string]string, error){
	"Scan": func(n *multiRaftServerNode, owner string) (map[string]string, error) {
		out := &itemStream{}
		err := n.server.Scan(&cefaspb.ScanRequest{Table: "events", FilterExpression: "owner = :owner", Binds: pbItem{"owner": pbString(owner)}}, out)
		return pbValues(pbItems(out.items), err)
	},
	"Query by index": func(n *multiRaftServerNode, owner string) (map[string]string, error) {
		out := &itemStream{}
		err := n.server.Query(&cefaspb.QueryRequest{Table: "events", IndexName: "by_owner", PkValue: pbString(owner)}, out)
		return pbValues(pbItems(out.items), err)
	},
	"SQL scan": func(n *multiRaftServerNode, owner string) (map[string]string, error) {
		got, err := n.server.Sql(context.Background(), &cefaspb.SqlRequest{Query: "SELECT * FROM events ALLOW SCAN WHERE owner = '" + owner + "' LIMIT 1000"})
		return pbValues(pbItems(got.GetRows()), err)
	},
	"SQL by index": func(n *multiRaftServerNode, owner string) (map[string]string, error) {
		got, err := n.server.Sql(context.Background(), &cefaspb.SqlRequest{Query: "SELECT * FROM events USE INDEX (by_owner) WHERE owner = '" + owner + "'"})
		return pbValues(pbItems(got.GetRows()), err)
	},
	"HTTP Query by index": func(n *multiRaftServerNode, owner string) (map[string]string, error) {
		var got struct{ Items []httpItem }
		err := post(n.http, "/v1/Query", fmt.Sprintf(`{"table":"events","indexName":"by_owner","pkValue":{"S":%q}}`, owner), &got)
		return httpValues(got.Items, err)
	},
	"HTTP SQL scan": func(n *multiRaftServerNode, owner string) (map[string]string, error) {
		var got struct{ Rows []httpItem }
		err := post(n.http, "/v1/Sql", sqlBody("SELECT * FROM events ALLOW SCAN WHERE owner = '"+owner+"' LIMIT 1000"), &got)
		return httpValues(got.Rows, err)
	},
}

func pbValues(items []pbItem, err error) (map[string]string, error) {
	out := map[string]string{}
	for _, item := range items {
		id := item["id"].GetS()
		if _, twice := out[id]; twice {
			return nil, fmt.Errorf("item %s is there twice", id)
		}
		out[id] = item["v"].GetS()
	}
	return out, err
}

func httpValues(items []httpItem, err error) (map[string]string, error) {
	out := map[string]string{}
	for _, item := range items {
		if _, twice := out[item["id"].S]; twice {
			return nil, fmt.Errorf("item %s is there twice", item["id"].S)
		}
		out[item["id"].S] = item["v"].S
	}
	return out, err
}

// notNow reports whether a node refused a request that another one, or the same
// one later, can answer.
func notNow(err error) bool {
	if e, ok := err.(*statusError); ok {
		return e.code == http.StatusServiceUnavailable || e.code == http.StatusTemporaryRedirect
	}
	return status.Code(err) == codes.Unavailable || strings.Contains(status.Convert(err).Message(), "not leader")
}
