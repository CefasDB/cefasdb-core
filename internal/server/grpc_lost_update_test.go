package server_test

import (
	"context"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	cefaspb "github.com/CefasDb/cefasdb/pkg/protocol"
)

func sPB(s string) *cefaspb.AttributeValue {
	return &cefaspb.AttributeValue{Value: &cefaspb.AttributeValue_S{S: s}}
}

func nPB(n string) *cefaspb.AttributeValue {
	return &cefaspb.AttributeValue{Value: &cefaspb.AttributeValue_N{N: n}}
}

func TestUpdateItemConcurrentAddKeepsEveryIncrement(t *testing.T) {
	stub, cleanup := startUnsecuredFixture(t)
	defer cleanup()
	ctx := context.Background()
	createTable(t, stub, "T")
	if _, err := stub.PutItem(ctx, &cefaspb.PutItemRequest{Table: "T", Item: map[string]*cefaspb.AttributeValue{
		"id": sPB("c"), "score": nPB("0"),
	}}); err != nil {
		t.Fatalf("put: %v", err)
	}
	const workers, perWorker = 16, 20
	var wg sync.WaitGroup
	errs := make(chan error, workers*perWorker)
	for range workers {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for range perWorker {
				_, err := stub.UpdateItem(ctx, &cefaspb.UpdateItemRequest{
					Table:                     "T",
					Key:                       map[string]*cefaspb.AttributeValue{"id": sPB("c")},
					UpdateExpression:          "ADD score :inc",
					ExpressionAttributeValues: map[string]*cefaspb.AttributeValue{":inc": nPB("1")},
				})
				if err != nil {
					errs <- err
				}
			}
		}()
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		t.Fatalf("update: %v", err)
	}
	got, err := stub.GetItem(ctx, &cefaspb.GetItemRequest{Table: "T", Key: map[string]*cefaspb.AttributeValue{"id": sPB("c")}})
	if err != nil {
		t.Fatalf("get: %v", err)
	}
	if want := strconv.Itoa(workers * perWorker); got.GetItem()["score"].GetN() != want {
		t.Fatalf("score = %s, want %s (lost updates)", got.GetItem()["score"].GetN(), want)
	}
}

func TestUpdateItemConcurrentVersionCheckHasOneWinner(t *testing.T) {
	stub, cleanup := startUnsecuredFixture(t)
	defer cleanup()
	ctx := context.Background()
	createTable(t, stub, "T")
	if _, err := stub.PutItem(ctx, &cefaspb.PutItemRequest{Table: "T", Item: map[string]*cefaspb.AttributeValue{
		"id": sPB("doc"), "version": nPB("0"),
	}}); err != nil {
		t.Fatalf("put: %v", err)
	}
	const writers = 32
	var wins, conflicts atomic.Int32
	var wg sync.WaitGroup
	start := make(chan struct{})
	for i := range writers {
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			_, err := stub.UpdateItem(ctx, &cefaspb.UpdateItemRequest{
				Table:               "T",
				Key:                 map[string]*cefaspb.AttributeValue{"id": sPB("doc")},
				UpdateExpression:    "SET version = :next, owner = :me",
				ConditionExpression: "version = :cur",
				ExpressionAttributeValues: map[string]*cefaspb.AttributeValue{
					":cur": nPB("0"), ":next": nPB("1"), ":me": sPB(strconv.Itoa(i)),
				},
			})
			switch status.Code(err) {
			case codes.OK:
				wins.Add(1)
			case codes.FailedPrecondition:
				conflicts.Add(1)
			default:
				t.Errorf("update: %v", err)
			}
		}()
	}
	close(start)
	wg.Wait()
	if wins.Load() != 1 || conflicts.Load() != writers-1 {
		t.Fatalf("wins = %d, conflicts = %d; want exactly one winner", wins.Load(), conflicts.Load())
	}
}

func TestTransactWriteItemsConcurrentConditionHasOneWinner(t *testing.T) {
	stub, cleanup := startUnsecuredFixture(t)
	defer cleanup()
	ctx := context.Background()
	createTable(t, stub, "T")
	const writers = 32
	var wins, conflicts atomic.Int32
	var wg sync.WaitGroup
	start := make(chan struct{})
	for i := range writers {
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			_, err := stub.TransactWriteItems(ctx, &cefaspb.TransactWriteItemsRequest{Ops: []*cefaspb.TransactWriteOp{{
				Op: &cefaspb.TransactWriteOp_Put_{Put: &cefaspb.TransactWriteOp_Put{
					Table: "T",
					Item:  map[string]*cefaspb.AttributeValue{"id": sPB("unique"), "owner": sPB(strconv.Itoa(i))},
				}},
				ConditionExpression: "attribute_not_exists(id)",
			}}})
			switch status.Code(err) {
			case codes.OK:
				wins.Add(1)
			case codes.FailedPrecondition:
				conflicts.Add(1)
			default:
				t.Errorf("transact: %v", err)
			}
		}()
	}
	close(start)
	wg.Wait()
	if wins.Load() != 1 || conflicts.Load() != writers-1 {
		t.Fatalf("wins = %d, conflicts = %d; want exactly one winner", wins.Load(), conflicts.Load())
	}
}

func TestTransactWriteItemsConditionFailureNamesOp(t *testing.T) {
	stub, cleanup := startUnsecuredFixture(t)
	defer cleanup()
	ctx := context.Background()
	createTable(t, stub, "T")
	_, err := stub.TransactWriteItems(ctx, &cefaspb.TransactWriteItemsRequest{Ops: []*cefaspb.TransactWriteOp{
		{Op: &cefaspb.TransactWriteOp_Put_{Put: &cefaspb.TransactWriteOp_Put{
			Table: "T", Item: map[string]*cefaspb.AttributeValue{"id": sPB("a")},
		}}},
		{Op: &cefaspb.TransactWriteOp_ConditionCheck_{ConditionCheck: &cefaspb.TransactWriteOp_ConditionCheck{
			Table: "T", Key: map[string]*cefaspb.AttributeValue{"id": sPB("missing")},
		}}, ConditionExpression: "attribute_exists(id)"},
	}})
	if status.Code(err) != codes.FailedPrecondition || status.Convert(err).Message() != "ops[1]: condition failed" {
		t.Fatalf("err = %v, want FailedPrecondition ops[1]: condition failed", err)
	}
	got, _ := stub.GetItem(ctx, &cefaspb.GetItemRequest{Table: "T", Key: map[string]*cefaspb.AttributeValue{"id": sPB("a")}})
	if got.GetFound() {
		t.Fatalf("put committed despite failed check")
	}
}

func TestTransactWriteItemsRejectsTwoOpsOnOneItem(t *testing.T) {
	stub, cleanup := startUnsecuredFixture(t)
	defer cleanup()
	createTable(t, stub, "T")
	_, err := stub.TransactWriteItems(context.Background(), &cefaspb.TransactWriteItemsRequest{Ops: []*cefaspb.TransactWriteOp{
		{Op: &cefaspb.TransactWriteOp_Put_{Put: &cefaspb.TransactWriteOp_Put{
			Table: "T", Item: map[string]*cefaspb.AttributeValue{"id": sPB("a")},
		}}},
		{Op: &cefaspb.TransactWriteOp_Delete_{Delete: &cefaspb.TransactWriteOp_Delete{
			Table: "T", Key: map[string]*cefaspb.AttributeValue{"id": sPB("a")},
		}}},
	}})
	if status.Code(err) != codes.InvalidArgument {
		t.Fatalf("err = %v, want InvalidArgument", err)
	}
}
