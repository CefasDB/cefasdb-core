package server_test

import (
	"context"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"

	cefaspb "github.com/CefasDb/cefasdb/pkg/protocol"
)

// SQL INSERT ... IF NOT EXISTS evaluates its condition under the key lock,
// on the item the put replaces, so concurrent inserts have one winner.
func TestSQLInsertIfNotExistsHasOneWinner(t *testing.T) {
	stub, cleanup := startUnsecuredFixture(t)
	defer cleanup()
	ctx := context.Background()
	createTable(t, stub, "T")
	const rounds, writers = 20, 32
	multi := 0
	for r := range rounds {
		var wins atomic.Int32
		var wg sync.WaitGroup
		start := make(chan struct{})
		for w := range writers {
			wg.Add(1)
			go func() {
				defer wg.Done()
				<-start
				_, err := stub.Sql(ctx, &cefaspb.SqlRequest{Query: fmt.Sprintf(
					"INSERT INTO T (id, owner) VALUES ('k%d', 'w%d') IF NOT EXISTS", r, w)})
				if err == nil {
					wins.Add(1)
				}
			}()
		}
		close(start)
		wg.Wait()
		if wins.Load() > 1 {
			multi++
			t.Logf("round %d: %d writers won IF NOT EXISTS", r, wins.Load())
		}
	}
	if multi > 0 {
		t.Errorf("%d/%d rounds had more than one IF NOT EXISTS winner", multi, rounds)
	}
}

// DropTable deletes the rows with the descriptor; a table created later
// under the same name starts empty.
func TestRecreatedTableStartsEmpty(t *testing.T) {
	stub, cleanup := startUnsecuredFixture(t)
	defer cleanup()
	ctx := context.Background()
	createTable(t, stub, "X")
	if _, err := stub.PutItem(ctx, &cefaspb.PutItemRequest{Table: "X", Item: map[string]*cefaspb.AttributeValue{
		"id": sPB("row-1"), "payload": sPB("p1"),
	}}); err != nil {
		t.Fatal(err)
	}
	if _, err := stub.DropTable(ctx, &cefaspb.DropTableRequest{Name: "X"}); err != nil {
		t.Fatal(err)
	}
	createTable(t, stub, "X")
	got, err := stub.GetItem(ctx, &cefaspb.GetItemRequest{Table: "X", Key: map[string]*cefaspb.AttributeValue{"id": sPB("row-1")}})
	if err != nil {
		t.Fatal(err)
	}
	if got.GetFound() {
		t.Errorf("recreated table X returns the dropped table's row: %v", got.GetItem())
	}
}
