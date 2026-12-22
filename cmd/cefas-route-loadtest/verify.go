package main

import (
	"context"
	"fmt"
	"reflect"
	"time"

	"golang.org/x/sync/errgroup"

	"github.com/CefasDb/cefasdb/pkg/client"
	"github.com/CefasDb/cefasdb/pkg/types"
)

// verifyReplicas performs no writes or DDL. Check each voter's local read
// independently so that leader fallback cannot conceal a divergent replica.
func verifyReplicas(ctx context.Context, c cfg, cs *clients, rt *router) error {
	group, ctx := errgroup.WithContext(ctx)
	repeat := repeatedPayload(c.PayloadBytes)
	stride := int64(c.ReadWorkers)
	for start := range stride {
		group.Go(func() error {
			for id := start; id < c.Items; id += stride {
				target, err := rt.routeForID(id, c.Users)
				if err != nil {
					return err
				}
				want := makeItem(id, c.Users, payloadFor(id, c.PayloadBytes, c.PayloadMode, repeat))
				if err := cs.verifyItem(ctx, c, target, id, want); err != nil {
					return err
				}
			}
			return nil
		})
	}
	return group.Wait()
}

func (cs *clients) verifyItem(ctx context.Context, c cfg, target routeTarget, id int64, want types.Item) error {
	if len(target.Voters) != 3 {
		return fmt.Errorf("shard %d requires RF=3", target.ShardID)
	}
	key := keyFor(id, c.Users)
	for _, voter := range target.Voters {
		conn := cs.byNode[voter]
		if conn == nil {
			return fmt.Errorf("missing voter %q", voter)
		}
		call, cancel := context.WithTimeout(ctx, c.RPCTimeout)
		err := checkLocalValue(call, conn, c.Table, key, want)
		cancel()
		if err != nil {
			return fmt.Errorf("item %d shard %d voter %s: %w", id, target.ShardID, voter, err)
		}
	}
	return nil
}

func checkLocalValue(ctx context.Context, conn *client.Client, table string, key, want types.Item) error {
	routeAware := false
	for {
		got, err := conn.GetItem(ctx, table, key, client.GetOptions{RouteAware: &routeAware})
		if err == nil && reflect.DeepEqual(got, want) {
			return nil
		}
		select {
		case <-ctx.Done():
			if err != nil {
				return fmt.Errorf("local read: %w", err)
			}
			return fmt.Errorf("local value missing or different: %w", ctx.Err())
		case <-time.After(50 * time.Millisecond):
		}
	}
}
