package server

import (
	"context"
	"fmt"

	"github.com/CefasDb/cefasdb/internal/storage"
	pebble "github.com/CefasDb/cefasdb/internal/storage/adapter/pebble"
	"github.com/CefasDb/cefasdb/pkg/types"
)

// queryByIndex reads the rows of an index of any kind.
func (s *core) queryByIndex(ctx context.Context, td types.TableDescriptor, indexName string, pkVal types.AttributeValue, opts pebble.QueryOptions, strong bool) (items []types.Item, err error) {
	pk, err := storage.AttrCanonicalBytes(pkVal)
	if err != nil {
		return nil, fmt.Errorf("index PK: %w", err)
	}
	switch {
	case hasGlobalIndex(td, indexName):
		return s.queryByGlobalIndex(ctx, indexName, pkVal, opts, strong)
	case hasGSI(td, indexName):
		return s.queryGSI(ctx, td, indexName, pkVal, opts, strong)
	case hasLSI(td, indexName):
		err := s.read(ctx, pk, strong, func(db *pebble.DB) (err error) {
			items, err = db.QueryByLSICtx(ctx, td, indexName, pkVal, opts)
			return err
		})
		return items, err
	}
	return nil, fmt.Errorf("table %q has no index named %q", td.Name, indexName)
}

// queryByGlobalIndex reads the rows of an index with a value of the indexed column, in
// the order of the keys of their base rows. They have the keys of the base row and the
// projected columns: who needs the others gets the base row. A bound on the sort key is one
// on the partition key of the base rows.
func (c *core) queryByGlobalIndex(ctx context.Context, name string, value types.AttributeValue, opts pebble.QueryOptions, strong bool) (items []types.Item, err error) {
	t, ok := c.cat.DerivedTable(name)
	if !ok {
		return nil, types.ErrGlobalIndexNotFound
	}
	err = c.visitView(ctx, t, value, pebble.KeyRange{Low: opts.SKLow, High: opts.SKHigh}, opts.Limit, strong, func(item types.Item, _ []byte) (bool, error) {
		items = append(items, item)
		return opts.Limit <= 0 || len(items) < opts.Limit, nil
	})
	return items, err
}

func hasGlobalIndex(td types.TableDescriptor, name string) bool {
	for _, n := range td.GlobalIndexes {
		if n == name {
			return true
		}
	}
	return false
}

// queryGSI reads the entries of a GSI partition, in the order of the index sort key.
// They are on the shards of their items.
func (c *core) queryGSI(ctx context.Context, td types.TableDescriptor, indexName string, pkVal types.AttributeValue, opts pebble.QueryOptions, strong bool) (items []types.Item, err error) {
	q := ordered{of: td, gsi: indexName, pk: pkVal, keys: pebble.KeyRange{Low: opts.SKLow, High: opts.SKHigh}}
	err = c.visitInOrder(ctx, q, opts.Limit, strong, func(key []byte, row storage.Derived) (bool, error) {
		item, err := storage.DecodeItem(row.Row)
		if err != nil {
			return false, fmt.Errorf("decode at key %q: %w", key, err)
		}
		items = append(items, item)
		return opts.Limit <= 0 || len(items) < opts.Limit, nil
	})
	return items, err
}

func hasGSI(td types.TableDescriptor, name string) bool {
	for _, g := range td.GSIs {
		if g.Name == name {
			return true
		}
	}
	return false
}

func hasLSI(td types.TableDescriptor, name string) bool {
	for _, l := range td.LSIs {
		if l.Name == name {
			return true
		}
	}
	return false
}

func primaryIdentity(item types.Item, ks types.KeySchema) (string, error) {
	pk, ok := item[ks.PK]
	if !ok {
		return "", fmt.Errorf("primary PK %q missing on item", ks.PK)
	}
	pkBytes, err := storage.AttrCanonicalBytes(pk)
	if err != nil {
		return "", err
	}
	var skBytes []byte
	if ks.SK != "" {
		sk, ok := item[ks.SK]
		if !ok {
			return "", fmt.Errorf("primary SK %q missing on item", ks.SK)
		}
		skBytes, err = storage.AttrCanonicalBytes(sk)
		if err != nil {
			return "", err
		}
	}
	return fmt.Sprintf("%d:%s/%d:%s", len(pkBytes), string(pkBytes), len(skBytes), string(skBytes)), nil
}
