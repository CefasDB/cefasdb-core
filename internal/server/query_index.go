package server

import (
	"context"
	"fmt"

	"github.com/CefasDb/cefasdb/internal/storage"
	pebble "github.com/CefasDb/cefasdb/internal/storage/adapter/pebble"
	"github.com/CefasDb/cefasdb/pkg/types"
)

// queryByIndex reads the rows of an index of any kind. The strong read of a GSI or
// a global index is that of core.strongRead.
func (s *core) queryByIndex(ctx context.Context, td types.TableDescriptor, indexName string, pkVal types.AttributeValue, opts pebble.QueryOptions, strong bool) (items []types.Item, err error) {
	pk, err := storage.AttrCanonicalBytes(pkVal)
	if err != nil {
		return nil, fmt.Errorf("index PK: %w", err)
	}
	if strong && s.manager != nil && !hasLSI(td, indexName) {
		if err := s.strongRead(); err != nil {
			return nil, err
		}
	}
	switch {
	case hasGlobalIndex(td, indexName):
		// ScyllaDB-style GLOBAL index — partitioned by the indexed value
		// (#509). One shard owns the partition, so the query lands on
		// exactly one DB. Same RF=1 contract as #537 MV cascade.
		return s.queryByGlobalIndex(ctx, td, indexName, pkVal, opts)
	case hasGSI(td, indexName):
		return s.queryGSI(ctx, td, indexName, pkVal, opts)
	case hasLSI(td, indexName):
		err := s.read(ctx, pk, strong, func(db *pebble.DB) (err error) {
			items, err = db.QueryByLSICtx(ctx, td, indexName, pkVal, opts)
			return err
		})
		return items, err
	}
	return nil, fmt.Errorf("table %q has no index named %q", td.Name, indexName)
}

// queryByGlobalIndex resolves the GI descriptor, routes by the
// indexed value's hash, and reads pointer rows from that single
// shard. Multi-node clients should be route-aware: a node that
// does not host the GI shard returns codes.Unavailable so the
// client retries against the leader (the route-aware-reads path
// from #421 handles this automatically).
//
// Pointer rows carry: { IndexedColumn, base_pk_column,
// projected... }. Callers that need non-projected base columns
// follow up with GetItem against the base table — one extra read
// per pointer in the worst case, documented as the GSI v1 read
// shape in ADR 0005 §3.
func (s *core) queryByGlobalIndex(ctx context.Context, td types.TableDescriptor, indexName string, pkVal types.AttributeValue, opts pebble.QueryOptions) ([]types.Item, error) {
	if s.cat == nil {
		return nil, fmt.Errorf("catalog not attached")
	}
	gi, err := s.cat.DescribeGlobalIndex(indexName)
	if err != nil {
		return nil, err
	}
	// Use the requested base table's PK column as the synthetic GI
	// SK — same shape the write hook used to construct pointers.
	giTD := giSyntheticTableDescriptor(gi, td.KeySchema.PK)
	pkBytes, err := storage.AttrCanonicalBytes(pkVal)
	if err != nil {
		return nil, fmt.Errorf("indexed value: %w", err)
	}
	var items []types.Item
	err = s.on(ctx, pkBytes, func(db *pebble.DB) (err error) {
		items, err = db.QueryByPKCtx(ctx, giTD.Name, giTD.KeySchema, pkVal, opts.Limit)
		return err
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

// queryGSI reads the entries of a GSI partition, which can be on any shard: they
// are on the shard of their item.
func (c *core) queryGSI(ctx context.Context, td types.TableDescriptor, indexName string, pkVal types.AttributeValue, opts pebble.QueryOptions) ([]types.Item, error) {
	var out []types.Item
	more := func() bool { return opts.Limit <= 0 || len(out) < opts.Limit }
	err := c.onParts(ctx, false, func(ctx context.Context, r pebble.PartReader) error {
		if !more() {
			return nil
		}
		return r.VisitGSICtx(ctx, td, indexName, pkVal, pebble.KeyRange{Low: opts.SKLow, High: opts.SKHigh}, func(key, row []byte) (bool, error) {
			item, err := storage.DecodeItem(row)
			if err != nil {
				return false, fmt.Errorf("decode at key %q: %w", key, err)
			}
			out = append(out, item)
			return more(), nil
		})
	})
	if err != nil {
		return nil, err
	}
	return out, nil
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
