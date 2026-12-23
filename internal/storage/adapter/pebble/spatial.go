package pebble

import (
	"bytes"
	"fmt"
	"strconv"
	"time"

	pebbledb "github.com/cockroachdb/pebble"

	"github.com/CefasDb/cefasdb/internal/storage"

	"github.com/CefasDb/cefasdb/internal/spatial"
	"github.com/CefasDb/cefasdb/pkg/types"
)

const (
	SpatialKindGeohash = "geohash"
	SpatialKindZorder  = "zorder"
)

// planSpatial returns the index ops required to move every spatial
// index on `table` from prior to next. Sparse semantics match GSIs:
// an item lacking any of the indexed numeric attributes is excluded
// from the index.
func planSpatial(
	table string,
	ks types.KeySchema,
	indexes []types.SpatialIndexDescriptor,
	prior, next types.Item,
) ([]storage.IndexOp, error) {
	if len(indexes) == 0 {
		return nil, nil
	}
	ops := make([]storage.IndexOp, 0, len(indexes)*2)
	for _, idx := range indexes {
		if err := validateSpatial(idx); err != nil {
			return nil, fmt.Errorf("spatial %q: %w", idx.Name, err)
		}
		priorKey, _, err := spatialEntry(table, idx, ks, prior)
		if err != nil {
			return nil, fmt.Errorf("spatial %q (prior): %w", idx.Name, err)
		}
		nextKey, nextVal, err := spatialEntry(table, idx, ks, next)
		if err != nil {
			return nil, fmt.Errorf("spatial %q (next): %w", idx.Name, err)
		}
		if priorKey != nil && nextKey != nil && storage.BytesEqual(priorKey, nextKey) {
			continue
		}
		if priorKey != nil {
			ops = append(ops, storage.IndexOp{Op: storage.IndexOpDelete, Key: priorKey})
		}
		if nextKey != nil {
			ops = append(ops, storage.IndexOp{Op: storage.IndexOpSet, Key: nextKey, Value: nextVal})
		}
	}
	return ops, nil
}

func validateSpatial(idx types.SpatialIndexDescriptor) error {
	switch idx.Kind {
	case SpatialKindGeohash:
		if len(idx.Attributes) != 2 {
			return fmt.Errorf("%w: geohash needs exactly 2 attributes (lat, lon)", types.ErrInvalidSpatial)
		}
		if idx.Precision < spatial.MinPrecision || idx.Precision > spatial.MaxPrecision {
			return fmt.Errorf("%w: geohash precision out of range [%d, %d]", types.ErrInvalidSpatial, spatial.MinPrecision, spatial.MaxPrecision)
		}
	case SpatialKindZorder:
		if len(idx.Attributes) == 0 || len(idx.Attributes) > spatial.MaxZDims {
			return fmt.Errorf("%w: zorder needs 1..%d attributes, got %d", types.ErrInvalidSpatial, spatial.MaxZDims, len(idx.Attributes))
		}
		if len(idx.Ranges) != len(idx.Attributes) {
			return fmt.Errorf("%w: zorder needs one Range per attribute (have %d ranges, %d attrs)", types.ErrInvalidSpatial, len(idx.Ranges), len(idx.Attributes))
		}
	default:
		return fmt.Errorf("%w: unknown kind %q", types.ErrInvalidSpatial, idx.Kind)
	}
	return nil
}

func spatialEntry(
	table string,
	idx types.SpatialIndexDescriptor,
	ks types.KeySchema,
	item types.Item,
) ([]byte, []byte, error) {
	if item == nil {
		return nil, nil, nil
	}

	primaryPK, primarySK, err := primaryKeyBytes(item, ks)
	if err != nil {
		return nil, nil, err
	}
	val := storage.EncodeGSIPointer(primaryPK, primarySK)

	switch idx.Kind {
	case SpatialKindGeohash:
		lat, ok1, err := numericAttr(item, idx.Attributes[0])
		if err != nil {
			return nil, nil, fmt.Errorf("lat %q: %w", idx.Attributes[0], err)
		}
		lon, ok2, err := numericAttr(item, idx.Attributes[1])
		if err != nil {
			return nil, nil, fmt.Errorf("lon %q: %w", idx.Attributes[1], err)
		}
		if !ok1 || !ok2 {
			return nil, nil, nil // sparse
		}
		h, err := spatial.EncodeGeohash(lat, lon, idx.Precision)
		if err != nil {
			return nil, nil, err
		}
		return storage.KeyGeo(table, idx.Name, string(h), primaryPK, primarySK), val, nil
	case SpatialKindZorder:
		dims := make([]uint32, len(idx.Attributes))
		for i, attr := range idx.Attributes {
			v, ok, err := numericAttr(item, attr)
			if err != nil {
				return nil, nil, fmt.Errorf("dim %q: %w", attr, err)
			}
			if !ok {
				return nil, nil, nil // sparse
			}
			r := spatial.ZRange{Lo: idx.Ranges[i].Lo, Hi: idx.Ranges[i].Hi}
			dims[i] = r.Normalize(v)
		}
		mortonBytes, err := spatial.EncodeMorton(dims)
		if err != nil {
			return nil, nil, err
		}
		return storage.KeyZorder(table, idx.Name, mortonBytes, primaryPK, primarySK), val, nil
	}
	return nil, nil, fmt.Errorf("unknown spatial kind %q", idx.Kind)
}

func primaryKeyBytes(item types.Item, ks types.KeySchema) (pk, sk []byte, err error) {
	pkAttr, ok := item[ks.PK]
	if !ok {
		return nil, nil, fmt.Errorf("primary PK %q missing on item", ks.PK)
	}
	pk, err = storage.AttrCanonicalBytes(pkAttr)
	if err != nil {
		return nil, nil, fmt.Errorf("primary PK %q: %w", ks.PK, err)
	}
	if ks.SK == "" {
		return pk, nil, nil
	}
	skAttr, ok := item[ks.SK]
	if !ok {
		return nil, nil, fmt.Errorf("primary SK %q missing on item", ks.SK)
	}
	sk, err = storage.AttrCanonicalBytes(skAttr)
	if err != nil {
		return nil, nil, fmt.Errorf("primary SK %q: %w", ks.SK, err)
	}
	return pk, sk, nil
}

// numericAttr returns the float64 value of `name` on `item`, true
// for ok if the attribute is present and of a numeric kind (N).
// Missing attribute returns (0, false, nil) — sparse indexing.
func numericAttr(item types.Item, name string) (float64, bool, error) {
	av, ok := item[name]
	if !ok {
		return 0, false, nil
	}
	if av.T != types.AttrN {
		return 0, false, fmt.Errorf("attribute %q is not numeric", name)
	}
	v, err := strconv.ParseFloat(av.N, 64)
	if err != nil {
		return 0, false, fmt.Errorf("attribute %q parse: %w", name, err)
	}
	return v, true, nil
}

// ---------- spatial queries ----------

// SpatialQuery and RadiusQuery are aliased here so existing
// `pebble.X` references keep compiling. Canonical declarations live
// in internal/storage.
type (
	SpatialQuery = storage.SpatialQuery
	RadiusQuery  = storage.RadiusQuery
)

// SpatialQueryItems iterates the requested spatial index and returns
// the underlying items in iteration order. The post-filter (bbox or
// distance) is applied to every candidate to suppress false positives
// from the cover algorithm and from the Z-order range over-estimate.
func (d *DB) SpatialQueryItems(td types.TableDescriptor, idxName string, q SpatialQuery) ([]types.Item, error) {
	return d.Owned().SpatialQueryItems(td, idxName, q)
}

// SpatialQueryItems is DB.SpatialQueryItems for the rows of the reader's
// partitions.
func (r PartReader) SpatialQueryItems(td types.TableDescriptor, idxName string, q SpatialQuery) ([]types.Item, error) {
	descriptor, ok := findSpatial(td, idxName)
	if !ok {
		return nil, fmt.Errorf("%w: %q", types.ErrSpatialNotFound, idxName)
	}
	if err := validateSpatial(descriptor); err != nil {
		return nil, err
	}

	switch descriptor.Kind {
	case SpatialKindGeohash:
		return r.spatialQueryGeohash(td, descriptor, q)
	case SpatialKindZorder:
		return r.spatialQueryZorder(td, descriptor, q)
	}
	return nil, fmt.Errorf("unsupported spatial kind %q", descriptor.Kind)
}

func (r PartReader) spatialQueryGeohash(td types.TableDescriptor, idx types.SpatialIndexDescriptor, q SpatialQuery) ([]types.Item, error) {
	var box spatial.BBox
	var filterRadius *RadiusQuery
	switch {
	case q.BBox != nil:
		box = *q.BBox
	case q.Radius != nil:
		filterRadius = q.Radius
		box = spatial.BBoxAround(q.Radius.Lat, q.Radius.Lon, q.Radius.Meters)
	default:
		return nil, fmt.Errorf("geohash query needs BBox or Radius")
	}

	prefixes, err := spatial.CoverBBox(box, idx.Precision)
	if err != nil {
		return nil, err
	}

	ranges := make([][2][]byte, 0, len(prefixes))
	for _, p := range prefixes {
		lower, upper := storage.PrefixGeoCell(td.Name, idx.Name, string(p))
		ranges = append(ranges, [2][]byte{lower, upper})
	}
	return r.resolveSpatial(td, ranges, q.Limit, func(item types.Item) bool {
		lat, ok1, err := numericAttr(item, idx.Attributes[0])
		if err != nil || !ok1 {
			return false
		}
		lon, ok2, err := numericAttr(item, idx.Attributes[1])
		if err != nil || !ok2 {
			return false
		}
		if filterRadius != nil {
			return spatial.HaversineMeters(filterRadius.Lat, filterRadius.Lon, lat, lon) <= filterRadius.Meters
		}
		return box.Contains(lat, lon)
	})
}

func (r PartReader) spatialQueryZorder(td types.TableDescriptor, idx types.SpatialIndexDescriptor, q SpatialQuery) ([]types.Item, error) {
	if q.Z == nil {
		return nil, fmt.Errorf("zorder query needs Z bbox")
	}
	if len(q.Z.Lo) != len(idx.Attributes) {
		return nil, fmt.Errorf("zorder query dim count %d != index %d", len(q.Z.Lo), len(idx.Attributes))
	}
	low, high, err := spatial.MortonRange(*q.Z)
	if err != nil {
		return nil, err
	}
	lower, upper := storage.RangeZorder(td.Name, idx.Name, low, high)
	return r.resolveSpatial(td, [][2][]byte{{lower, upper}}, q.Limit, func(item types.Item) bool {
		point := make([]uint32, len(idx.Attributes))
		for i, attr := range idx.Attributes {
			v, ok, err := numericAttr(item, attr)
			if err != nil || !ok {
				return false
			}
			r := spatial.ZRange{Lo: idx.Ranges[i].Lo, Hi: idx.Ranges[i].Hi}
			point[i] = r.Normalize(v)
		}
		return q.Z.Contains(point)
	})
}

func findSpatial(td types.TableDescriptor, name string) (types.SpatialIndexDescriptor, bool) {
	for _, s := range td.SpatialIndexes {
		if s.Name == name {
			return s, true
		}
	}
	return types.SpatialIndexDescriptor{}, false
}

// resolveSpatial walks the index entries in ranges, loads the item that each one
// points to, and returns those that accept takes, up to limit. Entries and items
// come from one snapshot.
func (r PartReader) resolveSpatial(td types.TableDescriptor, ranges [][2][]byte, limit int, accept func(types.Item) bool) ([]types.Item, error) {
	d := r.db
	visible, err := d.visibilityDescriptor(td.Name)
	if err != nil {
		return nil, err
	}
	visible.Name = td.Name // the store may have no descriptor
	var (
		has func(token uint64) bool
		out []types.Item
		// An item has exactly one entry, so no other can match. Belt and braces.
		seen = make(map[string]struct{})
	)
	err = d.view(func(before owned) (err error) {
		has, err = d.checkPart(before, r.part)
		return err
	}, func(snap *pebbledb.Snapshot) (err error) {
		if len(ranges) == 0 {
			return nil
		}
		// One iterator for all ranges: there can be thousands.
		it, err := snap.NewIter(&pebbledb.IterOptions{LowerBound: ranges[0][0], UpperBound: ranges[0][1]})
		if err != nil {
			return err
		}
		defer func() {
			if closeErr := it.Close(); err == nil {
				err = closeErr
			}
		}()
		for _, bounds := range ranges {
			it.SetBounds(bounds[0], bounds[1])
			if err := d.resolvePointers(it, snap, visible, has, seen, accept, limit, &out); err != nil {
				return err
			}
			if limit > 0 && len(out) >= limit {
				return nil
			}
		}
		return nil
	})
	return out, err
}

// resolvePointers is resolveSpatial for the entries of one iterator. Items
// already in seen are skipped.
func (d *DB) resolvePointers(it *pebbledb.Iterator, snap pebbledb.Reader, td types.TableDescriptor, has func(token uint64) bool, seen map[string]struct{}, accept func(types.Item) bool, limit int, out *[]types.Item) error {
	for valid := it.First(); valid; valid = it.Next() {
		primaryPK, primarySK, err := storage.DecodeGSIPointer(bytes.Clone(it.Value()))
		if err != nil {
			return fmt.Errorf("decode pointer: %w", err)
		}
		if has != nil && !has(storage.TokenForPK(primaryPK)) {
			continue
		}
		dedupe := string(primaryPK) + "\x00" + string(primarySK)
		if _, ok := seen[dedupe]; ok {
			continue
		}
		raw, err := d.getFrom(snap, storage.KeyPrimary(td.Name, primaryPK, primarySK))
		if err == ErrNotFound {
			continue
		}
		if err != nil {
			return err
		}
		item, err := storage.DecodeItem(raw)
		if err != nil {
			return fmt.Errorf("decode item: %w", err)
		}
		if td.KeySchema.PK != "" && !storage.ItemPKMatches(item, td.KeySchema.PK, storage.AnyPKType, primaryPK) {
			continue
		}
		if !accept(item) || itemExpired(td, item, time.Now()) {
			continue
		}
		seen[dedupe] = struct{}{}
		*out = append(*out, item)
		if limit > 0 && len(*out) >= limit {
			return nil
		}
	}
	return it.Error()
}
