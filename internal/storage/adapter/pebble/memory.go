package pebble

import (
	"bytes"
	"fmt"
	"sort"
	"strings"

	"github.com/CefasDb/cefasdb/internal/storage"

	"github.com/CefasDb/cefasdb/pkg/types"
)

func normalizeStorageClass(class string) string {
	switch strings.ToLower(strings.TrimSpace(class)) {
	case "", types.StorageClassDisk:
		return types.StorageClassDisk
	case types.StorageClassMemory:
		return types.StorageClassMemory
	default:
		return class
	}
}

func isMemoryTable(td types.TableDescriptor) bool {
	return normalizeStorageClass(td.StorageClass) == types.StorageClassMemory
}

func validateDescriptorItem(td types.TableDescriptor, item types.Item) error {
	for _, def := range td.AttributeDefinitions {
		switch types.NormalizeAttributeType(def.Type) {
		case types.AttributeTypeVector:
			if def.VectorDimensions <= 0 {
				continue
			}
			av, ok := item[def.Name]
			if !ok {
				continue
			}
			if av.T != types.AttrVec {
				return fmt.Errorf("attribute %q: expected V<%d>, got type %d", def.Name, def.VectorDimensions, av.T)
			}
			if len(av.Vec) != def.VectorDimensions {
				return fmt.Errorf("attribute %q: vector dim %d != declared dim %d", def.Name, len(av.Vec), def.VectorDimensions)
			}
		case types.AttributeTypeCounter:
			av, ok := item[def.Name]
			if !ok {
				continue
			}
			if av.T != types.AttrN {
				return fmt.Errorf("%w: attribute %q stores as N, got type %d", storage.ErrInvalidCounterMutation, def.Name, av.T)
			}
		}
	}
	return nil
}

func validatePutItemCounters(td types.TableDescriptor, prior, item types.Item, allowCounterWrite bool) error {
	if allowCounterWrite {
		return nil
	}
	for _, def := range td.AttributeDefinitions {
		if !types.IsCounterAttributeType(def.Type) {
			continue
		}
		if _, ok := item[def.Name]; ok {
			return fmt.Errorf("%w: attribute %q", storage.ErrInvalidCounterMutation, def.Name)
		}
		if _, ok := prior[def.Name]; ok {
			return fmt.Errorf("%w: PutItem would overwrite existing counter attribute %q", storage.ErrInvalidCounterMutation, def.Name)
		}
	}
	return nil
}

func tableHasCounterDefinition(td types.TableDescriptor) bool {
	for _, def := range td.AttributeDefinitions {
		if types.IsCounterAttributeType(def.Type) {
			return true
		}
	}
	return false
}

func (d *DB) memoryHasTable(table string) bool {
	if !d.memQueue.has(table) {
		return false
	}
	rows := d.memoryRows(table)
	defer d.memMu.RUnlock()
	return rows != nil
}

func (d *DB) memoryGet(table string, key []byte) ([]byte, bool) {
	if !d.memQueue.has(table) {
		return nil, false
	}
	v, ok := d.memoryRows(table)[string(key)]
	defer d.memMu.RUnlock()
	if !ok {
		return nil, false
	}
	return append([]byte(nil), v...), true
}

func (d *DB) memoryScan(table string, lower, upper []byte, limit int) ([]types.Item, error) {
	d.memMu.RLock()
	m := d.memTables[table]
	if m == nil {
		d.memMu.RUnlock()
		return nil, nil
	}
	keys := make([]string, 0, len(m))
	for k := range m {
		kb := []byte(k)
		if bytes.Compare(kb, lower) >= 0 && (upper == nil || bytes.Compare(kb, upper) < 0) {
			keys = append(keys, k)
		}
	}
	sort.Strings(keys)
	raw := make([][]byte, 0, len(keys))
	for _, k := range keys {
		raw = append(raw, append([]byte(nil), m[k]...))
		if limit > 0 && len(raw) >= limit {
			break
		}
	}
	d.memMu.RUnlock()

	out := make([]types.Item, 0, len(raw))
	for i, v := range raw {
		item, err := storage.DecodeItem(v)
		if err != nil {
			return nil, fmt.Errorf("decode memory item %d: %w", i, err)
		}
		out = append(out, item)
	}
	return out, nil
}

// memoryScanWith is the streaming counterpart of memoryScan used by
// ScanTableWith. Snapshots the key set under the read lock so the
// visit callback can run without holding it (visit may be slow:
// filter evaluation, network sends, decoding upstream).
func (d *DB) memoryScanWith(table string, lower, upper []byte, visit func(types.Item) bool) error {
	d.memMu.RLock()
	m := d.memTables[table]
	if m == nil {
		d.memMu.RUnlock()
		return nil
	}
	keys := make([]string, 0, len(m))
	values := make([][]byte, 0, len(m))
	for k, v := range m {
		kb := []byte(k)
		if bytes.Compare(kb, lower) >= 0 && (upper == nil || bytes.Compare(kb, upper) < 0) {
			keys = append(keys, k)
			values = append(values, append([]byte(nil), v...))
		}
	}
	d.memMu.RUnlock()

	order := make([]int, len(keys))
	for i := range order {
		order[i] = i
	}
	sort.Slice(order, func(i, j int) bool { return keys[order[i]] < keys[order[j]] })

	for _, idx := range order {
		item, err := storage.DecodeItem(values[idx])
		if err != nil {
			return fmt.Errorf("decode memory item %q: %w", keys[idx], err)
		}
		if !visit(item) {
			return nil
		}
	}
	return nil
}

func (d *DB) MemoryTableFootprint(table string) int64 {
	rows := d.memoryRows(table)
	defer d.memMu.RUnlock()
	var total int64
	for k, v := range rows {
		total += int64(len(k) + len(v))
	}
	return total
}
