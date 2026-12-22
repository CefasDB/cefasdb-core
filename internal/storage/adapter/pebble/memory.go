package pebble

import (
	"fmt"
	"slices"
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

// memoryVisit is visitRowsCtx over the in-memory copy of a table. Stored
// rows are replaced, never modified, so they can be visited without a copy
// and without holding the lock.
func (d *DB) memoryVisit(table string, lower, upper []byte, desc bool, visit RowVisitor) error {
	type entry struct {
		key string
		row []byte
	}
	var rows []entry
	low, high := string(lower), string(upper)
	d.memMu.RLock()
	for k, v := range d.memTables[table] {
		if k >= low && (upper == nil || k < high) {
			rows = append(rows, entry{k, v})
		}
	}
	d.memMu.RUnlock()

	slices.SortFunc(rows, func(a, b entry) int {
		if desc {
			a, b = b, a
		}
		return strings.Compare(a.key, b.key)
	})
	for _, r := range rows {
		if more, err := visit([]byte(r.key), r.row); err != nil || !more {
			return err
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
