package pebble

import (
	"fmt"
	"strings"

	"github.com/CefasDb/cefasdb/internal/storage"
)

// TableNameSafe reports whether a table name keeps the table's keys apart
// from every other table's. Keys are cefas/t/<table>/..., so a '/' in a
// name places that table's keys inside the range of another table: rows
// of table "a/p" lie inside the primary range of table "a".
func TableNameSafe(name string) bool {
	return name != "" && !strings.ContainsAny(name, "/\x00")
}

// DeleteTableData deletes every key stored under the table: primary rows,
// GSI, LSI, spatial, TTL and text entries. DropTable calls it so that a
// table created later under the same name starts empty. The caller checks
// that no other table's keys share the range (see Catalog.Drop).
func (d *DB) DeleteTableData(table string) error {
	if !TableNameSafe(table) {
		return fmt.Errorf("table %q: the name contains '/', so its keys cannot be told apart from other tables'", table)
	}
	lower, upper := storage.PrefixTable(table)
	b := d.Batch()
	defer b.Close()
	if err := b.DeleteRange(lower, upper, nil); err != nil {
		return fmt.Errorf("delete table data: %w", err)
	}
	if err := d.CommitBatch(b); err != nil {
		return err
	}
	d.memoryDropTable(table)
	return nil
}

// TableHasData reports whether any key is stored under the table.
func (d *DB) TableHasData(table string) (bool, error) {
	lower, upper := storage.PrefixTable(table)
	it, err := d.Iter(lower, upper)
	if err != nil {
		return false, err
	}
	defer it.Close()
	found := it.First()
	return found, it.Error()
}

func (d *DB) memoryDropTable(table string) {
	d.memMu.Lock()
	defer d.memMu.Unlock()
	delete(d.memTables, table)
	delete(d.memLoaded, table)
}
