package storage

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"math/big"
	"strconv"

	"github.com/CefasDb/cefasdb/pkg/types"
)

// The rows of materialized views and global indexes derive from the rows of a base
// table, and are in the same store. They have keys of their own: those of tables say
// which shard a row belongs to, but a derived row belongs where its base row is.
//
//	cefas/t/<view>/d/<key>          → a derived row
//	cefas/t/<view>/a/<key>/<base>   → what one base row adds to a row with sums

const (
	segDerived = "/d/"
	segAddend  = "/a/"
)

// KeyDerived returns the storage key of a derived row.
func KeyDerived(table string, key []byte) []byte {
	return append([]byte(TableBase(table)+segDerived), key...)
}

// PrefixDerived returns the bounds of the storage keys of the rows of a derived table.
func PrefixDerived(table string) (lower, upper []byte) {
	p := []byte(TableBase(table) + segDerived)
	return p, prefixUpper(p)
}

// KeyAddend returns the storage key of what a base row adds to a derived row.
func KeyAddend(table string, key, base []byte) []byte {
	lower, _ := PrefixAddends(table, key)
	return append(lower, base...)
}

// PrefixAddends returns the bounds of what the base rows add to a derived row.
func PrefixAddends(table string, key []byte) (lower, upper []byte) {
	p := []byte(TableBase(table) + segAddend)
	p = append(binary.BigEndian.AppendUint32(p, uint32(len(key))), key...)
	return p, prefixUpper(p)
}

// PrefixAllAddends returns the bounds of what base rows add to any row of a derived table.
func PrefixAllAddends(table string) (lower, upper []byte) {
	p := []byte(TableBase(table) + segAddend)
	return p, prefixUpper(p)
}

// ParseAddend returns the key of the derived row and the base row of a storage key.
func ParseAddend(table string, storageKey []byte) (key, base []byte, err error) {
	rest := storageKey[min(len(storageKey), len(TableBase(table)+segAddend)):]
	if len(rest) >= 4 {
		if n := binary.BigEndian.Uint32(rest); uint64(len(rest)-4) >= uint64(n) {
			return rest[4 : 4+n], rest[4+n:], nil
		}
	}
	return nil, nil, fmt.Errorf("malformed key %q", storageKey)
}

// BaseRow names a row of a base table: it is the end of its storage key.
func BaseRow(pk, sk []byte) []byte { return append(pkHash8(pk), sk...) }

// KeyCatalogClock returns the key, in the store of the catalog, of a number that every
// change of a table, a view or a global index makes greater.
func KeyCatalogClock() []byte { return []byte(pInternal + "catalog-clock") }

// KeyDroppedTable returns the key, in the store of the catalog, that says that shards may
// still have rows of a dropped table. Its value is the clock of the catalog at the drop.
func KeyDroppedTable(name string) []byte { return []byte(pInternal + "dropped/" + name) }

// KeyCatalogKnown returns the key, in the store of a shard, of the clock that the catalog
// of a node must have reached before that node writes rows to the shard.
func KeyCatalogKnown() []byte { return []byte(pInternal + "catalog-known") }

// Format is what tells the nodes apart by what they write. One that does not give it runs an
// earlier version: it does not write the rows of views and global indexes together with those
// of their tables, and does not know ordered sort keys.
const Format = 2

// KeyUpgraded returns the key, in the store of the catalog, that says that every node runs
// a version that knows the sort keys of ordered tables (see types.KeySchema), and whose
// writes change views and global indexes.
func KeyUpgraded() []byte { return []byte(pInternal + "upgraded") }

// BasedOnKey is what a batch sets if it is right only while the store has some rows that
// the batch does not change. The value has the tokens of their partitions, 8 bytes each.
// Only who checks the batch reads it, not the store. It is no log data: with that, Pebble
// v1.1 cannot write a batch to a file if it is too large for the memtable.
var BasedOnKey = []byte(pInternal + "based-on")

// Derived is what a store has for a derived row.
type Derived struct {
	Generation uint64 // of the derived table
	Time       int64  // of the write, in Unix nanoseconds
	Base       []byte // see BaseRow; empty in a row with sums
	Row        []byte // the encoded item
}

// Encode returns the stored value.
func (d Derived) Encode() []byte {
	out := make([]byte, 0, 16+binary.MaxVarintLen32+len(d.Base)+len(d.Row))
	out = binary.BigEndian.AppendUint64(out, d.Generation)
	out = binary.BigEndian.AppendUint64(out, uint64(d.Time))
	out = appendUvarint(out, uint64(len(d.Base)))
	return append(append(out, d.Base...), d.Row...)
}

// DecodeDerived takes apart a stored value, which the result shares.
func DecodeDerived(value []byte) (d Derived, err error) {
	if len(value) < 16 {
		return d, fmt.Errorf("derived row of %d bytes", len(value))
	}
	d.Generation = binary.BigEndian.Uint64(value)
	d.Time = int64(binary.BigEndian.Uint64(value[8:]))
	d.Base, d.Row, err = readLenBytes(value[16:])
	return d, err
}

// Clone returns a copy that shares nothing with d.
func (d Derived) Clone() Derived {
	d.Base, d.Row = bytes.Clone(d.Base), bytes.Clone(d.Row)
	return d
}

// Token returns the token of the base row's partition.
func (d Derived) Token() uint64 {
	if len(d.Base) < 8 {
		return 0
	}
	return binary.BigEndian.Uint64(d.Base)
}

// ParseNumber reads a number of type N exactly.
func ParseNumber(s string) (*big.Rat, error) {
	if _, _, _, err := decimal(s); err != nil {
		return nil, err
	}
	n, ok := new(big.Rat).SetString(s)
	if !ok {
		return nil, fmt.Errorf("%w: %.40q", ErrNotNumber, s)
	}
	return n, nil
}

// AddNumbers returns a + b - c, where an absent number is zero. It is exact, unless one of
// them is no number, which counts as zero.
func AddNumbers(a, b, c types.AttributeValue) types.AttributeValue {
	short := func(v types.AttributeValue) (int64, bool) {
		if v.T != types.AttrN {
			return 0, true
		}
		return shortInteger(v.N)
	}
	x, ok1 := short(a)
	y, ok2 := short(b)
	z, ok3 := short(c)
	if ok1 && ok2 && ok3 {
		return types.AttributeValue{T: types.AttrN, N: strconv.FormatInt(x+y-z, 10)}
	}
	sum := new(big.Rat)
	for _, term := range []struct {
		v   types.AttributeValue
		add func(x, y *big.Rat) *big.Rat
	}{{a, sum.Add}, {b, sum.Add}, {c, sum.Sub}} {
		if term.v.T == types.AttrN {
			if n, err := ParseNumber(term.v.N); err == nil {
				term.add(sum, n)
			}
		}
	}
	digits, _ := sum.FloatPrec() // decimal numbers have an end
	return types.AttributeValue{T: types.AttrN, N: sum.FloatString(digits)}
}
