package storage

import (
	"bytes"

	"github.com/CefasDb/cefasdb/pkg/types"
)

// The rows of a partition sort by the bytes of their sort keys, and so do the entries of a
// secondary index. In an ordered table (see types.KeySchema) these bytes sort like the
// values, and the entry of one value cannot look like that of another. The bytes of a
// number were its text before, where 10 comes before 9, and those of an index entry had no
// end.

// firstOther begins the sort keys of rows that are not numbers, if they need it: numbers
// begin with a lower byte.
const firstOther = orderedPositive - orderedNegative + 1

// SortKey returns the bytes of a sort key in the key of a row. Numbers come first. Strings
// and binary values keep their own bytes, which earlier versions read too, unless these
// could be a number.
func SortKey(ks types.KeySchema, v types.AttributeValue) ([]byte, error) {
	if ks.Ordered && v.T == types.AttrN {
		key, err := AppendOrdered(nil, v)
		if err != nil {
			return nil, err
		}
		key[0] -= orderedNegative
		return key, nil
	}
	raw, err := AttrCanonicalBytes(v)
	if err == nil && ks.Ordered && (len(raw) == 0 || raw[0] <= firstOther) {
		raw = append([]byte{firstOther}, raw...)
	}
	return raw, err
}

// IndexSortKey returns the bytes of a sort key in an entry of a GSI or an LSI of a table.
func IndexSortKey(ks types.KeySchema, v types.AttributeValue) ([]byte, error) {
	if ks.Ordered {
		return AppendOrdered(nil, v)
	}
	return AttrCanonicalBytes(v)
}

// KeyRange is the part of a partition a read visits, and in which order.
type KeyRange struct {
	// Low and High, unless their type is AttrNull, are the ends of the sort keys. Low is
	// one of them and High is not, unless the next two fields say so. In an ordered table
	// a bound leaves out the values of other types.
	Low, High               types.AttributeValue
	ExcludeLow, IncludeHigh bool
	// Desc visits from the last sort key to the first.
	Desc bool
	// After, in a read of a GSI partition, leaves out what comes before a key that an
	// earlier visit got, and this key.
	After []byte
	// Limit, if not 0, is about how many rows the reader takes. A read of several shards
	// gets few more from them.
	Limit int
	// Whole, in a read of a GSI partition, asks for rows with all their attributes, also
	// those that the index does not have. That costs one Get for each.
	Whole bool
}

// Bounded reports whether the range has an end.
func (r KeyRange) Bounded() bool { return r.Low.T != types.AttrNull || r.High.T != types.AttrNull }

// Has reports whether a value is in the range.
func (r KeyRange) Has(v types.AttributeValue) bool {
	if r.Low.T != types.AttrNull {
		order, err := CompareOrdered(v, r.Low)
		if err != nil || v.T != r.Low.T || order < 0 || order == 0 && r.ExcludeLow {
			return false
		}
	}
	if r.High.T != types.AttrNull {
		order, err := CompareOrdered(v, r.High)
		if err != nil || v.T != r.High.T || order > 0 || order == 0 && !r.IncludeHigh {
			return false
		}
	}
	return true
}

// SortKeys returns the ends of the range in the bytes of SortKey: the first one is in the
// range, the second is not. nil is no end.
func (r KeyRange) SortKeys(ks types.KeySchema) (low, high []byte, err error) {
	return r.ends(func(v types.AttributeValue) ([]byte, error) { return SortKey(ks, v) },
		func(key []byte) []byte { return append(key, 0) },
		func(t types.AttrType) (first, end []byte) {
			switch {
			case !ks.Ordered:
				return nil, nil
			case t == types.AttrN:
				return nil, []byte{firstOther}
			}
			return []byte{firstOther}, nil
		})
}

// IndexSortKeys is SortKeys for the bytes of IndexSortKey.
func (r KeyRange) IndexSortKeys(ks types.KeySchema) (low, high []byte, err error) {
	if ks.Ordered {
		return r.OrderedKeys()
	}
	return r.SortKeys(ks)
}

// OrderedKeys is SortKeys for ordered bytes that others follow.
func (r KeyRange) OrderedKeys() (low, high []byte, err error) {
	return r.ends(func(v types.AttributeValue) ([]byte, error) { return AppendOrdered(nil, v) }, prefixUpper,
		func(t types.AttrType) (first, end []byte) {
			switch t {
			case types.AttrN:
				return []byte{orderedNegative}, []byte{orderedString}
			case types.AttrS:
				return []byte{orderedString}, []byte{orderedBinary}
			}
			return []byte{orderedBinary}, []byte{orderedBinary + 1}
		})
}

// ends does the work of SortKeys. past returns what comes after the keys of a value, and
// ofType the ends of those of a type.
func (r KeyRange) ends(encode func(types.AttributeValue) ([]byte, error), past func([]byte) []byte, ofType func(types.AttrType) (first, end []byte)) (low, high []byte, err error) {
	for _, bound := range []struct {
		v          types.AttributeValue
		high, past bool
	}{{r.Low, false, r.ExcludeLow}, {r.High, true, r.IncludeHigh}} {
		if bound.v.T == types.AttrNull {
			continue
		}
		at, err := encode(bound.v)
		if err != nil {
			return nil, nil, err
		}
		if bound.past {
			at = past(at)
		}
		from, to := ofType(bound.v.T)
		if bound.high {
			to = append([]byte{}, at...) // not nil if the value is empty
		} else {
			from = at
		}
		if bytes.Compare(from, low) > 0 {
			low = from
		}
		if to != nil && (high == nil || bytes.Compare(to, high) < 0) {
			high = to
		}
	}
	return low, high, nil
}

// within returns the bounds of the keys that have bytes between two ends after a prefix.
func within(prefix, low, high []byte) (lower, upper []byte) {
	after := func(end []byte) []byte { return append(prefix[:len(prefix):len(prefix)], end...) }
	if high == nil {
		return after(low), prefixUpper(prefix)
	}
	return after(low), after(high)
}

// RangePrimary returns the bounds of the keys of the rows in a range of a partition.
func RangePrimary(table string, ks types.KeySchema, pk []byte, r KeyRange) (lower, upper []byte, err error) {
	low, high, err := r.SortKeys(ks)
	if err != nil {
		return nil, nil, err
	}
	prefix, _ := PrefixPrimaryByPK(table, pk)
	lower, upper = within(prefix, low, high)
	return lower, upper, nil
}

// RangeLSI returns the bounds of the keys of the entries in a range of an LSI partition.
// Those of a table that is not ordered are only close to what the range should have.
func RangeLSI(table, idxName string, ks types.KeySchema, pk []byte, r KeyRange) (lower, upper []byte, err error) {
	low, high, err := r.IndexSortKeys(ks)
	if err != nil {
		return nil, nil, err
	}
	prefix, _ := PrefixLSIByPK(table, idxName, pk)
	lower, upper = within(prefix, low, high)
	return lower, upper, nil
}

// RangeGSI returns the bounds of the keys of the entries in a range of a GSI partition. If
// the table is not ordered, others are among them: has tells them apart. Otherwise it is
// nil.
func RangeGSI(table, idxName string, ks types.KeySchema, gsiPK []byte, r KeyRange) (lower, upper []byte, has func(key []byte) bool, err error) {
	low, high, err := r.IndexSortKeys(ks)
	if err != nil {
		return nil, nil, nil, err
	}
	prefix, _ := PrefixGSIByPK(table, idxName, gsiPK)
	lower, upper = within(prefix, low, high)
	if ks.Ordered {
		return lower, upper, nil, nil
	}
	// The sort key has no end: a hash follows it. After a sort key v, the hash is above the
	// bound v 0x00 of a range that has v, so the entries that begin with v are read to the
	// end. Those whose sort key is only the beginning of v can still be behind it. To find
	// them would take a read of the whole partition (see types.KeySchema).
	if n := len(high) - 1; n >= 0 && (high[n] == 0x00 || high[n] == 0xff) {
		upper = prefixUpper(append(prefix[:len(prefix):len(prefix)], high[:n]...))
	}
	return lower, upper, func(key []byte) bool {
		sk := key[len(prefix) : len(key)-8]
		return bytes.Compare(sk, low) >= 0 && (high == nil || bytes.Compare(sk, high) < 0)
	}, nil
}
