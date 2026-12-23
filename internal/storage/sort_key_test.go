package storage

import (
	"bytes"
	"errors"
	"fmt"
	"math/rand/v2"
	"testing"

	"github.com/CefasDb/cefasdb/pkg/types"
)

// sortKeys has some sort keys, each line greater than the one before. The values of a line
// are equal. Those of a string and a binary value with the same bytes are alike in the key of
// a row.
var sortKeys = [][]types.AttributeValue{
	{num("-1e1024")}, {num("-12"), num("-12.0")}, {num("-2")}, {num("0"), num("-0"), num("0.0")}, {num("1e-1024")}, {num("0.5"), num(".5")},
	{num("2")}, {num("9")}, {num("10"), num("1e1")}, {num("9007199254740993")}, {num("9007199254740994")}, {num("1e1024")},
	{str(""), bin("")}, {str("\x00"), bin("\x00")}, {str("\x00\x00")}, {str("\x01")}, {str("\x02\xff")}, {str("\x03")}, {str("\x03\x00")}, {str("\x03\xff"), bin("\x03\xff")},
	{str("\x04"), bin("\x04")}, {str("\x10")}, {str("10")}, {str("9")}, {str("a"), bin("a")}, {str("a\x00")}, {str("a\x00\x00")}, {str("ab")}, {str("a\xff")}, {str("\xff"), bin("\xff")}, {str("\xff\xff")},
}

var (
	oldKeys = types.KeySchema{PK: "id", SK: "at"}
	newKeys = types.KeySchema{PK: "id", SK: "at", Ordered: true}
)

func TestSortKeys(t *testing.T) {
	encode := func(ks types.KeySchema, v types.AttributeValue) []byte {
		t.Helper()
		key, err := SortKey(ks, v)
		if err != nil {
			t.Fatalf("%v: %v", v, err)
		}
		return key
	}
	for i, line := range sortKeys {
		for j, other := range sortKeys {
			for _, a := range line {
				for _, b := range other {
					if got := bytes.Compare(encode(newKeys, a), encode(newKeys, b)); got != compareInts(i, j) {
						t.Errorf("%v and %v compare as %d, want %d", a, b, got, compareInts(i, j))
					}
				}
			}
		}
		for _, v := range line {
			raw, err := AttrCanonicalBytes(v)
			if err != nil {
				t.Fatal(err)
			}
			if got := encode(oldKeys, v); !bytes.Equal(got, raw) {
				t.Errorf("the key of %v in a table of an earlier version is %x, want %x", v, got, raw)
			}
			// An earlier version finds these rows in a new table too.
			if got := encode(newKeys, v); v.T != types.AttrN && len(raw) > 0 && raw[0] > 3 && !bytes.Equal(got, raw) {
				t.Errorf("the key of %v is %x, want %x", v, got, raw)
			}
			if got, err := IndexSortKey(oldKeys, v); !bytes.Equal(got, raw) || err != nil {
				t.Errorf("the key of %v in an index of an earlier version is %x, %v, want %x", v, got, err, raw)
			}
			if got, err := IndexSortKey(newKeys, v); !bytes.Equal(got, orderedBytes(t, v)) || err != nil {
				t.Errorf("the key of %v in an index is %x, %v, want %x", v, got, err, orderedBytes(t, v))
			}
		}
	}
	for _, f := range []func(types.KeySchema, types.AttributeValue) ([]byte, error){SortKey, IndexSortKey} {
		for _, ks := range []types.KeySchema{oldKeys, newKeys} {
			if key, err := f(ks, types.AttributeValue{T: types.AttrBOOL}); !errors.Is(err, types.ErrInvalidKeyType) {
				t.Errorf("a boolean has the key %x, %v", key, err)
			}
		}
		if key, err := f(newKeys, num("ten")); !errors.Is(err, ErrNotNumber) {
			t.Errorf("%q has the key %x, %v", "ten", key, err)
		}
	}
}

// randomRange returns a range with ends among the sort keys, or none.
func randomRange(rng *rand.Rand) (r KeyRange) {
	for _, bound := range []*types.AttributeValue{&r.Low, &r.High} {
		if rng.IntN(4) > 0 {
			line := sortKeys[rng.IntN(len(sortKeys))]
			*bound = line[rng.IntN(len(line))]
		}
	}
	r.ExcludeLow, r.IncludeHigh = rng.IntN(2) == 0, rng.IntN(2) == 0
	return r
}

// rawHas is Has for the bytes of sort keys in a table of an earlier version.
func (r KeyRange) rawHas(t *testing.T, v types.AttributeValue) bool {
	t.Helper()
	compare := func(bound types.AttributeValue) int {
		a, errA := AttrCanonicalBytes(v)
		b, errB := AttrCanonicalBytes(bound)
		if errA != nil || errB != nil {
			t.Fatal(errA, errB)
		}
		return bytes.Compare(a, b)
	}
	if r.Low.T != types.AttrNull {
		if order := compare(r.Low); order < 0 || order == 0 && r.ExcludeLow {
			return false
		}
	}
	if r.High.T != types.AttrNull {
		if order := compare(r.High); order > 0 || order == 0 && !r.IncludeHigh {
			return false
		}
	}
	return true
}

// alike makes binary values strings, which have the same keys in a row.
func alike(v types.AttributeValue) types.AttributeValue {
	if v.T == types.AttrB {
		return str(string(v.B))
	}
	return v
}

// TestKeyRanges puts entries with every sort key in several partitions, and compares those
// between the bounds of random ranges with those whose sort key is in the range.
func TestKeyRanges(t *testing.T) {
	type entry struct {
		pk, sk types.AttributeValue
		id     int
		row    []byte // the key of a row with this sort key
		lsi    []byte // and those of the entries of a row with this value
		gsi    []byte
	}
	rng := rand.New(rand.NewPCG(7, 8))
	for _, ks := range []types.KeySchema{oldKeys, newKeys} {
		var all []entry
		for id := range 6 {
			for _, pk := range []types.AttributeValue{str("p"), str("q")} {
				for _, line := range sortKeys {
					for _, sk := range line {
						e := entry{pk: pk, sk: sk, id: id}
						raw, _ := AttrCanonicalBytes(pk)
						own := mustKey(t, SortKey, ks, num(fmt.Sprint(id*7))) // of the row that an index entry is of
						e.row = KeyPrimary("t", raw, mustKey(t, SortKey, ks, sk))
						e.lsi = KeyLSI("t", "i", raw, mustKey(t, IndexSortKey, ks, sk), own)
						e.gsi = KeyGSI("t", "i", raw, mustKey(t, IndexSortKey, ks, sk), []byte(fmt.Sprint("row ", id)), own)
						all = append(all, e)
					}
				}
			}
		}
		found, behind := 0, 0
		for range 1500 {
			r, pk := randomRange(rng), []types.AttributeValue{str("p"), str("q")}[rng.IntN(2)]
			raw, _ := AttrCanonicalBytes(pk)
			between := func(key, lower, upper []byte) bool {
				return bytes.Compare(key, lower) >= 0 && bytes.Compare(key, upper) < 0
			}
			lower, upper, err := RangePrimary("t", ks, raw, r)
			lsiLower, lsiUpper, lsiErr := RangeLSI("t", "i", ks, raw, r)
			gsiLower, gsiUpper, has, gsiErr := RangeGSI("t", "i", ks, raw, r)
			if err != nil || lsiErr != nil || gsiErr != nil {
				t.Fatal(r, err, lsiErr, gsiErr)
			}
			if (has == nil) != ks.Ordered {
				t.Fatalf("ordered: %v, but has is nil: %v", ks.Ordered, has == nil)
			}
			for _, e := range all {
				mine := e.pk.S == pk.S
				row, index := r.rawHas(t, e.sk), r.rawHas(t, e.sk)
				if ks.Ordered {
					row, index = KeyRange{Low: alike(r.Low), High: alike(r.High), ExcludeLow: r.ExcludeLow, IncludeHigh: r.IncludeHigh}.Has(alike(e.sk)), r.Has(e.sk)
				}
				if got := between(e.row, lower, upper); got != (mine && row) {
					t.Fatalf("ordered %v: the row %v %v is in %v of %v: %v", ks.Ordered, e.pk, e.sk, r, pk, got)
				}
				got := between(e.gsi, gsiLower, gsiUpper) && (has == nil || has(e.gsi))
				if got {
					found++
				}
				if want := mine && index; got != want {
					// The hash after a sort key can put it behind a bound that it begins.
					if short, _ := AttrCanonicalBytes(e.sk); !ks.Ordered && want {
						if high, _ := AttrCanonicalBytes(r.High); len(short) < len(high) && bytes.HasPrefix(high, short) {
							behind++
							continue
						}
					}
					t.Fatalf("ordered %v: the GSI entry %v %v is in %v of %v: %v", ks.Ordered, e.pk, e.sk, r, pk, got)
				}
				if got := between(e.lsi, lsiLower, lsiUpper); ks.Ordered && got != (mine && index) {
					t.Fatalf("the LSI entry %v %v is in %v of %v: %v", e.pk, e.sk, r, pk, got)
				}
			}
		}
		if found < 10_000 || (behind > 0) == ks.Ordered {
			t.Errorf("ordered %v: %d entries found, %d not found behind their bound", ks.Ordered, found, behind)
		}
	}
}

func mustKey(t *testing.T, encode func(types.KeySchema, types.AttributeValue) ([]byte, error), ks types.KeySchema, v types.AttributeValue) []byte {
	t.Helper()
	key, err := encode(ks, v)
	if err != nil {
		t.Fatalf("%v: %v", v, err)
	}
	return key
}

// TestIndexKeysTellRowsApart checks that no two rows have one LSI entry, as those with the
// numbers 1 and 23, and 12 and 3, once had.
func TestIndexKeysTellRowsApart(t *testing.T) {
	keys := map[string]string{}
	for i, value := range sortKeys {
		for j, sk := range sortKeys {
			key := KeyLSI("t", "i", []byte("p"), mustKey(t, IndexSortKey, newKeys, value[0]), mustKey(t, SortKey, newKeys, sk[0]))
			row := fmt.Sprintf("%d %d", i, j)
			if other, ok := keys[string(key)]; ok {
				t.Errorf("%v %v has the entry of the row %s", value[0], sk[0], other)
			}
			keys[string(key)] = row
		}
	}
	// The entries of a value sort by the key of the row.
	var last []byte
	for _, sk := range sortKeys {
		key := KeyLSI("t", "i", []byte("p"), mustKey(t, IndexSortKey, newKeys, num("1")), mustKey(t, SortKey, newKeys, sk[0]))
		if bytes.Compare(key, last) <= 0 {
			t.Errorf("the entry of the row %v is not after the one before", sk[0])
		}
		last = key
	}
}

func TestKeyRangeErrors(t *testing.T) {
	for _, r := range []KeyRange{{Low: num("one")}, {High: num("")}, {Low: num("1"), High: num("1e9999")}} {
		_, _, err := RangePrimary("t", newKeys, []byte("p"), r)
		_, _, lsiErr := RangeLSI("t", "i", newKeys, []byte("p"), r)
		_, _, _, gsiErr := RangeGSI("t", "i", newKeys, []byte("p"), r)
		for _, err := range []error{err, lsiErr, gsiErr} {
			if !errors.Is(err, ErrNotNumber) {
				t.Errorf("%v: %v", r, err)
			}
		}
		if r.Has(num("1")) {
			t.Errorf("1 is in %v", r)
		}
	}
	list := KeyRange{Low: types.AttributeValue{T: types.AttrL}}
	for _, ks := range []types.KeySchema{oldKeys, newKeys} {
		if _, _, err := RangePrimary("t", ks, []byte("p"), list); !errors.Is(err, types.ErrInvalidKeyType) {
			t.Errorf("a list as a bound: %v", err)
		}
	}
	if (KeyRange{}).Bounded() || !(KeyRange{Low: num("1")}).Bounded() || !(KeyRange{High: str("")}).Bounded() {
		t.Error("Bounded is wrong")
	}
	for _, line := range sortKeys {
		if !(KeyRange{}).Has(line[0]) {
			t.Errorf("%v is not in a range without ends", line[0])
		}
	}
}
