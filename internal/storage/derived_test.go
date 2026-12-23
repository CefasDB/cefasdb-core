package storage

import (
	"bytes"
	"math/big"
	"math/rand/v2"
	"reflect"
	"testing"

	"github.com/CefasDb/cefasdb/pkg/types"
)

func TestDerivedRowsRoundTrip(t *testing.T) {
	for _, row := range []Derived{
		{},
		{Generation: 1, Time: -5, Row: []byte("row")},
		{Generation: 1 << 63, Time: 1 << 62, Base: BaseRow([]byte("pk"), []byte("sk")), Row: bytes.Repeat([]byte{0, 0xff}, 500)},
		{Base: BaseRow([]byte("pk"), bytes.Repeat([]byte("s"), 300))},
	} {
		value := row.Encode()
		got, err := DecodeDerived(value)
		if err != nil || got.Generation != row.Generation || got.Time != row.Time || !bytes.Equal(got.Base, row.Base) || !bytes.Equal(got.Row, row.Row) {
			t.Errorf("%v came back as %v, %v", row, got, err)
		}
		copied := got.Clone()
		for i := range value {
			value[i]++
		}
		if !bytes.Equal(copied.Base, row.Base) || !bytes.Equal(copied.Row, row.Row) {
			t.Errorf("the clone of %v changes with the original", row)
		}
		if len(row.Base) > 0 && got.Token() == 0 {
			t.Errorf("%v has no token", row)
		}
	}
	if got, want := (Derived{Base: BaseRow([]byte("pk"), []byte("sk"))}).Token(), TokenForPK([]byte("pk")); got != want {
		t.Errorf("the token of a derived row is %d, that of its base row %d", got, want)
	}
	whole := Derived{Base: []byte("base row"), Row: []byte("row")}.Encode()
	for n := range len(whole) - len("row") {
		if row, err := DecodeDerived(whole[:n]); err == nil {
			t.Errorf("the first %d bytes of a row read as %v", n, row)
		}
	}
}

func TestDerivedKeys(t *testing.T) {
	keys := [][]byte{nil, {0}, {0, 0}, []byte("a"), []byte("ab"), []byte("a/b"), {0xff}, {0xff, 0xff}, bytes.Repeat([]byte("k"), 300)}
	bases := [][]byte{BaseRow([]byte("x"), nil), BaseRow([]byte("x"), []byte("y")), BaseRow(nil, []byte{0xff})}
	within := func(key, lower, upper []byte) bool {
		return bytes.Compare(key, lower) >= 0 && bytes.Compare(key, upper) < 0
	}
	for _, key := range keys {
		row := KeyDerived("v", key)
		lower, upper := PrefixDerived("v")
		if !within(row, lower, upper) || !bytes.Equal(row[len(lower):], key) {
			t.Errorf("the row %q has the storage key %q", key, row)
		}
		all, allEnd := PrefixAllAddends("v")
		lower, upper = PrefixAddends("v", key)
		for _, base := range bases {
			addend := KeyAddend("v", key, base)
			if gotKey, gotBase, err := ParseAddend("v", addend); err != nil || !bytes.Equal(gotKey, key) || !bytes.Equal(gotBase, base) {
				t.Errorf("%q and %q came back as %q and %q, %v", key, base, gotKey, gotBase, err)
			}
			if !within(addend, all, allEnd) {
				t.Errorf("PrefixAllAddends leaves out %q", addend)
			}
			for _, other := range keys {
				if got := within(KeyAddend("v", other, base), lower, upper); got != bytes.Equal(other, key) {
					t.Errorf("the addends of %q have one of %q: %v", key, other, got)
				}
			}
			for _, k := range [][]byte{row, addend} {
				if token, isRow := PrimaryTokenFromKey(k); isRow {
					t.Errorf("%q looks like a row of a table, with the token %d", k, token)
				}
				if first, last := PrefixTable("v"); !within(k, first, last) {
					t.Errorf("%q is not of the table", k)
				}
			}
		}
	}
	for _, bad := range [][]byte{nil, []byte("x"), KeyAddend("v", nil, nil)[:len(KeyAddend("v", nil, nil))-1], KeyAddend("v", []byte("key"), nil)[:len(KeyAddend("v", []byte("key"), nil))-1]} {
		if key, base, err := ParseAddend("v", bad); err == nil {
			t.Errorf("%q reads as %q and %q", bad, key, base)
		}
	}
}

func TestAddNumbers(t *testing.T) {
	none := types.AttributeValue{}
	for _, c := range []struct {
		a, b, c types.AttributeValue
		want    string
	}{
		{none, none, none, "0"},
		{num("1"), none, none, "1"},
		{none, num("0.1"), num("-0.2"), "0.3"},
		{num("0.1"), num("0.2"), num("0.3"), "0"},
		{num("9007199254740992"), num("1"), none, "9007199254740993"},
		{num("1e30"), num("1e-10"), none, "1000000000000000000000000000000.0000000001"},
		{num("1000000000000000000000000000000.0000000001"), none, num("1e30"), "0.0000000001"},
		{num("5"), num("7"), num("12.50"), "-0.5"},
		{num("5"), num("no number"), types.AttributeValue{T: types.AttrS, S: "7"}, "5"},
		{num("1e999999999"), num("2"), none, "2"},
	} {
		if got := AddNumbers(c.a, c.b, c.c); !reflect.DeepEqual(got, num(c.want)) {
			t.Errorf("%v + %v - %v = %v, want %s", c.a, c.b, c.c, got, c.want)
		}
	}

	// Integers of any length, however they are written.
	rng := rand.New(rand.NewPCG(1, 1))
	integer := func() string {
		out := []string{"", "", "-", "+"}[rng.IntN(4)]
		if rng.IntN(4) == 0 {
			out += "00"
		}
		for range 1 + rng.IntN(20) {
			out += string(rune([]int{'9', '0', '0' + rng.IntN(10)}[rng.IntN(3)]))
		}
		return out
	}
	value := func(s string) *big.Int {
		n, ok := new(big.Int).SetString(s, 10)
		if !ok {
			t.Fatal(s)
		}
		return n
	}
	for range 20000 {
		a, b, c := integer(), integer(), integer()
		want := value(a)
		want.Add(want, value(b)).Sub(want, value(c))
		if got := AddNumbers(num(a), num(b), num(c)); got.T != types.AttrN || got.N != want.String() {
			t.Fatalf("%s + %s - %s = %v, want %s", a, b, c, got, want)
		}
	}
}

func BenchmarkAddNumbers(b *testing.B) {
	for _, n := range []string{"12", "0.5"} {
		b.Run(n, func(b *testing.B) {
			b.ReportAllocs()
			for b.Loop() {
				AddNumbers(num("7"), num(n), types.AttributeValue{})
			}
		})
	}
}
