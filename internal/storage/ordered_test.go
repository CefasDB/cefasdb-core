package storage

import (
	"bytes"
	"errors"
	"fmt"
	"math/big"
	"math/rand/v2"
	"slices"
	"strings"
	"testing"

	"github.com/CefasDb/cefasdb/pkg/types"
)

func num(s string) types.AttributeValue { return types.AttributeValue{T: types.AttrN, N: s} }
func str(s string) types.AttributeValue { return types.AttributeValue{T: types.AttrS, S: s} }
func bin(s string) types.AttributeValue { return types.AttributeValue{T: types.AttrB, B: []byte(s)} }

func orderedBytes(t *testing.T, v types.AttributeValue) []byte {
	t.Helper()
	b, err := AppendOrdered(nil, v)
	if err != nil {
		t.Fatalf("%v: %v", v, err)
	}
	return b
}

// checkOrder checks what the ordered bytes of two values promise.
func checkOrder(t *testing.T, a, b types.AttributeValue, want int) {
	t.Helper()
	x, y := orderedBytes(t, a), orderedBytes(t, b)
	if got := bytes.Compare(x, y); got != want {
		t.Fatalf("%v and %v: the bytes compare as %d, want %d", a, b, got, want)
	}
	if got, err := CompareOrdered(a, b); got != want || err != nil {
		t.Fatalf("CompareOrdered(%v, %v) = %d, %v, want %d", a, b, got, err, want)
	}
	if want != 0 && (bytes.HasPrefix(x, y) || bytes.HasPrefix(y, x)) {
		t.Fatalf("the bytes of one of %v and %v begin those of the other", a, b)
	}
}

func TestOrderedBytes(t *testing.T) {
	// Each line is greater than the one before. Its values are equal.
	lines := [][]types.AttributeValue{
		{num("-1e1024")}, {num("-1000"), num("-1e3"), num("-1000.0")}, {num("-999.5")}, {num("-12.34"), num("-0012.340")},
		{num("-12.3")}, {num("-12")}, {num("-2")}, {num("-1.5")}, {num("-0.05"), num("-5E-2"), num("-.05")}, {num("-0.0123")}, {num("-0.012")},
		{num("0"), num("-0"), num("+0.000"), num("0e99"), num("00")},
		{num("1e-1024")}, {num("0.009")}, {num("0.05"), num(".05"), num("5e-2")}, {num("0.1")}, {num("1"), num("1."), num("+1"), num("0.1e1"), num("10e-1")},
		{num("1.01")}, {num("1.1")}, {num("2")}, {num("9")}, {num("10"), num("1e1"), num("1E+1")}, {num("12")}, {num("12.3")}, {num("99.999")}, {num("100")},
		{num("9007199254740993")}, {num("9007199254740994")}, {num("1e1024")},
		{str("")}, {str("\x00")}, {str("\x00\x00")}, {str("\x00\x01")}, {str("\x00\xff")}, {str("\x01")}, {str("a")}, {str("a\x00")}, {str("a\x00b")}, {str("a\x01")}, {str("ab")}, {str("b")}, {str("\xff")}, {str("\xff\xff")},
		{bin("")}, {bin("\x00")}, {bin("\x00\xff")}, {bin("\x01")}, {bin("\xff")},
	}
	for i, line := range lines {
		for j, other := range lines {
			for _, a := range line {
				for _, b := range other {
					checkOrder(t, a, b, compareInts(i, j))
				}
			}
		}
	}

	rng := rand.New(rand.NewPCG(1, 2))
	number := func() (types.AttributeValue, *big.Rat) {
		text := fmt.Sprintf("%d.%03de%d", rng.IntN(40)-20, rng.IntN(1000), rng.IntN(7)-3)
		n, err := ParseNumber(text)
		if err != nil {
			t.Fatal(err)
		}
		return num(text), n
	}
	text := func() types.AttributeValue {
		b := make([]byte, rng.IntN(5))
		for i := range b {
			b[i] = []byte{0, 1, 'a', 0xfe, 0xff}[rng.IntN(5)]
		}
		return str(string(b))
	}
	for range 20_000 {
		a, x := number()
		b, y := number()
		checkOrder(t, a, b, x.Cmp(y))
		c, d := text(), text()
		checkOrder(t, c, d, strings.Compare(c.S, d.S))
		// Several values in a row sort by the first one, then by the next.
		want := strings.Compare(c.S, d.S)
		if want == 0 {
			want = x.Cmp(y)
		}
		if got := bytes.Compare(append(orderedBytes(t, c), orderedBytes(t, a)...), append(orderedBytes(t, d), orderedBytes(t, b)...)); got != want {
			t.Fatalf("(%v, %v) and (%v, %v) compare as %d, want %d", c, a, d, b, got, want)
		}
	}
}

func compareInts(a, b int) int {
	switch {
	case a < b:
		return -1
	case a > b:
		return 1
	}
	return 0
}

func TestNotNumbers(t *testing.T) {
	for _, s := range []string{
		"", "-", "+", ".", "e5", "abc", "1x", " 1", "1 ", "--1", "1.2.3", "1e", "1e1.5", "1/2", "0x10", "1_000", "NaN", "Inf", "-inf",
		"1e1025", "1e-1025", "1e999999999", "1e99999999999999999999", strings.Repeat("9", 1025), "١",
	} {
		v := types.AttributeValue{T: types.AttrN, N: s}
		if b, err := AppendOrdered(nil, v); !errors.Is(err, ErrNotNumber) {
			t.Errorf("the ordered bytes of %.20q are %x, %v", s, b, err)
		}
		if n, err := ParseNumber(s); !errors.Is(err, ErrNotNumber) {
			t.Errorf("ParseNumber(%.20q) = %v, %v", s, n, err)
		}
	}
	for _, v := range []types.AttributeValue{{}, {T: types.AttrBOOL}, {T: types.AttrM}} {
		if b, err := AppendOrdered(nil, v); !errors.Is(err, types.ErrInvalidKeyType) {
			t.Errorf("the ordered bytes of %v are %x, %v", v, b, err)
		}
	}
}

func TestCompareNumbers(t *testing.T) {
	rng := rand.New(rand.NewPCG(9, 10))
	digits := func(n int) string {
		b := make([]byte, n)
		for i := range b {
			b[i] = "0123456789"[rng.IntN(10)]
			if rng.IntN(3) == 0 {
				b[i] = '0'
			}
		}
		return string(b)
	}
	number := func() string {
		s := []string{"", "-", "+"}[rng.IntN(3)] + digits(1+rng.IntN(3))
		if rng.IntN(4) == 0 { // around the 18 digits that are compared as integers
			s = []string{"", "-"}[rng.IntN(2)] + "1" + digits(16+rng.IntN(4))
		}
		if rng.IntN(2) == 0 {
			s += "." + digits(rng.IntN(4))
		}
		if rng.IntN(3) == 0 {
			s += fmt.Sprintf("e%d", rng.IntN(7)-3)
		}
		return s
	}
	kept := []string{"0", "-0", "9223372036854775807", "9223372036854775808", "-9223372036854775808", "999999999999999999", "1000000000000000000", "1e18", "-999999999999999999"}
	orders := map[int]int{}
	for range 100_000 {
		a, b := number(), number()
		switch rng.IntN(4) {
		case 0:
			b = a
		case 1:
			a = kept[rng.IntN(len(kept))]
		case 2: // the same number, or nearly
			x, ok := new(big.Rat).SetString(a)
			if !ok {
				t.Fatal(a)
			}
			b = strings.TrimRight(x.FloatString(8), "0")
		}
		x, okX := new(big.Rat).SetString(a)
		y, okY := new(big.Rat).SetString(b)
		if !okX || !okY {
			t.Fatal(a, b)
		}
		got, err := CompareNumbers(a, b)
		if got != x.Cmp(y) || err != nil {
			t.Fatalf("CompareNumbers(%s, %s) = %d, %v, want %d", a, b, got, err, x.Cmp(y))
		}
		orders[got]++
	}
	if len(orders) != 3 || slices.Min([]int{orders[-1], orders[0], orders[1]}) < 10_000 {
		t.Errorf("the numbers were too much alike: %v", orders)
	}
	for _, s := range []string{"", "-", "one", "1_0", "١", "0x1", "12345678901234567890x"} {
		if order, err := CompareNumbers(s, "1"); !errors.Is(err, ErrNotNumber) {
			t.Errorf("CompareNumbers(%q, 1) = %d, %v", s, order, err)
		}
		if order, err := CompareNumbers("1", s); !errors.Is(err, ErrNotNumber) {
			t.Errorf("CompareNumbers(1, %q) = %d, %v", s, order, err)
		}
	}
}

func BenchmarkCompareNumbers(b *testing.B) {
	for _, pair := range [][2]string{{"5", "17"}, {"1700000000", "1700000001"}, {"12.5", "12.25"}, {"12345678901234567890", "12345678901234567891"}} {
		b.Run(pair[0]+" and "+pair[1], func(b *testing.B) {
			b.ReportAllocs()
			for b.Loop() {
				if order, err := CompareNumbers(pair[0], pair[1]); order == 0 || err != nil {
					b.Fatal(order, err)
				}
			}
		})
	}
}
