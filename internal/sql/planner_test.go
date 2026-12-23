package sql

import (
	"fmt"
	"math/rand/v2"
	"slices"
	"strings"
	"testing"
	"unicode/utf8"

	"github.com/CefasDb/cefasdb/internal/storage"
	"github.com/CefasDb/cefasdb/pkg/types"
)

func TestPrefixEnd(t *testing.T) {
	for prefix, want := range map[string]string{
		"a": "b", "ab": "ac", "a\x7f": "a\u0080", "\x00": "\x01", "é": "ê", "\ud7ff": "\ue000", "x\U0010fffe": "x\U0010ffff", "x\U0010ffff": "y", "\ud7ff\U0010ffff\U0010ffff": "\ue000",
	} {
		if got, ok := prefixEnd(prefix); got != want || !ok {
			t.Errorf("prefixEnd(%q) = %q, %v, want %q", prefix, got, ok, want)
		}
	}
	for _, prefix := range []string{"", "\U0010ffff", "\U0010ffff\U0010ffff"} {
		if got, ok := prefixEnd(prefix); ok {
			t.Errorf("prefixEnd(%q) = %q, want none", prefix, got)
		}
	}
	rng := rand.New(rand.NewPCG(1, 1))
	letters := []rune{0, 'a', 'b', 0x7f, 0x80, 0x7ff, 0x800, 0xd7ff, 0xe000, 0xffff, 0x10000, 0x10ffff}
	text := func() string {
		var out strings.Builder
		for range rng.IntN(4) {
			out.WriteRune(letters[rng.IntN(len(letters))])
		}
		return out.String()
	}
	within := 0
	for range 200_000 {
		s, prefix := text(), text()
		end, ok := prefixEnd(prefix)
		if !utf8.ValidString(end) {
			t.Fatalf("prefixEnd(%q) = %q is no text", prefix, end)
		}
		got := s >= prefix && (!ok || s < end)
		if want := strings.HasPrefix(s, prefix); got != want {
			t.Fatalf("%q is in the range of the prefix %q, up to %q: %v", s, prefix, end, got)
		}
		if got {
			within++
		}
	}
	if within < 10_000 {
		t.Errorf("only %d texts had the prefix", within)
	}
}

// TestKeysOfConditions checks what of a WHERE the sort key range takes on, and what is left
// for each row.
func TestKeysOfConditions(t *testing.T) {
	n := func(s string) types.AttributeValue { return types.AttributeValue{T: types.AttrN, N: s} }
	s := func(s string) types.AttributeValue { return types.AttributeValue{T: types.AttrS, S: s} }
	both := []bool{false, true}
	for _, tc := range []struct {
		where   string
		ordered []bool
		keys    storage.KeyRange
		left    string
		single  bool
	}{
		{"k > 5", both, storage.KeyRange{Low: n("5"), ExcludeLow: true}, "", false},
		{"5 >= k", both, storage.KeyRange{High: n("5"), IncludeHigh: true}, "", false},
		{"k BETWEEN 5 AND 9", both, storage.KeyRange{Low: n("5"), High: n("9"), IncludeHigh: true}, "", false},
		{"k = 5", both, storage.KeyRange{Low: n("5"), High: n("5"), IncludeHigh: true}, "", true},
		{"k >= 5 AND k <= 5", both, storage.KeyRange{Low: n("5"), High: n("5"), IncludeHigh: true}, "", true},
		{"k > 5 AND k <= 5", both, storage.KeyRange{Low: n("5"), High: n("5"), ExcludeLow: true, IncludeHigh: true}, "", false},
		{"k >= 5 AND k > 5", both, storage.KeyRange{Low: n("5"), ExcludeLow: true}, "", false},
		{"k <= 5 AND k < 5 AND k <= 5", both, storage.KeyRange{High: n("5")}, "", false},
		// Of 9 and 10, and of 5 and 5.0, the table's order tells which one is the end.
		{"k > 9 AND k > 10", []bool{true}, storage.KeyRange{Low: n("10"), ExcludeLow: true}, "", false},
		{"k > 9 AND k > 10", []bool{false}, storage.KeyRange{Low: n("9"), ExcludeLow: true}, "", false},
		{"k >= 5 AND k <= 5.0", []bool{true}, storage.KeyRange{Low: n("5"), High: n("5.0"), IncludeHigh: true}, "", true},
		{"k >= 5 AND k <= 5.0", []bool{false}, storage.KeyRange{Low: n("5"), High: n("5.0"), IncludeHigh: true}, "", false},
		// There is no order between numbers and texts.
		{"k > 5 AND k < 'x'", []bool{true}, storage.KeyRange{Low: n("5"), ExcludeLow: true}, "k < 'x'", false},
		{"k > 5 AND k < 'x'", []bool{false}, storage.KeyRange{Low: n("5"), ExcludeLow: true, High: s("x")}, "", false},
		{"k BETWEEN 5 AND 'x'", []bool{true}, storage.KeyRange{}, "k BETWEEN 5 AND 'x'", false},
		{"k = 'x' AND k = 5", []bool{true}, storage.KeyRange{Low: s("x"), High: s("x"), IncludeHigh: true}, "k = 5", true},
		{"k > 1e9999", []bool{true}, storage.KeyRange{}, "k > 1e9999", false}, // no number that a key can have
		{"begins_with(k, 'ab')", both, storage.KeyRange{Low: s("ab"), High: s("ac")}, "", false},
		{"begins_with(k, '')", both, storage.KeyRange{Low: s("")}, "", false},
		{"begins_with(k, 'ab') AND k > 'aba'", both, storage.KeyRange{Low: s("aba"), ExcludeLow: true, High: s("ac")}, "", false},
		{"k <> 5 AND f = 1", both, storage.KeyRange{}, "k != 5 AND f = 1", false},
		{"k = TRUE", both, storage.KeyRange{}, "k = ", false},
	} {
		for _, ordered := range tc.ordered {
			stmt, err := Parse("SELECT * FROM t WHERE p = 'x' AND " + tc.where)
			if err != nil {
				t.Fatalf("%s: %v", tc.where, err)
			}
			pk, keys, left, err := extractAccessPath(stmt.(*SelectStmt).Where, "p", "k", ordered)
			if err != nil || pk.S != "x" {
				t.Fatalf("%s: the partition %v, %v", tc.where, pk, err)
			}
			if got := describePredicate(left); !sameRange(keys, tc.keys) || got != tc.left || isSingleKey(keys, ordered) != tc.single {
				t.Errorf("%s, ordered %v: the range %+v, single %v, left %q; want %+v, %v, %q", tc.where, ordered, keys, isSingleKey(keys, ordered), got, tc.keys, tc.single, tc.left)
			}
		}
	}
}

type oneTable types.TableDescriptor

func (t oneTable) Describe(string) (types.TableDescriptor, error) {
	return types.TableDescriptor(t), nil
}

// TestPlanFollowsTheKeys plans the same statement for a table of this version and for one of an
// earlier version, whose keys sort like texts.
func TestPlanFollowsTheKeys(t *testing.T) {
	for _, tc := range []struct {
		where string
		plans map[bool]string // by KeySchema.Ordered
	}{
		{"k > 9 AND k > 10", map[bool]string{true: "above 10", false: "above 9"}},
		{"k >= 5 AND k <= 5.0", map[bool]string{true: "the row 5", false: "from 5 to 5.0"}},
	} {
		for ordered, want := range tc.plans {
			td := types.TableDescriptor{Name: "t", KeySchema: types.KeySchema{PK: "p", SK: "k", Ordered: ordered}}
			stmt, err := Parse("SELECT * FROM t WHERE p = 'x' AND " + tc.where)
			if err != nil {
				t.Fatal(err)
			}
			plan, err := PlanStmt(stmt, oneTable(td))
			if err != nil {
				t.Fatal(err)
			}
			got := fmt.Sprintf("%T", plan)
			switch p := plan.(type) {
			case *PlanGetItem:
				got = "the row " + p.Key["k"].N
			case *PlanQuery:
				if got = "from " + p.Keys.Low.N + " to " + p.Keys.High.N; p.Keys.ExcludeLow && p.Keys.High.N == "" {
					got = "above " + p.Keys.Low.N
				}
			}
			if got != want {
				t.Errorf("%s, ordered %v: the plan is %s, want %s", tc.where, ordered, got, want)
			}
		}
	}
}

func sameRange(a, b storage.KeyRange) bool {
	return slices.Equal([]string{a.Low.S, a.Low.N, a.High.S, a.High.N}, []string{b.Low.S, b.Low.N, b.High.S, b.High.N}) &&
		a.Low.T == b.Low.T && a.High.T == b.High.T && a.ExcludeLow == b.ExcludeLow && a.IncludeHigh == b.IncludeHigh
}
