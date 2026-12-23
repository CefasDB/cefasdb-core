package storage

import (
	"testing"

	"github.com/CefasDb/cefasdb/pkg/types"
)

func TestConditionEvaluate(t *testing.T) {
	item := types.Item{
		"name":  {T: types.AttrS, S: "alice"},
		"score": {T: types.AttrN, N: "42"},
		"ok":    {T: types.AttrBOOL, BOOL: true},
	}
	binds := map[string]types.AttributeValue{
		"alice":  {T: types.AttrS, S: "alice"},
		"bob":    {T: types.AttrS, S: "bob"},
		"forty":  {T: types.AttrN, N: "40"},
		"fifty":  {T: types.AttrN, N: "50"},
		"forty2": {T: types.AttrN, N: "42"},
	}

	cases := []struct {
		expr string
		want bool
	}{
		{"attribute_exists(name)", true},
		{"attribute_not_exists(missing)", true},
		{"attribute_exists(missing)", false},
		{"name = :alice", true},
		{"name = :bob", false},
		{"name <> :bob", true},
		{"score = :forty2", true},
		{"score > :forty", true},
		{"score < :forty", false},
		{"score >= :forty2", true},
		{"score BETWEEN :forty AND :fifty", true},
		{"score BETWEEN :fifty AND :forty", false},
		{"attribute_exists(name) AND score > :forty", true},
		{"attribute_exists(missing) OR score = :forty2", true},
		{"NOT attribute_exists(name)", false},
		{"(name = :alice OR name = :bob) AND attribute_exists(score)", true},
	}

	for _, c := range cases {
		cond, err := ParseCondition(c.expr)
		if err != nil {
			t.Fatalf("ParseCondition(%q): %v", c.expr, err)
		}
		got, err := cond.Evaluate(item, binds)
		if err != nil {
			t.Fatalf("Evaluate(%q): %v", c.expr, err)
		}
		if got != c.want {
			t.Fatalf("Evaluate(%q) = %v, want %v", c.expr, got, c.want)
		}
	}
}

// TestConditionsCompareValues checks the comparisons of a condition for each pair of values.
func TestConditionsCompareValues(t *testing.T) {
	// Each line is greater than the one before. Its values are equal.
	for _, lines := range [][][]types.AttributeValue{
		{{num("-1e3"), num("-1000")}, {num("-20")}, {num("-5"), num("-5.0")}, {num("-3")}, {num("0"), num("-0")}, {num("0.5"), num(".5")}, {num("1"), num("1.0"), num("01")}, {num("9")}, {num("10"), num("1e1")}, {num("100")}, {num("9007199254740992")}, {num("9007199254740993")}},
		{{str("")}, {str("10")}, {str("9")}, {str("a")}, {str("ab")}, {str("b")}},
		{{bin("")}, {bin("\x00")}, {bin("a")}, {bin("ab")}, {bin("\xff")}},
		{{{T: types.AttrBOOL}}, {{T: types.AttrBOOL, BOOL: true}}},
		{{num("10x")}, {num("9x")}}, // no numbers: by their text
	} {
		for i, line := range lines {
			for j, other := range lines {
				for _, a := range line {
					for _, b := range other {
						for expr, want := range map[string]bool{
							"v = :b": i == j, "v <> :b": i != j, "v < :b": i < j, "v <= :b": i <= j, "v > :b": i > j, "v >= :b": i >= j,
							"v BETWEEN :b AND :b": i == j, "v BETWEEN :first AND :b": i <= j, "v BETWEEN :b AND :last": i >= j, ":b BETWEEN v AND :last": i <= j,
						} {
							cond, err := ParseCondition(expr)
							if err != nil {
								t.Fatal(expr, err)
							}
							got, err := cond.Evaluate(types.Item{"v": a}, map[string]types.AttributeValue{"b": b, "first": lines[0][0], "last": lines[len(lines)-1][0]})
							if got != want || err != nil {
								t.Errorf("%s with %v and %v: %v, %v, want %v", expr, a, b, got, err, want)
							}
						}
					}
				}
			}
		}
	}
	for _, pair := range [][2]types.AttributeValue{{num("1"), str("1")}, {str("a"), bin("a")}, {{T: types.AttrL}, {T: types.AttrL}}} {
		if order, err := CompareValues(pair[0], pair[1]); err == nil {
			t.Errorf("%v and %v compare as %d", pair[0], pair[1], order)
		}
	}
}

func TestConditionNilItemAttributeNotExistsTrue(t *testing.T) {
	cond, err := ParseCondition("attribute_not_exists(id)")
	if err != nil {
		t.Fatalf("parse: %v", err)
	}
	got, err := cond.Evaluate(nil, nil)
	if err != nil {
		t.Fatalf("eval: %v", err)
	}
	if !got {
		t.Fatalf("attribute_not_exists on nil item should be true")
	}
}

func TestConditionParseErrors(t *testing.T) {
	bad := []string{
		"name =",                // missing rhs
		"= :v",                  // missing lhs
		"name BETWEEN :a OR :b", // wrong keyword
		"attribute_exists)",     // missing (
		"attribute_exists(name", // missing )
		"name @ :v",             // unknown char
		"name AND",              // dangling op
	}
	for _, b := range bad {
		if _, err := ParseCondition(b); err == nil {
			t.Errorf("ParseCondition(%q) returned nil error", b)
		}
	}
}
