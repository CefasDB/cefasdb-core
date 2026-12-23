package sql_test

import (
	"testing"

	cefassql "github.com/CefasDb/cefasdb/internal/sql"
	"github.com/CefasDb/cefasdb/pkg/types"
)

// Conditions compare numbers by value, exactly, and only texts have a beginning.
func TestConditionsCompareValues(t *testing.T) {
	number := func(n string) types.AttributeValue { return types.AttributeValue{T: types.AttrN, N: n} }
	row := types.Item{
		"big":  number("9007199254740993"), // the next float64s are ...992 and ...994
		"nine": number("9"),
		"half": number("0.50"),
		"text": {T: types.AttrS, S: "10"},
		"many": {T: types.AttrL, L: []types.AttributeValue{number("10.0"), number("9007199254740993")}},
	}
	for expr, want := range map[string]bool{
		"big > 9007199254740992":                            true,
		"big = 9007199254740992":                            false,
		"big = 9007199254740993.0":                          true,
		"big <> 9007199254740994":                           true,
		"big BETWEEN 9007199254740992 AND 9007199254740992": false,
		"nine < 10":                        true,
		"nine > 10":                        false,
		"nine = 9.0":                       true,
		"nine = 0.9e1":                     true,
		"half = .5":                        true,
		"half > -1":                        true,
		"text > '1'":                       true,
		"text < '9'":                       true,
		"contains(many, 10)":               true,
		"contains(many, 9007199254740992)": false,
		"contains(many, 9007199254740993)": true,
		"begins_with(text, '1')":           true,
		"begins_with(text, '')":            true,
		"begins_with(text, 1)":             false,
		"begins_with(nine, '')":            false,
		"begins_with(nothing, '')":         false,
	} {
		stmt, err := cefassql.Parse("SELECT * FROM t WHERE " + expr)
		if err != nil {
			t.Fatalf("%s: %v", expr, err)
		}
		if got, err := cefassql.EvalBool(stmt.(*cefassql.SelectStmt).Where, row, nil); got != want || err != nil {
			t.Errorf("%s: %v, %v, want %v", expr, got, err, want)
		}
	}
}
