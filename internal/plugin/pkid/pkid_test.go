package pkid_test

import (
	"testing"

	"github.com/CefasDb/cefasdb/internal/core/model"
	"github.com/CefasDb/cefasdb/internal/plugin/pkid"
)

// No two keys have the same id, and ids sort like keys of the same types.
func TestOf(t *testing.T) {
	s := func(v string) model.AttributeValue { return model.AttributeValue{T: model.AttrS, S: v} }
	n := func(v string) model.AttributeValue { return model.AttributeValue{T: model.AttrN, N: v} }
	b := func(v string) model.AttributeValue { return model.AttributeValue{T: model.AttrB, B: []byte(v)} }
	keys := []model.Item{ // in order
		{"pk": s(""), "sk": s("")},
		{"pk": s(""), "sk": s("a")},
		{"pk": s("\x00"), "sk": s("")},
		{"pk": s("\x00\x01"), "sk": s("a")},
		{"pk": s("a"), "sk": s("")},
		{"pk": s("a"), "sk": s("b|c")},
		{"pk": s("a"), "sk": s("|x|y")},
		{"pk": s("a\x00"), "sk": s("\x01b")},
		{"pk": s("a\x00\x01"), "sk": s("b")},
		{"pk": s("a|b"), "sk": s("c")},
		{"pk": s("a|x"), "sk": s("y")},
		{"pk": s("b61"), "sk": s("")},
		{"pk": n("1"), "sk": n("1")},
		{"pk": s("1"), "sk": s("1")},
		{"pk": b("a"), "sk": s("")},
		{"pk": b("a"), "sk": b("")},
		{"pk": b("a"), "sk": n("1")},
	}
	seen := map[string]int{}
	last := ""
	for i, key := range keys {
		id, ok := pkid.Of(key, model.KeySchema{PK: "pk", SK: "sk"})
		if other, twice := seen[id]; !ok || twice {
			t.Errorf("the keys %d and %d have the id %q", other, i, id)
		}
		seen[id] = i
		if key["pk"].T == model.AttrS && key["pk"].S != "1" {
			if i > 0 && id <= last {
				t.Errorf("the id of the key %d sorts before the one of the key %d", i, i-1)
			}
			last = id
		}
	}
	for _, key := range []model.Item{{}, {"pk": s("a")}, {"sk": s("a")}, {"pk": {T: model.AttrBOOL}, "sk": s("a")}} {
		if id, ok := pkid.Of(key, model.KeySchema{PK: "pk", SK: "sk"}); ok || id != "" {
			t.Errorf("%v has the id %q", key, id)
		}
	}
	if id, ok := pkid.Of(model.Item{"pk": s("a")}, model.KeySchema{PK: "pk"}); !ok || id == "" {
		t.Errorf("a key without a sort key has the id %q", id)
	}
}
