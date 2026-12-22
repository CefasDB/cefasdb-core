package storage

import (
	"maps"
	"reflect"
	"slices"
	"testing"

	"github.com/CefasDb/cefasdb/pkg/types"
)

// Reading an item in parts must agree with decoding all of it.
func TestPartialDecodeMatchesDecodeItem(t *testing.T) {
	s := types.AttributeValue{T: types.AttrS, S: "text"}
	n := types.AttributeValue{T: types.AttrN, N: "12.5"}
	item := types.Item{
		"s": s, "n": n, "empty": {T: types.AttrS},
		"b":    {T: types.AttrB, B: []byte{0, 1, 2}},
		"bool": {T: types.AttrBOOL, BOOL: true},
		"null": {T: types.AttrNull},
		"ss":   {T: types.AttrSS, SS: []string{"a", "bc"}},
		"ns":   {T: types.AttrNS, NS: []string{"1", "23"}},
		"bs":   {T: types.AttrBS, BS: [][]byte{{1}, {2, 3}}},
		"l":    {T: types.AttrL, L: []types.AttributeValue{s, {T: types.AttrL, L: []types.AttributeValue{n}}}},
		"m":    {T: types.AttrM, M: map[string]types.AttributeValue{"k": s, "z": {T: types.AttrM, M: map[string]types.AttributeValue{"k": n}}}},
		"vec":  {T: types.AttrVec, Vec: []float64{1, -2.5}},
	}
	enc, err := EncodeItem(item)
	if err != nil {
		t.Fatal(err)
	}
	names := slices.Collect(maps.Keys(item))
	for i, name := range names {
		av, ok, err := DecodeAttr(enc, name)
		if err != nil || !ok || !reflect.DeepEqual(av, item[name]) {
			t.Errorf("DecodeAttr(%q) = %+v, %v, %v", name, av, ok, err)
		}
		some, want := append([]string{"absent"}, names[:i]...), types.Item{}
		for _, name := range names[:i] {
			want[name] = item[name]
		}
		if got, err := DecodeItemAttrs(enc, some); err != nil || !reflect.DeepEqual(got, want) {
			t.Errorf("DecodeItemAttrs(%v) = %+v, %v", some, got, err)
		}
		typ, value, ok, err := EncodedKeyAttr(enc, name)
		key, keyErr := AttrCanonicalBytes(item[name])
		if err != nil || ok != (keyErr == nil) || (ok && (typ != item[name].T || !slices.Equal(value, key))) {
			t.Errorf("EncodedKeyAttr(%q) = %v, %q, %v, %v", name, typ, value, ok, err)
		}
	}
	if _, ok, err := DecodeAttr(enc, "absent"); ok || err != nil {
		t.Errorf("DecodeAttr(absent) = %v, %v", ok, err)
	}
	for i := range enc { // looking for an absent name walks the whole item
		if _, _, err := DecodeAttr(enc[:i], "absent"); err == nil {
			t.Errorf("DecodeAttr accepts an item cut at byte %d of %d", i, len(enc))
		}
	}
}
