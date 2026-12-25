// Package pkid extracts a stable string identifier from an item
// given its KeySchema. Search-index plugins reuse it so they all
// derive the same identifier from the same item.
package pkid

import (
	"strings"

	"github.com/CefasDb/cefasdb/internal/core/model"
)

// Of returns the string id of `item` under ks. Combines PK with SK
// when SK is configured, in such a way that no two keys have the same
// id. Returns ("", false) when the item is missing a key attribute;
// callers usually skip such items.
func Of(item model.Item, ks model.KeySchema) (string, bool) {
	pk, ok := encode(item, ks.PK)
	if !ok {
		return "", false
	}
	if ks.SK == "" {
		return pk, true
	}
	sk, ok := encode(item, ks.SK)
	if !ok {
		return "", false
	}
	return strings.ReplaceAll(pk, "\x00", "\x00\xff") + "\x00\x01" + sk, true
}

// FieldString returns item[field] as a plain string when the
// attribute is S, N, or B. Returns ("", false) for missing /
// unsupported kinds; callers decide whether to skip or error.
func FieldString(item model.Item, field string) (string, bool) {
	v, ok := item[field]
	if !ok {
		return "", false
	}
	switch v.T {
	case model.AttrS:
		return v.S, true
	case model.AttrN:
		return v.N, true
	case model.AttrB:
		return string(v.B), true
	}
	return "", false
}

// encode is FieldString with the type, as a string and a number can look the same.
func encode(item model.Item, field string) (string, bool) {
	v, ok := FieldString(item, field)
	switch {
	case !ok:
		return "", false
	case item[field].T == model.AttrN:
		return "n" + v, true
	case item[field].T == model.AttrB:
		return "b" + v, true
	}
	return "s" + v, true
}
