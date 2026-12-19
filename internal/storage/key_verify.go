package storage

import (
	"bytes"
	"errors"

	"github.com/CefasDb/cefasdb/pkg/types"
)

// ErrKeyCollision is returned when a write addresses a storage key that
// already holds an item of a different partition key. The v1 key layout
// stores only pk_hash8 (see KeyPrimary), so two distinct partition keys
// whose hashes collide share one storage key. Writes refuse to overwrite
// or delete the other partition's item instead of corrupting it.
var ErrKeyCollision = errors.New("cefas/storage: partition key hash collision")

var errStopVisit = errors.New("stop visit")

// ItemPKMatches reports whether item carries partition key bytes pk
// under attribute pkName. An item without the attribute does not match.
func ItemPKMatches(item types.Item, pkName string, pk []byte) bool {
	av, ok := item[pkName]
	if !ok {
		return false
	}
	got, err := AttrCanonicalBytes(av)
	if err != nil {
		return false
	}
	return bytes.Equal(got, pk)
}

// EncodedItemPKMatches is ItemPKMatches over the encoded item form, so
// read paths that return raw bytes do not have to materialize the item.
func EncodedItemPKMatches(data []byte, pkName string, pk []byte) (bool, error) {
	match := false
	err := VisitItem(data, func(name string, value types.AttributeValue) error {
		if name != pkName {
			return nil
		}
		got, err := AttrCanonicalBytes(value)
		match = err == nil && bytes.Equal(got, pk)
		return errStopVisit
	})
	if err != nil && !errors.Is(err, errStopVisit) {
		return false, err
	}
	return match, nil
}
