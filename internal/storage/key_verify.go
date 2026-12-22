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

// AnyPKType makes ItemPKMatches compare the partition key bytes only. It is
// for callers that hold the untyped bytes of an index pointer; the primary
// row those bytes address was itself written through a typed check.
const AnyPKType = types.AttrNull

// ItemPKMatches reports whether item carries partition key pk of type
// pkType under attribute pkName. An item without the attribute does not
// match. The type matters because the hash and the storage key are built
// from the untyped canonical bytes: the string "1", the number 1 and the
// binary "1" address the same storage key.
func ItemPKMatches(item types.Item, pkName string, pkType types.AttrType, pk []byte) bool {
	av, ok := item[pkName]
	if !ok {
		return false
	}
	return pkValueMatches(av, pkType, pk)
}

// EncodedItemPKMatches is ItemPKMatches over the encoded item form, so
// read paths that return raw bytes do not have to materialize the item.
func EncodedItemPKMatches(data []byte, pkName string, pkType types.AttrType, pk []byte) (bool, error) {
	match := false
	err := VisitItem(data, func(name string, value types.AttributeValue) error {
		if name != pkName {
			return nil
		}
		match = pkValueMatches(value, pkType, pk)
		return errStopVisit
	})
	if err != nil && !errors.Is(err, errStopVisit) {
		return false, err
	}
	return match, nil
}

func pkValueMatches(av types.AttributeValue, pkType types.AttrType, pk []byte) bool {
	if pkType != AnyPKType && av.T != pkType {
		return false
	}
	got, err := AttrCanonicalBytes(av)
	if err != nil {
		return false
	}
	return bytes.Equal(got, pk)
}
