package pebble

import (
	"bytes"
	"errors"
	"fmt"
	"time"

	"github.com/CefasDb/cefasdb/internal/storage"
	"github.com/CefasDb/cefasdb/pkg/types"
)

// UpdateItemFunc runs a read-modify-write of one item under its per-key
// lock, so no other writer of that key can land between the read and the
// write (a separate GetItem + PutItem loses concurrent updates).
//
// fn gets a copy of the current item (nil when absent) and returns the
// item to store. Returning a nil item with a nil error writes nothing.
// The new item must keep the key attributes. prior is the item fn saw;
// next is the item stored (nil when nothing was written).
func (d *DB) UpdateItemFunc(td types.TableDescriptor, keyAttrs types.Item, fn func(prior types.Item) (types.Item, error)) (prior, next types.Item, err error) {
	if err := d.checkWritePressure(); err != nil {
		return nil, nil, err
	}
	pk, sk, err := extractKeyBytes(keyAttrs, td.KeySchema)
	if err != nil {
		return nil, nil, err
	}
	primaryKey := storage.KeyPrimary(td.Name, pk, sk)
	d.memoryKeep(td)
	if err := d.rmwReadBarrier(); err != nil {
		return nil, nil, err
	}
	w, err := d.lockRow(td.Name, primaryKey)
	if err != nil {
		return nil, nil, err
	}
	defer w.unlock()

	prior, err = d.readPriorLocked(td, primaryKey, keyAttrs[td.KeySchema.PK].T, pk)
	if err != nil {
		return nil, nil, err
	}
	next, err = fn(cloneItem(prior))
	if err != nil {
		return prior, nil, err
	}
	if next == nil {
		return prior, nil, nil
	}
	npk, nsk, err := extractKeyBytes(next, td.KeySchema)
	if err != nil {
		return prior, nil, err
	}
	if !bytes.Equal(npk, pk) || !bytes.Equal(nsk, sk) || !sameKeyTypes(next, keyAttrs, td.KeySchema) {
		return prior, nil, fmt.Errorf("update must not change the key attributes")
	}
	if err := validateDescriptorItem(td, next); err != nil {
		return prior, nil, err
	}
	if err := d.putItemLocked(&w, td, next, PutOptions{AllowCounterWrite: true}, primaryKey, pk); err != nil {
		return prior, nil, err
	}
	return prior, next, nil
}

// PutItemFunc puts item after check accepts the current item (nil when
// absent), both under the item's per-key lock: a condition the storage
// expression language cannot state, such as a SQL INSERT ... IF, holds for
// the item it overwrites. A check error aborts the put and is returned as
// is. prior is the item check saw.
func (d *DB) PutItemFunc(td types.TableDescriptor, item types.Item, opts PutOptions, check func(prior types.Item) error) (prior types.Item, err error) {
	if err := d.checkWritePressure(); err != nil {
		return nil, err
	}
	if err := validateDescriptorItem(td, item); err != nil {
		return nil, err
	}
	if err := validatePutItemCounters(td, nil, item, opts.AllowCounterWrite); err != nil {
		return nil, err
	}
	pk, sk, err := extractKeyBytes(item, td.KeySchema)
	if err != nil {
		return nil, err
	}
	primaryKey := storage.KeyPrimary(td.Name, pk, sk)
	d.memoryKeep(td)
	if err := d.rmwReadBarrier(); err != nil {
		return nil, err
	}
	w, err := d.lockRow(td.Name, primaryKey)
	if err != nil {
		return nil, err
	}
	defer w.unlock()

	prior, err = d.readPriorLocked(td, primaryKey, item[td.KeySchema.PK].T, pk)
	if err != nil {
		return nil, err
	}
	if check != nil {
		if err := check(cloneItem(prior)); err != nil {
			return prior, err
		}
	}
	if err := d.putItemLocked(&w, td, item, opts, primaryKey, pk); err != nil {
		return prior, err
	}
	return prior, nil
}

// DeleteItemFunc deletes one item after check accepts the current item
// (nil when absent), both under the item's per-key lock. A check error
// aborts the delete and is returned as is. prior is the item check saw.
func (d *DB) DeleteItemFunc(td types.TableDescriptor, keyAttrs types.Item, check func(prior types.Item) error) (prior types.Item, err error) {
	if err := d.checkWritePressure(); err != nil {
		return nil, err
	}
	pk, sk, err := extractKeyBytes(keyAttrs, td.KeySchema)
	if err != nil {
		return nil, err
	}
	primaryKey := storage.KeyPrimary(td.Name, pk, sk)
	if err := d.rmwReadBarrier(); err != nil {
		return nil, err
	}
	w, err := d.lockRow(td.Name, primaryKey)
	if err != nil {
		return nil, err
	}
	defer w.unlock()

	prior, err = d.readPriorLocked(td, primaryKey, keyAttrs[td.KeySchema.PK].T, pk)
	if err != nil {
		return nil, err
	}
	if check != nil {
		if err := check(cloneItem(prior)); err != nil {
			return prior, err
		}
	}
	if err := d.deleteItemLocked(&w, td, keyAttrs, DeleteOptions{}, primaryKey, pk); err != nil {
		return prior, err
	}
	return prior, nil
}

// rmwReadBarrier makes a replicated node's local read current before a
// read-modify-write, as conditional puts and deletes do.
func (d *DB) rmwReadBarrier() error {
	if d.repl == nil {
		return nil
	}
	return d.ReadBarrier(5 * time.Second)
}

// LeaderRead makes this leader's store current for a write that depends on the
// row it replaces. A new leader may still have to apply what earlier leaders
// committed; after that, every write of its term goes through this node, which
// applies it before it confirms it. So one barrier per term is enough: if another
// node leads by the time of the commit, the commit fails. On a node that does not
// lead it is a NotLeaderError at once: what such a node reads can be old, and would
// give the write another error than that of its commit.
func (d *DB) LeaderRead() error {
	raft, ok := d.repl.(interface{ Term() uint64 })
	if !ok {
		return nil
	}
	term := raft.Term()
	if !d.repl.IsLeader() {
		return &NotLeaderError{LeaderURL: d.repl.LeaderHTTPAddr()}
	}
	if term == d.readTerm.Load() {
		return nil
	}
	if err := d.ReadBarrier(5 * time.Second); err != nil {
		return err
	}
	d.readTerm.Store(term)
	return nil
}

// readPriorLocked reads the current item for a read-modify-write. The
// caller holds the primary-key lock. An item hidden from GetItem (TTL
// visibility) reads as absent; an item of a colliding partition key is
// ErrKeyCollision.
func (d *DB) readPriorLocked(td types.TableDescriptor, primaryKey []byte, pkType types.AttrType, pk []byte) (types.Item, error) {
	raw, err := d.readPrimary(primaryKey)
	if errors.Is(err, ErrNotFound) {
		return nil, nil
	}
	if err != nil {
		return nil, fmt.Errorf("read prior: %w", err)
	}
	prior, err := storage.DecodeItem(raw)
	if err != nil {
		return nil, fmt.Errorf("decode prior: %w", err)
	}
	if err := checkPriorOwner(prior, td.KeySchema.PK, pkType, pk); err != nil {
		return nil, err
	}
	vis, err := d.visibilityDescriptor(td.Name)
	if err != nil {
		return nil, err
	}
	if itemExpired(vis, prior, time.Now()) {
		return nil, nil
	}
	return prior, nil
}

// sameKeyTypes reports whether a and b carry their key attributes with the
// same types. The storage key holds untyped bytes, so a change from the
// string "1" to the number 1 would otherwise pass as no change.
func sameKeyTypes(a, b types.Item, ks types.KeySchema) bool {
	if a[ks.PK].T != b[ks.PK].T {
		return false
	}
	return ks.SK == "" || a[ks.SK].T == b[ks.SK].T
}
