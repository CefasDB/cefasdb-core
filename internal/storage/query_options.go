package storage

import (
	"fmt"

	"github.com/CefasDb/cefasdb/pkg/types"
)

// PutOptions controls optional behaviour for PutItem-style writes.
type PutOptions struct {
	// Condition, when non-empty, is evaluated against the prior item
	// before the write. If it returns false the write is aborted with
	// ErrConditionFailed. Empty means "no precondition".
	Condition string
	// Binds resolves :name placeholders in Condition.
	Binds map[string]types.AttributeValue
	// AllowCounterWrite is reserved for internal read-modify-write
	// paths that have already validated the counter mutation semantics
	// (AtomicUpdate, SQL UPDATE on non-counter columns, replication
	// mirrors). Regular PutItem/BatchWrite callers must leave it false.
	AllowCounterWrite bool
}

// DeleteOptions mirrors PutOptions for deletes.
type DeleteOptions struct {
	Condition string
	Binds     map[string]types.AttributeValue
}

// QueryOptions configures a Query / QueryByGSI call.
type QueryOptions struct {
	// SKLow / SKHigh, when their type is not AttrNull, constrain the
	// sort key to [SKLow, SKHigh).
	SKLow  types.AttributeValue
	SKHigh types.AttributeValue
	// Limit ≤ 0 means no limit.
	Limit int
}

// BatchOp describes a single mutation inside a BatchWriteItem call.
// Exactly one of Item / Key is set; Op selects which.
type BatchOp struct {
	Op   BatchOpKind
	Item types.Item
	Key  types.Item // for delete: just the key attributes
}

// BatchOpKind enumerates the mutation kinds a BatchOp can carry.
type BatchOpKind uint8

// BatchOp kind constants used by BatchWriteItem callers.
const (
	BatchOpPut BatchOpKind = iota + 1
	BatchOpDelete
)

// BatchCheck is a condition a checked batch write evaluates against the
// current item at Key, under the same key locks as the write. Index is
// the caller's position for the check (e.g. the transaction op index),
// reported back in ConditionFailedAt.
type BatchCheck struct {
	Index     int
	Key       types.Item
	Condition string
	Binds     map[string]types.AttributeValue
}

// ConditionFailedAt reports which check of a checked batch write failed.
// It matches ErrConditionFailed under errors.Is.
type ConditionFailedAt struct {
	Index int
}

func (e *ConditionFailedAt) Error() string {
	return fmt.Sprintf("ops[%d]: condition failed", e.Index)
}

func (e *ConditionFailedAt) Unwrap() error { return ErrConditionFailed }
