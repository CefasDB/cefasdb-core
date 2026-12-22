package sql

import (
	"bytes"
	"context"
	"errors"
	"fmt"

	"github.com/CefasDb/cefasdb/internal/storage"
	"github.com/CefasDb/cefasdb/pkg/types"
)

// ErrPredicate marks a WHERE that cannot be evaluated, because it calls an
// unknown function or compares values of different types: the statement is wrong,
// not the row.
var ErrPredicate = errors.New("evaluate predicate")

var errDecode = errors.New("decode")

// rowSink runs the last steps of a SELECT, one row at a time: WHERE, then
// COUNT or projection, then LIMIT. LIMIT therefore counts the rows returned,
// and the read stops at the last row it needs.
type rowSink struct {
	ctx     context.Context
	where   Expr
	count   bool
	project []string // columns to return; empty: all
	limit   int      // ≤ 0: no limit

	read int
	kept int
	rows []types.Item

	// keepKeys keeps the index key of each row in keys, for merge.
	keepKeys bool
	keys     [][]byte
}

// visit takes a row as storage holds it, and decodes only the columns the
// query uses. It is a pebble.RowVisitor.
func (s *rowSink) visit(key, row []byte) (more bool, err error) {
	more, err = s.take(func(name string) (types.AttributeValue, bool, error) {
		av, ok, err := storage.DecodeAttr(row, name)
		if err != nil {
			err = fmt.Errorf("%w at key %q: %w", errDecode, key, err)
		}
		return av, ok, err
	}, func() (item types.Item, err error) {
		if len(s.project) == 0 {
			item, err = storage.DecodeItem(row)
		} else {
			item, err = storage.DecodeItemAttrs(row, s.project)
		}
		if err != nil {
			err = fmt.Errorf("%w at key %q: %w", errDecode, key, err)
		}
		return item, err
	})
	if s.keepKeys && len(s.rows) > len(s.keys) {
		s.keys = append(s.keys, bytes.Clone(key))
	}
	return more, err
}

// add takes a decoded row.
func (s *rowSink) add(row types.Item) (more bool, err error) {
	return s.take(func(name string) (types.AttributeValue, bool, error) {
		av, ok := row[name]
		return av, ok, nil
	}, func() (types.Item, error) {
		return pickColumns(row, s.project), nil
	})
}

// take is one row: col reads a column of it, output gives what to return.
func (s *rowSink) take(col columnFunc, output func() (types.Item, error)) (more bool, err error) {
	if s.read++; s.read%256 == 0 {
		if err := s.ctx.Err(); err != nil {
			return false, err
		}
	}
	keep, err := evalBool(s.where, col, nil)
	if err != nil && !errors.Is(err, errDecode) {
		err = fmt.Errorf("%w: %w", ErrPredicate, err)
	}
	if err != nil || !keep {
		return true, err
	}
	s.kept++
	if !s.count {
		item, err := output()
		if err != nil {
			return false, err
		}
		s.rows = append(s.rows, item)
	}
	return s.limit <= 0 || s.kept < s.limit, nil
}

// mergeSinks combines what the same SELECT kept on each shard. Every shard
// gives its rows in index order, and so does the result, up to LIMIT.
func mergeSinks(sinks []*rowSink, desc bool) *rowSink {
	for len(sinks) > 1 {
		half := (len(sinks) + 1) / 2
		for i, other := range sinks[half:] {
			sinks[i].merge(other, desc)
		}
		sinks = sinks[:half]
	}
	return sinks[0]
}

func (s *rowSink) merge(o *rowSink, desc bool) {
	s.kept += o.kept
	if s.limit > 0 {
		s.kept = min(s.kept, s.limit)
	}
	if s.count {
		return
	}
	a, b := *s, *o
	s.rows, s.keys = make([]types.Item, 0, s.kept), make([][]byte, 0, s.kept)
	for len(s.rows) < s.kept {
		from := &a
		if len(a.rows) == 0 || len(b.rows) > 0 && (bytes.Compare(b.keys[0], a.keys[0]) < 0) != desc {
			from = &b
		}
		s.rows, from.rows = append(s.rows, from.rows[0]), from.rows[1:]
		s.keys, from.keys = append(s.keys, from.keys[0]), from.keys[1:]
	}
}

// result ends the SELECT; err is the read's.
func (s *rowSink) result(err error) (*Result, error) {
	if err != nil {
		return nil, err
	}
	if s.count {
		return &Result{AffectedRows: s.kept}, nil
	}
	return &Result{Rows: s.rows}, nil
}

// pickColumns returns item with only the named columns; none keeps them all.
func pickColumns(item types.Item, cols []string) types.Item {
	if len(cols) == 0 {
		return item
	}
	out := make(types.Item, len(cols))
	for _, col := range cols {
		if v, ok := item[col]; ok {
			out[col] = v
		}
	}
	return out
}
