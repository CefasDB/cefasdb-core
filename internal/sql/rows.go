package sql

import (
	"context"
	"fmt"

	"github.com/CefasDb/cefasdb/internal/storage"
	"github.com/CefasDb/cefasdb/pkg/types"
)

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
}

// visit takes a row as storage holds it, and decodes only the columns the
// query uses. It is a pebble.RowVisitor.
func (s *rowSink) visit(key, row []byte) (more bool, err error) {
	return s.take(func(name string) (types.AttributeValue, bool, error) {
		av, ok, err := storage.DecodeAttr(row, name)
		if err != nil {
			err = fmt.Errorf("decode at key %q: %w", key, err)
		}
		return av, ok, err
	}, func() (item types.Item, err error) {
		if len(s.project) == 0 {
			item, err = storage.DecodeItem(row)
		} else {
			item, err = storage.DecodeItemAttrs(row, s.project)
		}
		if err != nil {
			err = fmt.Errorf("decode at key %q: %w", key, err)
		}
		return item, err
	})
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
	if keep, err := evalBool(s.where, col, nil); err != nil || !keep {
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
