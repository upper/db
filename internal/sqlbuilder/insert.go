package sqlbuilder

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"slices"

	"github.com/upper/db/v4"
	"github.com/upper/db/v4/internal/immutable"
	"github.com/upper/db/v4/internal/sqladapter/exql"
)

type inserterQuery struct {
	table          string
	enqueuedValues [][]interface{}
	returning      []exql.Fragment
	columns        []string
	values         []*exql.Values
	arguments      []interface{}
	amendFn        func(string) string
}

func (iq *inserterQuery) processValues() ([]*exql.Values, []interface{}, error) {
	var values []*exql.Values
	var arguments []interface{}

	var mapOptions *MapOptions
	if len(iq.enqueuedValues) > 1 {
		mapOptions = &MapOptions{IncludeZeroed: true, IncludeNil: true}
	}

	width := len(iq.columns)
	for index, row := range iq.enqueuedValues {
		if len(iq.enqueuedValues) == 1 && width == 0 && len(row) == 1 && row[0] == nil {
			// A lone nil with no columns requests a default insert.
			continue
		}
		var fields []string
		if columnValues, ok := loneColumnValues(row); ok {
			row = columnValues
		} else if len(row) == 1 && row[0] != nil {
			names, mapped, err := Map(row[0], mapOptions)
			if err == nil {
				fields, row = names, mapped
			} else if !errors.Is(err, ErrExpectingPointerToEitherMapOrStruct) {
				return nil, nil, err
			}
		}

		if index == 0 && width == 0 {
			width = len(row)
		}
		if len(row) != width {
			return nil, nil, fmt.Errorf("insert row %d: got %d values for %d columns", index+1, len(row), width)
		}
		if width == 0 && len(iq.enqueuedValues) > 1 {
			return nil, nil, fmt.Errorf("insert row %d: multi-row inserts require at least one value per row", index+1)
		}

		if fields != nil {
			if len(iq.columns) == 0 {
				iq.columns = fields
			}
			ordered, err := alignMappedInsertValues(iq.columns, fields, row)
			if err != nil {
				return nil, nil, fmt.Errorf("insert row %d: %w", index+1, err)
			}
			group, args := toMappedValuesAndArguments(ordered)
			values = append(values, group)
			arguments = append(arguments, args...)
			continue
		}

		arguments = append(arguments, row...)
		placeholders := make([]exql.Fragment, len(row))
		for i := range placeholders {
			placeholders[i] = sqlPlaceholder
		}
		values = append(values, exql.NewValueGroup(placeholders...))
	}

	return values, arguments, nil
}

// ColumnValues holds the values of one insert row that the caller already
// mapped to the declared columns, in column order. Values(ColumnValues(v))
// inserts v as is: a lone value is not mapped again as a record. Collection
// inserts use it, so a one-column record whose value is a struct, such as a
// driver.Valuer, reaches the driver as one value.
type ColumnValues []interface{}

func loneColumnValues(row []interface{}) ([]interface{}, bool) {
	if len(row) != 1 {
		return nil, false
	}
	columnValues, ok := row[0].(ColumnValues)
	return columnValues, ok
}

func alignMappedInsertValues(columns, fields []string, values []interface{}) ([]interface{}, error) {
	// Map returns fields in sorted order.
	for i := 1; i < len(fields); i++ {
		if fields[i] == fields[i-1] {
			return nil, fmt.Errorf("duplicate mapped column %q", fields[i])
		}
	}
	if slices.Equal(columns, fields) {
		return values, nil
	}

	byName := make(map[string]interface{}, len(fields))
	for i, field := range fields {
		byName[field] = values[i]
	}
	ordered := make([]interface{}, len(columns))
	for i, column := range columns {
		value, ok := byName[column]
		if !ok {
			return nil, fmt.Errorf("mapped columns %q do not match insert columns %q", fields, columns)
		}
		ordered[i] = value
		delete(byName, column)
	}
	return ordered, nil
}

func (iq *inserterQuery) statement() *exql.Statement {
	stmt := &exql.Statement{
		Type:  exql.Insert,
		Table: exql.TableWithName(iq.table),
	}

	if len(iq.values) > 0 {
		stmt.Values = exql.JoinValueGroups(iq.values...)
	}

	if len(iq.columns) > 0 {
		var columns []exql.Fragment
		columnsToFragments(&columns, iq.columns)
		stmt.Columns = exql.JoinColumns(columns...)
	}

	if len(iq.returning) > 0 {
		stmt.Returning = exql.ReturningColumns(iq.returning...)
	}

	stmt.SetAmendment(iq.amendFn)

	return stmt
}

type inserter struct {
	builder *sqlBuilder

	fn   func(*inserterQuery) error
	prev *inserter
}

var _ = immutable.Immutable(&inserter{})

func (ins *inserter) SQL() *sqlBuilder {
	if ins.prev == nil {
		return ins.builder
	}
	return ins.prev.SQL()
}

func (ins *inserter) template() *exql.Template {
	return ins.SQL().t.Template
}

func (ins *inserter) String() string {
	s, err := ins.Compile()
	if err != nil {
		panic(err.Error())
	}
	return prepareQueryForDisplay(s)
}

func (ins *inserter) frame(fn func(*inserterQuery) error) *inserter {
	return &inserter{prev: ins, fn: fn}
}

func (ins *inserter) Batch(n int) db.BatchInserter {
	return newBatchInserter(ins, n)
}

func (ins *inserter) Amend(fn func(string) string) db.Inserter {
	return ins.frame(func(iq *inserterQuery) error {
		iq.amendFn = fn
		return nil
	})
}

func (ins *inserter) Arguments() []interface{} {
	iq, err := ins.build()
	if err != nil {
		return nil
	}
	return iq.arguments
}

func (ins *inserter) Returning(columns ...string) db.Inserter {
	return ins.frame(func(iq *inserterQuery) error {
		columnsToFragments(&iq.returning, columns)
		return nil
	})
}

func (ins *inserter) Exec() (sql.Result, error) {
	return ins.ExecContext(ins.SQL().sess.Context())
}

func (ins *inserter) ExecContext(ctx context.Context) (sql.Result, error) {
	iq, err := ins.build()
	if err != nil {
		return nil, err
	}
	return ins.SQL().sess.StatementExec(ctx, iq.statement(), iq.arguments...)
}

func (ins *inserter) Prepare() (*sql.Stmt, error) {
	return ins.PrepareContext(ins.SQL().sess.Context())
}

func (ins *inserter) PrepareContext(ctx context.Context) (*sql.Stmt, error) {
	iq, err := ins.build()
	if err != nil {
		return nil, err
	}
	return ins.SQL().sess.StatementPrepare(ctx, iq.statement())
}

func (ins *inserter) Query() (*sql.Rows, error) {
	return ins.QueryContext(ins.SQL().sess.Context())
}

func (ins *inserter) QueryContext(ctx context.Context) (*sql.Rows, error) {
	iq, err := ins.build()
	if err != nil {
		return nil, err
	}
	return ins.SQL().sess.StatementQuery(ctx, iq.statement(), iq.arguments...)
}

func (ins *inserter) QueryRow() (*sql.Row, error) {
	return ins.QueryRowContext(ins.SQL().sess.Context())
}

func (ins *inserter) QueryRowContext(ctx context.Context) (*sql.Row, error) {
	iq, err := ins.build()
	if err != nil {
		return nil, err
	}
	return ins.SQL().sess.StatementQueryRow(ctx, iq.statement(), iq.arguments...)
}

func (ins *inserter) Iterator() db.Iterator {
	return ins.IteratorContext(ins.SQL().sess.Context())
}

func (ins *inserter) IteratorContext(ctx context.Context) db.Iterator {
	rows, err := ins.QueryContext(ctx)
	return &iterator{ins.SQL().sess, rows, err}
}

func (ins *inserter) Into(table string) db.Inserter {
	return ins.frame(func(iq *inserterQuery) error {
		iq.table = table
		return nil
	})
}

func (ins *inserter) Columns(columns ...string) db.Inserter {
	return ins.frame(func(iq *inserterQuery) error {
		iq.columns = append(iq.columns, columns...)
		return nil
	})
}

func (ins *inserter) Values(values ...interface{}) db.Inserter {
	return ins.frame(func(iq *inserterQuery) error {
		iq.enqueuedValues = append(iq.enqueuedValues, values)
		return nil
	})
}

func (ins *inserter) statement() (*exql.Statement, error) {
	iq, err := ins.build()
	if err != nil {
		return nil, err
	}
	return iq.statement(), nil
}

func (ins *inserter) build() (*inserterQuery, error) {
	iq, err := immutable.FastForward(ins)
	if err != nil {
		return nil, err
	}
	ret := iq.(*inserterQuery)
	ret.values, ret.arguments, err = ret.processValues()
	if err != nil {
		return nil, err
	}
	return ret, nil
}

func (ins *inserter) Compile() (string, error) {
	s, err := ins.statement()
	if err != nil {
		return "", err
	}
	return s.Compile(ins.template())
}

func (ins *inserter) Prev() immutable.Immutable {
	if ins == nil {
		return nil
	}
	return ins.prev
}

func (ins *inserter) Fn(in interface{}) error {
	if ins.fn == nil {
		return nil
	}
	return ins.fn(in.(*inserterQuery))
}

func (ins *inserter) Base() interface{} {
	return &inserterQuery{}
}

func columnsToFragments(dst *[]exql.Fragment, columns []string) {
	l := len(columns)
	f := make([]exql.Fragment, l)
	for i := 0; i < l; i++ {
		f[i] = exql.ColumnWithName(columns[i])
	}
	*dst = append(*dst, f...)
}
