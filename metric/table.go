package metric

import (
	"bytes"
	"errors"
	"fmt"
	"time"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/ipc"
	"github.com/apache/arrow-go/v18/arrow/memory"
)

// ColumnType is the type of a result column.
type ColumnType int

// The column types a report may return.
const (
	Timestamp ColumnType = iota + 1 // time.Time, stored as an instant in microseconds
	Int64                           // int, int32, int64 or uint32
	Float64                         // float64
	String                          // string
	Bool                            // bool
)

// Column is one result column.
type Column struct {
	Name     string
	Type     ColumnType
	Nullable bool
}

// ErrBadRow reports a row that does not fit the table's columns.
var ErrBadRow = errors.New("metric: row does not fit the table")

// Table is a report's result rows, built in memory; Run returns one.
type Table struct {
	cols []Column
	rows [][]any
}

// NewTable returns an empty table with the columns.
func NewTable(cols ...Column) *Table {
	return &Table{cols: append([]Column(nil), cols...)}
}

// Columns returns the column names in order.
func (t *Table) Columns() []string {
	out := make([]string, len(t.cols))
	for i, c := range t.cols {
		out[i] = c.Name
	}
	return out
}

// Len is the number of rows.
func (t *Table) Len() int { return len(t.rows) }

// Append adds a row; the values are checked against the columns, and nil is
// allowed only for a Nullable column. Nothing is added on error.
func (t *Table) Append(vals ...any) error {
	if len(vals) != len(t.cols) {
		return fmt.Errorf("%w: %d values for %d columns", ErrBadRow, len(vals), len(t.cols))
	}
	row := make([]any, len(vals))
	for i, v := range vals {
		c := t.cols[i]
		if v == nil {
			if !c.Nullable {
				return fmt.Errorf("%w: column %q is not nullable", ErrBadRow, c.Name)
			}
			continue
		}
		norm, ok := normalize(c.Type, v)
		if !ok {
			return fmt.Errorf("%w: column %q does not take %T", ErrBadRow, c.Name, v)
		}
		row[i] = norm
	}
	t.rows = append(t.rows, row)
	return nil
}

// normalize converts v to the Go type stored for the column type.
func normalize(ct ColumnType, v any) (any, bool) {
	switch ct {
	case Timestamp:
		t, ok := v.(time.Time)
		return t, ok
	case Int64:
		switch n := v.(type) {
		case int:
			return int64(n), true
		case int32:
			return int64(n), true
		case int64:
			return n, true
		case uint32:
			return int64(n), true
		}
	case Float64:
		f, ok := v.(float64)
		return f, ok
	case String:
		s, ok := v.(string)
		return s, ok
	case Bool:
		b, ok := v.(bool)
		return b, ok
	}
	return nil, false
}

// Row batch limits: a batch holds at most maxBatchRows rows and is split in two
// while its IPC encoding is over maxBatchBytes, so no message nears the cap.
const (
	maxBatchRows  = 2000
	maxBatchBytes = 2 << 20
)

// batches encodes the rows as Arrow IPC streams within the limits. A table
// with no rows encodes to no batches.
func (t *Table) batches() ([][]byte, error) {
	schema := t.schema()
	var out [][]byte
	for lo := 0; lo < len(t.rows); lo += maxBatchRows {
		hi := min(lo+maxBatchRows, len(t.rows))
		chunks, err := t.encode(schema, lo, hi)
		if err != nil {
			return nil, err
		}
		out = append(out, chunks...)
	}
	return out, nil
}

// encode encodes rows [lo, hi) and halves the range while it is too large.
func (t *Table) encode(schema *arrow.Schema, lo, hi int) ([][]byte, error) {
	b, err := t.encodeRange(schema, lo, hi)
	if err != nil {
		return nil, err
	}
	if len(b) <= maxBatchBytes || hi-lo <= 1 {
		if len(b) > maxBatchBytes {
			return nil, fmt.Errorf("metric: one row encodes to %d bytes, over the %d limit", len(b), maxBatchBytes)
		}
		return [][]byte{b}, nil
	}
	mid := lo + (hi-lo)/2
	left, err := t.encode(schema, lo, mid)
	if err != nil {
		return nil, err
	}
	right, err := t.encode(schema, mid, hi)
	if err != nil {
		return nil, err
	}
	return append(left, right...), nil
}

func (t *Table) schema() *arrow.Schema {
	fields := make([]arrow.Field, len(t.cols))
	for i, c := range t.cols {
		fields[i] = arrow.Field{Name: c.Name, Type: arrowType(c.Type), Nullable: c.Nullable}
	}
	return arrow.NewSchema(fields, nil)
}

func arrowType(ct ColumnType) arrow.DataType {
	switch ct {
	case Timestamp:
		return &arrow.TimestampType{Unit: arrow.Microsecond, TimeZone: "UTC"}
	case Int64:
		return arrow.PrimitiveTypes.Int64
	case Float64:
		return arrow.PrimitiveTypes.Float64
	case Bool:
		return arrow.FixedWidthTypes.Boolean
	default:
		return arrow.BinaryTypes.String
	}
}

func (t *Table) encodeRange(schema *arrow.Schema, lo, hi int) ([]byte, error) {
	bld := array.NewRecordBuilder(memory.DefaultAllocator, schema)
	defer bld.Release()
	for _, row := range t.rows[lo:hi] {
		for i, v := range row {
			fb := bld.Field(i)
			if v == nil {
				fb.AppendNull()
				continue
			}
			switch b := fb.(type) {
			case *array.TimestampBuilder:
				ts, err := arrow.TimestampFromTime(v.(time.Time), arrow.Microsecond)
				if err != nil {
					return nil, fmt.Errorf("metric: column %q: %w", t.cols[i].Name, err)
				}
				b.Append(ts)
			case *array.Int64Builder:
				b.Append(v.(int64))
			case *array.Float64Builder:
				b.Append(v.(float64))
			case *array.StringBuilder:
				b.Append(v.(string))
			case *array.BooleanBuilder:
				b.Append(v.(bool))
			default:
				return nil, fmt.Errorf("metric: column %q: unsupported builder %T", t.cols[i].Name, fb)
			}
		}
	}
	rec := bld.NewRecordBatch()
	defer rec.Release()
	var buf bytes.Buffer
	w := ipc.NewWriter(&buf, ipc.WithSchema(schema))
	if err := w.Write(rec); err != nil {
		return nil, fmt.Errorf("metric: write rows: %w", err)
	}
	if err := w.Close(); err != nil {
		return nil, fmt.Errorf("metric: close row writer: %w", err)
	}
	return buf.Bytes(), nil
}
