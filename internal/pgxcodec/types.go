// Package pgxcodec adapts pgx codecs to the database/sql custom types shared
// by the PostgreSQL and CockroachDB adapters.
package pgxcodec

import (
	"database/sql/driver"
	"encoding/json"
	"fmt"
	"reflect"

	"github.com/jackc/pgx/v5/pgtype"
)

// EncodeJSON accepts raw JSON strings and byte slices as well as Go values.
// A nil result represents SQL NULL. JSON null is encoded as the bytes "null".
func EncodeJSON(value any) ([]byte, error) {
	switch value := value.(type) {
	case nil:
		return nil, nil
	case string:
		return []byte(value), nil
	case *string:
		if value == nil {
			return nil, nil
		}
		return []byte(*value), nil
	case []byte:
		return value, nil
	default:
		return json.Marshal(value)
	}
}

// ScanJSON assigns raw JSON to string and byte destinations and decodes it
// into other destinations. A nil destination decodes into an interface value.
func ScanJSON(dst *any, src any) error {
	var data []byte
	switch src := src.(type) {
	case nil:
	case string:
		data = []byte(src)
	case []byte:
		data = append([]byte{}, src...)
	default:
		return fmt.Errorf("cannot scan %T as JSONB", src)
	}

	switch target := (*dst).(type) {
	case *string:
		if target == nil || data == nil {
			return fmt.Errorf("cannot scan JSONB into %T", target)
		}
		*target = string(data)
	case **string:
		if target == nil {
			return fmt.Errorf("cannot scan JSONB into %T", target)
		}
		*target = nil
		if data != nil {
			value := string(data)
			*target = &value
		}
	case *[]byte:
		if target == nil {
			return fmt.Errorf("cannot scan JSONB into %T", target)
		}
		*target = data
	case nil:
		if data == nil {
			return nil
		}
		return json.Unmarshal(data, dst)
	default:
		if data == nil {
			data = []byte("null")
		}
		// A scan replaces the destination, including fields absent from data.
		if targetValue := reflect.ValueOf(target); targetValue.Kind() == reflect.Pointer && !targetValue.IsNil() {
			targetValue.Elem().SetZero()
		}
		return json.Unmarshal(data, target)
	}
	return nil
}

// ScanBytea accepts hex text or raw bytes from a database/sql driver.
func ScanBytea(src any) ([]byte, error) {
	switch src := src.(type) {
	case nil:
		return nil, nil
	case []byte:
		return append([]byte{}, src...), nil
	case string:
		var data []byte
		err := pgtype.NewMap().Scan(pgtype.ByteaOID, pgtype.TextFormatCode, []byte(src), &data)
		return data, err
	default:
		return nil, fmt.Errorf("cannot scan %T as bytea", src)
	}
}

// ArrayValue returns the text representation expected by database/sql.
func ArrayValue[T any](oid uint32, value []T) (driver.Value, error) {
	if value == nil {
		return nil, nil
	}

	buf, err := pgtype.NewMap().Encode(oid, pgtype.TextFormatCode, pgtype.FlatArray[T](value), nil)
	if err != nil {
		return nil, err
	}
	return string(buf), nil
}

// ScanArray reads a one-dimensional array supplied by database/sql as text.
func ScanArray[S ~[]T, T any](oid uint32, dst *S, src any) error {
	var data []byte
	switch src := src.(type) {
	case nil:
	case string:
		data = []byte(src)
	case []byte:
		data = src
	default:
		return fmt.Errorf("cannot scan %T as an array", src)
	}

	if data == nil {
		*dst = nil
		return nil
	}

	var array textArray[T]
	if err := pgtype.NewMap().Scan(oid, pgtype.TextFormatCode, data, &array); err != nil {
		return err
	}

	if len(array.elements) != int(array.length) {
		return fmt.Errorf("array declares %d elements but contains %d", array.length, len(array.elements))
	}
	*dst = S(array.elements)
	return nil
}

// textArray grows from the elements actually decoded rather than allocating
// from user-supplied bounds. The decoded count is checked after the scan.
type textArray[T any] struct {
	elements []T
	length   int32
}

func (a *textArray[T]) SetDimensions(dimensions []pgtype.ArrayDimension) error {
	if len(dimensions) > 1 {
		return fmt.Errorf("expected one-dimensional array, got %d dimensions", len(dimensions))
	}
	if len(dimensions) == 1 {
		a.length = dimensions[0].Length
	}

	a.elements = []T{}
	return nil
}

func (a *textArray[T]) ScanIndex(i int) any {
	// pgx looks up index zero once when selecting the element scan plan.
	if i == len(a.elements) {
		var zero T
		a.elements = append(a.elements, zero)
	}
	return &a.elements[i]
}

func (*textArray[T]) ScanIndexType() any {
	return new(T)
}
