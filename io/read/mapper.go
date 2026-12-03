package read

import (
	"encoding/json"
	"fmt"
	"github.com/viant/sqlx/io"
	"github.com/viant/sqlx/types"
	"github.com/viant/xunsafe"
	"reflect"
	"unsafe"
)

// RowMapper represents a target values mapped to pointer of slice
type RowMapper func(target interface{}) ([]interface{}, error)

// NewRowMapper  new a row mapper function
type NewRowMapper func(columns []io.Column, targetType reflect.Type, resolver io.Resolve, options ...Option) (RowMapper, error)

type Mapper struct {
	fields         []io.Field
	record         []interface{}
	willWrapFields bool
	inlineType     bool
}

func NewMapper(fields []io.Field) *Mapper {
	m := &Mapper{
		fields: fields,
		record: make([]interface{}, len(fields)),
	}
	m.init()
	return m
}

func (m *Mapper) MapToRow(target interface{}) ([]interface{}, error) {
	ptr := xunsafe.AsPointer(target)
	for i, mapped := range m.fields {
		m.record[i] = scanDestination(mapped, ptr)
	}

	return m.record, nil
}

func (m *Mapper) MapToSQLRow(target interface{}) ([]interface{}, error) {
	ptr := xunsafe.AsPointer(target)
	for i, mapped := range m.fields {
		m.record[i] = scanDestination(mapped, ptr)
		if mapped.Tag.Encoding == io.EncodingJSON {
			m.record[i] = &jsonScanValue{JSONEncodedValue: io.JSONEncodedValue{Val: mapped.Addr(ptr)}}
		} else if mapped.Tag.Encoding == io.EncodingCSV {
			m.record[i] = &io.CSVEncodedValue{Val: mapped.Addr(ptr)}
		}
	}
	return m.record, nil
}

// jsonScanValue keeps the reader cache's Val envelope independent of the
// native driver's JSON representation. Keep the payload typed only at Scan.
type jsonScanValue struct {
	io.JSONEncodedValue
}

func (v *jsonScanValue) MarshalJSON() ([]byte, error) {
	type envelope io.JSONEncodedValue
	return json.Marshal((*envelope)(&v.JSONEncodedValue))
}

func (v *jsonScanValue) UnmarshalJSON(data []byte) error {
	var envelope struct{ Val json.RawMessage }
	if err := json.Unmarshal(data, &envelope); err != nil {
		return err
	}
	if len(envelope.Val) == 0 {
		return fmt.Errorf("missing Val in cached JSON envelope")
	}
	v.Val = envelope.Val
	return nil
}

func scanDestination(field io.Field, pointer unsafe.Pointer) interface{} {
	destination := field.Addr(pointer)
	if isPointerToByteSlice(field.Type) {
		return newPointerByteSliceScanner(destination)
	}
	return destination
}

func isPointerToByteSlice(fieldType reflect.Type) bool {
	return fieldType.Kind() == reflect.Ptr &&
		fieldType.Elem().Kind() == reflect.Slice &&
		fieldType.Elem().Elem().Kind() == reflect.Uint8
}

func (m *Mapper) init() {
	for _, field := range m.fields {
		m.willWrapFields = m.willWrapFields || field.Encoding != ""
	}
}

// newRowMapper creates a new record mapped
func newRowMapper(columns []io.Column, targetType reflect.Type, resolver io.Resolve, options ...Option) (RowMapper, error) {
	switch targetType.Kind() {
	case reflect.Struct:
		return NewSQLStructMapper(columns, targetType, resolver, options...)
	case reflect.Ptr:
		if targetType.Elem().Kind() == reflect.Struct {
			return NewSQLStructMapper(columns, targetType.Elem(), resolver, options...)
		}
	}
	return GenericRowMapper(columns)
}

// NewStructMapper creates a new record mapper for supplied struct type
func NewStructMapper(columns []io.Column, recordType reflect.Type, resolver io.Resolve, options ...Option) (RowMapper, error) {
	mapper, err := getMapper(columns, recordType, resolver, options)
	if err != nil {
		return nil, err
	}

	return mapper.MapToRow, nil
}

// NewSQLStructMapper creates a new record mapper for supplied struct and prepares them to scan / send values with sql.DB
func NewSQLStructMapper(columns []io.Column, recordType reflect.Type, resolver io.Resolve, options ...Option) (RowMapper, error) {
	mapper, err := getMapper(columns, recordType, resolver, options)
	if err != nil {
		return nil, err
	}

	if mapper.willWrapFields {
		return mapper.MapToSQLRow, nil
	}

	return mapper.MapToRow, nil
}

func getMapper(columns []io.Column, recordType reflect.Type, resolver io.Resolve, opts []Option) (*Mapper, error) {

	options := newOptions(opts)
	if options.inlineType {
		recordType = types.InlineStruct(recordType)
	}

	cache, entry, err := mapperCacheEntry(columns, recordType, options, resolver)
	if err != nil {
		return nil, err
	}

	matched, err := fields(entry, columns, recordType, resolver)
	if err != nil {
		return nil, err
	}

	if cache != nil {
		cache.Put(entry, matched)
	}

	mapper := NewMapper(matched)
	mapper.inlineType = options.inlineType
	return mapper, nil
}

func mapperCacheEntry(columns []io.Column, recordType reflect.Type, options *options, resolver io.Resolve) (*MapperCache, *MapperCacheEntry, error) {
	mapperCache := options.mapperCache
	disableMapperCache := options.disableMapperCache
	if mapperCache == nil && !disableMapperCache {
		mapperCache = DefaultMapperCache
	}
	if mapperCache == nil {
		return nil, nil, nil
	}

	entry, err := mapperCache.Get(recordType, columns, resolver)
	if err != nil {
		_ = mapperCache.Delete(entry)
		return nil, nil, err
	}

	return mapperCache, entry, nil
}

func fields(entry *MapperCacheEntry, columns []io.Column, recordType reflect.Type, resolver io.Resolve) ([]io.Field, error) {
	if entry != nil && entry.HasFields() {
		return entry.Fields(), nil
	}

	matcher := io.NewMatcher(resolver)
	matched, err := matcher.Match(recordType, columns)
	if err != nil {
		return nil, err
	}

	return matched, nil
}

// GenericRowMapper creates a new row mapper for supplied slice or map type
func GenericRowMapper(columns []io.Column) (RowMapper, error) {
	var valueProviders = make([]func(index int, values []interface{}), len(columns))
	for i, column := range columns {
		valueProviders[i] = newScanValue(column.ScanType())
	}
	mapper := func(target interface{}) ([]interface{}, error) {
		record, ok := target.([]interface{})
		if !ok || len(record) != len(columns) {
			record = make([]interface{}, len(columns))
		}
		for i := range columns {
			valueProviders[i](i, record)
		}
		return record, nil
	}
	return mapper, nil
}

func newScanValue(scanType reflect.Type) func(index int, values []interface{}) {
	switch scanType.Kind() {
	case reflect.Ptr:
		switch scanType.Elem().Kind() {
		case reflect.Int:
			return func(index int, values []interface{}) {
				val := 0
				valPtr := &val
				values[index] = &valPtr
			}
		case reflect.Int64:
			return func(index int, values []interface{}) {
				val := int64(0)
				valPtr := &val
				values[index] = &valPtr
			}
		case reflect.Float64:
			return func(index int, values []interface{}) {
				val := float64(0)
				valPtr := &val
				values[index] = &valPtr
			}
		case reflect.Float32:
			return func(index int, values []interface{}) {
				val := float32(0)
				valPtr := &val
				values[index] = &valPtr
			}
		case reflect.Uint8:
			return func(index int, values []interface{}) {
				val := uint8(0)
				valPtr := &val
				values[index] = &valPtr
			}

		case reflect.String:
			return func(index int, values []interface{}) {
				val := ""
				valPtr := &val
				values[index] = &valPtr
			}
		case reflect.Bool:
			return func(index int, values []interface{}) {
				val := false
				valPtr := &val
				values[index] = &valPtr
			}
		case reflect.Slice:
			switch scanType.Elem().Elem().Kind() {
			case reflect.String:
				return func(index int, values []interface{}) {
					val := ""
					values[index] = &val
				}
			case reflect.Uint8:
				return func(index int, values []interface{}) {
					var val []byte
					values[index] = newPointerByteSliceScanner(&val)
				}
			}

		default:
			return func(index int, values []interface{}) {
				val := reflect.New(scanType).Interface()
				values[index] = val
			}
		}
	case reflect.Int:
		return func(index int, values []interface{}) {
			val := 0
			values[index] = &val
		}
	case reflect.Int64:
		return func(index int, values []interface{}) {
			val := int64(0)
			values[index] = &val
		}
	case reflect.Float64:
		return func(index int, values []interface{}) {
			val := float64(0)
			values[index] = &val
		}
	case reflect.Float32:
		return func(index int, values []interface{}) {
			val := float32(0)
			values[index] = &val
		}
	case reflect.Uint8:
		return func(index int, values []interface{}) {
			val := uint8(0)
			values[index] = &val
		}

	case reflect.String:
		return func(index int, values []interface{}) {
			val := ""
			values[index] = &val
		}
	case reflect.Bool:
		return func(index int, values []interface{}) {
			val := false
			values[index] = &val
		}

	case reflect.Slice:
		switch scanType.Elem().Kind() {
		case reflect.String:
			return func(index int, values []interface{}) {
				val := ""
				values[index] = &val
			}
		case reflect.Uint8:
			return func(index int, values []interface{}) {
				var val []byte
				values[index] = newPointerByteSliceScanner(&val)
			}
		}
	}

	if scanType != nil {
		return func(index int, values []interface{}) {
			val := reflect.New(scanType).Interface()
			values[index] = val
		}
	}

	return func(index int, values []interface{}) {
		val := new(interface{})
		values[index] = &val
	}
}
