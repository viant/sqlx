package io

import (
	"database/sql"
	"database/sql/driver"
	"encoding/json"
	"fmt"
	"github.com/viant/sqlx/option"
	"github.com/viant/tagly/format/text"
	"strings"

	"github.com/viant/structology"
	"github.com/viant/xunsafe"
	"reflect"
	"unsafe"
)

type JSONEncodedValue struct {
	Val interface{}
}

func (j *JSONEncodedValue) Value() (driver.Value, error) {
	marshal, err := j.MarshalJSON()
	if err != nil {
		return nil, err
	}

	return string(marshal), nil
}

// MarshalJSON preserves the encoded value for drivers with a native JSON type.
// Value continues to provide text for database/sql drivers using scalar values.
func (j *JSONEncodedValue) MarshalJSON() ([]byte, error) {
	if j == nil {
		return []byte("null"), nil
	}
	return json.Marshal(j.Val)
}

func (j *JSONEncodedValue) Scan(v interface{}) error {
	if v == nil {
		return nil
	}

	switch actual := v.(type) {
	case []byte:
		if len(actual) == 0 {
			return nil
		}

		return json.Unmarshal(actual, j.Val)

	case string:
		if len(actual) == 0 {
			return nil
		}

		return json.Unmarshal([]byte(actual), j.Val)

	default:
		dst := reflect.ValueOf(j.Val)
		src := reflect.ValueOf(v)
		elem := dst.Elem()
		elemType := elem.Type()

		if src.Type().ConvertibleTo(elemType) {
			elem.Set(src.Convert(elemType))
			return nil
		}

		return fmt.Errorf("unconvertible %v into %v", src.Type().String(), dst.String())

	}
}

// ColumnMapper maps src to columns and its placeholders
type ColumnMapper func(src interface{}, options ...option.Option) ([]Column, PlaceholderBinder, error)

type columnMapperBuilder struct {
	columns              []ColumnWithFields
	identityColumns      []ColumnWithFields
	setMarker            *option.SetMarker
	columnRestriction    option.ColumnRestriction
	identityOnly         bool
	structOrderedColumns []ColumnWithFields
}

// StructColumnMapper returns genertic column mapper
func StructColumnMapper(src interface{}, options ...option.Option) ([]Column, PlaceholderBinder, error) {
	recordType, ok := src.(reflect.Type)
	if !ok {
		recordType = reflect.TypeOf(src)
	}

	if recordType.Kind() == reflect.Ptr {
		recordType = recordType.Elem()
	}

	builder, err := newColumnBuilder(options, recordType)
	if err != nil {
		return nil, nil, err
	}

	caseFormat := DetectColumnCaseFormat(recordType)

	for i := 0; i < recordType.NumField(); i++ {
		field := recordType.Field(i)
		if err = builder.appendColumns(field, caseFormat); err != nil {
			return nil, nil, err
		}
	}

	structOrder := option.Options(options).StructOrderedColumns()
	var columns []ColumnWithFields
	if structOrder {
		columns = builder.structOrderedColumns
	} else {
		columns = builder.mergeColumns()
	}
	if builder.setMarker != nil {
		mapped := Columns(asColumnSlice(columns))
		index := mapped.PrimaryKeys()
		if index < 0 {
			index = mapped.IdentityColumnPos()
		}
		if index >= 0 {
			builder.setMarker.IdentityIndex = index
		}
	}

	var getters []xunsafe.Getter
	filedPos := map[string]int{}
	transientFields := map[string]int{}
	for i, col := range columns {
		fields := col.Fields()
		field := fields[len(fields)-1]
		aTag := col.Tag()
		if aTag != nil && !aTag.PresenceProvider {
			filedPos[field.Name] = i
			if aTag.Transient {
				transientFields[col.Name()] = int(field.Index)
			}

		}

		getter, err := columnGetter(aTag, fields, recordType)
		if err != nil {
			return nil, nil, err
		}

		getters = append(getters, getter)
	}

	//	marker, _ := structology.NewMarker(recordType, structology.)

	if builder.setMarker != nil && structology.HasSetMarker(recordType) {
		if builder.setMarker.Marker, err = structology.NewMarker(recordType, structology.WithIndex(filedPos)); err != nil {
			return nil, nil, err
		}
	}

	return asColumnSlice(columns), func(src interface{}, params []interface{}, offset, limit int) {
		holderPtr := xunsafe.AsPointer(src)
		end := offset + limit
		for i, ptr := range getters[offset:end] {
			params[i] = ptr(holderPtr)
		}
	}, nil
}

func DetectColumnCaseFormat(recordType reflect.Type) text.CaseFormat {
	ret := text.CaseFormat(text.CaseFormatUndefined)
	names := ExtractColumnNames(recordType)
	if len(names) == 0 {
		return ret
	}
	return text.DetectCaseFormat(names...)
}

// ExtractColumnNames extract sqlx tag colum names
func ExtractColumnNames(recordType reflect.Type) []string {
	var names []string
	for i := 0; i < recordType.NumField(); i++ {
		field := recordType.Field(i)
		if tag := ParseTag(field.Tag); tag != nil && tag.Name() != "" {
			names = append(names, tag.Name())
		}
	}
	return names
}

func fieldGetter(tag *Tag, field *xunsafe.Field, recordType reflect.Type) (xunsafe.Getter, error) {
	if tag != nil && (tag.Encoding == "" || tag.Encoding == EncodingRAW) {
		switch strings.ToUpper(tag.DataType) {
		case "DATE", "TIME", "DATETIME", "TIMESTAMP":
			return func(pointer unsafe.Pointer) interface{} {
				return &TypedValue{Type: tag.DataType, Val: field.Addr(pointer)}
			}, nil
		}
	}

	if tag == nil || tag.Encoding == "" || tag.Encoding == EncodingRAW {
		return field.Addr, nil
	}

	switch tag.Encoding {
	case EncodingJSON:
		return jsonFieldEncodder(tag, field, recordType), nil
	case EncodingCSV:
		return func(pointer unsafe.Pointer) interface{} { return &CSVEncodedValue{Val: field.Addr(pointer)} }, nil
	default:
		return nil, fmt.Errorf("unsupported column encoding type %v", tag.Encoding)
	}
}

func asColumnSlice(columns []ColumnWithFields) []Column {
	result := make([]Column, 0, len(columns))
	for _, col := range columns {
		result = append(result, col)
	}

	return result
}

func newColumnBuilder(options []option.Option, recordType reflect.Type) (*columnMapperBuilder, error) {
	var columnRestriction option.ColumnRestriction
	if val := option.Options(options).Columns(); len(val) > 0 {
		columnRestriction = val.Restriction()
	}

	setMarker := option.Options(options).SetMarker()
	if recordType.Kind() != reflect.Struct {
		return nil, fmt.Errorf("invalid record type: %v", recordType.Kind())
	}

	builder := &columnMapperBuilder{
		setMarker:         setMarker,
		identityOnly:      option.Options(options).IdentityOnly(),
		columnRestriction: columnRestriction,
	}

	return builder, nil
}

func (b *columnMapperBuilder) appendColumns(field reflect.StructField, caseFormat text.CaseFormat, holders ...*xunsafe.Field) error {
	tag := ParseTag(field.Tag)

	switch field.Type.Kind() {
	case reflect.Slice, reflect.Array:
		if tag.Name() == "" {
			return nil
		}
	}
	xField := xunsafe.NewField(field)
	if _, has := field.Tag.Lookup("on"); has {
		tag.Transient = has
		return nil
	}
	if tag.Transient {
		return nil
	}

	if err := tag.validateWithField(field); err != nil {
		return err
	}
	if tag.CaseFormat == "" {
		tag.CaseFormat = caseFormat
	}

	if len(holders) > 0 {
		actualHolder := holders[0]
		holderTag := ParseTag(actualHolder.Tag)
		if _, has := field.Tag.Lookup("on"); has {
			holderTag.Transient = has
			return nil
		}
		if holderTag.Ns != "" {
			tag.Ns = holderTag.Ns
		}
		immediateHolder := holders[len(holders)-1]
		if immediateHolder.Type.Kind() == reflect.Struct {
			xField.Offset += immediateHolder.Offset
			holders = holders[:len(holders)-1]
		}
	}
	holders = append(append([]*xunsafe.Field(nil), holders...), xField)
	if xField.Anonymous || tag.Ns != "" {
		fieldType := xField.Type
		for fieldType.Kind() == reflect.Ptr {
			fieldType = fieldType.Elem()
		}

		if fieldType.Kind() == reflect.Struct {
			numField := fieldType.NumField()
			for i := 0; i < numField; i++ {
				if err := b.appendColumns(fieldType.Field(i), caseFormat, holders...); err != nil {
					return err
				}
			}
			return nil
		}
	}

	columnName := tag.getColumnName(field)
	if tag.isIdentity(columnName) {
		tag.PrimaryKey = true
		tag.Column = columnName
		col := NewColumnWithFields(columnName, tag.DataType, field.Type, holders, WithTag(tag))
		b.identityColumns = append(b.identityColumns, col)
		b.structOrderedColumns = append(b.structOrderedColumns, col)
		return nil
	}
	if b.identityOnly {
		return nil
	}
	if b.columnRestriction.CanUse(columnName) {
		col := NewColumnWithFields(columnName, tag.DataType, field.Type, holders, WithTag(tag))
		b.columns = append(b.columns, col)
		b.structOrderedColumns = append(b.structOrderedColumns, col)
	}
	return nil
}

func (b *columnMapperBuilder) mergeColumns() []ColumnWithFields {
	//make sure identity columns are at the end
	var columns []ColumnWithFields
	columns = append(columns, b.columns...)
	columns = append(columns, b.identityColumns...)

	return columns
}

func IsStruct(t reflect.Type) bool {
	switch t.Kind() {
	case reflect.Struct:
		return true
	case reflect.Ptr:
		return IsStruct(t.Elem())
	}
	return false
}

func jsonFieldEncodder(tag *Tag, field *xunsafe.Field, recordType reflect.Type) func(structPtr unsafe.Pointer) interface{} {
	fType := field.Type
	isPointer := false
	if fType.Kind() == reflect.Ptr {
		fType = fType.Elem()
		isPointer = true
	}

	return func(structPtr unsafe.Pointer) interface{} {
		holderPtr := field.Pointer(structPtr)
		if isPointer && holderPtr == nil {
			return sql.NullString{}
		}

		value := field.Interface(structPtr)
		return &JSONEncodedValue{Val: value}
		//marshaled, err := json.Marshal(value)
		//if err != nil {
		//	return err.Error()
		//}
		//
		//return marshaled
	}
}
