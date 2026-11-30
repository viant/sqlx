package io

import "database/sql/driver"

// TypedValue carries an authored SQL type for drivers that distinguish temporal
// values represented by the same Go time.Time. Other drivers use Value normally.
type TypedValue struct {
	Type string
	Val  any
}

func (v *TypedValue) SQLType() string { return v.Type }
func (v *TypedValue) SQLValue() any   { return v.Val }
func (v *TypedValue) Value() (driver.Value, error) {
	return driver.DefaultParameterConverter.ConvertValue(v.Val)
}
