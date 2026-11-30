package io_test

import (
	"github.com/viant/sqlx/io"
	"testing"
	"time"
)

func TestTypedValueScalarCompatibility(t *testing.T) {
	now := time.Date(2026, 10, 25, 1, 2, 3, 4, time.UTC)
	ptr := &now
	value := &io.TypedValue{Type: "DATETIME", Val: &ptr}
	actual, err := value.Value()
	if err != nil || actual != now {
		t.Fatalf("%v %v", actual, err)
	}
	if value.SQLType() != "DATETIME" || value.SQLValue() != &ptr {
		t.Fatal("type or underlying value lost")
	}
	ptr = nil
	actual, err = value.Value()
	if err != nil || actual != nil {
		t.Fatalf("nullable value lost: %v %v", actual, err)
	}
}
