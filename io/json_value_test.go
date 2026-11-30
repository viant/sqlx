package io_test

import (
	"encoding/json"
	"github.com/viant/sqlx/io"
	"testing"
)

func TestJSONEncodedValueMarshalerPreservesRawJSON(t *testing.T) {
	raw := json.RawMessage(`{"id":9007199254741993,"enabled":false,"zero":0,"empty":[],"missing":null}`)
	value := &io.JSONEncodedValue{Val: &raw}
	encoded, err := json.Marshal(value)
	if err != nil {
		t.Fatal(err)
	}
	if string(encoded) != string(raw) {
		t.Fatalf("JSON changed: %s", encoded)
	}
	scalar, err := value.Value()
	if err != nil || scalar != string(raw) {
		t.Fatalf("scalar compatibility lost: %v %v", scalar, err)
	}
}
