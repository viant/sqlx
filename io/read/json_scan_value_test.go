package read

import (
	"encoding/json"
	"testing"

	"github.com/viant/sqlx/io"
)

func TestJSONScanValueCacheReplay(t *testing.T) {
	for _, payload := range []string{`[1,2]`, `{"Val":9007199254740993}`, `"text"`, `false`, `null`} {
		t.Run(payload, func(t *testing.T) {
			raw := json.RawMessage(payload)
			value := &jsonScanValue{JSONEncodedValue: io.JSONEncodedValue{Val: &raw}}
			encoded, err := json.Marshal(value)
			if err != nil {
				t.Fatal(err)
			}
			if want := `{"Val":` + payload + `}`; string(encoded) != want {
				t.Fatalf("cached JSON = %s, want %s", encoded, want)
			}
			var cached jsonScanValue
			if err := json.Unmarshal(encoded, &cached); err != nil {
				t.Fatal(err)
			}
			var result json.RawMessage
			dest := &jsonScanValue{JSONEncodedValue: io.JSONEncodedValue{Val: &result}}
			v, err := cached.Value()
			if err != nil {
				t.Fatal(err)
			}
			if err := dest.Scan(v); err != nil {
				t.Fatal(err)
			}
			if string(result) != payload {
				t.Fatalf("replayed JSON = %s, want %s", result, payload)
			}
		})
	}
}
