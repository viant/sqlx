package read_test

import (
	"context"
	"encoding/json"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"github.com/viant/sqlx/internal/testharness/sqlite"
	"github.com/viant/sqlx/io/read"
	"github.com/viant/sqlx/io/read/cache"
	"github.com/viant/sqlx/io/read/cache/afs"
)

func TestJSONEncodedCacheRoundTrip(t *testing.T) {
	db := sqlite.New(t, "CREATE TABLE records(id INTEGER, encoded TEXT, object TEXT, text_value TEXT, flag TEXT, raw TEXT)")
	for index, values := range [][]any{
		{`[1,2]`, `{"Val":9007199254740993}`, `"text"`, `false`, `{"Val":[1,2]}`},
		{`[]`, `{"Val":7}`, `""`, `true`, `null`},
		{`null`, `{"Val":0}`, `"last"`, `false`, `[9007199254740993]`},
	} {
		args := append([]any{index + 1}, values...)
		_, err := db.DB.Exec("INSERT INTO records VALUES(?,?,?,?,?,?)", args...)
		require.NoError(t, err)
	}
	type object struct{ Val int64 }
	type row struct {
		ID      int
		Encoded []int           `sqlx:"encoded,enc=JSON"`
		Object  object          `sqlx:"object,enc=JSON"`
		Text    string          `sqlx:"text_value,enc=JSON"`
		Flag    bool            `sqlx:"flag,enc=JSON"`
		Raw     json.RawMessage `sqlx:"raw,enc=JSON"`
	}
	native, err := afs.NewCache(t.TempDir(), time.Minute, "json-encoded-replay", nil)
	require.NoError(t, err)
	query := func() ([]row, *cache.Stats) {
		t.Helper()
		stats := &cache.Stats{}
		reader, err := read.New(context.Background(), db.DB, "SELECT id,encoded,object,text_value,flag,raw FROM records ORDER BY id", func() any { return &row{} }, read.WithCache(native), read.WithCacheStats(stats))
		require.NoError(t, err)
		defer func() {
			if stmt := reader.Stmt(); stmt != nil {
				_ = stmt.Close()
			}
		}()
		var rows []row
		require.NoError(t, reader.QueryAll(context.Background(), func(value any) error { rows = append(rows, *value.(*row)); return nil }))
		return rows, stats
	}
	cold, coldStats := query()
	require.False(t, coldStats.FoundLazy)
	require.Equal(t, []row{
		{1, []int{1, 2}, object{9007199254740993}, "text", false, json.RawMessage(`{"Val":[1,2]}`)},
		{2, []int{}, object{7}, "", true, json.RawMessage(`null`)},
		{3, nil, object{0}, "last", false, json.RawMessage(`[9007199254740993]`)},
	}, cold)
	db.Exec(t, "DROP TABLE records")
	replayed, replayStats := query()
	require.True(t, replayStats.FoundLazy)
	require.Equal(t, cold, replayed)
}
