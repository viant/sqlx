package delete_test

import (
	"context"
	"database/sql"
	_ "github.com/mattn/go-sqlite3"
	"github.com/stretchr/testify/require"
	deleteio "github.com/viant/sqlx/io/delete"
	"path/filepath"
	"testing"
)

func TestDeleteNonTransactionalInitialAndCachedSession(t *testing.T) {
	db, err := sql.Open("sqlite3", filepath.Join(t.TempDir(), "delete.db"))
	require.NoError(t, err)
	defer db.Close()
	_, err = db.Exec("CREATE TABLE records(id INTEGER PRIMARY KEY)")
	require.NoError(t, err)
	_, err = db.Exec("INSERT INTO records VALUES(1),(2),(3)")
	require.NoError(t, err)
	service, err := deleteio.New(context.Background(), db, "records")
	require.NoError(t, err)
	dialect := *service.Dialect
	dialect.Transactional = false
	service.Dialect = &dialect
	type key struct {
		ID int `sqlx:"id,primaryKey=true"`
	}
	for _, id := range []int{1, 2} {
		affected, err := service.Exec(context.Background(), &key{ID: id})
		require.NoError(t, err)
		require.EqualValues(t, 1, affected)
	}
	var remaining int
	require.NoError(t, db.QueryRow("SELECT id FROM records").Scan(&remaining))
	require.Equal(t, 3, remaining)
}
