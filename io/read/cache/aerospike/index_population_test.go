package aerospike

import (
	"context"
	"net/url"
	"os"
	"strconv"
	"strings"
	"testing"

	as "github.com/aerospike/aerospike-client-go"
	"github.com/google/uuid"

	"github.com/stretchr/testify/require"
	"github.com/viant/sqlx/internal/testharness/sqlite"
	"github.com/viant/sqlx/io/read"
	"github.com/viant/sqlx/io/read/cache"
)

func TestSelectedPopulationLookup(t *testing.T) {
	native, _ := indexedFixtureCache()
	testSelectedPopulation(t, native)
}

func TestNativeSelectedPopulation(t *testing.T) {
	endpoint := os.Getenv("DATLY_TEST_AEROSPIKE")
	if endpoint == "" {
		t.Skip("requires DATLY_TEST_AEROSPIKE")
	}
	u, err := url.Parse(endpoint)
	require.NoError(t, err)
	port, err := strconv.Atoi(u.Port())
	require.NoError(t, err)
	client, err := as.NewClient(u.Hostname(), port)
	require.NoError(t, err)
	t.Cleanup(client.Close)
	native, err := New(strings.TrimPrefix(u.Path, "/"), "sqlx_population_test", client, 60)
	require.NoError(t, err)
	native.identityPrefix = uuid.NewString() + "/"
	testSelectedPopulation(t, native)
}

func testSelectedPopulation(t *testing.T, native *Cache) {
	t.Helper()
	ctx := context.Background()
	db := sqlite.New(t, "CREATE TABLE facts(campaign_id INTEGER, amount INTEGER)", "INSERT INTO facts VALUES(7,41),(9,52)")

	const identity = "SELECT campaign_id,amount FROM facts"
	warm := func(data string, population []any) error {
		_, err := native.IndexBy(ctx, db.DB, "campaign_id", data, nil, &cache.ParmetrizedQuery{IdentitySQL: identity}, &cache.IndexPopulation{Values: population})
		return err
	}
	lookup := func(cacheOnly bool, ids ...any) ([]coverageRow, error) {
		t.Helper()
		sql := identity + " WHERE campaign_id=?"
		if len(ids) == 2 {
			sql = identity + " WHERE campaign_id IN (?,?)"
		}
		matcher := &cache.ParmetrizedQuery{SQL: sql, IdentitySQL: identity, By: "campaign_id", In: ids}
		reader, err := read.New(ctx, db.DB, sql, func() any { return &coverageRow{} }, read.WithCache(native), read.WithInMatcher(matcher), read.WithCacheOnly(cacheOnly))
		require.NoError(t, err)
		var result []coverageRow
		err = reader.QueryAll(ctx, func(v any) error { result = append(result, *v.(*coverageRow)); return nil }, ids...)
		return result, err
	}
	require.NoError(t, warm(identity+" WHERE campaign_id=7", []any{7, 8, 8}))
	db.Exec(t, "UPDATE facts SET amount=99 WHERE campaign_id=7")
	rows, err := lookup(true, 7)
	require.NoError(t, err)
	require.Equal(t, []coverageRow{{7, 41}}, rows)
	rows, err = lookup(true, 8)
	require.NoError(t, err)
	require.Empty(t, rows)
	rows, err = lookup(true, 9)
	require.ErrorIs(t, err, cache.ErrMiss)
	require.Empty(t, rows)
	rows, err = lookup(true, 7, 9)
	require.ErrorIs(t, err, cache.ErrMiss)
	require.Empty(t, rows)
	rows, err = lookup(false, 7, 9)
	require.NoError(t, err)
	require.Equal(t, []coverageRow{{7, 99}, {9, 52}}, rows)
	// Min/max-only prequeries can publish complete returned groups without enumerating every ID.
	_, err = native.IndexByPopulation(ctx, db.DB, "campaign_id", identity+" WHERE campaign_id=7", nil, nil, &cache.ParmetrizedQuery{IdentitySQL: identity})
	require.NoError(t, err)
	rows, err = lookup(true, 7)
	require.NoError(t, err)
	require.Equal(t, []coverageRow{{7, 99}}, rows)
	rows, err = lookup(true, 8)
	require.ErrorIs(t, err, cache.ErrMiss)
	require.Empty(t, rows)
	// A failed replacement cannot activate a partly written set of keys.
	require.Error(t, warm(identity, []any{7}))
	rows, err = lookup(true, 7)
	require.NoError(t, err)
	require.Equal(t, []coverageRow{{7, 99}}, rows)
	// A new complete empty publication covers only its explicitly selected keys.
	require.NoError(t, warm(identity+" WHERE 1=0", []any{11}))
	rows, err = lookup(true, 11)
	require.NoError(t, err)
	require.Empty(t, rows)
	rows, err = lookup(true, 7)
	require.ErrorIs(t, err, cache.ErrMiss)
	require.Empty(t, rows)
}
