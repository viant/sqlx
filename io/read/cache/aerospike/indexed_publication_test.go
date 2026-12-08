package aerospike

import (
	"context"
	"errors"
	"strings"
	"sync"
	"sync/atomic"
	"testing"

	as "github.com/aerospike/aerospike-client-go"
	"github.com/stretchr/testify/require"
	"github.com/viant/sqlx/internal/testharness/sqlite"
	"github.com/viant/sqlx/io/read"
	"github.com/viant/sqlx/io/read/cache"
)

func TestIndexedSnapshotReplacement(t *testing.T) {
	ctx := context.Background()
	db := sqlite.New(t, "CREATE TABLE facts(campaign_id INTEGER, amount INTEGER)", "INSERT INTO facts VALUES(1,10),(2,20)")
	native, _ := indexedFixtureCache()
	const identity = "SELECT campaign_id,amount FROM facts"
	publish := func() error {
		_, err := native.IndexByWithResult(ctx, db.DB, "campaign_id", identity, nil)
		return err
	}
	replay := func(hit bool, ids ...any) []coverageRow {
		t.Helper()
		query := identity + " WHERE campaign_id IN (" + strings.TrimSuffix(strings.Repeat("?,", len(ids)), ",") + ")"
		matcher := &cache.ParmetrizedQuery{SQL: query, IdentitySQL: identity, By: "campaign_id", In: ids}
		stats := &cache.Stats{}
		reader, err := read.New(ctx, db.DB, query, func() any { return &coverageRow{} }, read.WithCache(native), read.WithInMatcher(matcher), read.WithCacheStats(stats), read.WithCacheOnly(true))
		require.NoError(t, err)
		var result []coverageRow
		err = reader.QueryAll(ctx, func(v any) error {
			result = append(result, *v.(*coverageRow))
			return nil
		}, ids...)
		if hit {
			require.NoError(t, err)
		} else {
			require.ErrorIs(t, err, cache.ErrMiss)
		}
		require.Equal(t, hit, stats.FoundWarmup)
		return result
	}
	require.NoError(t, publish())
	before := []coverageRow{{1, 10}, {2, 20}}
	require.Equal(t, before, replay(true, 1, 2))
	db.Exec(t, "UPDATE facts SET amount=11 WHERE campaign_id=1", "DELETE FROM facts WHERE campaign_id=2")

	write := native.putFn
	refused := errors.New("marker write failed")
	native.putFn = func(key *as.Key, bins as.BinMap) error {
		if _, marker := bins[completeBin]; marker {
			return refused
		}
		return write(key, bins)
	}
	require.ErrorIs(t, publish(), refused)
	require.Equal(t, before, replay(true, 1, 2), "a failed publication must leave the old groups intact")
	native.putFn = write

	// Commit the replacement after a read has acquired the old marker, just
	// before it fetches the groups. That read must finish on its own snapshot.
	get := native.getRecordFn
	var once sync.Once
	var publishErr error
	native.getRecordFn = func(key *as.Key, bins ...string) (*as.Record, error) {
		if strings.HasPrefix(key.Value().String(), "campaign_id#\"") {
			once.Do(func() { publishErr = publish() })
		}
		return get(key, bins...)
	}
	require.Equal(t, before, replay(true, 1, 2), "an in-flight read must use one publication")
	require.NoError(t, publishErr)
	native.getRecordFn = get
	require.Equal(t, []coverageRow{{1, 11}}, replay(true, 1))
	require.Empty(t, replay(false, 1, 2), "the removed group must not be served from an older generation")
	db.Exec(t, "DELETE FROM facts")
	require.NoError(t, publish())
	db.Exec(t, "DROP TABLE facts")
	require.Empty(t, replay(false, 1, 2), "an empty replacement must retire every group")
}

func TestIndexedGenerationIdentity(t *testing.T) {
	ctx := context.Background()
	db := sqlite.New(t, "CREATE TABLE facts(campaign_id INTEGER)", "INSERT INTO facts VALUES(1)")
	native, _ := indexedFixtureCache()
	index := func(sql string) *cache.IndexByResult {
		t.Helper()
		result, err := native.IndexByWithResult(ctx, db.DB, "campaign_id", sql, nil)
		require.NoError(t, err)
		return result
	}
	const first = "/* owner:metrics:g1 */"
	const second = "/* owner:metrics:g2 */"
	old := index(first + "\n SELECT campaign_id FROM facts")
	reformatted := index(first + " SELECT  campaign_id\nFROM facts")
	require.Equal(t, old.MarkerKey, reformatted.MarkerKey)
	current := index(second + "\n SELECT campaign_id FROM facts")
	require.NotEqual(t, old.MarkerKey, current.MarkerKey)
}

func TestIndexedReplayAcrossChunks(t *testing.T) {
	ctx := context.Background()
	db := sqlite.New(t, "CREATE TABLE facts(id INTEGER, label TEXT)")
	label := strings.Repeat("x", availableSize/2)
	_, err := db.DB.Exec("INSERT INTO facts VALUES(1,?),(1,?),(1,?)", label+"a", label+"b", label+"c")
	require.NoError(t, err)
	const identity = "SELECT id,label FROM facts ORDER BY id,label"
	native, _ := indexedFixtureCache()
	_, err = native.IndexBy(ctx, db.DB, "id", identity, nil)
	require.NoError(t, err)
	db.Exec(t, "DROP TABLE facts")
	type row struct {
		ID    int
		Label string
	}
	query := "SELECT id,label FROM facts WHERE id=? ORDER BY id,label"
	matcher := &cache.ParmetrizedQuery{SQL: query, IdentitySQL: identity, By: "id", In: []any{1}}
	reader, err := read.New(ctx, db.DB, query, func() any { return &row{} }, read.WithCache(native), read.WithInMatcher(matcher))
	require.NoError(t, err)
	var suffixes []string
	require.NoError(t, reader.QueryAll(ctx, func(v any) error {
		suffixes = append(suffixes, strings.TrimPrefix(v.(*row).Label, label))
		return nil
	}, 1))
	require.Equal(t, []string{"a", "b", "c"}, suffixes)
}

func TestPartialLookupPinsCoverageAndRowsToOneGeneration(t *testing.T) {
	ctx := t.Context()
	db := sqlite.New(t, "CREATE TABLE facts(campaign_id INTEGER, amount INTEGER)", "INSERT INTO facts VALUES(1,10)")
	native, _ := indexedFixtureCache()
	const identity = "SELECT campaign_id,amount FROM facts"
	publish := func(keys ...any) error {
		_, err := native.IndexByPopulation(ctx, db.DB, "campaign_id", identity, nil, keys)
		return err
	}
	require.NoError(t, publish(1, 2))
	db.Exec(t, "DELETE FROM facts")
	db.Exec(t, "INSERT INTO facts VALUES(3,30)")
	coverage := &cache.IndexCoverage{}
	lookup := func(ctx context.Context) ([]coverageRow, error) {
		const query = identity + " WHERE campaign_id IN (?,?,?)"
		matcher := &cache.ParmetrizedQuery{By: "campaign_id", In: []any{1, 2, 3}, SQL: query, IdentitySQL: identity, Coverage: coverage}
		reader, err := read.New(ctx, db.DB, query, func() any { return &coverageRow{} }, read.WithCache(native), read.WithInMatcher(matcher), read.WithCacheOnly(true))
		if err != nil {
			return nil, err
		}
		var rows []coverageRow
		err = reader.QueryAll(ctx, func(v any) error { rows = append(rows, *v.(*coverageRow)); return nil }, 1, 2, 3)
		return rows, err
	}
	get := native.getRecordFn
	var once sync.Once
	var markerReads, groupReads, otherReads atomic.Int32
	var publishErr error
	native.getRecordFn = func(key *as.Key, bins ...string) (*as.Record, error) {
		if strings.HasPrefix(key.Value().String(), "campaign_id#\"") {
			groupReads.Add(1)
			once.Do(func() { publishErr = publish(2, 3) })
		} else if strings.HasPrefix(key.Value().String(), "campaign_id#") {
			markerReads.Add(1)
		} else {
			otherReads.Add(1)
		}
		return get(key, bins...)
	}
	rows, err := lookup(ctx)
	require.NoError(t, err)
	require.NoError(t, publishErr)
	require.Equal(t, []coverageRow{{1, 10}}, rows)
	require.Equal(t, []any{1, 2}, coverage.Values)
	require.EqualValues(t, 1, markerReads.Load())
	require.EqualValues(t, 3, groupReads.Load())
	require.Zero(t, otherReads.Load(), "a publication lookup must not read the lazy key")
	old := coverage.Generation
	native.getRecordFn = get
	db.Exec(t, "DROP TABLE facts")
	rows, err = lookup(ctx)
	require.NoError(t, err)
	require.Equal(t, []coverageRow{{3, 30}}, rows)
	require.Equal(t, []any{2, 3}, coverage.Values)
	require.NotEqual(t, old, coverage.Generation)
	sentinel := errors.New("fixture group read failed")
	native.getRecordFn = func(key *as.Key, bins ...string) (*as.Record, error) {
		if strings.HasPrefix(key.Value().String(), "campaign_id#\"") {
			return nil, sentinel
		}
		return get(key, bins...)
	}
	rows, err = lookup(ctx)
	require.ErrorIs(t, err, sentinel)
	require.Empty(t, rows)
	require.Empty(t, coverage.Generation)
	canceled, cancel := context.WithCancel(ctx)
	defer cancel()
	native.getRecordFn = func(key *as.Key, bins ...string) (*as.Record, error) {
		if strings.HasPrefix(key.Value().String(), "campaign_id#\"") {
			cancel()
		}
		return get(key, bins...)
	}
	rows, err = lookup(canceled)
	require.ErrorIs(t, err, context.Canceled)
	require.Empty(t, rows)
	require.Empty(t, coverage.Generation)
}
