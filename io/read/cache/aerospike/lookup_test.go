package aerospike

import (
	"context"
	"errors"
	"testing"
	"time"

	as "github.com/aerospike/aerospike-client-go"
	"github.com/aerospike/aerospike-client-go/types"
	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
	"github.com/viant/sqlx/internal/testharness/sqlite"
	"github.com/viant/sqlx/io/read"
	"github.com/viant/sqlx/io/read/cache"
)

func TestCacheOnlyIndexedRead(t *testing.T) {
	ctx := context.Background()
	db := sqlite.New(t, "CREATE TABLE facts(campaign_id INTEGER, amount INTEGER)", "INSERT INTO facts VALUES(7, 41)")
	native, records := indexedFixtureCache()
	const identity = "SELECT campaign_id,amount FROM facts"
	_, err := native.IndexBy(ctx, db.DB, "campaign_id", identity, nil)
	require.NoError(t, err)
	db.Exec(t, "DROP TABLE facts")
	native.putFn = func(*as.Key, as.BinMap) error {
		t.Error("cache-only read wrote a record")
		return errors.New("unexpected write")
	}

	for _, tc := range []struct {
		name, identity string
		id             int
		want           []coverageRow
		miss           bool
	}{
		{"published rows", identity, 7, []coverageRow{{7, 41}}, false},
		{"absent group", identity, 42, nil, true},
		{"unpublished result", identity + " WHERE amount > 0", 7, nil, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			const query = identity + " WHERE campaign_id=?"
			stats := &cache.Stats{}
			matcher := &cache.ParmetrizedQuery{SQL: query, IdentitySQL: tc.identity, By: "campaign_id", In: []any{tc.id}}
			reader, err := read.New(ctx, db.DB, query, func() any { return &coverageRow{} }, read.WithCache(native), read.WithInMatcher(matcher), read.WithCacheOnly(true), read.WithCacheStats(stats))
			require.NoError(t, err)
			var rows []coverageRow
			err = reader.QueryAll(ctx, func(v any) error { rows = append(rows, *v.(*coverageRow)); return nil }, tc.id)
			if tc.miss {
				require.ErrorIs(t, err, cache.ErrMiss)
			} else {
				require.NoError(t, err)
			}
			require.Equal(t, tc.want, rows)
			require.Equal(t, !tc.miss, stats.FoundWarmup)
			require.Nil(t, reader.Stmt())
		})
	}
	require.Len(t, records, 2, "one group and its marker")
}

func TestIndexedReadAfterGroupEviction(t *testing.T) {
	ctx := t.Context()
	db := sqlite.New(t, "CREATE TABLE facts(campaign_id INTEGER, amount INTEGER)", "INSERT INTO facts VALUES(101,10),(109,24)")
	native, records := indexedFixtureCache()
	const identity = "SELECT campaign_id,amount FROM facts"
	publication, err := native.IndexByWithResult(ctx, db.DB, "campaign_id", identity, nil)
	require.NoError(t, err)
	marker, err := native.key(publication.MarkerKey)
	require.NoError(t, err)
	generation := records[marker.String()][completeBin].(string)
	groupKey := func(id string) *as.Key {
		t.Helper()
		key, err := native.key(native.columnValueURL("campaign_id", []byte(id), publication.WarmupKey+"#"+generation))
		require.NoError(t, err)
		require.Contains(t, records, key.String())
		return key
	}
	kept, evicted := groupKey("101"), groupKey("109")
	delete(records, evicted.String())
	db.Exec(t, "UPDATE facts SET amount=11 WHERE campaign_id=101")

	lookup := func(cacheOnly bool, wantErr error) []coverageRow {
		t.Helper()
		const query = identity + " WHERE campaign_id IN (?,?) ORDER BY campaign_id"
		matcher := &cache.ParmetrizedQuery{SQL: query, IdentitySQL: identity, By: "campaign_id", In: []any{109, 101}}
		stats := &cache.Stats{}
		reader, err := read.New(ctx, db.DB, query, func() any { return &coverageRow{} }, read.WithCache(native), read.WithInMatcher(matcher), read.WithCacheOnly(cacheOnly), read.WithCacheStats(stats))
		require.NoError(t, err)
		var rows []coverageRow
		err = reader.QueryAll(ctx, func(v any) error { rows = append(rows, *v.(*coverageRow)); return nil }, matcher.In...)
		require.ErrorIs(t, err, wantErr)
		require.False(t, stats.FoundWarmup)
		require.False(t, stats.FoundLazy)
		return rows
	}
	require.Empty(t, lookup(true, cache.ErrMiss))

	// A missing first group must not mask a backend error for the next group.
	get := native.getRecordFn
	timeout := types.NewAerospikeError(types.TIMEOUT)
	native.getRecordFn = func(key *as.Key, bins ...string) (*as.Record, error) {
		if key.String() == kept.String() {
			return nil, timeout
		}
		return get(key, bins...)
	}
	require.Empty(t, lookup(true, timeout))
	native.getRecordFn = get

	// The changed amount proves fallback fetched even the group still in cache.
	require.Equal(t, []coverageRow{{101, 11}, {109, 24}}, lookup(false, nil))
}

func TestCacheOnlyExactRead(t *testing.T) {
	ctx := context.Background()
	db := sqlite.New(t, "CREATE TABLE facts(campaign_id INTEGER, amount INTEGER)", "INSERT INTO facts VALUES(7, 41)")
	native, records := indexedFixtureCache()
	const query = "SELECT campaign_id,amount FROM facts WHERE campaign_id=?"
	writer, err := read.New(ctx, db.DB, query, func() any { return &coverageRow{} }, read.WithCache(native))
	require.NoError(t, err)
	require.NoError(t, writer.QueryAll(ctx, func(any) error { return nil }, 7))
	db.Exec(t, "DROP TABLE facts")
	emitErr := errors.New("consumer stopped")
	reader, err := read.New(ctx, db.DB, query, func() any { return &coverageRow{} }, read.WithCache(native), read.WithCacheOnly(true))
	require.NoError(t, err)
	require.ErrorIs(t, reader.QueryAll(ctx, func(any) error { return emitErr }, 7), emitErr)
	_, err = native.Lookup(ctx, query, []any{7}, cache.Refresh(true))
	require.Error(t, err)
	// The key hash normalizes SQL case. An identity mismatch must leave the
	// original record readable, as must rollback on the consumer error above.
	miss, err := native.Lookup(ctx, "select campaign_id,amount FROM facts WHERE campaign_id=?", []any{7})
	require.NoError(t, err)
	require.Nil(t, miss)
	entry, err := native.Lookup(ctx, query, []any{7})
	require.NoError(t, err)
	require.NotNil(t, entry)
	require.True(t, entry.ReadOnly)
	require.Nil(t, entry.WriteCloser)
	require.NoError(t, entry.Close())
	require.Len(t, records, 1)
	require.Nil(t, reader.Stmt())
}

func TestCacheOnlyLookupErrors(t *testing.T) {
	native, _ := indexedFixtureCache()
	for _, cause := range []error{types.NewAerospikeError(types.TIMEOUT), errors.New("transport failed")} {
		native.getRecordFn = func(*as.Key, ...string) (*as.Record, error) { return nil, cause }
		entry, err := native.Lookup(context.Background(), "SELECT 1", nil)
		require.ErrorIs(t, err, cause)
		require.NotErrorIs(t, err, cache.ErrMiss)
		require.Nil(t, entry)
	}
	delay := time.Hour
	native.failureHandler = NewFailureHandler(1, &delay)
	defer native.failureHandler.Close()
	native.failureHandler.HandleFailure()
	native.failureHandler.HandleFailure()
	native.getRecordFn = func(*as.Key, ...string) (*as.Record, error) {
		t.Error("unexpected backend read")
		return nil, types.ErrServerNotAvailable
	}
	_, err := native.Lookup(context.Background(), "SELECT 1", nil)
	var unavailable types.AerospikeError
	require.ErrorAs(t, err, &unavailable)
	require.Equal(t, types.SERVER_NOT_AVAILABLE, unavailable.ResultCode())
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	_, err = native.Lookup(ctx, "SELECT 1", nil)
	require.ErrorIs(t, err, context.Canceled)
}

func TestCacheOnlyContinuationFailure(t *testing.T) {
	ctx := context.Background()
	db := sqlite.New(t, "CREATE TABLE facts(campaign_id INTEGER, amount INTEGER)", "INSERT INTO facts VALUES(7, 41)")
	native, records := indexedFixtureCache()
	const query = "SELECT campaign_id,amount FROM facts WHERE campaign_id=?"
	writer, err := read.New(ctx, db.DB, query, func() any { return &coverageRow{} }, read.WithCache(native))
	require.NoError(t, err)
	require.NoError(t, writer.QueryAll(ctx, func(any) error { return nil }, 7))
	db.Exec(t, "DROP TABLE facts")
	for _, root := range records {
		root[childBin] = "next-chunk"
	}
	get := native.getRecordFn
	transportErr := types.NewAerospikeError(types.TIMEOUT)
	native.getRecordFn = func(key *as.Key, bins ...string) (*as.Record, error) {
		if key.Value().String() == "next-chunk" {
			return nil, transportErr
		}
		return get(key, bins...)
	}
	reader, err := read.New(ctx, db.DB, query, func() any { return &coverageRow{} }, read.WithCacheOnly(true), read.WithCache(native))
	require.NoError(t, err)
	rows := 0
	err = reader.QueryAll(ctx, func(any) error { rows++; return nil }, 7)
	require.ErrorIs(t, err, transportErr)
	require.Equal(t, 1, rows, "first chunk was consumed before the backend failed")
	require.Nil(t, reader.Stmt())
	require.Len(t, records, 1, "failed read must not remove the source record")
}

func TestNativeCacheOnlyExpiry(t *testing.T) {
	client, namespace := dedicatedCacheServer(t)
	native, err := New(namespace, "sqlx_lookup_expiry", client, 2)
	require.NoError(t, err)
	native.identityPrefix = uuid.NewString() + "/"
	var lazy int
	native.SetCreationObserver(func(kind string, count int) {
		if kind == cache.CreationLazy {
			lazy += count
		}
	})
	ctx := context.Background()
	db := sqlite.New(t, "CREATE TABLE facts(campaign_id INTEGER, amount INTEGER)", "INSERT INTO facts VALUES(7, 41)")
	const identity = "SELECT campaign_id,amount FROM facts"
	_, err = native.IndexBy(ctx, db.DB, "campaign_id", identity, nil)
	require.NoError(t, err)
	db.Exec(t, "DROP TABLE facts")
	query := identity + " WHERE campaign_id=?"
	matcher := &cache.ParmetrizedQuery{SQL: query, IdentitySQL: identity, In: []any{7}, By: "campaign_id"}
	reader, err := read.New(ctx, db.DB, query, func() any { return &coverageRow{} }, read.WithCache(native), read.WithInMatcher(matcher), read.WithCacheOnly(true))
	require.NoError(t, err)
	var rows []coverageRow
	require.NoError(t, reader.QueryAll(ctx, func(v any) error { rows = append(rows, *v.(*coverageRow)); return nil }, 7))
	require.Equal(t, []coverageRow{{7, 41}}, rows)
	require.Eventually(t, func() bool {
		readErr := reader.QueryAll(ctx, func(any) error { return nil }, 7)
		return errors.Is(readErr, cache.ErrMiss)
	}, 6*time.Second, 100*time.Millisecond)
	require.Nil(t, reader.Stmt())
	require.Zero(t, lazy)
}

func TestCacheOnlyExactZeroBinds(t *testing.T) {
	ctx := context.Background()
	db := sqlite.New(t, "CREATE TABLE facts(campaign_id INTEGER, amount INTEGER)", "INSERT INTO facts VALUES(7, 41)")
	const query = "SELECT campaign_id,amount FROM facts"
	for _, warmup := range []bool{true, false} {
		native, _ := indexedFixtureCache()
		if warmup {
			_, err := native.IndexBy(ctx, db.DB, "", query, nil)
			require.NoError(t, err)
		} else {
			writer, err := read.New(ctx, db.DB, query, func() any { return &coverageRow{} }, read.WithCache(native))
			require.NoError(t, err)
			require.NoError(t, writer.QueryAll(ctx, func(any) error { return nil }))
		}
		for _, args := range [][]any{nil, {}} {
			entry, err := native.Lookup(ctx, query, args)
			require.NoError(t, err)
			require.NotNil(t, entry, "warmup=%t args=%#v", warmup, args)
			require.True(t, entry.ReadOnly)
			require.NoError(t, entry.Close())
		}
	}
}
