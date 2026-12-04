package read

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"github.com/viant/sqlx/io/read/cache"
	"github.com/viant/sqlx/option"
	goIo "io"
	"reflect"
)

// Reader represents generic query reader
type (
	Reader struct {
		options
		query          string
		newRow         func() interface{}
		targetType     reflect.Type
		stmt           *sql.Stmt
		rows           *sql.Rows
		shallDeref     bool
		materialized   bool
		sourceFailed   bool
		sourceFailure  *SourceError
		suppliedStmt   bool
		targetDatatype string
		row            *bufferEntry
	}

	bufferEntry struct {
		row    *interface{}
		values *[]interface{}
	}
)

// QuerySingle returns single row
func (r *Reader) QuerySingle(ctx context.Context, emit func(row interface{}) error, args ...interface{}) error {
	if r.tx != nil && (r.cache != nil || r.cacheOnly) {
		return ErrTransactionCache
	}
	if r.cacheOnly {
		return fmt.Errorf("cache-only reading requires QueryAll")
	}
	if err := r.queryScope.Validate(r.query, args); err != nil {
		return err
	}
	if !r.directQuery() {
		if err := r.ensureStmt(ctx); err != nil {
			return err
		}
	}

	rows, err := r.queryRows(ctx, args...)
	if err != nil {
		return fmt.Errorf("failed to run query: %v, due to %w", r.query, err)
	}

	defer rows.Close()
	newRows, err := NewRows(rows, nil, nil, nil)
	if err != nil {
		return err
	}

	var mapper RowMapper
	if rows.Next() {
		if err = r.read(ctx, newRows, &mapper, emit, nil); err != nil {
			return err
		}
	}
	return rows.Err()
}

func (r *Reader) queryAll(ctx context.Context, emit func(row interface{}) error, args ...interface{}) error {
	if r.tx != nil && (r.cache != nil || r.cacheOnly) {
		return ErrTransactionCache
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if err := r.queryScope.Validate(r.query, args); err != nil {
		return err
	}
	entry, err := r.cacheEntry(ctx, r.query, args)
	if err != nil {
		return fmt.Errorf("failed to cache entry: %w", err)
	}

	rows, source, err := r.createSource(ctx, entry, args, r.inMatcher)
	if err != nil {
		if entry != nil && r.cache != nil {
			_ = r.cache.Rollback(context.WithoutCancel(ctx), entry)
		}
		return fmt.Errorf("failed to create stmt source: %w", err)
	}

	if err = r.applyRowsIfNeeded(entry, rows); err != nil {
		if source != nil {
			_ = source.Rollback(context.WithoutCancel(ctx))
		}
		return fmt.Errorf("failed to assign rows: %w", err)
	}

	if err = r.readAll(ctx, emit, entry, source); err != nil {
		return fmt.Errorf("failed to read all: %w", err)
	}

	if rows != nil && rows.Err() != nil {
		return fmt.Errorf("encountered rows error: %w", rows.Err())
	}

	return nil
}

func (r *Reader) createSource(ctx context.Context, entry *cache.Entry, args []interface{}, matcher *cache.ParmetrizedQuery) (*sql.Rows, cache.Source, error) {
	if entry == nil || !entry.Has() || len(entry.Meta.Fields) == 0 {
		if r.cacheOnly {
			return nil, nil, cache.ErrMiss
		}
		if !r.directQuery() {
			if err := r.ensureStmt(ctx); err != nil {
				r.sourceFailed = true
				r.noteSourceFailure("prepare", err)
				return nil, nil, err
			}
		}

		rows, err := r.queryRows(ctx, args...)
		if err != nil {
			r.sourceFailed = true
			failure := fmt.Errorf("failed to run query: %v, due to %w", r.query, err)
			r.noteSourceFailure("query", failure)
			return nil, nil, failure
		}

		source, err := NewRows(rows, r.cache, entry, nil)
		if err != nil {
			return nil, nil, err
		}
		source.cleanupErrorProvenance = r.cleanupErrorProvenance

		return rows, withWindow(source, matcher, entry), nil
	}

	source, err := r.cache.AsSource(ctx, entry)
	if err != nil {
		return nil, nil, err
	}

	return nil, withWindow(source, matcher, entry), nil
}

// ReadAll read all
func (r *Reader) ReadAll(ctx context.Context, rows *sql.Rows, emit func(row interface{}) error, options ...option.Option) error {
	cacheEntry := r.getCacheEntry(options)
	readerRows, err := NewRows(rows, r.cache, cacheEntry, nil)
	if err != nil {
		return err
	}
	readerRows.cleanupErrorProvenance = r.cleanupErrorProvenance

	if err = r.readAll(ctx, emit, cacheEntry, withWindow(readerRows, r.inMatcher, cacheEntry)); err != nil {
		return err
	}

	return rows.Err()
}

func (r *Reader) readAll(ctx context.Context, emit func(row interface{}) error, cacheEntry *cache.Entry, source cache.Source) error {
	var err error
	var mapper RowMapper
	closed := false
	defer func() {
		if !closed {
			_ = source.Rollback(context.WithoutCancel(ctx))
		}
	}()

	for err == nil && source.Next() {
		if err = ctx.Err(); err != nil {
			break
		}
		err = r.read(ctx, source, &mapper, emit, cacheEntry)
		if err != nil && !errors.Is(err, sql.ErrNoRows) && !errors.Is(err, goIo.EOF) {
			err = fmt.Errorf("failed to read row: %w", err)
		}
	}
	if r.row != nil && r.inMatcher != nil && r.inMatcher.OnSkip != nil {
		r.materialized = true
		_ = r.inMatcher.OnSkip(*r.row.values)
	}
	if err == nil {
		err = ctx.Err()
	}
	if err == nil && source.Err() != nil {
		// Only database iteration failures may reconnect, never cache failures.
		r.sourceFailed = cacheEntry == nil || !cacheEntry.Has()
		err = fmt.Errorf("source err: %w", source.Err())
	}
	if err == nil || errors.Is(err, goIo.EOF) {
		err = source.Close(ctx)
		if r.cleanupErrorProvenance {
			err = cleanupError(err)
		}
		closed = err == nil
		return err
	}
	return err
}

func (r *Reader) getCacheEntry(options []option.Option) *cache.Entry {
	var dataCacheEntry *cache.Entry
	for _, o := range options {
		switch actual := o.(type) {
		case *cache.Entry:
			dataCacheEntry = actual
		}
	}
	return dataCacheEntry
}

// QueryAllWithSlice query all with a slice
func (r *Reader) QueryAllWithSlice(ctx context.Context, emit func(row []interface{}) error, args ...interface{}) error {
	return r.QueryAll(ctx, func(row interface{}) error {
		aSlice, ok := row.([]interface{})
		if !ok {
			return fmt.Errorf("expected %T, but had %T", aSlice, row)
		}
		return emit(aSlice)
	}, args...)
}

// QueryAllWithMap query all with a map
func (r *Reader) QueryAllWithMap(ctx context.Context, emit func(row map[string]interface{}) error, args ...interface{}) error {
	return r.QueryAll(ctx, func(row interface{}) error {
		aMap, ok := row.(map[string]interface{})
		if !ok {
			return fmt.Errorf("expected %T, but had %T", aMap, row)
		}
		return emit(aMap)
	}, args...)
}

func (r *Reader) read(ctx context.Context, source cache.Source, mapperPtr *RowMapper, emit func(row interface{}) error, cacheEntry *cache.Entry) error {
	r.materialized = true
	row, values, err := r.prepareRow(source, mapperPtr)
	if err != nil {
		return fmt.Errorf("failed to prepare row: %w", err)
	}

	typeMatches, err := source.CheckType(ctx, values)
	if err != nil {
		return fmt.Errorf("failed to check cache type: %w", err)
	}
	if !typeMatches {
		return fmt.Errorf("invalid cache type")
	}

	scanner := source.Scanner(ctx)
	skipped := false
	if err = scanner(values...); err != nil {
		if errors.Is(err, goIo.EOF) {
			return err
		}
		_, ok := err.(SkipError)
		if !ok {
			return fmt.Errorf("failed to scan %v, due to %w", r.query, err)
		}
		err = nil
		skipped = true
	}

	if err = r.addToEntry(ctx, cacheEntry, values); err != nil {
		return fmt.Errorf("failed to add entry: %w", err)
	}

	if skipped {
		return source.Err()
	}

	if err = r.ensureDereferences(row, source, values); err != nil {
		return fmt.Errorf("ensureDereferences: %w", err)
	}

	if err = emit(row); err != nil {
		return fmt.Errorf("failed to emit row: %w", err)
	}

	r.row = nil

	return source.Err()
}

func (r *Reader) addToEntry(ctx context.Context, cacheEntry *cache.Entry, values []interface{}) error {
	if cacheEntry == nil {
		return nil
	}

	if cacheEntry.Has() {
		return nil
	}

	return r.cache.AddValues(ctx, cacheEntry, values)
}

func (r *Reader) prepareRow(source cache.Source, mapperPtr *RowMapper) (row interface{}, values []interface{}, err error) {
	if r.row != nil {
		return *r.row.row, *r.row.values, nil
	}

	newRow := r.newRow()
	r.ensureTargetType(newRow)
	mapper, err := r.ensureRowMapper(source, mapperPtr)
	if err != nil {
		return nil, nil, err
	}

	rowValues, err := mapper(newRow)
	if err != nil {
		return nil, nil, err
	}

	r.row = &bufferEntry{
		row:    &newRow,
		values: &rowValues,
	}

	return newRow, rowValues, nil
}

func (r *Reader) ensureDereferences(row interface{}, source cache.Source, rowValues []interface{}) error {
	if !r.shallDeref {
		return nil
	}

	columns, err := source.ConvertColumns() //TODO: Handle error
	if err != nil {
		return err
	}
	xTypes := source.XTypes()
	for i, value := range rowValues {
		rowValues[i] = (xTypes)[i].Deref(value)
	}

	switch actual := row.(type) {
	case map[string]interface{}:
		for i, column := range columns {
			actual[column.Name()] = rowValues[i]
		}
	case []interface{}:
		copy(actual, rowValues)
	}

	return nil
}

func (r *Reader) ensureRowMapper(source cache.Source, mapperPtr *RowMapper) (RowMapper, error) {
	if *mapperPtr != nil {
		return *mapperPtr, nil
	}

	columns, err := source.ConvertColumns()
	if err != nil {
		return nil, err
	}
	if r.columnsObserver != nil {
		if err := r.columnsObserver(columns); err != nil {
			return nil, err
		}
	}

	var mapper RowMapper

	opts := make([]Option, 0)
	if r.mapperCache != nil {
		opts = append(opts, WithMapperCache(r.mapperCache))
	}
	if r.disableMapperCache {
		opts = append(opts, WithDisableMapperCache(r.disableMapperCache))
	}
	if r.inlineType {
		opts = append(opts, WithInlineType(r.inlineType))
	}

	if mapper, err = r.getRowMapper(columns, r.targetType, r.unmappedFn, opts...); err != nil {
		return nil, fmt.Errorf("failed to get row mapper, due to %w", err)
	}
	*mapperPtr = mapper
	return mapper, nil
}

// Stmt returns *sql.Stmt associated with Reader
func (r *Reader) Stmt() *sql.Stmt {
	return r.stmt
}

func (r *Reader) cacheEntry(ctx context.Context, sql string, args []interface{}) (*cache.Entry, error) {
	if r.cacheOnly {
		if r.cache == nil {
			return nil, cache.ErrMiss
		}
		lookup, ok := r.cache.(cache.Lookup)
		if !ok {
			return nil, cache.ErrLookupUnsupported
		}
		return lookup.Lookup(ctx, sql, args, r.inMatcher, r.cacheStats, r.cacheRefresh)
	}
	if r.cache != nil {
		matcher := r.inMatcher
		if matcher != nil && matcher.Coverage != nil {
			// Some read-through caches probe a read-only backend internally.
			// The SQL caller still needs its whole query on a partial miss.
			*matcher.Coverage = cache.IndexCoverage{}
			copy := *matcher
			copy.Coverage = nil
			matcher = &copy
		}
		entry, err := r.cache.Get(ctx, sql, args, matcher, r.cacheStats, r.cacheRefresh)
		return entry, err
	}

	return nil, nil
}

func (r *Reader) applyRowsIfNeeded(entry *cache.Entry, rows *sql.Rows) error {
	if entry == nil {
		return nil
	}

	return r.cache.AssignRows(entry, rows)
}

func (r *Reader) ensureStmt(ctx context.Context) error {
	if r.stmt != nil {
		return nil
	}

	var stmt *sql.Stmt
	var err error
	if r.tx != nil {
		stmt, err = r.tx.PrepareContext(ctx, r.query)
	} else {
		stmt, err = r.db.PrepareContext(ctx, r.query)
	}
	if showSQL {
		fmt.Println(r.query)
	}
	if err != nil {
		return fmt.Errorf("failed to prepare context: %w", err)
	}

	r.stmt = stmt
	return nil
}

func (r *Reader) directQuery() bool {
	return r.stmt == nil && r.dialect != nil && r.dialect.DirectQuery
}

func (r *Reader) queryRows(ctx context.Context, args ...interface{}) (*sql.Rows, error) {
	if r.directQuery() {
		if showSQL {
			fmt.Println(r.query)
		}
		if r.tx != nil {
			return r.tx.QueryContext(ctx, r.query, args...)
		}
		return r.db.QueryContext(ctx, r.query, args...)
	}
	return r.stmt.QueryContext(ctx, args...)
}

func (r *Reader) ensureTargetType(row interface{}) {
	if r.targetType != nil {
		return
	}

	r.targetType = reflect.TypeOf(row)
	r.targetDatatype = r.targetType.String()
	r.shallDeref = r.targetType.Kind() == reflect.Map || r.targetType.Kind() == reflect.Slice
}

// New creates a records to a structs reader
func New(ctx context.Context, db *sql.DB, query string, newRow func() interface{}, options ...Option) (*Reader, error) {
	options = append(options, WithDB(db))
	newStmt := NewStmt(nil, newRow, options...)
	if newStmt.dialect != nil {
		query = newStmt.dialect.EnsurePlaceholders(query)
	}
	newStmt.query = query
	return newStmt, nil
}

// NewStmt creates a statement reader
func NewStmt(stmt *sql.Stmt, newRow func() interface{}, opts ...Option) *Reader {
	result := &Reader{
		newRow:       newRow,
		stmt:         stmt,
		suppliedStmt: stmt != nil,
	}
	result.apply(opts)
	return result
}

// NewMap creates records to map reader
func NewMap(ctx context.Context, db *sql.DB, query string, options ...Option) (*Reader, error) {
	return New(ctx, db, query, func() interface{} {
		return make(map[string]interface{})
	}, options...)
}

// NewSlice create records to a slice reader
func NewSlice(ctx context.Context, db *sql.DB, query string, columns int, options ...Option) (*Reader, error) {
	return New(ctx, db, query, func() interface{} {
		return make([]interface{}, columns)
	}, options...)
}
