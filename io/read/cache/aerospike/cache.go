package aerospike

import (
	"bytes"
	"compress/gzip"
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	as "github.com/aerospike/aerospike-client-go"
	"github.com/aerospike/aerospike-client-go/types"
	"github.com/google/uuid"
	"github.com/viant/parsly/matcher"
	"github.com/viant/sqlparser"
	"github.com/viant/sqlparser/expr"
	"github.com/viant/sqlparser/node"
	"github.com/viant/sqlparser/query"
	"github.com/viant/sqlx/io"
	"github.com/viant/sqlx/io/read/cache"
	"github.com/viant/sqlx/io/read/cache/hash"
	sio "io"
	"os"
	"strconv"
	"strings"
	"sync"
	"time"
	"unicode"
	"unicode/utf8"
)

const (
	sqlBin          = "SQL"
	createdBin      = "CreatedTimeMs"
	expiryBin       = "ExpiryTimeMs"
	argsBin         = "Args"
	dataBin         = "Data"
	compDataBin     = "CData"
	typesBin        = "Type"
	fieldsBin       = "Fields"
	storedFieldsBin = "StoredFields"
	childBin        = "Child"
	columnBin       = "Column"
	completeBin     = "Complete"
)

var cachedBins = []string{createdBin, expiryBin, typesBin, argsBin, sqlBin, dataBin, fieldsBin, storedFieldsBin, compDataBin, childBin, completeBin}

type (
	Cache struct {
		cache.CreationMetrics
		recorder        cache.Recorder
		identityPrefix  string
		client          *as.Client
		getRecordFn     func(key *as.Key, bins ...string) (*as.Record, error)
		putFn           func(key *as.Key, binMap as.BinMap) error
		set             string
		namespace       string
		mux             sync.Mutex
		timeToLiveInSec uint32
		allowSmart      bool
		chanSize        int
		timeoutConfig   *TimeoutConfig
		failureHandler  *FailureHandler
	}
)

func (a *Cache) IndexBy(ctx context.Context, db *sql.DB, column, SQL string, args []interface{}, options ...interface{}) (int, error) {
	result, err := a.IndexByWithResult(ctx, db, column, SQL, args, options...)
	if result == nil {
		return 0, err
	}
	count := result.GroupsWritten
	if column != "" && err == nil {
		count++
	}
	return count, err
}

func (a *Cache) IndexByWithResult(ctx context.Context, db *sql.DB, column, SQL string, args []interface{}, options ...interface{}) (*cache.IndexByResult, error) {
	if args == nil {
		args = []interface{}{}
	}

	population, err := newIndexPopulation(column, options)
	if err != nil {
		return nil, err
	}
	querySQL, isOrdered := tryOrderedSQL(SQL, column)
	rows, err := db.QueryContext(ctx, querySQL, args...)
	if err != nil {
		return nil, err
	}

	defer func() {
		_ = rows.Close()
	}()

	columnTypes, err := rows.ColumnTypes()
	if err != nil {
		return nil, err
	}

	fields, err := cache.ColumnsToFields(io.TypesToColumns(columnTypes))
	if err != nil {
		return nil, err
	}

	identitySQL, identityArgs, argsMarshal, meta, err := a.resolveIndexIdentity(SQL, args, options...)
	if err != nil {
		return nil, err
	}
	executionArgs, err := json.Marshal(args)
	if err != nil {
		return nil, err
	}
	complete := SQL == identitySQL && bytes.Equal(executionArgs, argsMarshal)
	canonicalization := "exact_query"
	// A non-indexed warmup populates the ordinary query cache, whose metadata
	// is matched against the original SQL. Indexed warmup has its own canonical
	// identity shared by index writes and indexed lookups.
	if column != "" {
		identitySQL, argsMarshal, canonicalization = canonicalWarmupIdentity(identitySQL, argsMarshal)
	}
	URL, err := a.identityURL(identitySQL, identityArgs, argsMarshal)
	if err != nil {
		return nil, err
	}
	result := &cache.IndexByResult{WarmupKey: URL}
	a.logWarmupIdentityResolved("index_write", column, URL, identitySQL, argsMarshal, canonicalization, meta)
	if column != "" {
		result.MarkerKey = a.columnURL(URL, column)
		a.logWarmupMarker("IndexBy", column, URL, result.MarkerKey)
	}

	fieldMarshal, err := json.Marshal(fields)
	if err != nil {
		return nil, err
	}

	argsStringified := string(argsMarshal)
	fieldsStringified := string(fieldMarshal)
	storedFieldsStringified, err := a.storedFieldsMeta(column, options...)
	if err != nil {
		return nil, err
	}
	metaBin := a.metaBin(identitySQL, argsStringified, fieldsStringified, storedFieldsStringified, column)
	// A fill owns its groups until the marker publishes their generation. Readers
	// already holding the previous marker can finish against the previous groups.
	groupURL := URL
	metaBin[completeBin] = 0
	if column != "" {
		generation := uuid.NewString()
		groupURL += "#" + generation
		if population != nil {
			metaBin[completeBin] = populationPrefix + generation
		} else if complete {
			// Older readers treat this marker as a miss. They must not read
			// legacy group addresses after a new snapshot has been published.
			metaBin[completeBin] = generation
		}
	} else if complete {
		metaBin[completeBin] = 1
	}

	inserted, err := a.fetchAndIndexValues(ctx, fields, column, rows, isOrdered, groupURL, metaBin, population)
	result.GroupsWritten = inserted
	if err != nil {
		return result, err
	}

	if column != "" {
		if err = ctx.Err(); err != nil {
			return result, err
		}
		if err = a.putRowMarker(URL, column, metaBin); err != nil {
			return result, err
		}
		a.RecordCreationContext(ctx, cache.CreationWarmup, inserted+1)
		return result, nil
	}
	a.RecordCreationContext(ctx, cache.CreationWarmup, 1)
	return result, nil
}

func tryOrderedSQL(SQL string, column string) (string, bool) {
	if column == "" {
		return SQL, false
	}

	trimmedSQL := strings.TrimRightFunc(SQL, unicode.IsSpace)
	trimmedSQL = strings.TrimSuffix(trimmedSQL, ";")
	hasTopLevelOrderBy, orderedByColumn := warmupOrderState(trimmedSQL, column)
	if !hasTopLevelOrderBy {
		return trimmedSQL + " ORDER BY " + column, true
	}
	if orderedByColumn {
		return trimmedSQL, true
	}
	if orderByTerms, ok := warmupOuterOrderTerms(trimmedSQL); ok && len(orderByTerms) > 0 {
		return "SELECT * FROM (" + trimmedSQL + ") AS _sqlx_warmup ORDER BY " + column + ", " + strings.Join(orderByTerms, ", "), true
	}
	return "SELECT * FROM (" + trimmedSQL + ") AS _sqlx_warmup ORDER BY " + column, true
}

func warmupOrderState(SQL string, column string) (bool, bool) {
	parsed, err := sqlparser.ParseQuery(SQL)
	if err != nil || parsed == nil {
		lcSQL := strings.ToLower(SQL)
		orderByIndex := strings.LastIndex(lcSQL, "order by")
		if orderByIndex != -1 && orderByIndex > 0 && !matcher.IsWhiteSpace(lcSQL[orderByIndex-1]) {
			orderByIndex = -1
		}
		return orderByIndex != -1, false
	}

	if len(parsed.OrderBy) == 0 {
		return false, false
	}

	return true, warmupFirstOrderMatches(parsed, column)
}

func warmupOuterOrderTerms(SQL string) ([]string, bool) {
	parsed, err := sqlparser.ParseQuery(SQL)
	if err != nil || parsed == nil || len(parsed.OrderBy) == 0 {
		return nil, false
	}
	visible := warmupOuterVisibleOrderTerms(parsed.List)
	result := make([]string, 0, len(parsed.OrderBy))
	for _, item := range parsed.OrderBy {
		text, ok := warmupOuterOrderTerm(item, visible)
		if !ok {
			return nil, false
		}
		result = append(result, text)
	}
	return result, len(result) > 0
}

func warmupOuterOrderTerm(item *query.Item, visible map[string]warmupVisibleOrderTerm) (string, bool) {
	if item == nil || item.Expr == nil {
		return "", false
	}
	identity := expr.Identity(item.Expr)
	if identity == nil {
		return "", false
	}
	base, ok := warmupVisibleOrderMatch(identity, visible)
	if !ok {
		return "", false
	}
	if item.Direction != "" {
		base += " " + item.Direction
	}
	return base, true
}

func warmupFirstOrderMatches(sel *query.Select, column string) bool {
	if sel == nil || len(sel.OrderBy) == 0 {
		return false
	}

	first := sel.OrderBy[0]
	if first == nil {
		return false
	}

	columnKey := normalizeWarmupOrderExpr(column)
	if columnKey == "" {
		return false
	}
	identity := expr.Identity(first.Expr)
	if first.Expr == nil && first.Raw != "" {
		identity = expr.NewSelector(first.Raw)
	}
	if output, ok := warmupVisibleOrderMatch(identity, warmupOuterVisibleOrderTerms(sel.List)); ok {
		return normalizeWarmupOrderExpr(output) == columnKey
	}
	// A sole wildcard exposes source names unchanged. Explicit projections
	// must resolve through their outputs, since an alias can hide the index name.
	if len(sel.List) == 1 && sel.List[0] != nil {
		if _, star := sel.List[0].Expr.(*expr.Star); star {
			if path, ok := warmupIdentityPath(identity); ok {
				return normalizeWarmupOrderExpr(path) == columnKey
			}
		}
	}
	return false
}

func normalizeWarmupOrderExpr(value string) string {
	parts, err := sqlparser.TableIdentifierParts(value)
	if err != nil || len(parts) == 0 {
		return ""
	}
	return strings.ToLower(parts[len(parts)-1])
}

// Keys contain decoded identifier segments, while output retains SQL quoting.
// Encoding the segment list keeps a literal `a.b` distinct from qualified a.b.
func warmupOrderIdentifierKey(value string) string {
	parts, err := sqlparser.TableIdentifierParts(value)
	if err != nil || len(parts) == 0 {
		return ""
	}
	for i := range parts {
		parts[i] = strings.ToLower(parts[i])
	}
	key, _ := json.Marshal(parts)
	return string(key)
}

type warmupVisibleOrderTerm struct {
	output               string
	unqualifiedSourceKey string
}

func warmupOuterVisibleOrderTerms(items query.List) map[string]warmupVisibleOrderTerm {
	type projection struct {
		term      warmupVisibleOrderTerm
		outputKey string
		keys      []string
	}
	var projections []projection
	outputCounts := map[string]int{}
	for _, item := range items {
		output, keys, ok := warmupVisibleOrderProjection(item)
		if !ok {
			continue
		}
		outputKey := warmupOrderIdentifierKey(output)
		if outputKey == "" {
			continue
		}
		term := warmupVisibleOrderTerm{output: output}
		if path, ok := warmupIdentityPath(expr.Identity(item.Expr)); ok {
			if parts, err := sqlparser.TableIdentifierParts(path); err == nil && len(parts) == 1 {
				term.unqualifiedSourceKey = warmupOrderIdentifierKey(path)
			}
		}
		projections = append(projections, projection{term: term, outputKey: outputKey, keys: keys})
		outputCounts[outputKey]++
	}
	result := map[string]warmupVisibleOrderTerm{}
	for _, projection := range projections {
		seen := map[string]bool{}
		for _, rawKey := range projection.keys {
			key := warmupOrderIdentifierKey(rawKey)
			if key == "" || seen[key] {
				continue
			}
			seen[key] = true
			if _, exists := result[key]; exists || outputCounts[projection.outputKey] != 1 {
				// Retain an ambiguity marker so lookup cannot fall back from
				// a conflicting full path to a less specific name.
				result[key] = warmupVisibleOrderTerm{}
				continue
			}
			result[key] = projection.term
		}
	}
	return result
}

func warmupVisibleOrderProjection(item *query.Item) (string, []string, bool) {
	if item == nil || item.Expr == nil {
		return "", nil, false
	}
	output := strings.TrimSpace(item.Alias)
	identity := expr.Identity(item.Expr)
	if output == "" {
		var ok bool
		output, ok = warmupIdentityLeaf(identity)
		if !ok {
			return "", nil, false
		}
	}
	keys := []string{output}
	if identity != nil {
		if full, ok := warmupIdentityPath(identity); ok {
			keys = append(keys, full)
		}
		if leaf, ok := warmupIdentityLeaf(identity); ok {
			keys = append(keys, leaf)
		}
	}
	return output, keys, true
}

func warmupVisibleOrderMatch(identity node.Node, visible map[string]warmupVisibleOrderTerm) (string, bool) {
	for i, rawKey := range warmupOrderLookupKeys(identity) {
		key := warmupOrderIdentifierKey(rawKey)
		if matched, exists := visible[key]; exists {
			if matched.output == "" || i > 0 && matched.unqualifiedSourceKey != key {
				return "", false
			}
			return matched.output, true
		}
	}
	return "", false
}

func warmupOrderLookupKeys(identity node.Node) []string {
	result := make([]string, 0, 2)
	if full, ok := warmupIdentityPath(identity); ok {
		result = append(result, full)
	}
	if leaf, ok := warmupIdentityLeaf(identity); ok {
		if len(result) == 0 || !strings.EqualFold(result[len(result)-1], leaf) {
			result = append(result, leaf)
		}
	}
	return result
}

func warmupIdentityPath(n node.Node) (string, bool) {
	switch actual := n.(type) {
	case *expr.Ident:
		return actual.Name, actual.Name != ""
	case *expr.Selector:
		if actual == nil {
			return "", false
		}
		if actual.X == nil {
			return actual.Name, actual.Name != ""
		}
		prefix, ok := warmupIdentityPath(actual.X)
		if !ok || prefix == "" {
			return actual.Name, actual.Name != ""
		}
		return actual.Name + "." + prefix, true
	default:
		return "", false
	}
}

func warmupIdentityLeaf(n node.Node) (string, bool) {
	switch actual := n.(type) {
	case *expr.Ident:
		return actual.Name, actual.Name != ""
	case *expr.Selector:
		if actual == nil {
			return "", false
		}
		if actual.X == nil {
			return actual.Name, actual.Name != ""
		}
		return warmupIdentityLeaf(actual.X)
	default:
		return "", false
	}
}

func (a *Cache) metaBin(SQL string, argsStringified string, fieldsStringified string, storedFieldsStringified string, column string) as.BinMap {
	metaBin := as.BinMap{
		sqlBin:    SQL,
		argsBin:   argsStringified,
		fieldsBin: fieldsStringified,
		columnBin: column,
	}
	if storedFieldsStringified != "" {
		metaBin[storedFieldsBin] = storedFieldsStringified
	}

	return metaBin
}

func (a *Cache) Rollback(ctx context.Context, entry *cache.Entry) error {
	return a.Delete(ctx, entry)
}

func (a *Cache) AsSource(ctx context.Context, entry *cache.Entry) (cache.Source, error) {
	return &Source{
		cache: a,
		entry: entry,
	}, nil
}

func (a *Cache) AddValues(ctx context.Context, entry *cache.Entry, values []interface{}) error {
	if a.recorder != nil {
		a.recorder.AddValues(values)
	}

	marshal, err := json.Marshal(values)
	if err != nil {
		return err
	}

	return entry.Write(marshal)
}

func (a *Cache) Get(ctx context.Context, SQL string, args []interface{}, options ...interface{}) (*cache.Entry, error) {
	return a.readEntry(ctx, SQL, args, false, options...)
}

// Lookup replays an existing native entry without acquiring a writer or
// invalidating a record. The SQLX reader translates a nil entry to cache.ErrMiss.
func (a *Cache) Lookup(ctx context.Context, SQL string, args []interface{}, options ...interface{}) (*cache.Entry, error) {
	return a.readEntry(ctx, SQL, args, true, options...)
}

func (a *Cache) readEntry(ctx context.Context, SQL string, args []interface{}, readOnly bool, options ...interface{}) (*cache.Entry, error) {
	var query *cache.ParmetrizedQuery
	var cacheStats *cache.Stats
	var refresh bool
	for _, option := range options {
		switch actual := option.(type) {
		case *cache.ParmetrizedQuery:
			query = actual
		case *cache.Stats:
			cacheStats = actual
		case cache.Refresh:
			refresh = bool(actual)
		}
	}

	if query != nil && query.Coverage != nil {
		*query.Coverage = cache.IndexCoverage{}
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}

	if readOnly && refresh {
		return nil, fmt.Errorf("read-only cache lookup cannot refresh")
	}

	if cacheStats == nil {
		cacheStats = &cache.Stats{}
	}
	cacheStats.Init()
	if query != nil {
		query.Init()
	}

	if a.failureHandler != nil && a.failureHandler.IsProbing() {
		cacheStats.FoundLazy, cacheStats.FoundWarmup = false, false
		cacheStats.ErrorType = cache.ErrorTypeCurrentlyNotAvailable
		if readOnly {
			cacheStats.ErrorCode = types.SERVER_NOT_AVAILABLE
			return nil, types.ErrServerNotAvailable
		}
		return nil, nil
	}
	return a.get(ctx, SQL, args, query, cacheStats, refresh, readOnly)
}

func (a *Cache) get(ctx context.Context, SQL string, args []interface{}, columnsInMatcher *cache.ParmetrizedQuery, cacheStats *cache.Stats, refresh, readOnly bool) (*cache.Entry, error) {
	lazyMatch, warmupMatch, err := a.readRecords(SQL, args, columnsInMatcher, cacheStats)
	// Existing exact entries can represent zero binds as either null (lazy)
	// or [] (prewarmed). Try the alternate key only after an exact lookup miss.
	if readOnly && err == nil && ctx.Err() == nil && columnsInMatcher == nil && len(args) == 0 && !lazyMatch.hasKey {
		if args == nil {
			args = []interface{}{}
		} else {
			args = nil
		}
		lazyMatch, _, err = a.readRecords(SQL, args, nil, cacheStats)
	}
	if ctxErr := ctx.Err(); ctxErr != nil {
		return nil, ctxErr
	}
	if refresh {
		if lazyMatch == nil {
			return nil, err
		}
		// Retire both candidates before querying SQL. Merely clearing the lazy
		// match allows a stale warmup to satisfy the forced refresh.
		seen := map[string]bool{}
		for _, match := range []*RecordMatched{warmupMatch, lazyMatch} {
			if match == nil {
				continue
			}
			if match.hasKey && match.key != nil && !seen[match.keyValue] {
				if _, deleteErr := a.client.Delete(a.writePolicy(), match.key); deleteErr != nil {
					return nil, deleteErr
				}
				seen[match.keyValue] = true
			}
			match.hasKey = false
			match.record = nil
		}
	}
	var observed *cache.IndexCoverage
	if readOnly && columnsInMatcher != nil && columnsInMatcher.Coverage != nil &&
		columnsInMatcher.By != "" && len(columnsInMatcher.ByColumns) == 0 && len(columnsInMatcher.In) > 0 &&
		columnsInMatcher.Offset == 0 && columnsInMatcher.Limit == 0 {
		observed = &cache.IndexCoverage{}
		// This caller needs publication evidence. An exact lazy result cannot
		// establish which independent keys belong to the published population.
		lazyMatch = nil
	}
	a.updateCacheStats(lazyMatch, warmupMatch, cacheStats)
	backendErr := err
	cacheStats.ErrorType, cacheStats.ErrorCode, err = a.findActualError(backendErr)
	if readOnly && backendErr != nil {
		// Read-through can bypass certain provider errors. A strict lookup
		// must preserve them so an outage is distinguishable from a miss.
		return nil, backendErr
	}
	if cacheStats.ErrorCode != types.OK && !cacheStats.FoundAny() || err != nil {
		return nil, err
	}

	if readOnly && !cacheStats.FoundAny() {
		return nil, nil
	}

	jsonEncodedArgs, err := json.Marshal(args)
	if err != nil {
		return nil, err
	}

	expiryDuration := time.Second * time.Duration(a.timeToLiveInSec)
	anEntry := &cache.Entry{
		ReadOnly: readOnly,
		Meta: cache.Meta{
			SQL:          SQL,
			Args:         jsonEncodedArgs,
			ExpiryTimeMs: int(time.Now().Add(expiryDuration).UnixMilli()),
		},
		Id: a.entryId(lazyMatch, warmupMatch),
	}

	if err = a.updateLazyMatchEntry(ctx, anEntry, lazyMatch, SQL, jsonEncodedArgs, cacheStats); err != nil {
		return nil, err
	}

	if err = a.updateColumnsInMatchEntry(anEntry, warmupMatch, columnsInMatcher, cacheStats, observed); err != nil {
		return nil, err
	}

	if cacheStats.Type != cache.TypeReadMulti {
		cacheStats.FoundWarmup = false
		warmupMatch = nil
	}
	if err = a.updateMetaFields(anEntry, lazyMatch, warmupMatch); err != nil {
		return nil, err
	}
	if err = a.applyWarmupProjection(anEntry, columnsInMatcher, cacheStats); err != nil {
		return nil, err
	}
	if cacheStats.Type == cache.TypeReadMulti && columnsInMatcher != nil && !columnsInMatcher.MatchColumnsAvailable(&anEntry.Meta) {
		_ = anEntry.Close()
		anEntry.ReadCloser = nil
		anEntry.Meta.Fields, anEntry.Meta.StoredFields, anEntry.Meta.Type, anEntry.Meta.ProjectedIndexes = nil, nil, nil, nil
		cacheStats.RecordsCounter = 0
		cacheStats.FoundWarmup = false
		cacheStats.Type = cache.TypeNone
	}
	anEntry.Stats = cacheStats
	if anEntry.Has() {
		match := lazyMatch
		if cacheStats.Type == cache.TypeReadMulti {
			match = warmupMatch
		}
		if match != nil {
			a.observeRecordTimes(anEntry, match.record, cacheStats)
		}
	}
	anEntry.Windowed = cacheStats.Type == cache.TypeReadMulti && (columnsInMatcher == nil || len(columnsInMatcher.ByColumns) == 0)

	if readOnly {
		if err := ctx.Err(); err != nil {
			_ = anEntry.Close()
			return nil, err
		}
		if !anEntry.Has() {
			return nil, nil
		}
		if observed != nil && cacheStats.Type == cache.TypeReadMulti {
			*columnsInMatcher.Coverage = *observed
		}
		return anEntry, nil
	}
	return anEntry, a.updateWriter(anEntry, lazyMatch, SQL, jsonEncodedArgs, cacheStats)
}

func (a *Cache) applyWarmupProjection(entry *cache.Entry, matcher *cache.ParmetrizedQuery, stats *cache.Stats) error {
	if entry == nil || matcher == nil || stats == nil || stats.Type != cache.TypeReadMulti || len(matcher.RequestedFields) == 0 {
		return nil
	}
	exactMismatchIndex, exactMismatchStored, exactMismatchRequested := exactProjectionMismatch(entry.Meta.StoredFields, matcher.RequestedFields)
	indexes, ok, reason, err := warmupProjectionIndexes(entry.Meta.StoredFields, matcher.RequestedFields)
	if len(entry.Meta.StoredFields) == 0 && entry.Meta.ApplyProjection(matcher.RequestedFields) {
		indexes, ok, reason, err = entry.Meta.ProjectedIndexes, true, "", nil
	}
	if err != nil {
		return err
	}
	if !ok {
		a.logWarmupf("aerospike cache warmup_projection_rejected set=%s reason=%s exact_mismatch_index=%d exact_mismatch_stored=%q exact_mismatch_requested=%q stored_fields=%v requested_fields=%v stored_meta=%v requested_meta=%v\n",
			a.set,
			reason,
			exactMismatchIndex,
			exactMismatchStored,
			exactMismatchRequested,
			projectionFieldNames(entry.Meta.StoredFields),
			projectionFieldNames(matcher.RequestedFields),
			projectionFieldDetails(entry.Meta.StoredFields),
			projectionFieldDetails(matcher.RequestedFields),
		)
		if entry.ReadCloser != nil {
			_ = entry.ReadCloser.Close()
			entry.ReadCloser = nil
		}
		entry.Meta.Fields = nil
		entry.Meta.StoredFields = nil
		entry.Meta.Type = nil
		entry.Meta.ProjectedIndexes = nil
		stats.Type = cache.TypeNone
		stats.FoundWarmup = false
		stats.RecordsCounter = 0
		return nil
	}
	entry.Meta.ProjectedIndexes = indexes
	a.logWarmupf("aerospike cache warmup_projection set=%s stored_fields=%v requested_fields=%v stored_meta=%v requested_meta=%v projected_indexes=%v fields=%v type=%v\n",
		a.set,
		projectionFieldNames(entry.Meta.StoredFields),
		projectionFieldNames(matcher.RequestedFields),
		projectionFieldDetails(entry.Meta.StoredFields),
		projectionFieldDetails(matcher.RequestedFields),
		entry.Meta.ProjectedIndexes,
		cacheFieldNames(entry.Meta.Fields),
		entry.Meta.Type,
	)
	return nil
}

func projectionFieldNames(fields []cache.ProjectionField) []string {
	result := make([]string, 0, len(fields))
	for _, field := range fields {
		result = append(result, field.Name)
	}
	return result
}

func projectionFieldDetails(fields []cache.ProjectionField) []string {
	result := make([]string, 0, len(fields))
	for _, field := range fields {
		result = append(result, fmt.Sprintf("name=%q field=%q column=%q source=%q dim=%q measure=%q lookup=%v",
			field.Name,
			field.FieldName,
			field.ColumnName,
			field.Source,
			field.DimensionKey,
			field.MeasureKey,
			field.Lookup,
		))
	}
	return result
}

func cacheFieldNames(fields []*cache.Field) []string {
	result := make([]string, 0, len(fields))
	for _, field := range fields {
		if field == nil {
			result = append(result, "<nil>")
			continue
		}
		result = append(result, field.Name())
	}
	return result
}

func warmupProjectionIndexes(storedFields []cache.ProjectionField, requestedFields []cache.ProjectionField) ([]int, bool, string, error) {
	return (cache.Projection{Stored: storedFields}).Indexes(requestedFields)
}

func exactProjectionMismatch(storedFields []cache.ProjectionField, requestedFields []cache.ProjectionField) (int, string, string) {
	return (cache.Projection{Stored: storedFields}).Mismatch(requestedFields)
}

func (a *Cache) updateCacheStats(fullMatch *RecordMatched, columnsInMatch *RecordMatched, cacheStats *cache.Stats) {
	if fullMatch != nil && fullMatch.hasKey {
		cacheStats.Key = fullMatch.keyValue
	}
	if fullMatch != nil && fullMatch.key != nil {
		cacheStats.Dataset = fullMatch.key.SetName()
		cacheStats.Namespace = fullMatch.key.Namespace()
	}
	cacheStats.FoundLazy = fullMatch != nil && fullMatch.hasKey
	cacheStats.FoundWarmup = columnsInMatch != nil && columnsInMatch.hasKey
}

// TODO mabe move to its own error type
func (a *Cache) findActualError(err error) (string, types.ResultCode, error) {
	if err == nil {
		return "", types.OK, nil
	}
	aerospikeErr, ok := asAerospikeErr(err)
	if !ok {
		if errors.Is(err, sio.EOF) {
			return "", types.TIMEOUT, err
		}

		return "", types.OK, nil
	}
	switch actual := aerospikeErr.ResultCode(); actual {
	case types.OK, types.KEY_NOT_FOUND_ERROR:
	//Do nothing
	case types.TIMEOUT, types.MAX_RETRIES_EXCEEDED:
		return cache.ErrorTypeTimeout, actual, nil
	case types.SERVER_NOT_AVAILABLE, types.NO_AVAILABLE_CONNECTIONS_TO_NODE, types.INVALID_NODE_ERROR:
		return cache.ErrorTypeServerUnavailable, actual, nil
	default:
		return cache.ErrorTypeServerGeneric, actual, err
	}
	return "", types.OK, nil
}

func (a *Cache) readRecords(SQL string, args []interface{}, query *cache.ParmetrizedQuery, stats *cache.Stats) (lazyMatch *RecordMatched, warmupMatch *RecordMatched, err error) {
	if query == nil {
		match, err := a.readRecord(SQL, args, nil)
		if a.isKeyNotFoundErr(err) {
			err = nil
		}
		return match, nil, err
	}
	var errors = make([]error, 2)
	wg := sync.WaitGroup{}

	wg.Add(2)
	go func(SQL string, args []interface{}, wg *sync.WaitGroup) {
		defer wg.Done()
		lazyMatch, errors[0] = a.readRecord(SQL, args, nil)
	}(SQL, args, &wg)

	go func(query *cache.ParmetrizedQuery) {
		defer wg.Done()
		identitySQL, identityArgs, identityArgsMarshal, meta, e := query.WarmupIdentityResolved()
		if e != nil {
			errors[1] = e
			return
		}
		canonicalization := "exact_query"
		if query.By != "" {
			identitySQL, identityArgsMarshal, canonicalization = canonicalWarmupIdentity(identitySQL, identityArgsMarshal)
		}
		if query.By == "" {
			warmupMatch, errors[1] = a.readRecord(identitySQL, identityArgs, identityArgsMarshal)
		} else {
			warmupMatch, errors[1] = a.readRecord(identitySQL, identityArgs, identityArgsMarshal, func(aKey string) (string, error) {
				return a.columnURL(aKey, query.By), nil
			})
		}
		if warmupMatch != nil {
			if stats != nil {
				stats.WarmupKey = warmupMatch.baseURL
				if query.By != "" {
					stats.MarkerKey = warmupMatch.keyValue
				}
			}
			a.logWarmupIdentityResolved("read_lookup", query.By, warmupMatch.baseURL, identitySQL, identityArgsMarshal, canonicalization, meta)
		}
	}(query)
	wg.Wait()
	for i := range errors {
		if errors[i] == nil || a.isKeyNotFoundErr(errors[i]) {
			continue
		}
		err = errors[i]
		break
	}
	return lazyMatch, warmupMatch, err
}

func (a *Cache) readRecord(SQL string, args []interface{}, argsMarshal []byte, keyModifiers ...func(aKey string) (string, error)) (*RecordMatched, error) {
	var keyValue string
	var warmupURL string
	var err error

	keyValue, err = a.identityURL(SQL, args, argsMarshal)

	if err != nil {
		return nil, err
	}
	warmupURL = keyValue

	for _, modifier := range keyModifiers {
		keyValue, err = modifier(keyValue)
		if err != nil {
			return nil, err
		}
	}

	storeKey, err := a.key(keyValue)
	if err != nil {
		return nil, err
	}

	record, err := a.getRecord(storeKey, cachedBins...)
	if len(keyModifiers) > 0 {
		a.logWarmupRead(warmupURL, keyValue, record != nil && err == nil, err)
	}

	return &RecordMatched{
		key:      storeKey,
		record:   record,
		keyValue: keyValue,
		hasKey:   err == nil,
		baseURL:  warmupURL,
		sql:      SQL,
		args:     argsMarshal,
	}, err
}

func (a *Cache) readPolicy() *as.BasePolicy {
	policy := a.newBasePolicy(true)
	return policy
}

func (a *Cache) newBasePolicy(idempotent bool) *as.BasePolicy {
	policy := as.NewPolicy()
	if a.timeoutConfig != nil {
		if a.timeoutConfig.MaxRetries != 0 && idempotent {
			policy.MaxRetries = a.timeoutConfig.MaxRetries
		}
		if a.timeoutConfig.MaxRetries != 0 && idempotent {
			policy.SleepBetweenRetries = time.Millisecond * time.Duration(a.timeoutConfig.SleepBetweenRetriesMs)
		}
		if a.timeoutConfig.SocketTimeoutMs != 0 {
			policy.SocketTimeout = time.Millisecond * time.Duration(a.timeoutConfig.SocketTimeoutMs)
		}
		if a.timeoutConfig.TotalTimeoutMs != 0 {
			policy.TotalTimeout = time.Millisecond * time.Duration(a.timeoutConfig.TotalTimeoutMs)
		}
	}
	return policy
}

func (a *Cache) AssignRows(entry *cache.Entry, rows *sql.Rows) error {
	return entry.AssignRows(rows)
}

func (a *Cache) UpdateType(ctx context.Context, entry *cache.Entry, args []interface{}) (bool, error) {
	if entry.ScanTypes == nil {
		entry.ScanTypes = &cache.ScanTypeHolder{}
		entry.ScanTypes.InitType(args)
	}

	if !entry.ScanTypes.Match(entry) {
		return false, a.Delete(ctx, entry)
	}

	return true, nil
}

func (a *Cache) Close(ctx context.Context, entry *cache.Entry) error {
	writing := !entry.Has() && !entry.ReadOnly && entry.WriteCloser != nil
	err := entry.Close()
	if err != nil {
		_ = a.Delete(ctx, entry)
		return err
	}

	entry.Meta.ObserveTimes(entry.Stats)
	if writing && !entry.CreationReported && len(entry.Meta.Fields) > 0 {
		entry.CreationReported = true
		a.RecordCreationContext(ctx, cache.CreationLazy, 1)
	}
	return nil
}

func (a *Cache) Delete(ctx context.Context, entry *cache.Entry) error {
	if entry.ReadOnly {
		return entry.Close()
	}
	key, err := a.key(entry.Id)
	if err != nil {
		return err
	}

	return a.deleteCascade(key)
}

func (a *Cache) deleteCascade(key *as.Key) error {
	var err error
	aRecord, _ := a.getRecord(key, childBin)
	var ok bool
	for aRecord != nil {
		if ok, err = a.client.Delete(a.writePolicy(), key); err != nil || !ok {
			return err
		}

		childKey := aRecord.Bins[childBin]
		if childKey == nil {
			return nil
		}

		key, err = a.key(childKey)
	}

	return nil
}

func (a *Cache) recordMatches(record *as.Record, SQL string, args []byte) bool {
	if record == nil {
		return false
	}

	sqlValue, ok := record.Bins[sqlBin].(string)
	if !ok || sqlValue != SQL {
		return false
	}

	argsValue, ok := record.Bins[argsBin].(string)
	if !ok || argsValue != string(args) {
		return false
	}

	return true
}

func (a *Cache) newWriter(key *as.Key, aKey string, SQL string, args []byte) *Writer {
	return &Writer{
		expirationTimeInSeconds: a.timeToLiveInSec,
		mainKey:                 key,
		buffers:                 []*bytes.Buffer{bytes.NewBuffer(nil)},
		id:                      aKey,
		sql:                     SQL,
		args:                    string(args),
		cache:                   a,
	}
}

func (a *Cache) key(keyValue interface{}) (*as.Key, error) {
	aKey, err := as.NewKey(a.namespace, a.set, keyValue)
	return aKey, err
}

func (a *Cache) reader(key *as.Key, record *as.Record) (*Reader, error) {

	return &Reader{
		key:       key,
		cache:     a,
		namespace: a.namespace,
		record:    record,
		set:       a.set,
	}, nil
}

func (a *Cache) updateEntry(record *as.Record, entry *cache.Entry) error {
	return a.updateEntryFields(record, entry)
}

func (a *Cache) updateEntryFields(record *as.Record, entry *cache.Entry) error {
	fieldsValue := record.Bins[fieldsBin]
	if fieldsValue == nil {
		return nil
	}

	fieldsJSON, ok := fieldsValue.(string)
	if !ok {
		return fmt.Errorf("unexpected cache value type, expected %T got %T", fieldsJSON, fieldsValue)
	}

	var fields []*cache.Field
	if err := json.Unmarshal([]byte(fieldsJSON), &fields); err != nil {
		return err
	}

	entry.Meta.Fields = fields

	for _, field := range entry.Meta.Fields {
		if err := field.Init(); err != nil {
			return err
		}
	}

	return nil
}

func compress(data []byte) ([]byte, bool) {
	buffer := &bytes.Buffer{}
	gzipWriter := gzip.NewWriter(buffer)
	if _, err := sio.Copy(gzipWriter, bytes.NewBuffer(data)); err == nil {
		if err = gzipWriter.Flush(); err == nil {
			_ = gzipWriter.Close()
			return buffer.Bytes(), true
		}
	}
	return nil, false
}

func uncompress(data []byte) ([]byte, error) {
	gzipReader, err := gzip.NewReader(bytes.NewReader(data))
	if err != nil {
		return nil, err
	}

	defer gzipReader.Close()
	buffer := bytes.NewBuffer(nil)
	_, err = sio.Copy(buffer, gzipReader)
	if err != nil {
		return nil, err
	}

	return buffer.Bytes(), nil
}

func (a *Cache) columnValueURL(column string, columnValueMarshal []byte, URL string) string {
	if column == "" {
		return URL
	}

	return strings.ToLower(column) + "#" + strconv.Quote(string(columnValueMarshal)) + "#" + URL
}

func (a *Cache) writePolicy() *as.WritePolicy {
	policy := as.NewWritePolicy(0, a.timeToLiveInSec)
	basePolicy := a.newBasePolicy(false)
	policy.BasePolicy = *basePolicy
	policy.SendKey = true

	return policy
}

func (a *Cache) putRowMarker(URL string, column string, bin as.BinMap) error {
	aKey, err := a.key(a.columnURL(URL, column))
	if err != nil {
		return err
	}

	return a.put(aKey, bin)
}

func (a *Cache) columnURL(URL string, column string) string {
	return strings.ToLower(column) + "#" + URL
}

func (a *Cache) identityURL(SQL string, args []interface{}, argsMarshal []byte) (string, error) {
	if argsMarshal == nil {
		return hash.GenerateURL(SQL, a.identityPrefix, "", args)
	}
	return hash.GenerateWithMarshal(SQL, a.identityPrefix, "", argsMarshal)
}

func canonicalWarmupIdentity(SQL string, argsMarshal []byte) (string, []byte, string) {
	if canonicalSQL, ok, detail := canonicalWarmupSQL(SQL); ok {
		return canonicalSQL, argsMarshal, detail
	}
	return SQL, argsMarshal, "fallback_parse_error"
}

func canonicalWarmupSQL(SQL string) (string, bool, string) {
	parsed, err := sqlparser.ParseQuery(SQL)
	if err != nil || parsed == nil {
		return "", false, "fallback_parse_error"
	}
	return cache.PreserveSQLPrefix(SQL, normalizeWarmupSQLWhitespace(sqlparser.Stringify(parsed))), true, "applied"
}

func normalizeWarmupSQLWhitespace(SQL string) string {
	var builder strings.Builder
	builder.Grow(len(SQL))

	pendingSpace := false
	inSingleQuote := false
	inDoubleQuote := false
	inBacktick := false

	for i := 0; i < len(SQL); {
		r, size := utf8.DecodeRuneInString(SQL[i:])
		switch r {
		case '\'':
			if !inDoubleQuote && !inBacktick && !isEscapedSQLQuote(SQL, i) {
				inSingleQuote = !inSingleQuote
			}
			if pendingSpace && builder.Len() > 0 {
				builder.WriteByte(' ')
			}
			builder.WriteRune(r)
			pendingSpace = false
			i += size
		case '"':
			if !inSingleQuote && !inBacktick && !isEscapedSQLQuote(SQL, i) {
				inDoubleQuote = !inDoubleQuote
			}
			if pendingSpace && builder.Len() > 0 {
				builder.WriteByte(' ')
			}
			builder.WriteRune(r)
			pendingSpace = false
			i += size
		case '`':
			if !inSingleQuote && !inDoubleQuote {
				inBacktick = !inBacktick
			}
			if pendingSpace && builder.Len() > 0 {
				builder.WriteByte(' ')
			}
			builder.WriteRune(r)
			pendingSpace = false
			i += size
		default:
			if inSingleQuote || inDoubleQuote || inBacktick {
				builder.WriteRune(r)
				pendingSpace = false
				i += size
				continue
			}
			if unicode.IsSpace(r) {
				pendingSpace = builder.Len() > 0
				i += size
				continue
			}
			if operator, width, ok := warmupSQLOperator(SQL[i:]); ok {
				writeCanonicalWarmupOperator(&builder, &pendingSpace, operator)
				i += width
				continue
			}
			switch r {
			case ')', ']', ',':
				trimTrailingBuilderSpace(&builder)
			case '(':
				trimTrailingBuilderSpace(&builder)
			case '.':
				trimTrailingBuilderSpace(&builder)
			default:
				if pendingSpace && builder.Len() > 0 {
					builder.WriteByte(' ')
				}
			}
			builder.WriteRune(r)
			pendingSpace = false
			i += size
		}
	}

	return strings.TrimSpace(builder.String())
}

func warmupSQLOperator(SQL string) (string, int, bool) {
	switch {
	case strings.HasPrefix(SQL, "<="), strings.HasPrefix(SQL, ">="), strings.HasPrefix(SQL, "!="), strings.HasPrefix(SQL, "<>"):
		return SQL[:2], 2, true
	case strings.HasPrefix(SQL, "="), strings.HasPrefix(SQL, "<"), strings.HasPrefix(SQL, ">"):
		return SQL[:1], 1, true
	default:
		return "", 0, false
	}
}

func writeCanonicalWarmupOperator(builder *strings.Builder, pendingSpace *bool, operator string) {
	trimTrailingBuilderSpace(builder)
	if builder.Len() > 0 {
		text := builder.String()
		if text[len(text)-1] != ' ' {
			builder.WriteByte(' ')
		}
	}
	builder.WriteString(operator)
	*pendingSpace = true
}

func trimTrailingBuilderSpace(builder *strings.Builder) {
	text := builder.String()
	if len(text) == 0 || text[len(text)-1] != ' ' {
		return
	}
	builder.Reset()
	builder.WriteString(text[:len(text)-1])
}

func isEscapedSQLQuote(SQL string, index int) bool {
	if index == 0 {
		return false
	}
	return SQL[index-1] == '\\'
}

func (a *Cache) resolveIndexIdentity(SQL string, args []interface{}, options ...interface{}) (string, []interface{}, []byte, cache.WarmupIdentityMeta, error) {
	for _, option := range options {
		matcher, ok := option.(*cache.ParmetrizedQuery)
		if !ok || matcher == nil {
			continue
		}
		return matcher.WarmupIdentityResolved()
	}

	argsMarshal, err := json.Marshal(args)
	if err != nil {
		return "", nil, nil, cache.WarmupIdentityMeta{}, err
	}
	return SQL, args, argsMarshal, cache.WarmupIdentityMeta{Source: "execution", Detail: "default_execution_identity"}, nil
}

func (a *Cache) storedFieldsMeta(column string, options ...interface{}) (string, error) {
	for _, option := range options {
		matcher, ok := option.(*cache.ParmetrizedQuery)
		if !ok || matcher == nil || matcher.StoredFields == nil {
			continue
		}
		marshal, err := json.Marshal(matcher.StoredFields)
		if err != nil {
			return "", err
		}
		return string(marshal), nil
	}
	return "", nil
}

func (a *Cache) logWarmupMarker(stage string, column string, warmupURL string, markerKey string) {
	a.logWarmupf("aerospike cache %s set=%s column=%s warmup_key=%s marker_key=%s\n", stage, a.set, column, warmupURL, markerKey)
}

func (a *Cache) logWarmupIdentityResolved(stage string, by string, warmupURL string, SQL string, argsMarshal []byte, canonicalization string, meta cache.WarmupIdentityMeta) {
	a.logWarmupf("aerospike cache warmup_identity_resolved set=%s stage=%s by=%s source=%s detail=%s canonicalization=%s warmup_key=%s args_json=%q sql=%q\n", a.set, stage, by, meta.Source, meta.Detail, canonicalization, warmupURL, string(argsMarshal), SQL)
}

func (a *Cache) logWarmupRead(warmupURL string, markerKey string, found bool, err error) {
	by, _, _ := strings.Cut(markerKey, "#")
	if err != nil && !a.isKeyNotFoundErr(err) {
		a.logWarmupf("aerospike cache warmup_read set=%s by=%s warmup_key=%s marker_key=%s getRecord_found=%t err=%v\n", a.set, by, warmupURL, markerKey, found, err)
		return
	}
	a.logWarmupf("aerospike cache warmup_read set=%s by=%s warmup_key=%s marker_key=%s getRecord_found=%t\n", a.set, by, warmupURL, markerKey, found)
}

func (a *Cache) logWarmupFailure(by string, warmupURL string, markerKey string, failure string) {
	a.logWarmupf("aerospike cache warmup_failure set=%s by=%s warmup_key=%s marker_key=%s failure=%s\n", a.set, by, warmupURL, markerKey, failure)
}

func (a *Cache) logWarmupf(format string, args ...interface{}) {
	if !warmupDebugEnabled() {
		return
	}
	fmt.Printf(format, args...)
}

func warmupDebugEnabled() bool {
	switch strings.ToLower(strings.TrimSpace(os.Getenv("SQLX_AEROSPIKE_WARMUP_DEBUG"))) {
	case "1", "true", "yes", "on":
		return true
	default:
		return false
	}
}

func (a *Cache) updateLazyMatchEntry(ctx context.Context, anEntry *cache.Entry, match *RecordMatched, SQL string, jsonEncodedArgs []byte, stats *cache.Stats) error {
	if match == nil || !match.hasKey {
		return nil
	}

	if !a.recordMatches(match.record, SQL, jsonEncodedArgs) {
		if match.record != nil && !anEntry.ReadOnly {
			_ = a.Delete(ctx, anEntry)
		}
		match.record = nil
		stats.FoundLazy = false
		return nil
	}

	reader, err := a.reader(match.key, match.record)
	if err != nil {
		return err
	}

	anEntry.SetReader(reader, reader)

	stats.Type = cache.TypeReadSingle
	stats.RecordsCounter = 1
	stats.Key = match.keyValue
	if match.key != nil {
		stats.Dataset = match.key.SetName()
		stats.Namespace = match.key.Namespace()
	}
	return nil
}

func (a *Cache) updateColumnsInMatchEntry(entry *cache.Entry, match *RecordMatched, matcher *cache.ParmetrizedQuery, stats *cache.Stats, coverage *cache.IndexCoverage) error {
	if matcher == nil || entry.ReadCloser != nil {
		return nil
	}

	if match == nil || !match.hasKey {
		a.logWarmupFailure(matcher.By, stats.WarmupKey, stats.MarkerKey, "marker_miss")
		return nil
	}
	warmupURL, markerKey := match.baseURL, match.keyValue
	if !a.recordMatches(match.record, match.sql, match.args) {
		a.logWarmupFailure(matcher.By, warmupURL, markerKey, "marker_identity_mismatch")
		return nil
	}

	lookup, scalarComposite, err := matcher.ScalarIndexMatcher()
	if err != nil {
		return err
	}
	marker := match.record.Bins[completeBin]
	populationGeneration := ""
	if generation, ok := marker.(string); ok && matcher.By != "" {
		if token, found := strings.CutPrefix(generation, populationPrefix); found && isCompleteWarmup(token) {
			populationGeneration = token
		}
	}
	if populationGeneration != "" && len(lookup.In) == 0 {
		// No selected keys can prove coverage for an unbounded read.
		return nil
	}
	if (matcher.By != "" || scalarComposite) && !isCompleteWarmup(marker) && populationGeneration == "" {
		// An incomplete dataset proves neither empty missing groups nor complete
		// populated groups. Legacy markers must be rewarmed before indexed reuse.
		a.logWarmupFailure(matcher.By, warmupURL, markerKey, "marker_incomplete")
		return nil
	}
	multiReader := NewMultiReader(lookup)

	if matcher.By == "" {
		reader, err := a.reader(match.key, match.record)
		if err != nil {
			return err
		}
		multiReader.AddReader(reader)
		entry.SetReader(multiReader, multiReader)
		stats.Type = cache.TypeReadMulti
		stats.RecordsCounter = 1
		stats.Key = match.keyValue
		return nil
	}

	groupURL := warmupURL
	if populationGeneration != "" {
		groupURL += "#" + populationGeneration
	} else if generation, ok := marker.(string); ok {
		groupURL += "#" + generation
	}

	// IN is a membership predicate: duplicate keys must not duplicate rows.
	// Fetch concurrently, but assemble in the same first-key order as AFS.
	values := make([]interface{}, 0, len(lookup.In))
	seen := make(map[string]bool, len(lookup.In))
	for _, value := range lookup.In {
		encoded, err := json.Marshal(value)
		if err != nil {
			return err
		}
		key := string(encoded)
		if !seen[key] {
			seen[key] = true
			values = append(values, value)
		}
	}
	readers := make([]readerWrapper, len(values))
	var pending sync.WaitGroup
	pending.Add(len(values))
	for i, value := range values {
		go func(index int, value interface{}) {
			defer pending.Done()
			readers[index].reader, readers[index].err = a.newReader(lookup.By, groupURL, value)
		}(i, value)
	}
	pending.Wait()
	counter := len(readers)
	childRowMiss := false
	allowPartial := coverage != nil && populationGeneration != "" && !scalarComposite
	if allowPartial {
		coverage.Column = lookup.By
		coverage.Generation = populationGeneration
		coverage.Values = make([]any, 0, len(values))
	}
	for i, reader := range readers {
		if reader.err != nil {
			return reader.err
		}
		if reader.reader != nil {
			multiReader.AddReader(reader.reader)
			if allowPartial {
				coverage.Values = append(coverage.Values, values[i])
			}
		} else {
			childRowMiss = true
		}
	}
	if childRowMiss && (scalarComposite || populationGeneration != "") && (!allowPartial || len(coverage.Values) == 0) {
		_ = multiReader.Close()
		return nil
	}
	if childRowMiss {
		a.logWarmupFailure(matcher.By, warmupURL, markerKey, "child_row_miss")
	}

	entry.SetReader(multiReader, multiReader)

	stats.Type = cache.TypeReadMulti
	stats.RecordsCounter = counter
	stats.Key = match.keyValue
	return nil
}

// Complete indexed snapshots carry their publication UUID. Legacy complete
// markers address groups by the logical warmup URL alone.
func isCompleteWarmup(value interface{}) bool {
	switch actual := value.(type) {
	case string:
		return len(actual) == 36 && uuid.Validate(actual) == nil
	case int:
		return actual == 1
	case int64:
		return actual == 1
	case bool:
		return actual
	default:
		return false
	}
}

func (a *Cache) updateWriter(anEntry *cache.Entry, fullMatch *RecordMatched, SQL string, argsMarshal []byte, stats *cache.Stats) error {
	if anEntry.ReadCloser != nil {
		return nil
	}

	anEntry.Id += uuid.New().String()
	writer := a.newWriter(fullMatch.key, fullMatch.keyValue, SQL, argsMarshal)
	anEntry.SetWriter(writer, writer)
	writer.entry = anEntry
	stats.Key = fullMatch.keyValue
	if fullMatch.key != nil {
		stats.Dataset = fullMatch.key.SetName()
		stats.Namespace = fullMatch.key.Namespace()
	}
	stats.Type = cache.TypeWrite
	if anEntry.Meta.ExpiryTimeMs > 0 {
		expiresAt := time.UnixMilli(int64(anEntry.Meta.ExpiryTimeMs))
		stats.ExpiryTime = &expiresAt
	}
	return nil
}

func (a *Cache) newReader(column, groupURL string, columnValue interface{}) (*Reader, error) {
	valueMarshal, err := json.Marshal(columnValue)
	if err != nil {
		return nil, err
	}
	actualKeyValue := a.columnValueURL(column, valueMarshal, groupURL)
	aKey, err := a.key(actualKeyValue)
	if err != nil {
		return nil, err
	}

	record, err := a.getRecord(aKey, indexedReadBins()...)
	if a.isKeyNotFoundErr(err) {
		return nil, nil
	} else if err != nil {
		return nil, err
	}

	return a.reader(aKey, record)
}

func (a *Cache) isKeyNotFoundErr(err error) bool {
	if err == nil {
		return false
	}

	aeroErr, ok := err.(types.AerospikeError)
	if !ok {
		return false
	}

	code := aeroErr.ResultCode()
	return code == types.KEY_NOT_FOUND_ERROR
}

func asAerospikeErr(err error) (types.AerospikeError, bool) {
	if err == nil {
		return types.AerospikeError{}, false
	}

	aeroErr, ok := err.(types.AerospikeError)
	if !ok {
		return types.AerospikeError{}, false
	}

	return aeroErr, true
}

func (a *Cache) entryId(fullMatch *RecordMatched, columnsInMatch *RecordMatched) string {
	if fullMatch != nil {
		return fullMatch.keyValue
	}

	if columnsInMatch != nil {
		return columnsInMatch.keyValue
	}

	return ""
}

func (a *Cache) updateMetaFields(entry *cache.Entry, match *RecordMatched, columnsInMatch *RecordMatched) error {
	var record *as.Record
	var warmupRecord *as.Record
	if match != nil {
		record = match.record
	}

	if columnsInMatch != nil {
		warmupRecord = columnsInMatch.record
		if record == nil {
			record = warmupRecord
		}
	}

	if record == nil {
		return nil
	}

	cacheFields := record.Bins[fieldsBin]
	if cacheFields == nil {
		return fmt.Errorf("not found %v bin in cache entry ", fieldsBin)
	}

	fieldsStr, ok := cacheFields.(string)
	if !ok {
		return fmt.Errorf("expected fields to be type of %T but got %T", fieldsStr, cacheFields)
	}

	if err := json.Unmarshal([]byte(fieldsStr), &entry.Meta.Fields); err != nil {
		return err
	}

	for _, field := range entry.Meta.Fields {
		if err := field.Init(); err != nil {
			return err
		}
	}

	if warmupRecord == nil {
		warmupRecord = record
	}

	storedFieldsValue := warmupRecord.Bins[storedFieldsBin]
	if storedFieldsValue == nil {
		return nil
	}

	storedFieldsStr, ok := storedFieldsValue.(string)
	if !ok {
		return fmt.Errorf("expected stored fields to be type of %T but got %T", storedFieldsStr, storedFieldsValue)
	}

	if err := json.Unmarshal([]byte(storedFieldsStr), &entry.Meta.StoredFields); err != nil {
		return err
	}

	return nil
}

func (a *Cache) fetchAndIndexValues(ctx context.Context, fields []*cache.Field, column string, rows *sql.Rows, ordered bool, url string, metaBin as.BinMap, population *indexedPopulation) (int, error) {
	const (
		indexProgressInterval = 30 * time.Second
		indexProgressRowStep  = 500000
	)

	indexSource, err := NewIndexSource(a, column, ordered, fields, url, metaBin)
	if err != nil {
		return 0, err
	}

	started := time.Now()
	lastProgress := started
	lastProgressRows := 0
	processed := 0
	columnIndex := indexSource.ColumnIndex()
	placeholders := NewPlaceholders(columnIndex, fields)

	for rows.Next() {
		if err = ctx.Err(); err != nil {
			return indexSource.Count(), err
		}
		processed++
		if err = rows.Scan(placeholders.ScanPlaceholders()...); err != nil {
			return indexSource.Count(), err
		}

		columnValue, ok := placeholders.ColumnValue()
		if !ok {
			continue
		}

		indexed, err := indexSource.Index(columnValue)
		if err != nil {
			return indexSource.Count(), err
		}

		if population != nil && population.keys != nil && indexed.chunkIndex == 0 && indexed.buffer.Len() == 0 {
			if err := population.seen(columnValue); err != nil {
				return indexSource.Count(), err
			}
		}
		if _, err = indexed.appendRow(placeholders.Values()); err != nil {
			return indexSource.Count(), err
		}

		if time.Since(lastProgress) >= indexProgressInterval && processed-lastProgressRows >= indexProgressRowStep {
			cache.EmitIndexProgress(ctx, &cache.IndexProgressEvent{
				Column:  column,
				Rows:    processed,
				Elapsed: time.Since(started),
			})
			lastProgress = time.Now()
			lastProgressRows = processed
		}
	}

	if err = ctx.Err(); err != nil {
		return indexSource.Count(), err
	}

	if err = indexSource.Close(); err != nil {
		return indexSource.Count(), err
	}
	count := indexSource.Count()
	if err := rows.Err(); err != nil {
		return count, err
	}
	if population != nil {
		empty, err := population.writeEmpty(ctx, a, column, url)
		count += empty
		if err != nil {
			return count, err
		}
	}
	cache.EmitIndexProgress(ctx, &cache.IndexProgressEvent{
		Column:  column,
		Rows:    processed,
		Elapsed: time.Since(started),
		Done:    true,
	})
	return count, nil
}

func (a *Cache) handleResponseFailure(code types.ResultCode) {
	if a.failureHandler == nil {
		return
	}

	if code == types.OK || code == types.KEY_NOT_FOUND_ERROR {
		a.failureHandler.HandleSuccess()
	} else {
		a.failureHandler.HandleFailure()
	}
}

func (a *Cache) getRecord(key *as.Key, bins ...string) (*as.Record, error) {
	var record *as.Record
	var err error
	if a.getRecordFn != nil {
		record, err = a.getRecordFn(key, bins...)
	} else {
		record, err = a.client.Get(a.newBasePolicy(true), key, bins...)
	}
	if err != nil {
		aerospikeErr, ok := asAerospikeErr(err)
		if ok {
			a.handleResponseFailure(aerospikeErr.ResultCode())
		}

		return nil, err
	}

	a.handleResponseFailure(types.OK)
	return record, nil
}

func (a *Cache) put(key *as.Key, binMap as.BinMap) error {
	if _, metadata := binMap[sqlBin]; metadata {
		now := cache.Now()
		binMap[createdBin] = now.UnixMilli()
		if a.timeToLiveInSec > 0 && a.timeToLiveInSec < ^uint32(0)-1 {
			binMap[expiryBin] = now.Add(time.Duration(a.timeToLiveInSec) * time.Second).UnixMilli()
		}
	}
	if a.putFn != nil {
		return a.putFn(key, binMap)
	}
	policy := a.writePolicy()
	err := a.client.Put(policy, key, binMap)
	if err == nil {
		a.handleResponseFailure(types.OK)
	}
	aerospikeErr, ok := asAerospikeErr(err)
	if ok {
		a.handleResponseFailure(aerospikeErr.ResultCode())
	}

	return err
}

func New(namespace string, setName string, client *as.Client, timeToLiveInSec uint32, options ...interface{}) (*Cache, error) {
	var recorder cache.Recorder
	var allowSmart bool
	var timeoutConfig *TimeoutConfig
	var globalFailureHandler *FailureHandler

	for _, anOption := range options {
		switch actual := anOption.(type) {
		case cache.Recorder:
			recorder = actual
		case cache.AllowSmart:
			allowSmart = bool(actual)
		case *TimeoutConfig:
			timeoutConfig = actual
		case *FailureHandler:
			globalFailureHandler = actual
		}
	}

	return &Cache{
		client:          client,
		namespace:       namespace,
		set:             setName,
		recorder:        recorder,
		timeToLiveInSec: timeToLiveInSec,
		allowSmart:      allowSmart,
		timeoutConfig:   timeoutConfig,
		failureHandler:  globalFailureHandler,
	}, nil
}

func (a *Cache) observeRecordTimes(entry *cache.Entry, record *as.Record, stats *cache.Stats) {
	entry.Meta.CreatedTimeMs = 0
	entry.Meta.ExpiryTimeMs = 0
	if record != nil {
		entry.Meta.CreatedTimeMs = timestampBin(record.Bins[createdBin])
		entry.Meta.ExpiryTimeMs = int(timestampBin(record.Bins[expiryBin]))
	}
	entry.Meta.ObserveTimes(stats)
}
func timestampBin(value interface{}) int64 {
	switch actual := value.(type) {
	case int:
		return int64(actual)
	case int64:
		return actual
	default:
		return 0
	}
}
