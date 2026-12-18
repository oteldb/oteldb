package storagebackend

import (
	"cmp"
	"context"
	"regexp"
	"slices"
	"strings"
	"time"

	"github.com/go-faster/errors"
	"github.com/prometheus/prometheus/model/labels"
	"go.opentelemetry.io/collector/pdata/pcommon"
	"go.opentelemetry.io/collector/pdata/plog"
	"go.opentelemetry.io/otel/attribute"
	"golang.org/x/sync/errgroup"

	"github.com/oteldb/storage"
	"github.com/oteldb/storage/query/fetch"
	"github.com/oteldb/storage/readbudget"
	"github.com/oteldb/storage/signal"
	siglog "github.com/oteldb/storage/signal/log"

	"github.com/oteldb/oteldb/internal/iterators"
	"github.com/oteldb/oteldb/internal/logql"
	"github.com/oteldb/oteldb/internal/logql/logqlengine"
	"github.com/oteldb/oteldb/internal/logql/logqlengine/logqlabels"
	"github.com/oteldb/oteldb/internal/logstorage"
	"github.com/oteldb/oteldb/internal/otelstorage"
	"github.com/oteldb/oteldb/internal/xregexp"
	"github.com/oteldb/oteldb/internal/xspan"
)

var (
	_ logstorage.Querier  = (*LogQuerier)(nil)
	_ logqlengine.Querier = (*LogQuerier)(nil)
)

// Capabilities implements [logqlengine.Querier].
//
// Every stream selector matcher shape is applied by this backend: [matchSelector] re-checks each
// materialized record against the whole selector with LogQL semantics (absent label reads as ""),
// and selector regexps are compiled anchored, matching the engine's own label matcher exactly. So
// the label ops are advertised and the engine builds no redundant prefilter — which also lets a
// bare selector query push its limit into the fetch (see [logStreamNode.EvalPipeline]).
//
// No line op is advertised: line filters are not applied by this backend. [LogQLOptimizer] may
// offload some of them as fetch conditions, but those only ever skip work — the engine still
// evaluates the whole pipeline on the surviving entries.
func (q *LogQuerier) Capabilities() (caps logqlengine.QuerierCapabilities) {
	caps.Label.Add(logql.OpEq, logql.OpNotEq, logql.OpRe, logql.OpNotRe)
	return caps
}

// Query implements [logqlengine.Querier]. It returns a node that streams the entries of the
// streams matching selector; the engine wraps it to evaluate the rest of the pipeline.
func (q *LogQuerier) Query(_ context.Context, selector []logql.LabelMatcher) (logqlengine.PipelineNode, error) {
	return &logStreamNode{q: q, selector: selector, prepared: prepareSelector(selector)}, nil
}

// logStreamNode is the base [logqlengine.PipelineNode] over the storage logs fetcher.
type logStreamNode struct {
	q        *LogQuerier
	selector []logql.LabelMatcher
	prepared preparedSelector
	// conditions are offloaded columnar predicates (e.g. line filters as body conditions) pushed
	// into the fetch by [LogQLOptimizer]. They prune parts and drop records at the storage layer;
	// the engine still applies the full pipeline, so they only ever skip work.
	conditions []fetch.Condition
	// pipelineLabels are string-label filters extracted from the pipeline by
	// [LogQLOptimizer] that can be resolved against the stored label set, just like selector
	// matchers. streamFilters resolves them to Matchers/Conditions.
	pipelineLabels   []logql.LabelMatcher
	preparedPipeline preparedSelector
}

var _ logqlengine.PipelineNode = (*logStreamNode)(nil)

// Traverse implements [logqlengine.Node].
func (n *logStreamNode) Traverse(cb logqlengine.NodeVisitor) error { return cb(n) }

// EvalPipeline implements [logqlengine.PipelineNode]. It fetches the records in the window, builds
// each record's label set, keeps the records whose set satisfies the stream selector, and returns
// them as entries ordered per params.Direction (and truncated to params.Limit).
//
// A positive params.Limit is offered to the fetch as an ordered top-N pushdown. The engine only
// passes one down when nothing above this node can drop an entry, and [fetchBatches] takes it only
// when the selector is fully pushed, so no post-fetch filter can reduce the result below the limit.
// The fetch answers with a superset (it keeps every row tying at the boundary timestamp), so the
// sort+truncate below still decides the exact result.
func (n *logStreamNode) EvalPipeline(ctx context.Context, params logqlengine.EvalParams) (logqlengine.EntryIterator, error) {
	entries, err := n.evalEntries(ctx, params)
	if err != nil {
		return nil, err
	}
	return entries, nil
}

func (n *logStreamNode) evalEntries(ctx context.Context, params logqlengine.EvalParams) (_ *logEntries, rerr error) {
	ctx, span := n.q.b.tracer.Start(ctx, "storagebackend.logs.eval")
	defer func() { xspan.End(span, rerr) }()
	ctx = n.q.b.queryContext(ctx)

	lo, hi := fetchWindow(params.Start, params.End)
	labelsNeeded := n.logLabelProjection(params.LogLabels)
	var projection []string
	if params.SkipLogBody || labelsNeeded != nil {
		projection = labelsNeeded.readColumns(!params.SkipLogBody)
	}
	batches, _, err := n.fetchBatches(ctx, lo, hi, fetchOptions{
		projection:           projection,
		limit:                params.Limit,
		reverse:              params.Direction == logqlengine.DirectionBackward,
		bodyProjectionLabels: params.BodyProjectionLabels,
	})
	if err != nil {
		return nil, err
	}

	entries, err := n.materialize(ctx, batches, params.SkipLogBody, labelsNeeded)
	if err != nil {
		return nil, err
	}

	_, sortSpan := n.q.b.tracer.Start(ctx, "storagebackend.logs.sort")
	sortEntries(entries, params.Direction)
	sortSpan.SetAttributes(attribute.Int("storage.entries", len(entries)))
	sortSpan.End()
	if params.Limit > 0 && len(entries) > params.Limit {
		entries = entries[:params.Limit]
	}
	span.SetAttributes(attribute.Int("storage.entries", len(entries)))
	return &logEntries{remaining: entries, budget: readbudget.From(ctx)}, nil
}

// fetchOptions are the per-call knobs of [logStreamNode.fetchBatches].
type fetchOptions struct {
	// projection limits the columns materialized for surviving rows (the bucketed sampling path
	// needs only severity/body, not the attributes column whose decode dominates a full
	// materialization); empty ⇒ the fetcher's default full set.
	projection []string
	// For parsed counts, the owner can omit record columns after checking this label set.
	bodyProjectionLabels []logql.Label
	// limit, when > 0, requests the ordered top-N pushdown: the fetch trims the survivors to the
	// newest (reverse) or oldest limit records across every matched stream, keeping boundary ties so
	// the result stays a correct superset. Taken only when the selector is fully pushed — otherwise
	// the post-fetch matchSelector could drop rows and leave fewer than limit.
	limit int
	// reverse selects the limit direction: newest records when set, oldest otherwise.
	reverse bool
}

// fetchBatches resolves the selector to storage fetch filters and returns the matching record
// batches for [lo, hi]. Shared by the entry-materialization path (EvalPipeline) and the bucketed
// sampling path (bucketSamplingNode.EvalBucketedSample).
func (n *logStreamNode) fetchBatches(ctx context.Context, lo, hi int64, opts fetchOptions) (_ []*fetch.Batch, selectorPushed bool, rerr error) {
	tenant, err := n.q.b.tenantFor(ctx)
	if err != nil {
		return nil, false, err
	}
	ctx, span := n.q.b.tracer.Start(ctx, "storagebackend.logs.fetch")
	defer func() { xspan.End(span, rerr) }()
	// Identity matchers and per-record conditions run before row materialization.
	matchers, selConds, selectorPushed := n.streamFilters(ctx, tenant, lo, hi)
	req := fetch.Request{
		Tenant:     tenant,
		Signal:     signal.Log,
		Start:      lo,
		End:        hi,
		Matchers:   matchers,
		Projection: opts.projection,
	}
	if len(opts.bodyProjectionLabels) != 0 && selectorPushed && len(selConds) == 0 {
		neededLabels := make([]string, 0, len(opts.bodyProjectionLabels)+len(n.selector))
		for _, label := range opts.bodyProjectionLabels {
			neededLabels = append(neededLabels, string(label))
		}
		for _, matcher := range n.selector {
			neededLabels = append(neededLabels, string(matcher.Label))
		}
		req.LogBodyProjectionLabels = neededLabels
	}
	// The fetch applies Matchers and Conditions before selecting the top-N, so the limit is exact
	// over the rows that survive filtering. It is sound only when nothing after the fetch can drop a
	// row: matchSelector re-checks every record, so require the selector to be fully pushed.
	if opts.limit > 0 && selectorPushed {
		req.Limit = opts.limit
		req.Reverse = opts.reverse
	}
	span.SetAttributes(
		attribute.Bool("storage.selector_pushed", selectorPushed),
		attribute.Int("storage.limit", req.Limit),
	)
	if !selectorPushed {
		req.RequiredLogLabels = n.selectorMatchers().requiredLogLabels()
	}
	// Selector record-attribute conditions plus any offloaded line filters (set by LogQLOptimizer).
	if len(selConds)+len(n.conditions) > 0 {
		conds := make([]fetch.Condition, 0, len(selConds)+len(n.conditions))
		conds = append(conds, selConds...)
		conds = append(conds, n.conditions...)
		req.Conditions = conds
		req.AllConditions = true
	}

	readCtx, readSpan := n.q.b.tracer.Start(ctx, "storagebackend.logs.read")
	it, err := n.q.b.src.LogFetcher(tenant).Fetch(readCtx, req)
	xspan.End(readSpan, err)
	if err != nil {
		return nil, false, errors.Wrap(err, "fetch logs")
	}
	drainCtx, drainSpan := n.q.b.tracer.Start(ctx, "storagebackend.logs.drain")
	batches, err := fetch.Drain(drainCtx, it)
	xspan.End(drainSpan, err)
	if err != nil {
		for _, batch := range batches {
			batch.Release()
		}
		return nil, false, errors.Wrap(err, "drain logs")
	}
	return batches, selectorPushed, nil
}

// logMaterializeThreshold is the minimum number of fetched records before the parallel materializer
// is used; below it the sequential path wins (goroutine + merge overhead). It is a var so tests can
// exercise the parallel path on small inputs.
var logMaterializeThreshold = 2048

// materialize builds the matching entries from the fetched batches. With [Backend] log parallelism
// enabled and enough records it splits the flattened record sequence into contiguous chunks built
// concurrently and merges them in order; otherwise it runs sequentially. Because the chunks are
// contiguous and merged in order, the merged entries are in the same order as the sequential path,
// so the later stable sort yields the same output regardless of worker scheduling.
func (n *logStreamNode) materialize(ctx context.Context, batches []*fetch.Batch, skipBody bool, labelsNeeded logLabelProjection) (_ []logqlengine.Entry, rerr error) {
	ctx, span := n.q.b.tracer.Start(ctx, "storagebackend.logs.materialize")
	defer func() { xspan.End(span, rerr) }()
	offsets := make([]int, len(batches)+1)
	total := 0
	for b, batch := range batches {
		offsets[b] = total
		total += len(batch.Timestamps)
	}
	offsets[len(batches)] = total
	span.SetAttributes(attribute.Int("storage.rows", total), attribute.Int("storage.batches", len(batches)))

	selector := n.selectorMatchers()
	workers := n.q.b.logParallelism
	if workers <= 1 || total < logMaterializeThreshold {
		return n.materializeRange(selector, batches, offsets, 0, total, skipBody, labelsNeeded), nil
	}
	if workers > total {
		workers = total
	}

	chunkSize := (total + workers - 1) / workers
	results := make([][]logqlengine.Entry, workers)
	grp, grpCtx := errgroup.WithContext(ctx)
	grp.SetLimit(workers)
	for w := range workers {
		lo := w * chunkSize
		hi := min(lo+chunkSize, total)
		if lo >= hi {
			break
		}
		grp.Go(func() error {
			if err := grpCtx.Err(); err != nil {
				return err
			}
			results[w] = n.materializeRange(selector, batches, offsets, lo, hi, skipBody, labelsNeeded)
			return nil
		})
	}
	if err := grp.Wait(); err != nil {
		return nil, err
	}

	merged := make([]logqlengine.Entry, 0, total)
	for _, r := range results {
		merged = append(merged, r...)
	}
	return merged, nil
}

// materializeRange materializes the matching entries for the global record range [lo, hi) over the
// flattened batch sequence (offsets[b] is the global index of batch b's first record). It is the
// single materialization primitive shared by the sequential and parallel paths, so both produce the
// same entries in the same order for a given range. It reads only immutable batch state and builds a
// fresh label set per record, so it is safe to call concurrently over disjoint ranges.
func (n *logStreamNode) materializeRange(selector preparedSelector, batches []*fetch.Batch, offsets []int, lo, hi int, skipBody bool, labelsNeeded logLabelProjection) []logqlengine.Entry {
	out := make([]logqlengine.Entry, 0, max(hi-lo, 0))
	// Per-call scratch (safe: each concurrent range owns its own). A record dropped by the selector
	// reuses the scratch label set and attribute map; a kept record hands them off into the entry and
	// the scratch is replaced, since the entry's label set aliases the attribute map's values.
	var attrBuf signal.Attributes
	set := logqlabels.NewLabelSet()
	attrMap := pcommon.NewMap()
	for b := range batches {
		bLo, bHi := offsets[b], offsets[b+1]
		if bHi <= lo || bLo >= hi {
			continue
		}
		batch := batches[b]
		cols := newProjectedLogColumns(batch, labelsNeeded)
		if skipBody {
			cols.body = nil
		}
		start := max(lo-bLo, 0)
		end := min(hi-bLo, len(batch.Timestamps))
		for i := start; i < end; i++ {
			set.Reset()
			record := cols.recordInto(batch, i, &attrBuf, attrMap)
			set.SetFromRecord(record)
			if !selector.match(set) {
				attrMap.Clear() // reuse the map for the next dropped row
				continue
			}
			out = append(out, logqlengine.Entry{
				Timestamp: record.Timestamp,
				Line:      record.Body,
				Set:       set,
			})
			// The entry retains set, which aliases attrMap's values, so neither can be reused.
			set = logqlabels.NewLabelSet()
			attrMap = pcommon.NewMap()
		}
	}
	return out
}

// streamFilters resolves the selector's label matchers to storage fetch filters so the storage drops
// data before any record is materialized into an entry with a label set (the expensive part of the
// scan). The in-memory matchSelector still re-checks every surviving record, so this only ever skips
// work.
//
// Resolution uses the engine's key index (LogKeys), which reports every attribute key in the window
// together with the scope(s) it was observed in (resource/scope = stream identity, record = the
// per-record attrs column). The normalized label is matched back to its raw key(s):
//   - a single raw key seen only in stream scope becomes a postings Matcher that prunes whole streams;
//   - a single raw key seen only in record scope becomes a per-record Condition that drops
//     non-matching records — this resolves dotted labels too (http_method ← http.method).
//
// Every matcher shape is pushed, not just equality: the filters carry a predicate over the typed
// value, which the postings layer applies to a label's distinct values, so a regexp selector prunes
// streams instead of being resolved by matchSelector after the fact. Missing attributes are
// offered to the predicate as an empty value, which LogQL renders as an absent label's "".
//
// Unknown keys, normalization collisions, and keys observed in multiple scopes stay with
// matchSelector. Synthetic labels need their own semantics; an ambiguous null/default service name
// remains a residual predicate too.
// Record-attribute Conditions carry only an exact Match (no bloom Equal hint): the value may be
// non-string, and a typed value bloom token could wrongly part-prune; the Match still drops rows at
// the fetch layer.
//
// selectorPushed reports whether every selector matcher is applied exactly by the returned filters,
// so a fetched record needs no in-memory matchSelector re-check (used by the bucketed sampling fast
// path). It shares the single LogKeys lookup.
func (n *logStreamNode) streamFilters(ctx context.Context, tenant signal.TenantID, lo, hi int64) (matchers []fetch.Matcher, conditions []fetch.Condition, selectorPushed bool) {
	ctx, span := n.q.b.tracer.Start(ctx, "storagebackend.logs.resolveFilters")
	defer span.End()
	wanted := map[string]preparedSelector{}
	add := func(ms preparedSelector) {
		for _, m := range ms {
			label := string(m.Label)
			wanted[label] = append(wanted[label], m)
		}
	}
	prepared := n.selectorMatchers()
	add(prepared)
	if n.preparedPipeline != nil {
		add(n.preparedPipeline)
	} else {
		add(preparePipelineSelector(n.pipelineLabels))
	}

	// A level matcher resolves through no attribute key — severity is a record column — so it is
	// pushed separately, as the superset condition [levelCondition] builds.
	if c, ok := levelCondition(prepared); ok {
		conditions = append(conditions, c)
	}
	if len(wanted) == 0 {
		// Nothing to push: fully pushed only when the selector is empty (match-all).
		return nil, conditions, len(n.selector) == 0
	}

	keysCtx, keysSpan := n.q.b.tracer.Start(ctx, "storagebackend.logs.keys")
	keys, err := n.q.b.src.LogKeys(keysCtx, tenant, lo, hi)
	keysSpan.SetAttributes(attribute.Int("storage.keys", len(keys)))
	xspan.End(keysSpan, err)
	if err != nil {
		return nil, conditions, false // best effort: fall back to in-memory filtering.
	}

	// Resolve each wanted normalized label to its raw attribute key(s) and their merged scope. A
	// label maps to multiple raw keys only on a collision (e.g. http.method and http_method both
	// present); the scope bitset distinguishes stream identity from per-record attributes.
	type resolved struct {
		rawKey string
		scope  storage.KeyScope
	}
	byLabel := map[string][]resolved{}
	for _, ki := range keys {
		label := otelstorage.KeyToLabel(string(ki.Key))
		if _, ok := wanted[label]; !ok {
			continue
		}
		byLabel[label] = append(byLabel[label], resolved{rawKey: string(ki.Key), scope: ki.Scope})
	}

	// applied marks a label whose every selector matcher is enforced by a pushed filter, so
	// matchSelector need not re-check it.
	applied := map[string]bool{}
	for label, ms := range wanted {
		if isLevelLabelName(label) || label == logstorage.LabelTraceID || label == logstorage.LabelSpanID {
			continue
		}
		cands := byLabel[label]
		if len(cands) != 1 {
			// Absent (label not stored) or ambiguous (collision): leave it to matchSelector.
			continue
		}
		c := cands[0]
		if c.rawKey == signal.LabelScopeName || c.rawKey == signal.LabelScopeVersion {
			continue
		}
		// Render the value exactly as the label set does, so this matches matchSelector.
		matches := func(s string) bool {
			for _, m := range ms {
				if !m.matches(s) {
					return false
				}
			}
			return true
		}
		match := func(v signal.Value) bool {
			if label == logstorage.LabelServiceName && v.Kind() == signal.KindEmpty {
				// A missing service name gets a default; an explicit OTLP null stays empty.
				return matches("") || matches(logstorage.DefaultServiceName)
			}
			if v.Kind() == signal.KindStr {
				return matches(string(v.Str()))
			}
			return matches(labelValueString(v))
		}
		stream := c.scope&(storage.KeyScopeResource|storage.KeyScopeScope) != 0
		record := c.scope&storage.KeyScopeRecord != 0
		switch {
		case stream && !record && c.scope != storage.KeyScopeResource|storage.KeyScopeScope:
			// String hints leave other types to the callback's pdata rendering.
			fm := fetch.Matcher{Name: []byte(c.rawKey), Match: match}
			for _, m := range ms {
				if len(m.stringValues) > 0 {
					fm.StringValues = m.stringValues
					break
				}
			}
			matchers = append(matchers, fm)
		case record && !stream:
			if isFixedLogColumn(c.rawKey) {
				continue
			}
			if label == logstorage.LabelServiceName && matches("") != matches(logstorage.DefaultServiceName) {
				// The owner cannot distinguish an absent service name from an explicit null.
				conditions = append(conditions, fetch.Condition{Column: c.rawKey, Match: match})
			} else {
				conditions = appendAttributeConditions(conditions, c.rawKey, ms)
			}
		default:
			// Mixed scope (resource on some streams, record on others) can't be pushed soundly as
			// either a Matcher or a Condition: leave it to matchSelector.
			continue
		}
		applied[label] = label != logstorage.LabelServiceName || matches("") == matches(logstorage.DefaultServiceName)
	}

	// Fully pushed iff every selector matcher became part of a Matcher/Condition.
	selectorPushed = true
	for _, m := range n.selector {
		if !applied[string(m.Label)] {
			selectorPushed = false
			break
		}
	}
	return matchers, conditions, selectorPushed
}

// sortEntries orders entries by timestamp ascending for forward queries and descending otherwise.
// Uses slices.SortStableFunc (typed) rather than sort.SliceStable to avoid the reflection-based
// swapper, which dominates the sort of a large entry slice.
func sortEntries(entries []logqlengine.Entry, dir logqlengine.Direction) {
	slices.SortStableFunc(entries, func(a, b logqlengine.Entry) int {
		if dir == logqlengine.DirectionBackward {
			return cmp.Compare(b.Timestamp, a.Timestamp)
		}
		return cmp.Compare(a.Timestamp, b.Timestamp)
	})
}

// logColumns caches the byte/int columns of a log batch for row materialization.
type logColumns struct {
	body            [][]byte
	severityText    [][]byte
	traceID         [][]byte
	spanID          [][]byte
	attrs           [][]byte
	severity        []int64
	resource        otelstorage.Attrs
	scopeName       string
	scopeVersion    string
	scopeAttrs      otelstorage.Attrs
	labelProjection logLabelProjection
}

// newLogColumns extracts the named columns and stream identity of a log batch once.
func newLogColumns(batch *fetch.Batch) logColumns {
	return newProjectedLogColumns(batch, nil)
}

func newProjectedLogColumns(batch *fetch.Batch, labelsNeeded logLabelProjection) logColumns {
	bytesCol := func(name string) [][]byte {
		if c, ok := batch.Column(name); ok {
			return c.Bytes
		}
		return nil
	}
	intCol := func(name string) []int64 {
		if c, ok := batch.Column(name); ok {
			return c.Int64
		}
		return nil
	}
	cols := logColumns{
		labelProjection: labelsNeeded,
		body:            bytesCol(siglog.ColBody),
		severityText:    bytesCol(siglog.ColSeverityText),
		traceID:         bytesCol(siglog.ColTraceID),
		spanID:          bytesCol(siglog.ColSpanID),
		attrs:           bytesCol(siglog.ColAttrs),
		severity:        intCol(siglog.ColSeverity),
		resource:        labelsNeeded.streamAttrs(batch.Series.Resource.Attributes),
		scopeName:       string(batch.Series.Scope.Name),
		scopeVersion:    string(batch.Series.Scope.Version),
		scopeAttrs:      labelsNeeded.streamAttrs(batch.Series.Scope.Attributes),
	}
	if labelsNeeded != nil && labelsNeeded.coveredByStream(cols.scopeAttrs, cols.resource) {
		cols.attrs = nil
	}
	return cols
}

// recordInto materializes row i into a [logstorage.Record], decoding the record attributes into the
// reusable buffer attrBuf (avoiding a per-row slice allocation) and projecting them into the
// caller-owned attrMap (avoiding a per-row map allocation). The caller must pass an empty attrMap and
// is responsible for reusing or replacing it after the record's lifetime: a kept record's label set
// aliases attrMap's values, so it must be replaced; a dropped record's attrMap can be Clear()ed and
// reused. attrBuf may be nil for a one-shot decode.
func (c logColumns) recordInto(batch *fetch.Batch, i int, attrBuf *signal.Attributes, attrMap pcommon.Map) logstorage.Record {
	r := logstorage.Record{
		Timestamp:     otelstorage.Timestamp(batch.Timestamps[i]),
		ResourceAttrs: c.resource,
		ScopeName:     c.scopeName,
		ScopeVersion:  c.scopeVersion,
		ScopeAttrs:    c.scopeAttrs,
	}
	if i < len(c.body) {
		r.Body = string(c.body[i])
	}
	if i < len(c.severityText) {
		r.SeverityText = string(c.severityText[i])
	}
	if i < len(c.severity) {
		r.SeverityNumber = plog.SeverityNumber(c.severity[i])
	}
	if i < len(c.traceID) {
		r.TraceID = otelTraceID(c.traceID[i])
	}
	if i < len(c.spanID) {
		r.SpanID = otelSpanID(c.spanID[i])
	}
	if i < len(c.attrs) {
		var (
			buf signal.Attributes
			err error
		)
		if attrBuf != nil {
			buf, _, err = signal.AppendAttributes((*attrBuf)[:0], c.attrs[i])
			*attrBuf = buf
		} else {
			buf, _, err = signal.DecodeAttributes(c.attrs[i])
		}
		if err == nil {
			c.labelProjection.fillAttrs(attrMap, buf)
			r.Attrs = otelstorage.Attrs(attrMap)
		}
	}
	return r
}

// matchSelector reports whether the label set satisfies every selector matcher, treating an absent
// label as the empty string (Loki semantics).
type preparedSelector []preparedMatcher

func (n *logStreamNode) selectorMatchers() preparedSelector {
	if n.prepared != nil || len(n.selector) == 0 {
		return n.prepared
	}
	return prepareSelector(n.selector)
}

// preparedMatcher is one selector matcher with its per-record work hoisted out. A severity-derived
// matcher is resolved case-insensitively — chstorage resolves one to a severity number rather than
// comparing text, and a selector must not mean two things on the two backends — and that folding is
// compiled in here, once per query, instead of being redone for every record materialized.
type preparedMatcher struct {
	logql.LabelMatcher
	// level marks a severity-derived label, tested once here rather than per record.
	level        bool
	regexpMatch  func(string) bool
	regexpText   string
	stringValues [][]byte
}

// requiredLogLabels returns stored labels required by nonempty equality matchers. The hint only
// prunes parts, so typed values, aliases and precedence still use the exact selector.
func (p preparedSelector) requiredLogLabels() []string {
	var required []string
	for _, m := range p {
		name := string(m.Label)
		if m.Op != logql.OpEq || m.matches("") || isLevelLabelName(name) {
			continue
		}
		switch name {
		case logstorage.LabelServiceName, logstorage.LabelTraceID, logstorage.LabelSpanID, logstorage.LabelBody:
			// SetFromRecord can synthesize labels independently of stored attribute keys.
			continue
		}
		required = append(required, name)
	}
	return required
}

// prepareSelector compiles matchers for repeated evaluation. It is called once per query; [match]
// is called once per record.
func prepareSelector(matchers []logql.LabelMatcher) preparedSelector {
	if len(matchers) == 0 {
		return nil
	}

	out := make(preparedSelector, len(matchers))
	for i, m := range matchers {
		p := preparedMatcher{LabelMatcher: m, level: isLevelLabelName(string(m.Label))}
		re := m.Re
		if p.level && re != nil {
			// A pattern anchored by the parser stays anchored: the flag group only sets case
			// folding for what follows it. A pattern that will not recompile keeps its own casing
			// rather than failing the query.
			if folded, err := regexp.Compile("(?i)" + re.String()); err == nil {
				re = folded
			}
		}
		if re != nil {
			prepared := xregexp.NewMatcher(re)
			p.regexpMatch, p.regexpText = prepared.MatchString, re.String()
			if m.Op == logql.OpRe && !p.level {
				p.stringValues = stringValues(prepared.Values())
			}
		}
		if m.Op == logql.OpEq && !p.level {
			p.stringValues = [][]byte{[]byte(m.Value)}
		}
		out[i] = p
	}

	return out
}

// match reports whether set satisfies every matcher.
func (p preparedSelector) match(set logqlabels.LabelSet) bool {
	for _, m := range p {
		value, _ := set.GetString(m.Label)
		if !m.matches(value) {
			return false
		}
	}

	return true
}

func (m preparedMatcher) matches(value string) bool {
	switch m.Op {
	case logql.OpEq:
		if m.level {
			return strings.EqualFold(value, m.Value)
		}
		return value == m.Value
	case logql.OpNotEq:
		if m.level {
			return !strings.EqualFold(value, m.Value)
		}
		return value != m.Value
	case logql.OpRe:
		return m.regexpMatch != nil && m.regexpMatch(value)
	case logql.OpNotRe:
		return m.regexpMatch != nil && !m.regexpMatch(value)
	default:
		return false
	}
}

func preparePipelineSelector(matchers []logql.LabelMatcher) preparedSelector {
	if len(matchers) == 0 {
		return nil
	}
	out := make(preparedSelector, len(matchers))
	for i, m := range matchers {
		p := &out[i]
		p.LabelMatcher = m
		if m.Op == logql.OpEq {
			p.stringValues = [][]byte{[]byte(m.Value)}
		}
		if m.Op != logql.OpRe && m.Op != logql.OpNotRe {
			continue
		}
		// Pipeline labels use Prometheus' matcher, whose dot matches newlines.
		prepared, err := labels.NewFastRegexMatcher(m.Value)
		if err != nil {
			continue
		}
		p.regexpMatch, p.regexpText = prepared.MatchString, "^(?s:"+m.Value+")$"
		if m.Op == logql.OpRe {
			p.stringValues = finiteRegexpValues(p.regexpText)
		}
	}
	return out
}

// appendAttributeConditions preserves the label set's typed rendering. The part Bloom uses a
// different rendering for some values, so these predicates are applied at row level.
func appendAttributeConditions(dst []fetch.Condition, key string, matchers preparedSelector) []fetch.Condition {
	for _, m := range matchers {
		text := &fetch.TextPredicate{Attribute: true}
		switch m.Op {
		case logql.OpEq, logql.OpNotEq:
			text.Op, text.Value, text.Negate = fetch.TextEqual, m.Value, m.Op == logql.OpNotEq
		case logql.OpRe, logql.OpNotRe:
			if m.regexpMatch == nil {
				continue
			}
			text.Op, text.Value, text.Negate = fetch.TextRegexp, m.regexpText, m.Op == logql.OpNotRe
		default:
			continue
		}
		dst = append(dst, fetch.Condition{Column: key, Text: text, Match: func(v signal.Value) bool {
			return m.matches(labelValueString(v))
		}})
	}
	return dst
}

// LabelNames implements [logstorage.Querier]. It returns the distinct label names of the streams
// matching the options' selector.
func (q *LogQuerier) LabelNames(ctx context.Context, opts logstorage.LabelsOptions) ([]string, error) {
	names := map[string]struct{}{}
	if err := q.forEachLogStreamLabel(ctx, opts.Start, opts.End, opts.Query.Matchers, func(name, _ string) {
		names[name] = struct{}{}
	}); err != nil {
		return nil, err
	}
	// Stream enumeration only surfaces resource/scope labels. Record attributes live in the per-record
	// column, so add their (normalized) key names from the engine's key index. They are window-global
	// rather than stream-scoped, so only fold them in for an unfiltered listing — a stream selector
	// can't soundly restrict them.
	if len(opts.Query.Matchers) == 0 {
		tenant, err := q.b.tenantFor(ctx)
		if err != nil {
			return nil, err
		}

		lo, hi := seriesWindow(opts.Start, opts.End)
		keys, err := q.b.src.LogKeys(ctx, tenant, lo, hi)
		if err != nil {
			return nil, errors.Wrap(err, "log keys")
		}
		for _, ki := range keys {
			if ki.Scope&storage.KeyScopeRecord != 0 {
				names[otelstorage.KeyToLabel(string(ki.Key))] = struct{}{}
			}
		}
	}
	hasSeverity, err := q.hasLogSeverity(ctx, opts)
	if err != nil {
		return nil, errors.Wrap(err, "level presence")
	}
	if hasSeverity {
		for _, name := range []string{logstorage.LabelSeverity, logstorage.LabelDetectedLevel} {
			names[name] = struct{}{}
		}
	}

	out := sortedKeys(names)
	if opts.Limit > 0 && len(out) > opts.Limit {
		out = out[:opts.Limit]
	}
	return out, nil
}

// LabelValues implements [logstorage.Querier]. It returns the distinct values of labelName across
// the streams matching the options' selector, plus — for an unfiltered listing — the values of any
// record attribute that normalizes to the same label.
//
// The record half mirrors [LogQuerier.LabelNames], which advertises those attribute keys: a name it
// offers whose values endpoint always answers empty is worse than one it never offered.
func (q *LogQuerier) LabelValues(ctx context.Context, labelName string, opts logstorage.LabelsOptions) (iterators.Iterator[logstorage.Label], error) {
	if isLevelLabelName(labelName) {
		levels, err := q.levelValues(ctx, opts)
		if err != nil {
			return nil, errors.Wrap(err, "level values")
		}
		out := make([]logstorage.Label, len(levels))
		for i, v := range levels {
			out[i] = logstorage.Label{Name: labelName, Value: v}
		}

		return iterators.Slice(out), nil
	}

	values := map[string]struct{}{}
	stopAtLimit := opts.StopAtLimit && opts.Limit > 0
	if err := q.forEachLogStreamLabel(ctx, opts.Start, opts.End, opts.Query.Matchers, func(name, value string) {
		if name == labelName && (!stopAtLimit || len(values) < opts.Limit) {
			values[value] = struct{}{}
		}
	}); err != nil {
		return nil, err
	}

	if len(opts.Query.Matchers) == 0 && (!stopAtLimit || len(values) < opts.Limit) {
		if err := q.recordAttrValues(ctx, labelName, opts, values); err != nil {
			return nil, err
		}
	}

	keys := sortedKeys(values)
	if opts.Limit > 0 && len(keys) > opts.Limit {
		keys = keys[:opts.Limit]
	}
	labelsOut := make([]logstorage.Label, len(keys))
	for i, v := range keys {
		labelsOut[i] = logstorage.Label{Name: labelName, Value: v}
	}
	return iterators.Slice(labelsOut), nil
}

// recordAttrValues adds the values of every record attribute whose key normalizes to labelName.
//
// The mapping is resolved forwards, not inverted: [otelstorage.KeyToLabel] is lossy (code.function
// and code_function are the same label), so the keys are enumerated and normalized to find the ones
// that match, and a label backed by several keys unions them.
//
// It is only sound for an unfiltered listing. A stream selector restricts streams, and a record
// attribute is not part of stream identity, so there is no way to honor the selector here — the same
// reason [LogQuerier.LabelNames] folds record keys in only when no matcher is set.
//
// The values are a superset for the window: a part overlapping it contributes its whole dictionary.
// That is the enumeration's contract and is harmless for autocomplete.
func (q *LogQuerier) recordAttrValues(
	ctx context.Context, labelName string, opts logstorage.LabelsOptions, values map[string]struct{},
) error {
	lo, hi := seriesWindow(opts.Start, opts.End)

	tenant, err := q.b.tenantFor(ctx)
	if err != nil {
		return err
	}

	keys, err := q.b.src.LogKeys(ctx, tenant, lo, hi)
	if err != nil {
		return errors.Wrap(err, "log keys")
	}

	for _, ki := range keys {
		if ki.Scope&storage.KeyScopeRecord == 0 {
			continue
		}
		if otelstorage.KeyToLabel(string(ki.Key)) != labelName {
			continue
		}

		got, err := q.b.src.ColumnValues(ctx, tenant, storage.ValuesRequest{
			Signal:      signal.Log,
			AttrKey:     ki.Key,
			Start:       lo,
			End:         hi,
			Limit:       opts.Limit,
			StopAtLimit: opts.StopAtLimit,
		})
		if err != nil {
			return errors.Wrapf(err, "values of log attribute %q", ki.Key)
		}

		for _, v := range got {
			values[string(v)] = struct{}{}
			if opts.StopAtLimit && opts.Limit > 0 && len(values) == opts.Limit {
				return nil
			}
		}
	}

	return nil
}

// Series implements [logstorage.Querier]. It returns the label sets of the streams matching any of
// the option selectors.
func (q *LogQuerier) Series(ctx context.Context, opts logstorage.SeriesOptions) (logstorage.Series, error) {
	selectors := opts.Selectors
	if len(selectors) == 0 {
		selectors = []logql.Selector{{}}
	}

	seen := map[string]map[string]string{}
	for _, sel := range selectors {
		streams, err := q.logStreams(ctx, opts.Start, opts.End, sel.Matchers)
		if err != nil {
			return nil, err
		}
		for _, set := range streams {
			m := set.AsMap()
			key := seriesKey(m)
			seen[key] = m
		}
	}

	out := make(logstorage.Series, 0, len(seen))
	for _, key := range sortedKeys(toSet(seen)) {
		out = append(out, seen[key])
	}
	return out, nil
}

// DetectedLabels implements [logstorage.Querier]. It returns the cardinality of each stream label,
// plus the severity-derived labels — which are what Grafana's Logs Drilldown builds its level filter
// from, and which no stream carries.
func (q *LogQuerier) DetectedLabels(ctx context.Context, opts logstorage.LabelsOptions) ([]logstorage.DetectedLabel, error) {
	values := map[string]map[string]struct{}{}
	if err := q.forEachLogStreamLabel(ctx, opts.Start, opts.End, opts.Query.Matchers, func(name, value string) {
		set, ok := values[name]
		if !ok {
			set = map[string]struct{}{}
			values[name] = set
		}
		set[value] = struct{}{}
	}); err != nil {
		return nil, err
	}

	levels, err := q.levelValues(ctx, opts)
	if err != nil {
		return nil, errors.Wrap(err, "level values")
	}
	if len(levels) > 0 {
		set := make(map[string]struct{}, len(levels))
		for _, v := range levels {
			set[v] = struct{}{}
		}
		values[logstorage.LabelSeverity] = set
		values[logstorage.LabelDetectedLevel] = set
	}

	out := make([]logstorage.DetectedLabel, 0, len(values))
	for _, name := range sortedKeys(toSet(values)) {
		out = append(out, logstorage.DetectedLabel{Name: name, Cardinality: len(values[name])})
	}
	return out, nil
}

// DetectedFields implements [logstorage.Querier]. The storage backend does not parse record fields,
// so it reports the stream labels as string fields with their value cardinality.
func (q *LogQuerier) DetectedFields(ctx context.Context, opts logstorage.LabelsOptions) ([]logstorage.DetectedField, error) {
	values := map[string]map[string]struct{}{}
	if err := q.forEachLogStreamLabel(ctx, opts.Start, opts.End, opts.Query.Matchers, func(name, value string) {
		set, ok := values[name]
		if !ok {
			set = map[string]struct{}{}
			values[name] = set
		}
		set[value] = struct{}{}
	}); err != nil {
		return nil, err
	}

	out := make([]logstorage.DetectedField, 0, len(values))
	for _, name := range sortedKeys(toSet(values)) {
		out = append(out, logstorage.DetectedField{
			Name:        name,
			Type:        "string",
			Cardinality: uint64(len(values[name])),
		})
	}
	return out, nil
}

// logStreams returns the label sets of the streams matching the selector within [start, end].
func (q *LogQuerier) logStreams(ctx context.Context, start, end time.Time, matchers []logql.LabelMatcher) ([]logqlabels.LabelSet, error) {
	tenant, err := q.b.tenantFor(ctx)
	if err != nil {
		return nil, err
	}

	lo, hi := seriesWindow(start, end)
	node := logStreamNode{q: q, selector: matchers, prepared: prepareSelector(matchers)}
	pushed, _, _ := node.streamFilters(ctx, tenant, lo, hi)
	series, err := q.b.src.LogSeries(ctx, tenant, pushed, lo, hi)
	if err != nil {
		return nil, errors.Wrap(err, "log series")
	}

	selector := node.selectorMatchers()
	var out []logqlabels.LabelSet
	for _, s := range series {
		set := logqlabels.NewLabelSet()
		set.SetAttrs(otelAttrs(s.Resource.Attributes), otelAttrs(s.Scope.Attributes))
		if !selector.match(set) {
			continue
		}
		out = append(out, set)
	}
	return out, nil
}

// forEachLogStreamLabel calls fn for every (name, value) label pair of every matching stream.
func (q *LogQuerier) forEachLogStreamLabel(ctx context.Context, start, end time.Time, matchers []logql.LabelMatcher, fn func(name, value string)) error {
	streams, err := q.logStreams(ctx, start, end, matchers)
	if err != nil {
		return err
	}
	for _, set := range streams {
		for name, value := range set.AsMap() {
			fn(name, value)
		}
	}
	return nil
}

// seriesKey is a deterministic key for a label set, used to dedupe series.
func seriesKey(m map[string]string) string {
	keys := make([]string, 0, len(m))
	for k := range m {
		keys = append(keys, k)
	}
	slices.Sort(keys)
	var buf []byte
	for _, k := range keys {
		buf = append(buf, k...)
		buf = append(buf, 0)
		buf = append(buf, m[k]...)
		buf = append(buf, 0)
	}
	return string(buf)
}

// toSet returns a set of the keys of m.
func toSet[V any](m map[string]V) map[string]struct{} {
	out := make(map[string]struct{}, len(m))
	for k := range m {
		out[k] = struct{}{}
	}
	return out
}
