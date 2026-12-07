package zenith

import (
	"bytes"
	"context"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"net/http"
	"net/url"
	"os"
	"reflect"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"
	"unicode/utf8"
)

const (
	otelScopeName              = "github.com/OmarAlex24/zenith/sdks/go"
	maxOTLPAttributes          = 64
	maxOTLPAttributeKeyBytes   = 128
	maxOTLPAttributeValueBytes = 2048
	maxOTLPSpanNameBytes       = 256
	maxOTLPLogBodyBytes        = 8 * 1024
)

type spanIDContextKey struct{}
type orgIDContextKey struct{}
type distinctIDContextKey struct{}
type otlpClientContextKey struct{}

// ContextWithSpanID returns a context carrying a W3C span ID. The span ID is
// used as the parent of the next span started from that context.
func ContextWithSpanID(ctx context.Context, spanID string) context.Context {
	if ctx == nil {
		ctx = context.Background()
	}
	return context.WithValue(ctx, spanIDContextKey{}, strings.TrimSpace(spanID))
}

// SpanIDFromContext returns the span ID stored by ContextWithSpanID,
// StartSpan, or TraceMiddlewareWithClient, or an empty string when absent.
func SpanIDFromContext(ctx context.Context) string {
	if ctx == nil {
		return ""
	}
	spanID, _ := ctx.Value(spanIDContextKey{}).(string)
	return spanID
}

// ContextWithOrgID returns a context carrying the organization ID used to
// correlate OTLP spans and logs with Zenith B2B identity data.
func ContextWithOrgID(ctx context.Context, orgID string) context.Context {
	if ctx == nil {
		ctx = context.Background()
	}
	return context.WithValue(ctx, orgIDContextKey{}, strings.TrimSpace(orgID))
}

// OrgIDFromContext returns the organization ID stored by ContextWithOrgID.
func OrgIDFromContext(ctx context.Context) string {
	if ctx == nil {
		return ""
	}
	orgID, _ := ctx.Value(orgIDContextKey{}).(string)
	return orgID
}

// ContextWithDistinctID returns a context carrying the distinct ID used to
// correlate OTLP spans and logs with Zenith person analytics.
func ContextWithDistinctID(ctx context.Context, distinctID string) context.Context {
	if ctx == nil {
		ctx = context.Background()
	}
	return context.WithValue(ctx, distinctIDContextKey{}, strings.TrimSpace(distinctID))
}

// DistinctIDFromContext returns the distinct ID stored by ContextWithDistinctID.
func DistinctIDFromContext(ctx context.Context) string {
	if ctx == nil {
		return ""
	}
	distinctID, _ := ctx.Value(distinctIDContextKey{}).(string)
	return distinctID
}

// NewSpanID generates a random, non-zero W3C span ID as 16 lowercase hex
// characters.
func NewSpanID() string {
	var random [8]byte
	for {
		mustReadRandom(random[:])
		if !allZeroBytes(random[:]) {
			return hex.EncodeToString(random[:])
		}
	}
}

type spanConfig struct {
	kind       string
	attributes map[string]any
}

// SpanOption configures a span started with StartSpan.
type SpanOption func(*spanConfig)

// WithSpanKind sets the span kind. Accepted kinds are "server", "client",
// "internal", "producer", and "consumer"; unknown values fall back to
// "internal" so telemetry setup cannot break application code.
func WithSpanKind(kind string) SpanOption {
	return func(cfg *spanConfig) {
		normalized := strings.ToLower(strings.TrimSpace(kind))
		switch normalized {
		case "server", "client", "internal", "producer", "consumer":
			cfg.kind = normalized
		}
	}
}

// WithAttributes adds initial attributes to a span. The map is cloned.
func WithAttributes(attributes map[string]any) SpanOption {
	return func(cfg *spanConfig) {
		for key, value := range cloneMap(attributes) {
			if cfg.attributes == nil {
				cfg.attributes = make(map[string]any, len(attributes))
			}
			cfg.attributes[key] = value
		}
	}
}

// Span is a lightweight, fail-safe OTLP span handle. Methods are safe for
// concurrent use, and End is idempotent.
type Span struct {
	client        *Client
	traceID       string
	spanID        string
	parentSpanID  string
	name          string
	kind          string
	start         time.Time
	end           time.Time
	status        string
	statusMessage string
	attributes    map[string]any

	mu      sync.Mutex
	endOnce sync.Once
}

// StartSpan starts a child span using the W3C trace ID and parent span ID
// carried by ctx. It returns a derived context containing the same trace ID
// and the newly generated span ID. When ctx carries a Zenith client (for
// example inside TraceMiddlewareWithClient) the finished span is exported by
// that client; otherwise the API remains a clean no-op while still propagating
// context IDs.
func StartSpan(ctx context.Context, name string, opts ...SpanOption) (context.Context, *Span) {
	if ctx == nil {
		ctx = context.Background()
	}

	traceID := TraceIDFromContext(ctx)
	if !validLowerHex(traceID, 32) || allZeroHex(traceID) {
		traceID = NewTraceID()
	}
	parentSpanID := SpanIDFromContext(ctx)
	if !validLowerHex(parentSpanID, 16) || allZeroHex(parentSpanID) {
		parentSpanID = ""
	}

	cfg := spanConfig{kind: "internal"}
	for _, opt := range opts {
		if opt != nil {
			opt(&cfg)
		}
	}

	span := &Span{
		client:       otlpClientFromContext(ctx),
		traceID:      traceID,
		spanID:       NewSpanID(),
		parentSpanID: parentSpanID,
		name:         truncateOTLPString(strings.TrimSpace(name), maxOTLPSpanNameBytes),
		kind:         cfg.kind,
		start:        time.Now(),
		status:       "unset",
		attributes:   cloneMap(cfg.attributes),
	}
	if span.name == "" {
		span.name = "span"
	}
	span.addContextIdentityAttributes(ctx)

	ctx = ContextWithTraceID(ctx, traceID)
	ctx = ContextWithSpanID(ctx, span.spanID)
	return ctx, span
}

// StartSpan starts a span exported by c when it ends. It is the recommended
// entrypoint outside HTTP middleware. The returned context also carries c, so
// nested package-level StartSpan calls are exported by the same client.
func (c *Client) StartSpan(ctx context.Context, name string, opts ...SpanOption) (context.Context, *Span) {
	if c == nil {
		return StartSpan(ctx, name, opts...)
	}
	if ctx == nil {
		ctx = context.Background()
	}
	return StartSpan(context.WithValue(ctx, otlpClientContextKey{}, c), name, opts...)
}

func otlpClientFromContext(ctx context.Context) *Client {
	if ctx == nil {
		return nil
	}
	client, _ := ctx.Value(otlpClientContextKey{}).(*Client)
	return client
}

func (s *Span) addContextIdentityAttributes(ctx context.Context) {
	if s.attributes == nil {
		s.attributes = make(map[string]any, 2)
	}
	if orgID := OrgIDFromContext(ctx); orgID != "" {
		s.attributes["zenith.org_id"] = orgID
	}
	if distinctID := DistinctIDFromContext(ctx); distinctID != "" {
		s.attributes["zenith.distinct_id"] = distinctID
	}
}

// TraceID returns the immutable W3C trace ID associated with s.
func (s *Span) TraceID() string {
	if s == nil {
		return ""
	}
	return s.traceID
}

// SpanID returns the immutable W3C span ID associated with s.
func (s *Span) SpanID() string {
	if s == nil {
		return ""
	}
	return s.spanID
}

// SetAttribute adds or replaces one span attribute. Empty keys and nil values
// are ignored. The value is copied defensively where possible.
func (s *Span) SetAttribute(key string, value any) {
	if s == nil {
		return
	}
	key = strings.TrimSpace(key)
	if key == "" || value == nil {
		return
	}
	s.mu.Lock()
	if s.attributes == nil {
		s.attributes = make(map[string]any, 1)
	}
	s.attributes[key] = cloneJSONValue(value)
	s.mu.Unlock()
}

// SetHTTP records standard HTTP semantic convention attributes. Status codes
// in the 5xx range mark the span as an error.
func (s *Span) SetHTTP(method, route string, statusCode int) {
	if s == nil {
		return
	}
	method = strings.ToUpper(strings.TrimSpace(method))
	route = truncateOTLPString(strings.TrimSpace(route), 512)
	s.mu.Lock()
	if s.attributes == nil {
		s.attributes = make(map[string]any, 3)
	}
	if method != "" {
		s.attributes["http.request.method"] = method
	}
	if route != "" {
		s.attributes["http.route"] = route
	}
	if statusCode > 0 {
		s.attributes["http.response.status_code"] = statusCode
		if statusCode >= 500 && s.status != "error" {
			s.status = "error"
			s.statusMessage = fmt.Sprintf("HTTP %d", statusCode)
		}
	}
	s.mu.Unlock()
}

// SetDB records standard database semantic convention attributes.
func (s *Span) SetDB(system, statement string, rowsAffected int64) {
	if s == nil {
		return
	}
	system = strings.TrimSpace(system)
	statement = truncateOTLPString(strings.TrimSpace(statement), 4*1024)
	s.mu.Lock()
	if s.attributes == nil {
		s.attributes = make(map[string]any, 3)
	}
	if system != "" {
		s.attributes["db.system"] = system
	}
	if statement != "" {
		s.attributes["db.statement"] = statement
	}
	s.attributes["db.rows_affected"] = rowsAffected
	s.mu.Unlock()
}

// RecordError marks s as failed and records exception attributes. Nil errors
// are ignored.
func (s *Span) RecordError(err error) {
	if s == nil || err == nil {
		return
	}
	errorType := strings.TrimPrefix(fmt.Sprintf("%T", err), "*")
	s.mu.Lock()
	if s.attributes == nil {
		s.attributes = make(map[string]any, 2)
	}
	s.attributes["exception.type"] = errorType
	s.attributes["exception.message"] = truncateOTLPString(err.Error(), 2*1024)
	s.status = "error"
	s.statusMessage = truncateOTLPString(err.Error(), 2*1024)
	s.mu.Unlock()
}

// End finishes s and queues it for asynchronous OTLP export. End is safe on a
// nil receiver and only exports the first completion; subsequent calls are
// no-ops.
func (s *Span) End() {
	if s == nil {
		return
	}
	s.endOnce.Do(func() {
		s.mu.Lock()
		s.end = time.Now()
		export := s.snapshotLocked()
		s.mu.Unlock()
		if s.client != nil {
			// Spans intentionally do not surface enqueue failures: telemetry must
			// never make request completion fail. Flush/Close still report upload
			// errors for already queued data.
			_ = s.client.enqueueSpan(export)
		}
	})
}

func (s *Span) snapshotLocked() otelSpanExport {
	return otelSpanExport{
		TraceID:       s.traceID,
		SpanID:        s.spanID,
		ParentSpanID:  s.parentSpanID,
		Name:          s.name,
		Kind:          s.kind,
		StartUnixNano: s.start.UnixNano(),
		EndUnixNano:   s.end.UnixNano(),
		Status:        s.status,
		StatusMessage: s.statusMessage,
		Attributes:    cloneMap(s.attributes),
	}
}

func (s *Span) markError(message string) {
	if s == nil {
		return
	}
	s.mu.Lock()
	s.status = "error"
	s.statusMessage = truncateOTLPString(message, 2*1024)
	s.mu.Unlock()
}

// DBQuery describes one completed database operation for RecordDBQuery.
//
// Statement is sent raw and normalized by the Zenith server into a literal-free
// template. Always set System (the OTel db.system value: "postgresql",
// "mysql", "mongodb", ...): it decides whether double-quoted text is an
// identifier (PostgreSQL "user", kept for the Database Map) or a value (MySQL
// "a@b.com", MongoDB JSON string values), so values never reach the template.
type DBQuery struct {
	System       string
	Statement    string
	Operation    string
	Table        string
	Duration     time.Duration
	RowsAffected int64
	Err          error
	Attributes   map[string]any
}

// RecordDBQuery emits one completed client DB span using the trace and parent
// span IDs carried by ctx. It is designed for database/sql, pgx, and ORM
// hooks. With no configured OTLPKey, a disabled client, or
// OTEL_SDK_DISABLED=true it is a clean no-op.
func (c *Client) RecordDBQuery(ctx context.Context, q DBQuery) error {
	if !c.otlpEnabled() {
		return nil
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if q.Duration < 0 {
		q.Duration = 0
	}

	traceID := TraceIDFromContext(ctx)
	if !validLowerHex(traceID, 32) || allZeroHex(traceID) {
		traceID = NewTraceID()
	}
	parentSpanID := SpanIDFromContext(ctx)
	if !validLowerHex(parentSpanID, 16) || allZeroHex(parentSpanID) {
		parentSpanID = ""
	}

	operation := strings.ToUpper(strings.TrimSpace(q.Operation))
	table := strings.TrimSpace(q.Table)
	statement := truncateOTLPString(strings.TrimSpace(q.Statement), 4*1024)
	system := strings.TrimSpace(q.System)
	attrs := cloneMap(q.Attributes)
	if attrs == nil {
		attrs = make(map[string]any, 6)
	}
	if system != "" {
		attrs["db.system"] = system
	}
	if statement != "" {
		attrs["db.statement"] = statement
	}
	if operation != "" {
		attrs["db.operation"] = operation
	}
	if table != "" {
		attrs["db.sql.table"] = table
	}
	attrs["db.rows_affected"] = q.RowsAffected
	if orgID := OrgIDFromContext(ctx); orgID != "" {
		attrs["zenith.org_id"] = orgID
	}
	if distinctID := DistinctIDFromContext(ctx); distinctID != "" {
		attrs["zenith.distinct_id"] = distinctID
	}

	status := "unset"
	statusMessage := ""
	if q.Err != nil {
		status = "error"
		statusMessage = truncateOTLPString(q.Err.Error(), 2*1024)
		attrs["exception.type"] = strings.TrimPrefix(fmt.Sprintf("%T", q.Err), "*")
		attrs["exception.message"] = statusMessage
	}

	name := "db.query"
	if operation != "" {
		name = "DB " + operation
	}
	end := time.Now()
	return c.enqueueSpan(otelSpanExport{
		TraceID:       traceID,
		SpanID:        NewSpanID(),
		ParentSpanID:  parentSpanID,
		Name:          name,
		Kind:          "client",
		StartUnixNano: end.Add(-q.Duration).UnixNano(),
		EndUnixNano:   end.UnixNano(),
		Status:        status,
		StatusMessage: statusMessage,
		Attributes:    attrs,
	})
}

// Log queues one structured OTLP log record for asynchronous export. Severity
// accepts trace, debug, info, warn, error, or fatal (case-insensitive) and
// defaults to info. Trace/span correlation and org/person identity are read
// automatically from ctx. With no configured OTLPKey, a disabled client, or
// OTEL_SDK_DISABLED=true it is a clean no-op.
func (c *Client) Log(ctx context.Context, severity string, body string, attrs map[string]any) error {
	if !c.otlpEnabled() {
		return nil
	}
	if ctx == nil {
		ctx = context.Background()
	}

	severityText, severityNumber := normalizeOTLPSeverity(severity)
	traceID := TraceIDFromContext(ctx)
	if !validLowerHex(traceID, 32) || allZeroHex(traceID) {
		traceID = ""
	}
	spanID := SpanIDFromContext(ctx)
	if !validLowerHex(spanID, 16) || allZeroHex(spanID) {
		spanID = ""
	}

	attributes := cloneMap(attrs)
	if attributes == nil {
		attributes = make(map[string]any, 2)
	}
	if orgID := OrgIDFromContext(ctx); orgID != "" {
		attributes["zenith.org_id"] = orgID
	}
	if distinctID := DistinctIDFromContext(ctx); distinctID != "" {
		attributes["zenith.distinct_id"] = distinctID
	}

	now := time.Now()
	return c.enqueueLog(otelLogExport{
		TimestampUnixNano: now.UnixNano(),
		SeverityNumber:    severityNumber,
		SeverityText:      severityText,
		Body:              truncateOTLPString(body, maxOTLPLogBodyBytes),
		TraceID:           traceID,
		SpanID:            spanID,
		Attributes:        attributes,
	})
}

func normalizeOTLPSeverity(severity string) (text string, number int) {
	switch strings.ToLower(strings.TrimSpace(severity)) {
	case "trace":
		return "trace", 1
	case "debug":
		return "debug", 5
	case "warn", "warning":
		return "warn", 13
	case "error":
		return "error", 17
	case "fatal":
		return "fatal", 21
	default:
		return "info", 9
	}
}

type otelSpanExport struct {
	TraceID       string
	SpanID        string
	ParentSpanID  string
	Name          string
	Kind          string
	StartUnixNano int64
	EndUnixNano   int64
	Status        string
	StatusMessage string
	Attributes    map[string]any
}

type otelLogExport struct {
	TimestampUnixNano int64
	SeverityNumber    int
	SeverityText      string
	Body              string
	TraceID           string
	SpanID            string
	Attributes        map[string]any
}

func (c *Client) enqueueSpan(span otelSpanExport) error {
	if !c.otlpEnabled() {
		return nil
	}
	c.mu.Lock()
	if c.closed {
		c.mu.Unlock()
		return ErrClientClosed
	}
	if len(c.spanQueue) >= c.maxQueueSize {
		c.mu.Unlock()
		return ErrQueueFull
	}
	c.spanQueue = append(c.spanQueue, span)
	c.ensureWorkerLocked()
	shouldWake := len(c.spanQueue) >= c.maxBatchSize
	c.mu.Unlock()
	if shouldWake {
		c.signalWorker()
	}
	return nil
}

func (c *Client) enqueueLog(record otelLogExport) error {
	if !c.otlpEnabled() {
		return nil
	}
	c.mu.Lock()
	if c.closed {
		c.mu.Unlock()
		return ErrClientClosed
	}
	if len(c.logQueue) >= c.maxQueueSize {
		c.mu.Unlock()
		return ErrQueueFull
	}
	c.logQueue = append(c.logQueue, record)
	c.ensureWorkerLocked()
	shouldWake := len(c.logQueue) >= c.maxBatchSize
	c.mu.Unlock()
	if shouldWake {
		c.signalWorker()
	}
	return nil
}

func (c *Client) spanQueueLength() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return len(c.spanQueue)
}

func (c *Client) logQueueLength() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return len(c.logQueue)
}

func (c *Client) takeSpanBatch(max int) []otelSpanExport {
	c.mu.Lock()
	defer c.mu.Unlock()
	if len(c.spanQueue) == 0 || max <= 0 {
		return nil
	}
	if max > len(c.spanQueue) {
		max = len(c.spanQueue)
	}
	batch := make([]otelSpanExport, max)
	copy(batch, c.spanQueue[:max])
	oldLen := len(c.spanQueue)
	copy(c.spanQueue, c.spanQueue[max:])
	newLen := oldLen - max
	for i := newLen; i < oldLen; i++ {
		c.spanQueue[i] = otelSpanExport{}
	}
	c.spanQueue = c.spanQueue[:newLen]
	return batch
}

func (c *Client) takeLogBatch(max int) []otelLogExport {
	c.mu.Lock()
	defer c.mu.Unlock()
	if len(c.logQueue) == 0 || max <= 0 {
		return nil
	}
	if max > len(c.logQueue) {
		max = len(c.logQueue)
	}
	batch := make([]otelLogExport, max)
	copy(batch, c.logQueue[:max])
	oldLen := len(c.logQueue)
	copy(c.logQueue, c.logQueue[max:])
	newLen := oldLen - max
	for i := newLen; i < oldLen; i++ {
		c.logQueue[i] = otelLogExport{}
	}
	c.logQueue = c.logQueue[:newLen]
	return batch
}

func (c *Client) requeueSpansFront(spans []otelSpanExport) (dropped int) {
	c.mu.Lock()
	defer c.mu.Unlock()
	space := max(c.maxQueueSize-len(c.spanQueue), 0)
	keep := min(len(spans), space)
	dropped = len(spans) - keep
	if keep == 0 {
		return dropped
	}
	requeued := make([]otelSpanExport, 0, keep+len(c.spanQueue))
	requeued = append(requeued, spans[:keep]...)
	requeued = append(requeued, c.spanQueue...)
	c.spanQueue = requeued
	return dropped
}

func (c *Client) requeueLogsFront(logs []otelLogExport) (dropped int) {
	c.mu.Lock()
	defer c.mu.Unlock()
	space := max(c.maxQueueSize-len(c.logQueue), 0)
	keep := min(len(logs), space)
	dropped = len(logs) - keep
	if keep == 0 {
		return dropped
	}
	requeued := make([]otelLogExport, 0, keep+len(c.logQueue))
	requeued = append(requeued, logs[:keep]...)
	requeued = append(requeued, c.logQueue...)
	c.logQueue = requeued
	return dropped
}

func (c *Client) flushSpanBatchesLocked(ctx context.Context, count int) error {
	for count > 0 {
		sent, err := c.sendNextSpanBatch(ctx)
		if err != nil {
			return err
		}
		if sent == 0 {
			return nil
		}
		count = max(count-sent, 0)
	}
	return nil
}

func (c *Client) flushLogBatchesLocked(ctx context.Context, count int) error {
	for count > 0 {
		sent, err := c.sendNextLogBatch(ctx)
		if err != nil {
			return err
		}
		if sent == 0 {
			return nil
		}
		count = max(count-sent, 0)
	}
	return nil
}

func (c *Client) sendNextSpanBatch(ctx context.Context) (int, error) {
	spans := c.takeSpanBatch(c.maxBatchSize)
	if len(spans) == 0 {
		return 0, nil
	}
	payload, err := c.marshalSpansPayload(spans)
	if err != nil {
		return len(spans), err
	}
	retryable, err := c.postOTLPWithRetries(ctx, c.otlpTracesEndpoint, payload, "trace")
	if err == nil {
		return len(spans), nil
	}
	if retryable {
		if dropped := c.requeueSpansFront(spans); dropped > 0 {
			err = errors.Join(err, fmt.Errorf("%w while requeueing OTLP spans: dropped %d spans", ErrQueueFull, dropped))
		}
	}
	return len(spans), err
}

func (c *Client) sendNextLogBatch(ctx context.Context) (int, error) {
	logs := c.takeLogBatch(c.maxBatchSize)
	if len(logs) == 0 {
		return 0, nil
	}
	payload, err := c.marshalLogsPayload(logs)
	if err != nil {
		return len(logs), err
	}
	retryable, err := c.postOTLPWithRetries(ctx, c.otlpLogsEndpoint, payload, "log")
	if err == nil {
		return len(logs), nil
	}
	if retryable {
		if dropped := c.requeueLogsFront(logs); dropped > 0 {
			err = errors.Join(err, fmt.Errorf("%w while requeueing OTLP logs: dropped %d logs", ErrQueueFull, dropped))
		}
	}
	return len(logs), err
}

func (c *Client) postOTLPWithRetries(ctx context.Context, endpoint string, payload []byte, signal string) (bool, error) {
	backoff := 100 * time.Millisecond
	var lastErr error
	var retryAfter *time.Duration
	for attempt := 0; attempt <= c.maxRetries; attempt++ {
		if attempt > 0 {
			delay := backoff
			if retryAfter != nil {
				delay = *retryAfter
				retryAfter = nil
			}
			if err := sleepWithContext(ctx, delay); err != nil {
				return true, fmt.Errorf("zenith: OTLP %s upload interrupted: %w", signal, err)
			}
			backoff *= 2
			if backoff > time.Second {
				backoff = time.Second
			}
		}

		retryable, nextRetryAfter, err := c.postOTLPOnce(ctx, endpoint, payload, signal)
		if err == nil {
			return false, nil
		}
		if !retryable {
			return false, err
		}
		retryAfter = nextRetryAfter
		lastErr = err
	}
	return true, fmt.Errorf("zenith: OTLP %s upload failed after %d attempts: %w", signal, c.maxRetries+1, lastErr)
}

func (c *Client) postOTLPOnce(ctx context.Context, endpoint string, payload []byte, signal string) (retryable bool, retryAfter *time.Duration, err error) {
	wireBody := payload
	gzipped := false
	if len(payload) > 1024 {
		if compressed, compressErr := gzipBytes(payload); compressErr == nil {
			wireBody = compressed
			gzipped = true
		}
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, endpoint, bytes.NewReader(wireBody))
	if err != nil {
		return false, nil, fmt.Errorf("zenith: create OTLP %s request: %w", signal, err)
	}
	req.Header.Set("Authorization", "Bearer "+c.otlpKey)
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Accept", "application/json")
	if gzipped {
		req.Header.Set("Content-Encoding", "gzip")
	}

	resp, err := c.httpClient.Do(req)
	if err != nil {
		if ctx.Err() != nil {
			return true, nil, fmt.Errorf("zenith: OTLP %s upload canceled: %w", signal, ctx.Err())
		}
		return true, nil, fmt.Errorf("zenith: OTLP %s upload network error: %w", signal, err)
	}
	defer func() {
		_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 1024))
		_ = resp.Body.Close()
	}()

	if resp.StatusCode >= 200 && resp.StatusCode < 300 {
		return false, nil, nil
	}
	body, _ := io.ReadAll(io.LimitReader(resp.Body, 512))
	statusErr := fmt.Errorf("zenith: OTLP %s upload returned HTTP %d: %s", signal, resp.StatusCode, strings.TrimSpace(string(body)))
	if resp.StatusCode == http.StatusTooManyRequests || (resp.StatusCode >= 500 && resp.StatusCode < 600) {
		if delay, ok := parseRetryAfter(resp.Header.Get("Retry-After"), time.Now()); ok {
			return true, &delay, statusErr
		}
		return true, nil, statusErr
	}
	return false, nil, statusErr
}

func (c *Client) marshalSpansPayload(spans []otelSpanExport) ([]byte, error) {
	encodedSpans := make([]any, 0, len(spans))
	for _, span := range spans {
		statusCode := 0
		switch span.Status {
		case "ok":
			statusCode = 1
		case "error":
			statusCode = 2
		}
		status := map[string]any{"code": statusCode}
		if span.StatusMessage != "" {
			status["message"] = truncateOTLPString(span.StatusMessage, 2*1024)
		}

		encoded := map[string]any{
			"traceId":           span.TraceID,
			"spanId":            span.SpanID,
			"name":              truncateOTLPString(span.Name, maxOTLPSpanNameBytes),
			"kind":              otlpSpanKindNumber(span.Kind),
			"startTimeUnixNano": strconv.FormatInt(span.StartUnixNano, 10),
			"endTimeUnixNano":   strconv.FormatInt(span.EndUnixNano, 10),
			"attributes":        otlpAttributes(span.Attributes),
			"status":            status,
		}
		if span.ParentSpanID != "" {
			encoded["parentSpanId"] = span.ParentSpanID
		}
		encodedSpans = append(encodedSpans, encoded)
	}

	return json.Marshal(map[string]any{
		"resourceSpans": []any{
			map[string]any{
				"resource": map[string]any{"attributes": c.otlpResourceAttributes()},
				"scopeSpans": []any{
					map[string]any{
						"scope": map[string]any{"name": otelScopeName},
						"spans": encodedSpans,
					},
				},
			},
		},
	})
}

func (c *Client) marshalLogsPayload(logs []otelLogExport) ([]byte, error) {
	encodedLogs := make([]any, 0, len(logs))
	for _, record := range logs {
		encoded := map[string]any{
			"timeUnixNano":         strconv.FormatInt(record.TimestampUnixNano, 10),
			"observedTimeUnixNano": strconv.FormatInt(record.TimestampUnixNano, 10),
			"severityNumber":       record.SeverityNumber,
			"severityText":         record.SeverityText,
			"body":                 map[string]any{"stringValue": truncateOTLPString(record.Body, maxOTLPLogBodyBytes)},
			"attributes":           otlpAttributes(record.Attributes),
		}
		if record.TraceID != "" {
			encoded["traceId"] = record.TraceID
		}
		if record.SpanID != "" {
			encoded["spanId"] = record.SpanID
		}
		encodedLogs = append(encodedLogs, encoded)
	}

	return json.Marshal(map[string]any{
		"resourceLogs": []any{
			map[string]any{
				"resource": map[string]any{"attributes": c.otlpResourceAttributes()},
				"scopeLogs": []any{
					map[string]any{
						"scope":      map[string]any{"name": otelScopeName},
						"logRecords": encodedLogs,
					},
				},
			},
		},
	})
}

func (c *Client) otlpResourceAttributes() []any {
	serviceName := c.serviceName
	if serviceName == "" {
		serviceName = "unknown"
	}
	attrs := []any{otlpAttribute("service.name", serviceName)}
	if c.serviceNamespace != "" {
		attrs = append(attrs, otlpAttribute("service.namespace", c.serviceNamespace))
	}
	if c.release != "" {
		attrs = append(attrs, otlpAttribute("service.version", c.release))
	}
	if c.environment != "" {
		attrs = append(attrs, otlpAttribute("deployment.environment", c.environment))
	}
	return attrs
}

// maxResourceAttributeValueBytes bounds values read from OTEL_RESOURCE_ATTRIBUTES.
const maxResourceAttributeValueBytes = 255

// resolveServiceNamespace returns the explicit Config value, else
// service.namespace from OTEL_RESOURCE_ATTRIBUTES, else "".
func resolveServiceNamespace(explicit string) string {
	if value := strings.TrimSpace(explicit); value != "" {
		return value
	}
	return resourceAttributeFromEnv(os.Getenv("OTEL_RESOURCE_ATTRIBUTES"), "service.namespace")
}

// resourceAttributeFromEnv extracts one key from an OTEL_RESOURCE_ATTRIBUTES
// value ("k1=v1,k2=v2", values percent-encoded per the OpenTelemetry spec). It
// never panics: malformed entries are skipped, undecodable values are used
// verbatim, control characters drop the value, and long values are cut on a
// UTF-8 boundary.
func resourceAttributeFromEnv(raw, key string) string {
	found := ""
	for _, entry := range strings.Split(raw, ",") {
		name, value, ok := strings.Cut(entry, "=")
		if !ok || strings.TrimSpace(name) != key {
			continue
		}
		value = strings.TrimSpace(value)
		if decoded, err := url.PathUnescape(value); err == nil {
			value = decoded
		}
		if strings.IndexFunc(value, func(r rune) bool { return r < 0x20 || r == 0x7f }) >= 0 {
			continue
		}
		for len(value) > maxResourceAttributeValueBytes {
			_, size := utf8.DecodeLastRuneInString(value)
			value = value[:len(value)-size]
		}
		found = value // the last occurrence wins, like the OTel SDKs
	}
	return found
}

func otlpSpanKindNumber(kind string) int {
	switch strings.ToLower(strings.TrimSpace(kind)) {
	case "server":
		return 2
	case "client":
		return 3
	case "producer":
		return 4
	case "consumer":
		return 5
	default:
		return 1
	}
}

func otlpAttributes(attrs map[string]any) []any {
	if len(attrs) == 0 {
		return []any{}
	}
	keys := make([]string, 0, len(attrs))
	for key := range attrs {
		if strings.TrimSpace(key) != "" {
			keys = append(keys, key)
		}
	}
	sort.Strings(keys)
	if len(keys) > maxOTLPAttributes {
		keys = keys[:maxOTLPAttributes]
	}

	encoded := make([]any, 0, len(keys))
	for _, key := range keys {
		if attribute := otlpAttribute(key, attrs[key]); attribute != nil {
			encoded = append(encoded, attribute)
		}
	}
	return encoded
}

func otlpAttribute(key string, value any) map[string]any {
	key = truncateOTLPString(strings.TrimSpace(key), maxOTLPAttributeKeyBytes)
	if key == "" || value == nil {
		return nil
	}
	return map[string]any{"key": key, "value": otlpAnyValue(value)}
}

const maxOTLPValueDepth = 24

func otlpAnyValue(value any) map[string]any {
	return otlpAnyValueDepth(value, 0, make(map[uintptr]struct{}))
}

func otlpAnyValueDepth(value any, depth int, visited map[uintptr]struct{}) map[string]any {
	if value == nil {
		return map[string]any{"stringValue": ""}
	}
	switch typed := value.(type) {
	case string:
		return map[string]any{"stringValue": truncateOTLPString(typed, maxOTLPAttributeValueBytes)}
	case bool:
		return map[string]any{"boolValue": typed}
	case int:
		return map[string]any{"intValue": strconv.FormatInt(int64(typed), 10)}
	case int8:
		return map[string]any{"intValue": strconv.FormatInt(int64(typed), 10)}
	case int16:
		return map[string]any{"intValue": strconv.FormatInt(int64(typed), 10)}
	case int32:
		return map[string]any{"intValue": strconv.FormatInt(int64(typed), 10)}
	case int64:
		return map[string]any{"intValue": strconv.FormatInt(typed, 10)}
	case uint:
		return map[string]any{"intValue": strconv.FormatUint(uint64(typed), 10)}
	case uint8:
		return map[string]any{"intValue": strconv.FormatUint(uint64(typed), 10)}
	case uint16:
		return map[string]any{"intValue": strconv.FormatUint(uint64(typed), 10)}
	case uint32:
		return map[string]any{"intValue": strconv.FormatUint(uint64(typed), 10)}
	case uint64:
		if typed > math.MaxInt64 {
			return map[string]any{"stringValue": strconv.FormatUint(typed, 10)}
		}
		return map[string]any{"intValue": strconv.FormatUint(typed, 10)}
	case float32:
		return otlpDoubleValue(float64(typed))
	case float64:
		return otlpDoubleValue(typed)
	case time.Time:
		return map[string]any{"stringValue": typed.Format(time.RFC3339Nano)}
	case fmt.Stringer:
		return map[string]any{"stringValue": truncateOTLPString(typed.String(), maxOTLPAttributeValueBytes)}
	case error:
		return map[string]any{"stringValue": truncateOTLPString(typed.Error(), maxOTLPAttributeValueBytes)}
	}

	rv := reflect.ValueOf(value)
	if rv.IsValid() {
		switch rv.Kind() {
		case reflect.Slice, reflect.Array:
			if depth >= maxOTLPValueDepth {
				return map[string]any{"stringValue": "[MaxDepth]"}
			}
			if rv.Kind() == reflect.Slice && rv.Len() > 0 {
				ptr := rv.Pointer()
				if ptr != 0 {
					if _, seen := visited[ptr]; seen {
						return map[string]any{"stringValue": "[Circular]"}
					}
					visited[ptr] = struct{}{}
					defer delete(visited, ptr)
				}
			}
			length := min(rv.Len(), 32)
			values := make([]any, 0, length)
			for i := 0; i < length; i++ {
				values = append(values, otlpAnyValueDepth(rv.Index(i).Interface(), depth+1, visited))
			}
			return map[string]any{"arrayValue": map[string]any{"values": values}}
		case reflect.Map:
			if rv.Type().Key().Kind() == reflect.String {
				if depth >= maxOTLPValueDepth {
					return map[string]any{"stringValue": "[MaxDepth]"}
				}
				ptr := rv.Pointer()
				if ptr != 0 {
					if _, seen := visited[ptr]; seen {
						return map[string]any{"stringValue": "[Circular]"}
					}
					visited[ptr] = struct{}{}
					defer delete(visited, ptr)
				}
				keys := rv.MapKeys()
				sort.Slice(keys, func(i, j int) bool { return keys[i].String() < keys[j].String() })
				length := min(len(keys), 32)
				values := make([]any, 0, length)
				for i := 0; i < length; i++ {
					key := keys[i].String()
					values = append(values, map[string]any{
						"key":   truncateOTLPString(key, maxOTLPAttributeKeyBytes),
						"value": otlpAnyValueDepth(rv.MapIndex(keys[i]).Interface(), depth+1, visited),
					})
				}
				return map[string]any{"kvlistValue": map[string]any{"values": values}}
			}
		}
	}
	return map[string]any{"stringValue": truncateOTLPString(fmt.Sprint(value), maxOTLPAttributeValueBytes)}
}

func otlpDoubleValue(value float64) map[string]any {
	if math.IsNaN(value) || math.IsInf(value, 0) {
		return map[string]any{"stringValue": strconv.FormatFloat(value, 'g', -1, 64)}
	}
	return map[string]any{"doubleValue": value}
}

func truncateOTLPString(value string, maxBytes int) string {
	if maxBytes < 0 || len(value) <= maxBytes {
		return value
	}
	truncated := value[:maxBytes]
	for len(truncated) > 0 && !utf8.ValidString(truncated) {
		truncated = truncated[:len(truncated)-1]
	}
	return truncated
}
