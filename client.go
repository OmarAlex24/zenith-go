package zenith

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"reflect"
	"strconv"
	"strings"
	"sync"
	"time"
)

const (
	defaultFlushInterval = 5 * time.Second
	defaultMaxBatchSize  = 100
	defaultMaxQueueSize  = 2_000
	defaultMaxRetries    = 3
	defaultFlagCacheTTL  = 30 * time.Second
	defaultFlagTimeout   = 2 * time.Second
	maxIdentifierBytes   = 256
)

var (
	// ErrClientClosed is returned by Capture after Close has begun.
	ErrClientClosed = errors.New("zenith: client is closed")
	// ErrQueueFull is returned when MaxQueueSize events, spans, or logs are already buffered.
	ErrQueueFull = errors.New("zenith: event queue is full")
)

// Config configures a Zenith analytics client.
type Config struct {
	// Host is the base Zenith server URL, for example "https://zenith.example.com".
	Host string
	// APIKey is the project ingest key sent as Authorization: Bearer <key> for
	// product analytics (Capture, Identify, GroupIdentify) and feature flags.
	// It is optional when OTLPKey is set ("server-only" mode): analytics calls
	// then become clean no-ops returning nil, and flag helpers return their
	// fallbacks without calling /decide.
	APIKey string
	// OTLPKey authenticates server-to-server OTLP trace/log exports and schema
	// snapshot uploads. It must be a project ai_key or mcp_key. Unlike APIKey,
	// it is never used for browser ingestion and is never implicitly copied
	// from APIKey. At least one of APIKey or OTLPKey is required unless
	// Disabled is set.
	OTLPKey string
	// Disabled turns the client into a no-op for local development, CI, or
	// tests: no keys or Host are required, no goroutines are started, and no
	// network requests are made. Capture-type and OTLP calls return nil, flag
	// helpers return their fallbacks, EvaluateFlags returns an empty map, and
	// PushDbSchemaSnapshot returns ErrDisabled.
	//
	// Independently, the standard OTEL_SDK_DISABLED=true environment variable
	// (case-insensitive) disables OTLP trace/log/metric export (read by NewClient) and
	// schema snapshot collection/upload (checked on every call) while leaving
	// analytics and flags on.
	Disabled bool
	// ServiceName is emitted as the OTLP resource service.name. Zero uses
	// "unknown" when spans or logs are exported.
	ServiceName string
	// ServiceNamespace is emitted as the OTLP resource service.namespace. Give
	// services that belong to one system (an API and its worker) the same
	// namespace so Zenith's Database Map treats their shared tables as one
	// owner. Empty falls back to service.namespace in the standard
	// OTEL_RESOURCE_ATTRIBUTES environment variable (read by NewClient).
	ServiceNamespace string
	// Release is emitted as the OTLP resource service.version.
	Release string
	// Environment is emitted as the OTLP resource deployment.environment.
	Environment string
	// ServiceInstanceID is emitted as the OTLP resource service.instance.id on metric
	// exports so replicas never merge into one series. Zero uses service.instance.id from
	// OTEL_RESOURCE_ATTRIBUTES, else a random UUIDv7 per Client.
	ServiceInstanceID string
	// RuntimeMetrics opts in to periodic Go runtime metrics (goroutines, heap alloc/inuse,
	// memory used, GC goal, allocations, GC count and total pause time). Requires OTLPKey.
	RuntimeMetrics bool
	// MetricsInterval controls how often runtime metrics and registered metrics callbacks
	// (RegisterMetricsCallback, RegisterDBStats) are collected and exported to
	// POST /otlp/v1/metrics. Zero uses 30 seconds; values below 1 second are raised to 1s.
	MetricsInterval time.Duration
	// FlushInterval controls how often the background worker uploads events.
	// Zero uses the default of 5 seconds.
	FlushInterval time.Duration
	// MaxBatchSize is the maximum number of events per POST /batch request.
	// Zero uses the default of 100.
	MaxBatchSize int
	// MaxQueueSize bounds memory used by buffered events and independently bounds
	// the OTLP span and log queues. Zero uses the default of 2000. Capture,
	// RecordDBQuery, and Log return ErrQueueFull when the corresponding bound is
	// reached.
	MaxQueueSize int
	// MaxRetries is the number of retries after the initial upload attempt for
	// transient network and HTTP 5xx failures. Zero uses the default of 3.
	MaxRetries int
	// HTTPClient optionally customizes the HTTP transport. A client with a
	// 10-second timeout is used when nil.
	HTTPClient *http.Client
	// OnError is invoked for asynchronous background flush errors. Errors
	// returned synchronously by Flush or Close are not reported again here.
	OnError func(error)
	// FlagCacheTTL controls how long successful POST /decide responses are
	// reused for the same (distinct ID, org ID) pair. Zero uses 30 seconds.
	FlagCacheTTL time.Duration
	// FlagTimeout bounds each POST /decide request. Zero uses 2 seconds.
	FlagTimeout time.Duration
}

// Event matches the CaptureEventInput JSON contract accepted by zenith-ingest.
type Event struct {
	EventID     string         `json:"event_id,omitempty"`
	Event       string         `json:"event"`
	DistinctID  string         `json:"distinct_id"`
	TimestampMS int64          `json:"timestamp_ms,omitempty"`
	OrgID       string         `json:"org_id,omitempty"`
	OrgPlan     string         `json:"org_plan,omitempty"`
	SessionID   string         `json:"session_id,omitempty"`
	TraceID     string         `json:"trace_id,omitempty"`
	URLPath     string         `json:"url_path,omitempty"`
	Referrer    string         `json:"referrer,omitempty"`
	UTMSource   string         `json:"utm_source,omitempty"`
	Country     string         `json:"country,omitempty"`
	DeviceType  string         `json:"device_type,omitempty"`
	Properties  map[string]any `json:"properties,omitempty"`
}

// Client asynchronously batches product analytics events to POST /batch.
// It is safe for concurrent use by multiple goroutines.
type Client struct {
	endpoint                 string
	decideEndpoint           string
	otlpTracesEndpoint       string
	otlpLogsEndpoint         string
	otlpMetricsEndpoint      string
	dbSchemaSnapshotEndpoint string
	flushInterval            time.Duration
	maxBatchSize             int
	maxQueueSize             int
	maxRetries               int
	httpClient               *http.Client
	apiKey                   string
	otlpKey                  string
	serviceName              string
	serviceNamespace         string
	release                  string
	environment              string
	onError                  func(error)
	flagCacheTTL             time.Duration
	flagTimeout              time.Duration
	metricsInterval          time.Duration
	metricsCallbackTimeout   time.Duration
	runtimeMetrics           bool
	instanceID               string
	// startTime is the start_time_unix_nano of cumulative metric points.
	startTime time.Time
	// disabled makes every public method a no-op (Config.Disabled).
	disabled bool
	// otelDisabled reflects OTEL_SDK_DISABLED=true at construction: OTLP
	// export and schema snapshots are off, analytics and flags are unaffected.
	otelDisabled bool

	flagCacheMu         sync.RWMutex
	flagCache           map[string]featureFlagCacheEntry
	flagRefreshInFlight map[string]struct{}
	flagFailureUntil    map[string]time.Time

	mu        sync.Mutex
	queue     []Event
	spanQueue []otelSpanExport
	logQueue  []otelLogExport
	// metricQueue holds collected metric points awaiting export (bounded by MaxQueueSize).
	metricQueue []otelMetricPoint
	// finalMetricsCollected records that Close already ran its final metrics collection.
	finalMetricsCollected bool
	closed                bool
	// workerStarted is set (under mu) when the flush worker goroutine is
	// started lazily by the first enqueued event, span, or log.
	workerStarted bool

	flushMu sync.Mutex
	sendMu  sync.Mutex

	metricsMu        sync.Mutex
	metricsCallbacks []metricsCallbackEntry
	metricsNextID    uint64

	wake         chan struct{}
	stopWorker   chan struct{}
	workerDone   chan struct{}
	workerCtx    context.Context
	workerCancel context.CancelFunc
}

// NewClient validates cfg and returns a client. The asynchronous flush worker
// is started lazily when the first event, span, or log is queued, so clients
// used only for schema snapshots or flags never start a background goroutine.
// With cfg.Disabled, NewClient performs no validation and returns a no-op
// client.
func NewClient(cfg Config) (*Client, error) {
	if cfg.Disabled {
		return newDisabledClient(), nil
	}

	host := strings.TrimSpace(cfg.Host)
	if host == "" {
		return nil, errors.New("zenith: Host is required")
	}
	parsedHost, err := url.Parse(host)
	if err != nil || parsedHost.Host == "" || (parsedHost.Scheme != "http" && parsedHost.Scheme != "https") {
		return nil, fmt.Errorf("zenith: Host must be an absolute http(s) URL, got %q", cfg.Host)
	}

	apiKey := strings.TrimSpace(cfg.APIKey)
	otlpKey := strings.TrimSpace(cfg.OTLPKey)
	if apiKey == "" && otlpKey == "" {
		return nil, errors.New("zenith: APIKey (analytics/flags) or OTLPKey (server-only OTLP and schema snapshots) is required; set Disabled to turn the SDK off")
	}

	flushInterval := cfg.FlushInterval
	if flushInterval == 0 {
		flushInterval = defaultFlushInterval
	}
	if flushInterval < 0 {
		return nil, fmt.Errorf("zenith: FlushInterval cannot be negative: %s", cfg.FlushInterval)
	}

	maxBatchSize := cfg.MaxBatchSize
	if maxBatchSize == 0 {
		maxBatchSize = defaultMaxBatchSize
	}
	if maxBatchSize < 0 {
		return nil, fmt.Errorf("zenith: MaxBatchSize cannot be negative: %d", cfg.MaxBatchSize)
	}

	maxQueueSize := cfg.MaxQueueSize
	if maxQueueSize == 0 {
		maxQueueSize = defaultMaxQueueSize
	}
	if maxQueueSize < 0 {
		return nil, fmt.Errorf("zenith: MaxQueueSize cannot be negative: %d", cfg.MaxQueueSize)
	}

	maxRetries := cfg.MaxRetries
	if maxRetries == 0 {
		maxRetries = defaultMaxRetries
	}
	if maxRetries < 0 {
		return nil, fmt.Errorf("zenith: MaxRetries cannot be negative: %d", cfg.MaxRetries)
	}

	flagCacheTTL := cfg.FlagCacheTTL
	if flagCacheTTL == 0 {
		flagCacheTTL = defaultFlagCacheTTL
	}
	if flagCacheTTL < 0 {
		return nil, fmt.Errorf("zenith: FlagCacheTTL cannot be negative: %s", cfg.FlagCacheTTL)
	}

	flagTimeout := cfg.FlagTimeout
	if flagTimeout == 0 {
		flagTimeout = defaultFlagTimeout
	}
	if flagTimeout < 0 {
		return nil, fmt.Errorf("zenith: FlagTimeout cannot be negative: %s", cfg.FlagTimeout)
	}

	metricsInterval := cfg.MetricsInterval
	if metricsInterval == 0 {
		metricsInterval = defaultMetricsInterval
	}
	if metricsInterval < 0 {
		return nil, fmt.Errorf("zenith: MetricsInterval cannot be negative: %s", cfg.MetricsInterval)
	}
	if metricsInterval < minMetricsInterval {
		metricsInterval = minMetricsInterval
	}
	instanceID := resolveServiceInstanceID(cfg.ServiceInstanceID)

	httpClient := cfg.HTTPClient
	if httpClient == nil {
		httpClient = &http.Client{Timeout: 10 * time.Second}
	}

	serviceName := strings.TrimSpace(cfg.ServiceName)
	if serviceName == "" {
		serviceName = "unknown"
	}

	workerCtx, workerCancel := context.WithCancel(context.Background())
	baseEndpoint := strings.TrimRight(host, "/")
	c := &Client{
		endpoint:                 baseEndpoint + "/batch",
		decideEndpoint:           baseEndpoint + "/decide",
		otlpTracesEndpoint:       baseEndpoint + "/otlp/v1/traces",
		otlpLogsEndpoint:         baseEndpoint + "/otlp/v1/logs",
		otlpMetricsEndpoint:      baseEndpoint + "/otlp/v1/metrics",
		dbSchemaSnapshotEndpoint: baseEndpoint + "/api/db/schema-snapshot",
		flushInterval:            flushInterval,
		maxBatchSize:             maxBatchSize,
		maxQueueSize:             maxQueueSize,
		maxRetries:               maxRetries,
		httpClient:               httpClient,
		apiKey:                   apiKey,
		otlpKey:                  otlpKey,
		serviceName:              serviceName,
		serviceNamespace:         resolveServiceNamespace(cfg.ServiceNamespace),
		release:                  strings.TrimSpace(cfg.Release),
		environment:              strings.TrimSpace(cfg.Environment),
		onError:                  cfg.OnError,
		flagCacheTTL:             flagCacheTTL,
		flagTimeout:              flagTimeout,
		metricsInterval:          metricsInterval,
		metricsCallbackTimeout:   defaultMetricsCallbackTimeout,
		runtimeMetrics:           cfg.RuntimeMetrics,
		instanceID:               instanceID,
		startTime:                time.Now(),
		otelDisabled:             otelSDKDisabled(),
		flagCache:                make(map[string]featureFlagCacheEntry),
		flagRefreshInFlight:      make(map[string]struct{}),
		flagFailureUntil:         make(map[string]time.Time),
		wake:                     make(chan struct{}, 1),
		stopWorker:               make(chan struct{}),
		workerDone:               make(chan struct{}),
		workerCtx:                workerCtx,
		workerCancel:             workerCancel,
	}
	if c.runtimeMetrics && c.otlpEnabled() {
		// Opt-in runtime metrics export periodically even when nothing else is queued.
		c.mu.Lock()
		c.ensureWorkerLocked()
		c.mu.Unlock()
	}
	return c, nil
}

// newDisabledClient returns a fully inert client. Channels and maps are still
// initialized so that no code path can panic on a nil map or channel.
func newDisabledClient() *Client {
	workerCtx, workerCancel := context.WithCancel(context.Background())
	return &Client{
		disabled:            true,
		otelDisabled:        true,
		flushInterval:       defaultFlushInterval,
		metricsInterval:     defaultMetricsInterval,
		maxBatchSize:        defaultMaxBatchSize,
		maxQueueSize:        defaultMaxQueueSize,
		flagCacheTTL:        defaultFlagCacheTTL,
		flagTimeout:         defaultFlagTimeout,
		flagCache:           make(map[string]featureFlagCacheEntry),
		flagRefreshInFlight: make(map[string]struct{}),
		flagFailureUntil:    make(map[string]time.Time),
		wake:                make(chan struct{}, 1),
		stopWorker:          make(chan struct{}),
		workerDone:          make(chan struct{}),
		workerCtx:           workerCtx,
		workerCancel:        workerCancel,
	}
}

// analyticsEnabled reports whether analytics and flag calls may use the
// network: the client is not disabled and has an APIKey.
func (c *Client) analyticsEnabled() bool {
	return c != nil && !c.disabled && c.apiKey != ""
}

// otlpEnabled reports whether spans and logs are exported: the client is not
// disabled, OTEL_SDK_DISABLED was not set, and an OTLPKey is configured.
func (c *Client) otlpEnabled() bool {
	return c != nil && !c.disabled && !c.otelDisabled && c.otlpKey != ""
}

// ensureWorkerLocked starts the flush worker on first use. c.mu must be held.
func (c *Client) ensureWorkerLocked() {
	if c.workerStarted || c.closed {
		return
	}
	c.workerStarted = true
	go c.worker()
}

// Capture buffers ev for asynchronous upload. It generates a UUIDv7 event_id
// and client timestamp when omitted, normalizes identifiers the same way the
// ingest API does, and attaches the W3C trace ID carried by ctx when ev does
// not already specify one.
//
// Capture is a clean no-op returning nil when the client is disabled or has no
// APIKey (server-only mode).
func (c *Client) Capture(ctx context.Context, ev Event) error {
	if !c.analyticsEnabled() {
		return nil
	}
	if ctx == nil {
		ctx = context.Background()
	}

	ev.Event = strings.TrimSpace(ev.Event)
	ev.DistinctID = strings.TrimSpace(ev.DistinctID)
	ev.EventID = strings.TrimSpace(ev.EventID)
	ev.OrgID = normalizeOptional(ev.OrgID)
	ev.OrgPlan = normalizeOptional(ev.OrgPlan)
	ev.SessionID = normalizeOptional(ev.SessionID)
	ev.TraceID = normalizeOptional(ev.TraceID)
	ev.URLPath = normalizeOptional(ev.URLPath)
	ev.Referrer = normalizeOptional(ev.Referrer)
	ev.UTMSource = normalizeOptional(ev.UTMSource)
	ev.Country = normalizeOptional(ev.Country)
	ev.DeviceType = normalizeOptional(ev.DeviceType)

	if err := validateEvent(ev); err != nil {
		return err
	}
	if ev.EventID == "" {
		ev.EventID = NewUUIDv7()
	}
	if ev.TimestampMS == 0 {
		ev.TimestampMS = time.Now().UnixMilli()
	}
	if ev.TraceID == "" {
		ev.TraceID = TraceIDFromContext(ctx)
	}
	ev.Properties = cloneMap(ev.Properties)

	return c.enqueue(ev)
}

// Identify captures a Zenith `$identify` event for userID. When anonID is
// non-empty it is sent as `$anon_distinct_id` so the server can stitch the
// anonymous person into the identified person using its B2B anti-collision
// rules. setProps and setOnceProps map to `$set` and `$set_once`.
func (c *Client) Identify(ctx context.Context, userID, anonID string, setProps, setOnceProps map[string]any) error {
	properties := make(map[string]any, 3)
	if strings.TrimSpace(anonID) != "" {
		properties["$anon_distinct_id"] = strings.TrimSpace(anonID)
	}
	if len(setProps) > 0 {
		properties["$set"] = cloneMap(setProps)
	}
	if len(setOnceProps) > 0 {
		properties["$set_once"] = cloneMap(setOnceProps)
	}

	return c.Capture(ctx, Event{
		Event:      "$identify",
		DistinctID: userID,
		Properties: properties,
	})
}

// GroupIdentify captures a Zenith `$group_identify` event for orgID. groupSet
// is sent as `$group_set`, which the server projects into the organization
// profile and uses for point-in-time org_plan enrichment.
func (c *Client) GroupIdentify(ctx context.Context, distinctID, orgID string, groupSet map[string]any) error {
	return c.Capture(ctx, Event{
		Event:      "$group_identify",
		DistinctID: distinctID,
		OrgID:      orgID,
		Properties: map[string]any{
			"$group_set": cloneMap(groupSet),
		},
	})
}

// Flush synchronously uploads all events buffered at the time it runs. It
// preserves exact event IDs across retries so zenith-server can deduplicate
// repeated delivery attempts server-side.
func (c *Client) Flush(ctx context.Context) error {
	if c == nil || c.disabled {
		return nil
	}
	if ctx == nil {
		ctx = context.Background()
	}
	c.flushMu.Lock()
	defer c.flushMu.Unlock()
	return c.flushAll(ctx)
}

// Close stops the background worker and performs a final flush. Capture calls
// after Close begins return ErrClientClosed. Close is safe to call more than
// once; after the queue has been drained, subsequent calls are no-ops.
func (c *Client) Close(ctx context.Context) error {
	if c == nil || c.disabled {
		return nil
	}
	if ctx == nil {
		ctx = context.Background()
	}

	c.mu.Lock()
	if !c.closed {
		c.closed = true
		close(c.stopWorker)
	}
	workerStarted := c.workerStarted
	c.mu.Unlock()

	if workerStarted {
		select {
		case <-c.workerDone:
			// Release the worker context once it is no longer needed. In-flight worker
			// uploads are normally allowed to finish so a clean shutdown does not create
			// avoidable duplicate delivery attempts.
			c.workerCancel()
		case <-ctx.Done():
			// A caller-provided deadline is the escape hatch for a hung custom
			// transport. Cancelling the worker may make its current upload fail after
			// the server accepted it; retained event IDs make the later retry safe and
			// idempotent on zenith-server.
			c.workerCancel()
			return ctx.Err()
		}
	} else {
		c.workerCancel()
	}

	// One final metrics collection so short-lived jobs still report their last values. It is
	// skipped when ctx is already done and on later Close calls, and is bounded by the
	// callback timeout, so Close never hangs on a blocking callback.
	c.mu.Lock()
	finalCollection := !c.finalMetricsCollected
	c.finalMetricsCollected = true
	c.mu.Unlock()
	if finalCollection {
		c.collectMetrics(ctx)
	}

	c.flushMu.Lock()
	defer c.flushMu.Unlock()
	return c.flushAll(ctx)
}

func validateEvent(ev Event) error {
	if ev.Event == "" || len(ev.Event) > maxIdentifierBytes {
		return fmt.Errorf("zenith: event must be a non-empty string up to %d bytes", maxIdentifierBytes)
	}
	if ev.DistinctID == "" || len(ev.DistinctID) > maxIdentifierBytes {
		return fmt.Errorf("zenith: distinct_id must be a non-empty string up to %d bytes", maxIdentifierBytes)
	}
	return nil
}

func normalizeOptional(value string) string {
	return strings.TrimSpace(value)
}

func (c *Client) enqueue(ev Event) error {
	c.mu.Lock()
	if c.closed {
		c.mu.Unlock()
		return ErrClientClosed
	}
	if len(c.queue) >= c.maxQueueSize {
		c.mu.Unlock()
		return ErrQueueFull
	}
	c.queue = append(c.queue, ev)
	c.ensureWorkerLocked()
	shouldWake := len(c.queue) >= c.maxBatchSize
	c.mu.Unlock()

	if shouldWake {
		c.signalWorker()
	}
	return nil
}

func (c *Client) signalWorker() {
	select {
	case c.wake <- struct{}{}:
	default:
	}
}

func (c *Client) worker() {
	defer close(c.workerDone)

	ticker := time.NewTicker(c.flushInterval)
	defer ticker.Stop()
	metricsTicker := time.NewTicker(c.metricsInterval)
	defer metricsTicker.Stop()

	for {
		select {
		case <-c.stopWorker:
			return
		case <-c.wake:
			c.flushPending(c.workerCtx)
		case <-ticker.C:
			c.flushPending(c.workerCtx)
		case <-metricsTicker.C:
			if c.metricsActive() {
				c.collectMetrics(c.workerCtx)
				c.flushPending(c.workerCtx)
			}
		}
	}
}

func (c *Client) flushPending(ctx context.Context) {
	// Bound one worker cycle to the events/spans/logs present when it starts.
	// Telemetry that arrives while uploading stays queued for the next wake/tick
	// instead of making the worker chase a moving target and starving synchronous
	// Flush callers.
	c.flushMu.Lock()
	err := c.flushAll(ctx)
	c.flushMu.Unlock()

	if err != nil {
		// Cancellation caused by Close is an expected control-flow outcome, not
		// an application-level asynchronous error.
		if !(errors.Is(err, context.Canceled) && c.workerCtx.Err() != nil) {
			c.reportError(err)
		}
	}
}

// flushAll is called with flushMu already held. Because worker uploads also
// hold flushMu, events cannot be in a dequeued-but-not-yet-uploading limbo
// state when the snapshot length is read.
func (c *Client) flushAll(ctx context.Context) error {
	return errors.Join(
		c.flushBatchesLocked(ctx, c.queueLength()),
		c.flushSpanBatchesLocked(ctx, c.spanQueueLength()),
		c.flushLogBatchesLocked(ctx, c.logQueueLength()),
		c.flushMetricBatchesLocked(ctx, c.metricQueueLength()),
	)
}

func (c *Client) flushBatchesLocked(ctx context.Context, count int) error {
	for count > 0 {
		sent, err := c.sendNextBatch(ctx)
		if err != nil {
			return err
		}
		if sent == 0 {
			return nil
		}
		if sent > count {
			count = 0
		} else {
			count -= sent
		}
	}
	return nil
}

func (c *Client) queueLength() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return len(c.queue)
}

func (c *Client) takeBatch(max int) []Event {
	c.mu.Lock()
	defer c.mu.Unlock()

	if len(c.queue) == 0 {
		return nil
	}
	if max > len(c.queue) {
		max = len(c.queue)
	}

	batch := make([]Event, max)
	copy(batch, c.queue[:max])

	oldLen := len(c.queue)
	copy(c.queue, c.queue[max:])
	newLen := oldLen - max
	for i := newLen; i < oldLen; i++ {
		c.queue[i] = Event{}
	}
	c.queue = c.queue[:newLen]
	return batch
}

func (c *Client) requeueFront(events []Event) (dropped int) {
	c.mu.Lock()
	defer c.mu.Unlock()

	space := c.maxQueueSize - len(c.queue)
	if space < 0 {
		space = 0
	}
	keep := len(events)
	if keep > space {
		keep = space
	}
	dropped = len(events) - keep
	if keep == 0 {
		return dropped
	}

	requeued := make([]Event, 0, keep+len(c.queue))
	requeued = append(requeued, events[:keep]...)
	requeued = append(requeued, c.queue...)
	c.queue = requeued
	return dropped
}

// sendNextBatch atomically dequeues and uploads the next batch while holding
// sendMu. Holding the mutex across both operations closes the race where a
// worker could dequeue events but not yet start its upload while Flush checks
// whether all pre-existing events have been sent.
func (c *Client) sendNextBatch(ctx context.Context) (sent int, err error) {
	c.sendMu.Lock()
	defer c.sendMu.Unlock()

	events := c.takeBatch(c.maxBatchSize)
	if len(events) == 0 {
		return 0, nil
	}

	retryable, err := c.postBatchWithRetries(ctx, events)
	if err == nil {
		return len(events), nil
	}
	if retryable {
		if dropped := c.requeueFront(events); dropped > 0 {
			err = errors.Join(err, fmt.Errorf("%w while requeueing: dropped %d events", ErrQueueFull, dropped))
		}
	}
	return len(events), err
}

func (c *Client) postBatchWithRetries(ctx context.Context, events []Event) (retryable bool, err error) {
	payload, err := json.Marshal(struct {
		Batch []Event `json:"batch"`
	}{Batch: events})
	if err != nil {
		return false, fmt.Errorf("zenith: encode batch payload: %w", err)
	}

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
				return true, fmt.Errorf("zenith: batch upload interrupted: %w", err)
			}
			backoff *= 2
			if backoff > time.Second {
				backoff = time.Second
			}
		}

		retryable, nextRetryAfter, err := c.postBatchOnce(ctx, payload)
		if err == nil {
			return false, nil
		}
		if !retryable {
			return false, err
		}
		retryAfter = nextRetryAfter
		lastErr = err
	}

	return true, fmt.Errorf("zenith: batch upload failed after %d attempts: %w", c.maxRetries+1, lastErr)
}

func (c *Client) postBatchOnce(ctx context.Context, payload []byte) (retryable bool, retryAfter *time.Duration, err error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, c.endpoint, bytes.NewReader(payload))
	if err != nil {
		return false, nil, fmt.Errorf("zenith: create batch request: %w", err)
	}
	req.Header.Set("Authorization", "Bearer "+c.apiKey)
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Accept", "application/json")

	resp, err := c.httpClient.Do(req)
	if err != nil {
		if ctx.Err() != nil {
			return true, nil, fmt.Errorf("zenith: batch upload canceled: %w", ctx.Err())
		}
		return true, nil, fmt.Errorf("zenith: batch upload network error: %w", err)
	}
	defer func() {
		_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 1024))
		_ = resp.Body.Close()
	}()

	if resp.StatusCode >= 200 && resp.StatusCode < 300 {
		return false, nil, nil
	}

	body, _ := io.ReadAll(io.LimitReader(resp.Body, 512))
	message := strings.TrimSpace(string(body))
	statusErr := fmt.Errorf("zenith: batch upload returned HTTP %d: %s", resp.StatusCode, message)
	if resp.StatusCode == http.StatusTooManyRequests || (resp.StatusCode >= 500 && resp.StatusCode < 600) {
		if delay, ok := parseRetryAfter(resp.Header.Get("Retry-After"), time.Now()); ok {
			return true, &delay, statusErr
		}
		return true, nil, statusErr
	}
	return false, nil, statusErr
}

func parseRetryAfter(value string, now time.Time) (time.Duration, bool) {
	value = strings.TrimSpace(value)
	if value == "" {
		return 0, false
	}

	if seconds, err := strconv.ParseInt(value, 10, 64); err == nil {
		if seconds < 0 {
			return 0, false
		}
		const maxDuration = time.Duration(1<<63 - 1)
		if seconds > int64(maxDuration/time.Second) {
			return maxDuration, true
		}
		return time.Duration(seconds) * time.Second, true
	}

	date, err := http.ParseTime(value)
	if err != nil {
		return 0, false
	}
	if !date.After(now) {
		return 0, true
	}
	return date.Sub(now), true
}

func sleepWithContext(ctx context.Context, d time.Duration) error {
	timer := time.NewTimer(d)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-timer.C:
		return nil
	}
}

func (c *Client) reportError(err error) {
	if err == nil || c.onError == nil {
		return
	}
	defer func() {
		// A user callback must never kill the background worker.
		_ = recover()
	}()
	c.onError(err)
}

const maxCloneDepth = 24

func cloneMap(src map[string]any) map[string]any {
	if src == nil {
		return nil
	}
	visited := make(map[uintptr]struct{})
	if cloned, ok := cloneMapDepth(src, 0, visited).(map[string]any); ok {
		return cloned
	}
	return nil
}

func cloneJSONValue(value any) any {
	return cloneJSONValueDepth(value, 0, make(map[uintptr]struct{}))
}

func cloneMapDepth(src map[string]any, depth int, visited map[uintptr]struct{}) any {
	if src == nil {
		return nil
	}
	if depth >= maxCloneDepth {
		return "[MaxDepth]"
	}
	ptr := reflect.ValueOf(src).Pointer()
	if ptr != 0 {
		if _, seen := visited[ptr]; seen {
			return "[Circular]"
		}
		visited[ptr] = struct{}{}
		defer delete(visited, ptr)
	}
	dst := make(map[string]any, len(src))
	for key, value := range src {
		dst[key] = cloneJSONValueDepth(value, depth+1, visited)
	}
	return dst
}

func cloneJSONValueDepth(value any, depth int, visited map[uintptr]struct{}) any {
	if value == nil {
		return nil
	}
	switch typed := value.(type) {
	case map[string]any:
		return cloneMapDepth(typed, depth, visited)
	case []any:
		if depth >= maxCloneDepth {
			return "[MaxDepth]"
		}
		var ptr uintptr
		if len(typed) > 0 {
			ptr = reflect.ValueOf(typed).Pointer()
			if ptr != 0 {
				if _, seen := visited[ptr]; seen {
					return "[Circular]"
				}
				visited[ptr] = struct{}{}
				defer delete(visited, ptr)
			}
		}
		cloned := make([]any, len(typed))
		for i, item := range typed {
			cloned[i] = cloneJSONValueDepth(item, depth+1, visited)
		}
		return cloned
	default:
		return value
	}
}
