package zenith

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"os"
	"runtime"
	"strconv"
	"strings"
	"sync/atomic"
	"time"
)

const (
	defaultMetricsInterval = 30 * time.Second
	minMetricsInterval     = time.Second
	// maxMetricsCallbacks bounds registered callbacks (RegisterDBStats counts as one).
	maxMetricsCallbacks = 64
	// maxMetricPointsPerCollect bounds the points one collection cycle may produce.
	maxMetricPointsPerCollect = 2_000
	// maxMetricPointsPerRequest bounds one POST /otlp/v1/metrics body.
	maxMetricPointsPerRequest = 1_000
	maxMetricNameBytes        = 255
	maxMetricUnitBytes        = 63
	// defaultMetricsCallbackTimeout bounds one collection: callbacks run concurrently in their
	// own goroutines and any callback still running at the deadline is abandoned.
	defaultMetricsCallbackTimeout = 5 * time.Second
)

// MetricKind selects the OTLP point type a recorded value is exported as.
type MetricKind int

const (
	// MetricGauge is an instantaneous value (OTLP Gauge).
	MetricGauge MetricKind = iota
	// MetricUpDownCounter is a current level that can go up and down, such as connections in
	// use (OTLP non-monotonic cumulative Sum).
	MetricUpDownCounter
	// MetricCounter is a monotonically increasing total since process start, such as wait
	// count (OTLP monotonic cumulative Sum). Zenith derives rates at query time and handles
	// resets when the process restarts.
	MetricCounter
)

// MetricRecorder receives observations inside a MetricsCallback. Names should follow
// OpenTelemetry conventions (for example db.client.connection.count); units use UCUM ("s",
// "By", "{connection}"). Non-finite values and invalid names are ignored.
type MetricRecorder interface {
	Gauge(name, unit string, value float64, attributes map[string]any)
	UpDownCounter(name, unit string, value float64, attributes map[string]any)
	Counter(name, unit string, value float64, attributes map[string]any)
}

// MetricsCallback is invoked once per metrics export interval, in its own goroutine. It should
// be fast: read in-memory stats (sql.DB.Stats, pgxpool.Pool.Stat, queue lengths) and record
// them. A callback still running when the collection deadline (5 s, or the Close context)
// expires is abandoned and its observations are dropped; while it keeps running, later
// collections skip it. Panics are recovered and reported via Config.OnError. Nothing a callback
// does can block event, span or log flushing.
type MetricsCallback func(ctx context.Context, m MetricRecorder)

type metricsCallbackEntry struct {
	id   uint64
	name string
	cb   MetricsCallback
	// busy is shared by every snapshot of this entry: set while an invocation is running.
	busy *atomic.Bool
}

type otelMetricPoint struct {
	Name         string
	Unit         string
	Kind         MetricKind
	TimeUnixNano int64
	Value        float64
	Attributes   map[string]any
}

type metricRecorder struct {
	now     int64
	points  []otelMetricPoint
	dropped int
}

func (r *metricRecorder) record(kind MetricKind, name, unit string, value float64, attributes map[string]any) {
	name = strings.TrimSpace(name)
	if name == "" || len(name) > maxMetricNameBytes || math.IsNaN(value) || math.IsInf(value, 0) {
		return
	}
	if len(r.points) >= maxMetricPointsPerCollect {
		r.dropped++
		return
	}
	r.points = append(r.points, otelMetricPoint{
		Name:         name,
		Unit:         truncateOTLPString(strings.TrimSpace(unit), maxMetricUnitBytes),
		Kind:         kind,
		TimeUnixNano: r.now,
		Value:        value,
		Attributes:   cloneMap(attributes),
	})
}

func (r *metricRecorder) Gauge(name, unit string, value float64, attributes map[string]any) {
	r.record(MetricGauge, name, unit, value, attributes)
}

func (r *metricRecorder) UpDownCounter(name, unit string, value float64, attributes map[string]any) {
	r.record(MetricUpDownCounter, name, unit, value, attributes)
}

func (r *metricRecorder) Counter(name, unit string, value float64, attributes map[string]any) {
	r.record(MetricCounter, name, unit, value, attributes)
}

// RegisterMetricsCallback registers cb to be collected every Config.MetricsInterval and
// exported to POST /otlp/v1/metrics with the OTLPKey. It returns an idempotent function that
// unregisters the callback. Registration starts the background worker.
//
// It is a no-op (returning a no-op unregister function) when the client is disabled,
// OTEL_SDK_DISABLED=true, there is no OTLPKey, cb is nil, or 64 callbacks are already
// registered (the latter is reported via Config.OnError).
//
// pgxpool example (no pgx dependency in the SDK):
//
//	client.RegisterMetricsCallback("pgxpool", func(ctx context.Context, m zenith.MetricRecorder) {
//		s := pool.Stat()
//		used := map[string]any{"db.client.connection.pool.name": "main", "db.client.connection.state": "used"}
//		m.UpDownCounter("db.client.connection.count", "{connection}", float64(s.AcquiredConns()), used)
//	})
func (c *Client) RegisterMetricsCallback(name string, cb MetricsCallback) (unregister func()) {
	noop := func() {}
	if cb == nil || !c.otlpEnabled() {
		return noop
	}
	c.metricsMu.Lock()
	if len(c.metricsCallbacks) >= maxMetricsCallbacks {
		c.metricsMu.Unlock()
		c.reportError(fmt.Errorf("zenith: metrics callback %q ignored: at most %d callbacks can be registered", name, maxMetricsCallbacks))
		return noop
	}
	c.metricsNextID++
	id := c.metricsNextID
	c.metricsCallbacks = append(c.metricsCallbacks, metricsCallbackEntry{id: id, name: strings.TrimSpace(name), cb: cb, busy: new(atomic.Bool)})
	c.metricsMu.Unlock()

	c.mu.Lock()
	c.ensureWorkerLocked()
	c.mu.Unlock()

	return func() {
		c.metricsMu.Lock()
		defer c.metricsMu.Unlock()
		for i, entry := range c.metricsCallbacks {
			if entry.id == id {
				c.metricsCallbacks = append(c.metricsCallbacks[:i], c.metricsCallbacks[i+1:]...)
				return
			}
		}
	}
}

// RegisterDBStats exports database/sql pool statistics for db every metrics interval, all with
// db.client.connection.pool.name=name.
//
// OpenTelemetry semantic-convention metrics:
//
//   - db.client.connection.count{db.client.connection.state=used|idle} (UpDownCounter; the sum
//     over states is sql.DBStats.OpenConnections)
//   - db.client.connection.max (UpDownCounter, MaxOpenConnections); omitted while the pool is
//     unlimited (0), so used/max saturation ratios never divide by zero
//
// Zenith-specific metrics (not OpenTelemetry semantic conventions; sql.DBStats only exposes
// cumulative totals, not the wait-time histogram, pending requests or timeouts the conventions
// define):
//
//   - db.client.connection.wait_count (Counter, WaitCount)
//   - db.client.connection.wait_duration (Counter, seconds, WaitDuration)
//   - db.client.connection.closed{db.client.connection.close_reason=max_idle|max_idle_time|max_lifetime}
//     (Counter, MaxIdleClosed / MaxIdleTimeClosed / MaxLifetimeClosed)
//
// It returns the unregister function of RegisterMetricsCallback.
func (c *Client) RegisterDBStats(name string, db *sql.DB) (unregister func()) {
	if db == nil {
		return func() {}
	}
	pool := strings.TrimSpace(name)
	if pool == "" {
		pool = "default"
	}
	return c.RegisterMetricsCallback("dbstats:"+pool, func(_ context.Context, m MetricRecorder) {
		s := db.Stats()
		attrs := func(extra ...string) map[string]any {
			out := map[string]any{"db.client.connection.pool.name": pool}
			for i := 0; i+1 < len(extra); i += 2 {
				out[extra[i]] = extra[i+1]
			}
			return out
		}
		m.UpDownCounter("db.client.connection.count", "{connection}", float64(s.InUse), attrs("db.client.connection.state", "used"))
		m.UpDownCounter("db.client.connection.count", "{connection}", float64(s.Idle), attrs("db.client.connection.state", "idle"))
		if s.MaxOpenConnections > 0 {
			m.UpDownCounter("db.client.connection.max", "{connection}", float64(s.MaxOpenConnections), attrs())
		}
		// Zenith-specific (see the doc comment): cumulative totals from sql.DBStats.
		m.Counter("db.client.connection.wait_count", "{wait}", float64(s.WaitCount), attrs())
		m.Counter("db.client.connection.wait_duration", "s", s.WaitDuration.Seconds(), attrs())
		m.Counter("db.client.connection.closed", "{connection}", float64(s.MaxIdleClosed), attrs("db.client.connection.close_reason", "max_idle"))
		m.Counter("db.client.connection.closed", "{connection}", float64(s.MaxIdleTimeClosed), attrs("db.client.connection.close_reason", "max_idle_time"))
		m.Counter("db.client.connection.closed", "{connection}", float64(s.MaxLifetimeClosed), attrs("db.client.connection.close_reason", "max_lifetime"))
	})
}

// collectRuntimeMetrics records Go runtime metrics from runtime.MemStats (ReadMemStats
// briefly stops the world; at the default 30 s interval this is negligible).
func collectRuntimeMetrics(m MetricRecorder) {
	var ms runtime.MemStats
	runtime.ReadMemStats(&ms)
	m.UpDownCounter("go.goroutine.count", "{goroutine}", float64(runtime.NumGoroutine()), nil)
	m.UpDownCounter("go.processor.limit", "{thread}", float64(runtime.GOMAXPROCS(0)), nil)
	m.UpDownCounter("go.memory.heap.alloc", "By", float64(ms.HeapAlloc), nil)
	m.UpDownCounter("go.memory.heap.inuse", "By", float64(ms.HeapInuse), nil)
	m.UpDownCounter("go.memory.used", "By", float64(ms.Sys-ms.HeapReleased), nil)
	m.UpDownCounter("go.memory.gc.goal", "By", float64(ms.NextGC), nil)
	m.Counter("go.memory.allocated", "By", float64(ms.TotalAlloc), nil)
	m.Counter("go.memory.allocations", "{allocation}", float64(ms.Mallocs), nil)
	m.Counter("go.gc.count", "{gc_cycle}", float64(ms.NumGC), nil)
	m.Counter("go.gc.pause.time", "s", float64(ms.PauseTotalNs)/1e9, nil)
}

func (c *Client) metricsActive() bool {
	if !c.otlpEnabled() {
		return false
	}
	if c.runtimeMetrics {
		return true
	}
	c.metricsMu.Lock()
	defer c.metricsMu.Unlock()
	return len(c.metricsCallbacks) > 0
}

// resolveServiceInstanceID returns the explicit Config value, else service.instance.id from
// OTEL_RESOURCE_ATTRIBUTES (same parsing as service.namespace), else a random UUIDv7.
func resolveServiceInstanceID(explicit string) string {
	if value := strings.TrimSpace(explicit); value != "" {
		return value
	}
	if value := resourceAttributeFromEnv(os.Getenv("OTEL_RESOURCE_ATTRIBUTES"), "service.instance.id"); value != "" {
		return value
	}
	return NewUUIDv7()
}

// absorb merges one callback's observations, keeping the per-collection point cap.
func (r *metricRecorder) absorb(other *metricRecorder) {
	r.dropped += other.dropped
	space := max(maxMetricPointsPerCollect-len(r.points), 0)
	points := other.points
	if len(points) > space {
		r.dropped += len(points) - space
		points = points[:space]
	}
	r.points = append(r.points, points...)
}

// collectMetrics runs runtime collection and every callback once, then queues the points.
// Callbacks run concurrently, each in its own goroutine with its own recorder; the whole
// collection is bounded by the callback timeout (or ctx, whichever is sooner) and any callback
// still running at the deadline is abandoned. It never panics and never blocks on the network.
func (c *Client) collectMetrics(ctx context.Context) {
	if !c.metricsActive() {
		return
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if ctx.Err() != nil {
		return
	}
	timeout := c.metricsCallbackTimeout
	if timeout <= 0 {
		timeout = defaultMetricsCallbackTimeout
	}
	ctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()

	now := time.Now().UnixNano()
	rec := &metricRecorder{now: now}
	if c.runtimeMetrics {
		collectRuntimeMetrics(rec)
	}
	c.metricsMu.Lock()
	callbacks := append([]metricsCallbackEntry(nil), c.metricsCallbacks...)
	c.metricsMu.Unlock()

	// Buffered for every callback, so an abandoned goroutine can always deliver and exit.
	results := make(chan *metricRecorder, len(callbacks))
	started := 0
	for _, entry := range callbacks {
		if !entry.busy.CompareAndSwap(false, true) {
			c.reportError(fmt.Errorf("zenith: metrics callback %q skipped: its previous invocation is still running", entry.name))
			continue
		}
		started++
		go func(entry metricsCallbackEntry) {
			own := &metricRecorder{now: now}
			defer func() {
				if r := recover(); r != nil {
					c.reportError(fmt.Errorf("zenith: metrics callback %q panicked: %v", entry.name, r))
					own = nil
				}
				entry.busy.Store(false)
				results <- own
			}()
			entry.cb(ctx, own)
		}(entry)
	}
	pending := started
wait:
	for pending > 0 {
		select {
		case own := <-results:
			pending--
			if own != nil {
				rec.absorb(own)
			}
		case <-ctx.Done():
			break wait
		}
	}
	if pending > 0 {
		c.reportError(fmt.Errorf("zenith: metrics collection timed out after %s; %d callback(s) abandoned", timeout, pending))
	}
	if rec.dropped > 0 {
		c.reportError(fmt.Errorf("zenith: metrics collection dropped %d points (at most %d per collection)", rec.dropped, maxMetricPointsPerCollect))
	}
	if len(rec.points) == 0 {
		return
	}
	c.mu.Lock()
	queue := append(c.metricQueue, rec.points...)
	overflow := len(queue) - c.maxQueueSize
	if overflow > 0 {
		// Newer observations supersede older ones: drop the oldest.
		queue = append([]otelMetricPoint(nil), queue[overflow:]...)
	}
	c.metricQueue = queue
	c.mu.Unlock()
	if overflow > 0 {
		c.reportError(fmt.Errorf("%w: dropped %d oldest metric points", ErrQueueFull, overflow))
	}
}

func (c *Client) metricQueueLength() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return len(c.metricQueue)
}

func (c *Client) takeMetricBatch(limit int) []otelMetricPoint {
	c.mu.Lock()
	defer c.mu.Unlock()
	if len(c.metricQueue) == 0 || limit <= 0 {
		return nil
	}
	limit = min(limit, len(c.metricQueue))
	batch := make([]otelMetricPoint, limit)
	copy(batch, c.metricQueue[:limit])
	remaining := make([]otelMetricPoint, len(c.metricQueue)-limit)
	copy(remaining, c.metricQueue[limit:])
	c.metricQueue = remaining
	return batch
}

func (c *Client) requeueMetricsFront(points []otelMetricPoint) (dropped int) {
	c.mu.Lock()
	defer c.mu.Unlock()
	space := max(c.maxQueueSize-len(c.metricQueue), 0)
	keep := min(len(points), space)
	dropped = len(points) - keep
	if keep == 0 {
		return dropped
	}
	requeued := make([]otelMetricPoint, 0, keep+len(c.metricQueue))
	requeued = append(requeued, points[len(points)-keep:]...)
	requeued = append(requeued, c.metricQueue...)
	c.metricQueue = requeued
	return dropped
}

func (c *Client) flushMetricBatchesLocked(ctx context.Context, count int) error {
	for count > 0 {
		sent, err := c.sendNextMetricBatch(ctx)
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

func (c *Client) sendNextMetricBatch(ctx context.Context) (int, error) {
	points := c.takeMetricBatch(maxMetricPointsPerRequest)
	if len(points) == 0 {
		return 0, nil
	}
	payload, err := c.marshalMetricsPayload(points)
	if err != nil {
		return len(points), err
	}
	retryable, err := c.postOTLPWithRetries(ctx, c.otlpMetricsEndpoint, payload, "metric")
	if err == nil {
		return len(points), nil
	}
	if retryable {
		if dropped := c.requeueMetricsFront(points); dropped > 0 {
			err = errors.Join(err, fmt.Errorf("%w while requeueing OTLP metrics: dropped %d points", ErrQueueFull, dropped))
		}
	}
	return len(points), err
}

func (c *Client) marshalMetricsPayload(points []otelMetricPoint) ([]byte, error) {
	type metricKey struct {
		name string
		unit string
		kind MetricKind
	}
	order := make([]metricKey, 0)
	grouped := make(map[metricKey][]any)
	start := strconv.FormatInt(c.startTime.UnixNano(), 10)
	for _, p := range points {
		key := metricKey{p.Name, p.Unit, p.Kind}
		if _, ok := grouped[key]; !ok {
			order = append(order, key)
		}
		dp := map[string]any{
			"timeUnixNano": strconv.FormatInt(p.TimeUnixNano, 10),
			"asDouble":     p.Value,
			"attributes":   otlpAttributes(p.Attributes),
		}
		if p.Kind != MetricGauge {
			dp["startTimeUnixNano"] = start
		}
		grouped[key] = append(grouped[key], dp)
	}
	metrics := make([]any, 0, len(order))
	for _, key := range order {
		metric := map[string]any{"name": key.name, "unit": key.unit}
		dataPoints := grouped[key]
		switch key.kind {
		case MetricGauge:
			metric["gauge"] = map[string]any{"dataPoints": dataPoints}
		default:
			metric["sum"] = map[string]any{
				"dataPoints":             dataPoints,
				"aggregationTemporality": 2, // cumulative
				"isMonotonic":            key.kind == MetricCounter,
			}
		}
		metrics = append(metrics, metric)
	}
	resource := append(c.otlpResourceAttributes(),
		otlpAttribute("service.instance.id", c.instanceID),
		otlpAttribute("telemetry.sdk.name", "zenith-go"),
		otlpAttribute("telemetry.sdk.language", "go"),
	)
	return json.Marshal(map[string]any{
		"resourceMetrics": []any{
			map[string]any{
				"resource": map[string]any{"attributes": resource},
				"scopeMetrics": []any{
					map[string]any{
						"scope":   map[string]any{"name": otelScopeName},
						"metrics": metrics,
					},
				},
			},
		},
	})
}
