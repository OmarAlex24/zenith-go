package zenith

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// fakeDriver lets tests build a real *sql.DB without any third-party driver.
type fakeDriver struct{}

func (fakeDriver) Open(string) (driver.Conn, error) {
	return nil, errors.New("fake driver: no connections")
}

var registerFakeDriver sync.Once

func fakeDB(t *testing.T) *sql.DB {
	t.Helper()
	registerFakeDriver.Do(func() { sql.Register("zenith-fake", fakeDriver{}) })
	db, err := sql.Open("zenith-fake", "")
	if err != nil {
		t.Fatalf("sql.Open: %v", err)
	}
	t.Cleanup(func() { _ = db.Close() })
	return db
}

type metricsRecorder struct {
	mu               sync.Mutex
	bodies           [][]byte
	rawBodies        [][]byte
	auth             []string
	contentEncodings []string
	requests         atomic.Int64
}

func metricsServer(t *testing.T, status int) (*httptest.Server, *metricsRecorder) {
	t.Helper()
	rec := &metricsRecorder{}
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/otlp/v1/logs" || r.URL.Path == "/otlp/v1/traces" {
			_, _ = io.Copy(io.Discard, r.Body)
			w.WriteHeader(http.StatusOK)
			return
		}
		if r.URL.Path != "/otlp/v1/metrics" {
			http.NotFound(w, r)
			return
		}
		rawBody, _ := io.ReadAll(r.Body)
		encoding := r.Header.Get("Content-Encoding")
		body, err := decodeMaybeGzipBody(encoding, rawBody)
		if err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		rec.mu.Lock()
		rec.bodies = append(rec.bodies, body)
		rec.rawBodies = append(rec.rawBodies, rawBody)
		rec.auth = append(rec.auth, r.Header.Get("Authorization"))
		rec.contentEncodings = append(rec.contentEncodings, encoding)
		rec.mu.Unlock()
		rec.requests.Add(1)
		w.WriteHeader(status)
		_, _ = w.Write([]byte(`{"partialSuccess":{},"status":"ok"}`))
	}))
	t.Cleanup(server.Close)
	return server, rec
}

func (r *metricsRecorder) last(t *testing.T) map[string]any {
	t.Helper()
	r.mu.Lock()
	defer r.mu.Unlock()
	if len(r.bodies) == 0 {
		t.Fatal("no metrics request received")
	}
	return decodeJSONMap(t, r.bodies[len(r.bodies)-1])
}

type exportedPoint struct {
	metricType string
	unit       string
	monotonic  bool
	value      float64
	attrs      map[string]any
	start      string
}

func exportedMetrics(t *testing.T, payload map[string]any) (map[string]any, map[string][]exportedPoint) {
	t.Helper()
	resourceMetrics := payload["resourceMetrics"].([]any)
	rm := resourceMetrics[0].(map[string]any)
	resourceAttrs := otlpAttrsToMap(t, rm["resource"].(map[string]any))
	out := make(map[string][]exportedPoint)
	for _, scope := range rm["scopeMetrics"].([]any) {
		for _, raw := range scope.(map[string]any)["metrics"].([]any) {
			m := raw.(map[string]any)
			name := m["name"].(string)
			unit, _ := m["unit"].(string)
			var container map[string]any
			kind := "gauge"
			monotonic := false
			if g, ok := m["gauge"].(map[string]any); ok {
				container = g
			} else {
				container = m["sum"].(map[string]any)
				kind = "sum"
				monotonic, _ = container["isMonotonic"].(bool)
				if container["aggregationTemporality"].(float64) != 2 {
					t.Fatalf("%s: expected cumulative temporality", name)
				}
			}
			for _, dpRaw := range container["dataPoints"].([]any) {
				dp := dpRaw.(map[string]any)
				start, _ := dp["startTimeUnixNano"].(string)
				out[name] = append(out[name], exportedPoint{
					metricType: kind,
					unit:       unit,
					monotonic:  monotonic,
					value:      dp["asDouble"].(float64),
					attrs:      otlpAttrsToMap(t, dp),
					start:      start,
				})
			}
		}
	}
	return resourceAttrs, out
}

func TestLargeMetricsPayloadUsesGzip(t *testing.T) {
	server, rec := metricsServer(t, http.StatusOK)
	client := newOTLPTestClient(t, server.URL, nil)
	defer func() { _ = client.Close(context.Background()) }()

	large := strings.Repeat("m", 1500)
	client.RegisterMetricsCallback("large", func(_ context.Context, m MetricRecorder) {
		m.Gauge("large.metric", "{test}", 1, map[string]any{"large_attribute": large})
	})
	client.collectMetrics(context.Background())
	if err := client.Flush(context.Background()); err != nil {
		t.Fatalf("Flush: %v", err)
	}

	rec.mu.Lock()
	if len(rec.bodies) == 0 {
		rec.mu.Unlock()
		t.Fatal("no metrics request received")
	}
	encoding := rec.contentEncodings[0]
	rawLen := len(rec.rawBodies[0])
	plainLen := len(rec.bodies[0])
	rec.mu.Unlock()
	if encoding != "gzip" {
		t.Fatalf("metrics Content-Encoding = %q, want gzip", encoding)
	}
	if rawLen >= plainLen {
		t.Fatalf("repetitive compressed metrics body should be smaller: raw=%d plain=%d", rawLen, plainLen)
	}
	_, metrics := exportedMetrics(t, rec.last(t))
	points := metrics["large.metric"]
	if len(points) != 1 || points[0].attrs["large_attribute"] != large {
		t.Fatalf("round-tripped metric points = %#v", points)
	}
}

func TestRegisterDBStatsExportsSemconvGaugesAndCounters(t *testing.T) {
	server, rec := metricsServer(t, http.StatusOK)
	client := newOTLPTestClient(t, server.URL, func(cfg *Config) {
		cfg.APIKey = "" // server-only mode
		cfg.ServiceInstanceID = "api-7f9c"
	})
	db := fakeDB(t)
	db.SetMaxOpenConns(7)
	unregister := client.RegisterDBStats("main", db)
	client.collectMetrics(context.Background())
	if err := client.Flush(context.Background()); err != nil {
		t.Fatalf("Flush: %v", err)
	}
	if got := rec.auth[0]; got != "Bearer zn_ai_server_key" {
		t.Fatalf("authorization = %q", got)
	}
	resource, metrics := exportedMetrics(t, rec.last(t))
	if resource["service.name"] != "checkout-api" || resource["service.instance.id"] != "api-7f9c" || resource["deployment.environment"] != "production" {
		t.Fatalf("resource = %#v", resource)
	}
	counts := metrics["db.client.connection.count"]
	if len(counts) != 2 || counts[0].metricType != "sum" || counts[0].monotonic || counts[0].unit != "{connection}" {
		t.Fatalf("count = %#v", counts)
	}
	states := map[any]bool{}
	for _, p := range counts {
		states[p.attrs["db.client.connection.state"]] = true
		if p.attrs["db.client.connection.pool.name"] != "main" || p.start == "" {
			t.Fatalf("count point = %#v", p)
		}
	}
	if !states["used"] || !states["idle"] {
		t.Fatalf("states = %#v", states)
	}
	if max := metrics["db.client.connection.max"]; len(max) != 1 || max[0].value != 7 {
		t.Fatalf("max = %#v", max)
	}
	if wait := metrics["db.client.connection.wait_count"]; len(wait) != 1 || !wait[0].monotonic {
		t.Fatalf("wait_count = %#v", wait)
	}
	if dur := metrics["db.client.connection.wait_duration"]; len(dur) != 1 || dur[0].unit != "s" || !dur[0].monotonic {
		t.Fatalf("wait_duration = %#v", dur)
	}
	if closed := metrics["db.client.connection.closed"]; len(closed) != 3 {
		t.Fatalf("closed = %#v", closed)
	}

	unregister()
	unregister() // idempotent
	before := rec.requests.Load()
	client.collectMetrics(context.Background())
	_ = client.Flush(context.Background())
	if rec.requests.Load() != before {
		t.Fatal("unregistered callback must stop exporting")
	}
	_ = client.Close(context.Background())
}

func TestRuntimeMetricsExportPeriodicallyOnTheBackgroundWorker(t *testing.T) {
	server, rec := metricsServer(t, http.StatusOK)
	client := newOTLPTestClient(t, server.URL, func(cfg *Config) {
		cfg.RuntimeMetrics = true
		cfg.MetricsInterval = 10 * time.Millisecond // raised to the 1 s minimum
	})
	defer func() { _ = client.Close(context.Background()) }()
	if client.metricsInterval != time.Second {
		t.Fatalf("interval = %s", client.metricsInterval)
	}
	deadline := time.Now().Add(5 * time.Second)
	for rec.requests.Load() == 0 && time.Now().Before(deadline) {
		time.Sleep(20 * time.Millisecond)
	}
	_, metrics := exportedMetrics(t, rec.last(t))
	for _, name := range []string{"go.goroutine.count", "go.memory.heap.alloc", "go.memory.heap.inuse", "go.gc.count", "go.gc.pause.time", "go.memory.allocated"} {
		if len(metrics[name]) != 1 {
			t.Fatalf("missing runtime metric %s in %v", name, metrics)
		}
	}
	if metrics["go.goroutine.count"][0].value < 1 || metrics["go.gc.count"][0].monotonic != true {
		t.Fatalf("unexpected runtime values: %#v", metrics["go.goroutine.count"])
	}
}

func TestMetricsCallbackIsFailSafeAndBounded(t *testing.T) {
	server, rec := metricsServer(t, http.StatusOK)
	var reported []error
	var mu sync.Mutex
	client := newOTLPTestClient(t, server.URL, func(cfg *Config) {
		cfg.MaxQueueSize = 50
		cfg.OnError = func(err error) {
			mu.Lock()
			reported = append(reported, err)
			mu.Unlock()
		}
	})
	client.RegisterMetricsCallback("panics", func(context.Context, MetricRecorder) { panic("boom") })
	client.RegisterMetricsCallback("flood", func(_ context.Context, m MetricRecorder) {
		for i := 0; i < maxMetricPointsPerCollect+10; i++ {
			m.Gauge("queue.depth", "{job}", float64(i), map[string]any{"queue": "emails"})
		}
		m.Gauge("", "", 1, nil)                   // invalid name: ignored
		m.Gauge("bad.value", "", nanValue(), nil) // non-finite: ignored
	})
	client.collectMetrics(context.Background())
	if got := client.metricQueueLength(); got != 50 {
		t.Fatalf("queue length = %d, want MaxQueueSize", got)
	}
	_ = client.Flush(context.Background())
	_, metrics := exportedMetrics(t, rec.last(t))
	if len(metrics["queue.depth"]) != 50 || metrics["queue.depth"][0].metricType != "gauge" {
		t.Fatalf("queue.depth points = %d", len(metrics["queue.depth"]))
	}
	if _, ok := metrics["bad.value"]; ok {
		t.Fatal("non-finite values must be dropped")
	}
	mu.Lock()
	reportedCount := len(reported)
	mu.Unlock()
	if reportedCount < 3 {
		t.Fatalf("expected panic, cap and queue errors, got %d", reportedCount)
	}
	for i := 0; i < maxMetricsCallbacks; i++ {
		client.RegisterMetricsCallback("extra", func(context.Context, MetricRecorder) {})
	}
	client.metricsMu.Lock()
	n := len(client.metricsCallbacks)
	client.metricsMu.Unlock()
	if n != maxMetricsCallbacks {
		t.Fatalf("callbacks = %d", n)
	}
	_ = client.Close(context.Background())
}

func nanValue() float64 {
	zero := 0.0
	return zero / zero
}

func TestMetricsAreNoopWhenDisabledOrWithoutOTLPKey(t *testing.T) {
	server, rec := metricsServer(t, http.StatusOK)
	disabled, err := NewClient(Config{Disabled: true, RuntimeMetrics: true})
	if err != nil {
		t.Fatal(err)
	}
	disabled.RegisterDBStats("main", fakeDB(t))()
	disabled.collectMetrics(context.Background())

	analyticsOnly := newOTLPTestClient(t, server.URL, func(cfg *Config) { cfg.OTLPKey = "" })
	analyticsOnly.RegisterMetricsCallback("x", func(_ context.Context, m MetricRecorder) { m.Gauge("x", "", 1, nil) })
	analyticsOnly.collectMetrics(context.Background())
	_ = analyticsOnly.Close(context.Background())

	t.Setenv("OTEL_SDK_DISABLED", "true")
	otelOff := newOTLPTestClient(t, server.URL, func(cfg *Config) { cfg.RuntimeMetrics = true })
	otelOff.RegisterDBStats("main", fakeDB(t))
	otelOff.collectMetrics(context.Background())
	_ = otelOff.Close(context.Background())

	if n := rec.requests.Load(); n != 0 {
		t.Fatalf("expected no metric requests, got %d", n)
	}
	if _, err := NewClient(Config{Host: server.URL, OTLPKey: "k", MetricsInterval: -time.Second}); err == nil {
		t.Fatal("negative MetricsInterval must be rejected")
	}
}

func TestMetricExportRetriesAreBoundedAndCloseCollectsFinalValues(t *testing.T) {
	server, rec := metricsServer(t, http.StatusServiceUnavailable)
	client := newOTLPTestClient(t, server.URL, func(cfg *Config) { cfg.MaxQueueSize = 10 })
	var calls atomic.Int64
	client.RegisterMetricsCallback("jobs", func(_ context.Context, m MetricRecorder) {
		calls.Add(1)
		m.Counter("jobs.processed", "{job}", float64(calls.Load()), nil)
	})
	client.collectMetrics(context.Background())
	if err := client.Flush(context.Background()); err == nil {
		t.Fatal("expected a retryable upload error")
	}
	if got := client.metricQueueLength(); got != 1 {
		t.Fatalf("failed batch must be requeued, queue = %d", got)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	_ = client.Close(ctx) // final collection + flush attempt, never hangs or panics
	if calls.Load() < 2 {
		t.Fatalf("Close must collect once more, calls = %d", calls.Load())
	}
	if rec.requests.Load() < 2 {
		t.Fatalf("requests = %d", rec.requests.Load())
	}
	if got := client.metricQueueLength(); got > 10 {
		t.Fatalf("queue must stay bounded, got %d", got)
	}
}

func TestMetricsAPIsAreConcurrencySafe(t *testing.T) {
	server, _ := metricsServer(t, http.StatusOK)
	client := newOTLPTestClient(t, server.URL, nil)
	var wg sync.WaitGroup
	for i := 0; i < 8; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for j := 0; j < 20; j++ {
				un := client.RegisterMetricsCallback("c", func(_ context.Context, m MetricRecorder) {
					m.UpDownCounter("queue.depth", "{job}", 3, map[string]any{"queue": "default"})
				})
				client.collectMetrics(context.Background())
				_ = client.Flush(context.Background())
				un()
			}
		}()
	}
	wg.Wait()
	_ = client.Close(context.Background())
}

func TestBlockingMetricsCallbackIsAbandonedAndNeverStallsFlushOrClose(t *testing.T) {
	server, rec := metricsServer(t, http.StatusOK)
	var mu sync.Mutex
	var reported []string
	client := newOTLPTestClient(t, server.URL, func(cfg *Config) {
		cfg.OnError = func(err error) {
			mu.Lock()
			reported = append(reported, err.Error())
			mu.Unlock()
		}
	})
	client.metricsCallbackTimeout = 100 * time.Millisecond
	release := make(chan struct{})
	t.Cleanup(func() { close(release) })
	var blockedRuns atomic.Int64
	client.RegisterMetricsCallback("stuck", func(_ context.Context, m MetricRecorder) {
		blockedRuns.Add(1)
		<-release // ignores ctx entirely
		m.Gauge("never.exported", "", 1, nil)
	})
	client.RegisterMetricsCallback("healthy", func(_ context.Context, m MetricRecorder) {
		m.Gauge("queue.depth", "{job}", 3, nil)
	})

	started := time.Now()
	client.collectMetrics(context.Background())
	if elapsed := time.Since(started); elapsed > 2*time.Second {
		t.Fatalf("collection must be bounded by the callback timeout, took %s", elapsed)
	}
	if got := client.metricQueueLength(); got != 1 {
		t.Fatalf("healthy callback points must still be queued, got %d", got)
	}
	// The stuck invocation is still running: the next collection skips it without waiting.
	started = time.Now()
	client.collectMetrics(context.Background())
	if elapsed := time.Since(started); elapsed >= 100*time.Millisecond {
		t.Fatalf("busy callback must be skipped immediately, took %s", elapsed)
	}
	if blockedRuns.Load() != 1 {
		t.Fatalf("stuck callback must not be re-entered, runs = %d", blockedRuns.Load())
	}
	// Event/span/log flushing is unaffected.
	if err := client.Log(context.Background(), "info", "still flushing", nil); err != nil {
		t.Fatal(err)
	}
	if err := client.Flush(context.Background()); err != nil {
		t.Fatalf("Flush: %v", err)
	}
	// Close(context.Background()) returns promptly even with the callback still blocked.
	done := make(chan error, 1)
	go func() { done <- client.Close(context.Background()) }()
	select {
	case <-done:
	case <-time.After(3 * time.Second):
		t.Fatal("Close hung on a blocking metrics callback")
	}
	_, metrics := exportedMetrics(t, rec.last(t))
	if _, ok := metrics["never.exported"]; ok {
		t.Fatal("abandoned callback output must be dropped")
	}
	mu.Lock()
	defer mu.Unlock()
	joined := strings.Join(reported, "\n")
	if !strings.Contains(joined, "abandoned") || !strings.Contains(joined, "skipped") {
		t.Fatalf("expected timeout and skip reports, got:\n%s", joined)
	}
}

func TestCloseSkipsFinalCollectionWhenContextDoneAndOnRepeat(t *testing.T) {
	server, _ := metricsServer(t, http.StatusOK)
	var calls atomic.Int64
	counting := func(_ context.Context, m MetricRecorder) {
		calls.Add(1)
		m.Gauge("jobs.active", "{job}", 1, nil)
	}

	canceled := newOTLPTestClient(t, server.URL, nil)
	canceled.RegisterMetricsCallback("count", counting)
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	_ = canceled.Close(ctx)
	if calls.Load() != 0 {
		t.Fatalf("Close with a done ctx must not collect, calls = %d", calls.Load())
	}

	repeat := newOTLPTestClient(t, server.URL, nil)
	repeat.RegisterMetricsCallback("count", counting)
	if err := repeat.Close(context.Background()); err != nil {
		t.Fatal(err)
	}
	if err := repeat.Close(context.Background()); err != nil {
		t.Fatal(err)
	}
	if calls.Load() != 1 {
		t.Fatalf("only the first Close collects, calls = %d", calls.Load())
	}
}

func TestRegisterDBStatsOmitsUnlimitedMax(t *testing.T) {
	server, rec := metricsServer(t, http.StatusOK)
	client := newOTLPTestClient(t, server.URL, nil)
	client.RegisterDBStats("unbounded", fakeDB(t)) // MaxOpenConns left at 0 = unlimited
	client.collectMetrics(context.Background())
	if err := client.Flush(context.Background()); err != nil {
		t.Fatal(err)
	}
	_, metrics := exportedMetrics(t, rec.last(t))
	if _, ok := metrics["db.client.connection.max"]; ok {
		t.Fatal("db.client.connection.max must be omitted while the pool is unlimited")
	}
	if len(metrics["db.client.connection.count"]) != 2 {
		t.Fatalf("count points = %#v", metrics["db.client.connection.count"])
	}
	_ = client.Close(context.Background())
}

func TestMetricsResourceCarriesNamespaceAndInstanceFromConfigOrEnvironment(t *testing.T) {
	server, rec := metricsServer(t, http.StatusOK)
	t.Setenv("OTEL_RESOURCE_ATTRIBUTES", "service.namespace=shop,service.instance.id=pod%2D7")
	fromEnv := newOTLPTestClient(t, server.URL, nil)
	fromEnv.RegisterMetricsCallback("q", func(_ context.Context, m MetricRecorder) { m.Gauge("queue.depth", "{job}", 1, nil) })
	fromEnv.collectMetrics(context.Background())
	if err := fromEnv.Flush(context.Background()); err != nil {
		t.Fatal(err)
	}
	resource, _ := exportedMetrics(t, rec.last(t))
	if resource["service.namespace"] != "shop" || resource["service.instance.id"] != "pod-7" {
		t.Fatalf("resource from env = %#v", resource)
	}
	_ = fromEnv.Close(context.Background())

	explicit := newOTLPTestClient(t, server.URL, func(cfg *Config) {
		cfg.ServiceNamespace = "billing"
		cfg.ServiceInstanceID = "api-1"
	})
	explicit.RegisterMetricsCallback("q", func(_ context.Context, m MetricRecorder) { m.Gauge("queue.depth", "{job}", 1, nil) })
	explicit.collectMetrics(context.Background())
	if err := explicit.Flush(context.Background()); err != nil {
		t.Fatal(err)
	}
	resource, _ = exportedMetrics(t, rec.last(t))
	if resource["service.namespace"] != "billing" || resource["service.instance.id"] != "api-1" {
		t.Fatalf("explicit resource = %#v", resource)
	}
	_ = explicit.Close(context.Background())
}
