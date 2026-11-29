package zenith

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

type recordedRequest struct {
	authorization string
	contentType   string
	body          []byte
}

func batchRecorderServer(t *testing.T, statuses []int) (*httptest.Server, <-chan recordedRequest, *atomic.Int32) {
	t.Helper()
	requests := make(chan recordedRequest, 32)
	var calls atomic.Int32

	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/batch" {
			http.NotFound(w, r)
			return
		}
		body, err := io.ReadAll(r.Body)
		if err != nil {
			http.Error(w, err.Error(), http.StatusInternalServerError)
			return
		}
		requests <- recordedRequest{
			authorization: r.Header.Get("Authorization"),
			contentType:   r.Header.Get("Content-Type"),
			body:          body,
		}

		call := int(calls.Add(1))
		status := http.StatusOK
		if len(statuses) > 0 {
			status = statuses[min(call-1, len(statuses)-1)]
		}
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(status)
		if status >= 200 && status < 300 {
			_, _ = w.Write([]byte(`{"status":"ok","project_id":"meridian","accepted":1,"deduplicated":0,"event_ids":[]}`))
		} else {
			_, _ = w.Write([]byte(`{"error":"test_failure"}`))
		}
	}))
	t.Cleanup(server.Close)
	return server, requests, &calls
}

func decodeBatch(t *testing.T, body []byte) []map[string]any {
	t.Helper()
	var payload struct {
		Batch []map[string]any `json:"batch"`
	}
	if err := json.Unmarshal(body, &payload); err != nil {
		t.Fatalf("decode batch payload: %v\nbody: %s", err, body)
	}
	return payload.Batch
}

func receiveRequest(t *testing.T, requests <-chan recordedRequest) recordedRequest {
	t.Helper()
	select {
	case req := <-requests:
		return req
	case <-time.After(3 * time.Second):
		t.Fatal("timed out waiting for batch request")
		return recordedRequest{}
	}
}

func newTestClient(t *testing.T, host string, cfgMutator func(*Config)) *Client {
	t.Helper()
	cfg := Config{
		Host:          host,
		APIKey:        "zn_ing_test",
		FlushInterval: time.Hour,
		MaxBatchSize:  100,
		MaxQueueSize:  2_000,
		MaxRetries:    1,
	}
	if cfgMutator != nil {
		cfgMutator(&cfg)
	}
	client, err := NewClient(cfg)
	if err != nil {
		t.Fatalf("NewClient: %v", err)
	}
	return client
}

func validHexPart(s string) bool {
	for _, c := range s {
		if (c < '0' || c > '9') && (c < 'a' || c > 'f') {
			return false
		}
	}
	return true
}

func requireCanonicalUUIDv7(t *testing.T, id string) {
	t.Helper()
	if len(id) != 36 || id[8] != '-' || id[13] != '-' || id[18] != '-' || id[23] != '-' {
		t.Fatalf("UUIDv7 %q is not in canonical hyphenated form", id)
	}
	for _, part := range []string{id[0:8], id[9:13], id[14:18], id[19:23], id[24:36]} {
		if !validHexPart(part) {
			t.Fatalf("UUIDv7 %q contains non-lowercase-hex characters", id)
		}
	}
	if id[14] != '7' {
		t.Fatalf("UUIDv7 %q has version nibble %q, want 7", id, id[14])
	}
	if !strings.ContainsRune("89ab", rune(id[19])) {
		t.Fatalf("UUIDv7 %q has invalid variant nibble %q", id, id[19])
	}
}

func uuidv7TimestampMS(t *testing.T, id string) int64 {
	t.Helper()
	hexTimestamp := id[0:8] + id[9:13]
	value, err := strconv.ParseInt(hexTimestamp, 16, 64)
	if err != nil {
		t.Fatalf("parse UUIDv7 timestamp: %v", err)
	}
	return value
}

func TestNewUUIDv7ValidityTimestampAndOrdering(t *testing.T) {
	before := time.Now().UnixMilli()
	previous := NewUUIDv7()
	after := time.Now().UnixMilli()

	requireCanonicalUUIDv7(t, previous)
	timestamp := uuidv7TimestampMS(t, previous)
	if timestamp < before-1 || timestamp > after+1 {
		t.Fatalf("UUIDv7 timestamp %d outside expected range [%d,%d]", timestamp, before, after)
	}

	for i := 0; i < 1_000; i++ {
		current := NewUUIDv7()
		requireCanonicalUUIDv7(t, current)
		if current <= previous {
			t.Fatalf("UUIDv7 IDs are not monotonic: previous=%s current=%s", previous, current)
		}
		previous = current
	}
}

func TestCapturePayloadMatchesBatchContract(t *testing.T) {
	server, requests, _ := batchRecorderServer(t, nil)
	client := newTestClient(t, server.URL, nil)
	defer func() { _ = client.Close(context.Background()) }()

	before := time.Now().UnixMilli()
	err := client.Capture(context.Background(), Event{
		Event:      "  invoice_paid  ",
		DistinctID: "  user_42  ",
		OrgID:      " org_acme ",
		OrgPlan:    " pro ",
		SessionID:  " sess_1 ",
		URLPath:    " /billing ",
		Referrer:   " https://app.example.com ",
		UTMSource:  " newsletter ",
		Country:    " MX ",
		DeviceType: " desktop ",
		Properties: map[string]any{
			"amount_cents": 4900,
			"nested":       map[string]any{"currency": "usd"},
		},
	})
	if err != nil {
		t.Fatalf("Capture: %v", err)
	}
	if err := client.Flush(context.Background()); err != nil {
		t.Fatalf("Flush: %v", err)
	}

	req := receiveRequest(t, requests)
	if req.authorization != "Bearer zn_ing_test" {
		t.Fatalf("Authorization header = %q", req.authorization)
	}
	if req.contentType != "application/json" {
		t.Fatalf("Content-Type header = %q", req.contentType)
	}

	var envelope map[string]any
	if err := json.Unmarshal(req.body, &envelope); err != nil {
		t.Fatalf("decode envelope: %v", err)
	}
	if _, exists := envelope["api_key"]; exists {
		t.Fatalf("api_key must not be duplicated in body when bearer auth is used: %s", req.body)
	}

	batch := decodeBatch(t, req.body)
	if len(batch) != 1 {
		t.Fatalf("batch length = %d, want 1", len(batch))
	}
	event := batch[0]
	if event["event"] != "invoice_paid" {
		t.Fatalf("event = %v", event["event"])
	}
	if event["distinct_id"] != "user_42" {
		t.Fatalf("distinct_id = %v", event["distinct_id"])
	}
	eventID, _ := event["event_id"].(string)
	requireCanonicalUUIDv7(t, eventID)
	timestampMS, ok := event["timestamp_ms"].(float64)
	if !ok || int64(timestampMS) < before {
		t.Fatalf("timestamp_ms missing or stale: %v", event["timestamp_ms"])
	}

	expected := map[string]string{
		"org_id":      "org_acme",
		"org_plan":    "pro",
		"session_id":  "sess_1",
		"url_path":    "/billing",
		"referrer":    "https://app.example.com",
		"utm_source":  "newsletter",
		"country":     "MX",
		"device_type": "desktop",
	}
	for key, want := range expected {
		if event[key] != want {
			t.Fatalf("%s = %v, want %q", key, event[key], want)
		}
	}
	properties, _ := event["properties"].(map[string]any)
	if properties["amount_cents"] != float64(4900) {
		t.Fatalf("properties.amount_cents = %v", properties["amount_cents"])
	}
	nested, _ := properties["nested"].(map[string]any)
	if nested["currency"] != "usd" {
		t.Fatalf("properties.nested.currency = %v", nested["currency"])
	}
	if _, exists := event["trace_id"]; exists {
		t.Fatalf("trace_id should be omitted without a trace context: %v", event["trace_id"])
	}
}

func TestIdentifyAndGroupIdentifyPayloadContracts(t *testing.T) {
	server, requests, _ := batchRecorderServer(t, nil)
	client := newTestClient(t, server.URL, nil)
	defer func() { _ = client.Close(context.Background()) }()

	if err := client.Identify(
		context.Background(),
		"user_42",
		"anon_7",
		map[string]any{"email": "user@example.com", "role": "admin"},
		map[string]any{"first_seen_plan": "free"},
	); err != nil {
		t.Fatalf("Identify: %v", err)
	}
	if err := client.GroupIdentify(
		context.Background(),
		"user_42",
		"org_acme",
		map[string]any{"plan": "pro", "seats": 12},
	); err != nil {
		t.Fatalf("GroupIdentify: %v", err)
	}
	if err := client.Flush(context.Background()); err != nil {
		t.Fatalf("Flush: %v", err)
	}

	batch := decodeBatch(t, receiveRequest(t, requests).body)
	if len(batch) != 2 {
		t.Fatalf("batch length = %d, want 2", len(batch))
	}

	identify := batch[0]
	if identify["event"] != "$identify" || identify["distinct_id"] != "user_42" {
		t.Fatalf("identify envelope mismatch: %#v", identify)
	}
	identifyProps, _ := identify["properties"].(map[string]any)
	if identifyProps["$anon_distinct_id"] != "anon_7" {
		t.Fatalf("$anon_distinct_id = %v", identifyProps["$anon_distinct_id"])
	}
	setProps, _ := identifyProps["$set"].(map[string]any)
	if setProps["email"] != "user@example.com" || setProps["role"] != "admin" {
		t.Fatalf("$set mismatch: %#v", setProps)
	}
	setOnceProps, _ := identifyProps["$set_once"].(map[string]any)
	if setOnceProps["first_seen_plan"] != "free" {
		t.Fatalf("$set_once mismatch: %#v", setOnceProps)
	}

	group := batch[1]
	if group["event"] != "$group_identify" || group["distinct_id"] != "user_42" || group["org_id"] != "org_acme" {
		t.Fatalf("group envelope mismatch: %#v", group)
	}
	groupProps, _ := group["properties"].(map[string]any)
	groupSet, _ := groupProps["$group_set"].(map[string]any)
	if groupSet["plan"] != "pro" || groupSet["seats"] != float64(12) {
		t.Fatalf("$group_set mismatch: %#v", groupSet)
	}
}

func TestFlushRetriesHTTP500PreservingExactEventID(t *testing.T) {
	server, requests, calls := batchRecorderServer(t, []int{http.StatusInternalServerError, http.StatusOK})
	client := newTestClient(t, server.URL, func(cfg *Config) {
		cfg.MaxRetries = 1
	})
	defer func() { _ = client.Close(context.Background()) }()

	eventID := NewUUIDv7()
	if err := client.Capture(context.Background(), Event{
		EventID:    eventID,
		Event:      "invoice_paid",
		DistinctID: "user_42",
	}); err != nil {
		t.Fatalf("Capture: %v", err)
	}
	if err := client.Flush(context.Background()); err != nil {
		t.Fatalf("Flush: %v", err)
	}
	if got := calls.Load(); got != 2 {
		t.Fatalf("attempt count = %d, want 2", got)
	}

	first := receiveRequest(t, requests)
	second := receiveRequest(t, requests)
	firstEvent := decodeBatch(t, first.body)[0]
	secondEvent := decodeBatch(t, second.body)[0]
	if firstEvent["event_id"] != eventID || secondEvent["event_id"] != eventID {
		t.Fatalf("retry did not preserve exact event_id: first=%v second=%v want=%s", firstEvent["event_id"], secondEvent["event_id"], eventID)
	}
}

func TestTraceMiddlewareExtractsTraceparentAndCaptureAttachesTraceID(t *testing.T) {
	server, requests, _ := batchRecorderServer(t, nil)
	client := newTestClient(t, server.URL, nil)
	defer func() { _ = client.Close(context.Background()) }()

	const traceID = "4bf92f3577b34da6a3ce929d0e0e4736"
	var contextTraceID string
	var captureErr error
	handler := TraceMiddleware(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		contextTraceID = TraceIDFromContext(r.Context())
		captureErr = client.Capture(r.Context(), Event{
			Event:      "checkout_failed",
			DistinctID: "user_42",
		})
		w.WriteHeader(http.StatusNoContent)
	}))

	req := httptest.NewRequest(http.MethodPost, "/checkout", nil)
	req.Header.Set("traceparent", "00-"+traceID+"-00f067aa0ba902b7-01")
	handler.ServeHTTP(httptest.NewRecorder(), req)

	if captureErr != nil {
		t.Fatalf("Capture in handler: %v", captureErr)
	}
	if contextTraceID != traceID {
		t.Fatalf("TraceIDFromContext = %q, want %q", contextTraceID, traceID)
	}
	if err := client.Flush(context.Background()); err != nil {
		t.Fatalf("Flush: %v", err)
	}
	event := decodeBatch(t, receiveRequest(t, requests).body)[0]
	if event["trace_id"] != traceID {
		t.Fatalf("captured trace_id = %v, want %q", event["trace_id"], traceID)
	}
}

func TestTraceMiddlewareGeneratesValidTraceIDWhenHeaderMissingOrInvalid(t *testing.T) {
	for _, header := range []string{"", "not-a-traceparent"} {
		t.Run("header_"+strconv.Itoa(len(header)), func(t *testing.T) {
			var traceID string
			handler := TraceMiddleware(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				traceID = TraceIDFromContext(r.Context())
				w.WriteHeader(http.StatusNoContent)
			}))
			req := httptest.NewRequest(http.MethodGet, "/", nil)
			if header != "" {
				req.Header.Set("traceparent", header)
			}
			handler.ServeHTTP(httptest.NewRecorder(), req)
			if len(traceID) != 32 || !validHexPart(traceID) || allZeroHex(traceID) {
				t.Fatalf("generated trace ID %q is not valid non-zero 32 lowercase hex", traceID)
			}
		})
	}
}

func TestParseTraceparent(t *testing.T) {
	validTraceID := "4bf92f3577b34da6a3ce929d0e0e4736"
	tests := []struct {
		name   string
		header string
		want   string
		ok     bool
	}{
		{name: "valid sampled", header: "00-" + validTraceID + "-00f067aa0ba902b7-01", want: validTraceID, ok: true},
		{name: "valid unsampled", header: "00-" + validTraceID + "-00f067aa0ba902b7-00", want: validTraceID, ok: true},
		{name: "missing header", header: "", ok: false},
		{name: "wrong part count", header: "00-" + validTraceID + "-00f067aa0ba902b7", ok: false},
		{name: "unsupported version", header: "01-" + validTraceID + "-00f067aa0ba902b7-01", ok: false},
		{name: "all zero trace id", header: "00-00000000000000000000000000000000-00f067aa0ba902b7-01", ok: false},
		{name: "all zero span id", header: "00-" + validTraceID + "-0000000000000000-01", ok: false},
		{name: "uppercase hex", header: "00-" + strings.ToUpper(validTraceID) + "-00f067aa0ba902b7-01", ok: false},
		{name: "short trace id", header: "00-4bf92f-00f067aa0ba902b7-01", ok: false},
		{name: "bad flags", header: "00-" + validTraceID + "-00f067aa0ba902b7-0x", ok: false},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, ok := ParseTraceparent(tt.header)
			if got != tt.want || ok != tt.ok {
				t.Fatalf("ParseTraceparent(%q) = (%q,%v), want (%q,%v)", tt.header, got, ok, tt.want, tt.ok)
			}
		})
	}
}

func TestConcurrentCaptureAndCloseDrainsEveryEvent(t *testing.T) {
	server, requests, _ := batchRecorderServer(t, nil)
	client := newTestClient(t, server.URL, func(cfg *Config) {
		cfg.MaxBatchSize = 17
		cfg.MaxQueueSize = 500
		cfg.MaxRetries = 1
	})

	const goroutines = 8
	const eventsPerGoroutine = 25
	const total = goroutines * eventsPerGoroutine

	var wg sync.WaitGroup
	errs := make(chan error, total)
	for g := 0; g < goroutines; g++ {
		wg.Add(1)
		go func(g int) {
			defer wg.Done()
			for i := 0; i < eventsPerGoroutine; i++ {
				errs <- client.Capture(context.Background(), Event{
					Event:      "concurrent_event",
					DistinctID: fmt.Sprintf("user_%d", g),
					Properties: map[string]any{"i": i},
				})
			}
		}(g)
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		if err != nil {
			t.Fatalf("concurrent Capture: %v", err)
		}
	}

	if err := client.Close(context.Background()); err != nil {
		t.Fatalf("first Close: %v", err)
	}
	if err := client.Close(context.Background()); err != nil {
		t.Fatalf("second Close should be an idempotent no-op: %v", err)
	}
	if err := client.Capture(context.Background(), Event{Event: "after_close", DistinctID: "user"}); !errors.Is(err, ErrClientClosed) {
		t.Fatalf("Capture after Close error = %v, want ErrClientClosed", err)
	}

	seen := make(map[string]int)
	deadline := time.After(3 * time.Second)
	for len(seen) < total {
		select {
		case req := <-requests:
			for _, event := range decodeBatch(t, req.body) {
				id, _ := event["event_id"].(string)
				if id == "" {
					t.Fatal("event missing event_id")
				}
				seen[id]++
			}
		case <-deadline:
			t.Fatalf("timed out waiting for events: got %d unique events, want %d", len(seen), total)
		}
	}
	for id, count := range seen {
		if count != 1 {
			t.Fatalf("event_id %s appeared %d times, want exactly once", id, count)
		}
	}
}

func TestQueueIsBounded(t *testing.T) {
	server, requests, _ := batchRecorderServer(t, nil)
	client := newTestClient(t, server.URL, func(cfg *Config) {
		cfg.MaxBatchSize = 10
		cfg.MaxQueueSize = 2
	})

	for i := 0; i < 2; i++ {
		if err := client.Capture(context.Background(), Event{Event: "queued", DistinctID: "user"}); err != nil {
			t.Fatalf("Capture %d: %v", i, err)
		}
	}
	if err := client.Capture(context.Background(), Event{Event: "overflow", DistinctID: "user"}); !errors.Is(err, ErrQueueFull) {
		t.Fatalf("overflow Capture error = %v, want ErrQueueFull", err)
	}
	if err := client.Close(context.Background()); err != nil {
		t.Fatalf("Close: %v", err)
	}

	batch := decodeBatch(t, receiveRequest(t, requests).body)
	if len(batch) != 2 {
		t.Fatalf("uploaded batch length = %d, want 2", len(batch))
	}
}

func TestCaptureValidationAndConfigValidation(t *testing.T) {
	if _, err := NewClient(Config{APIKey: "key"}); err == nil {
		t.Fatal("NewClient without Host should fail")
	}
	if _, err := NewClient(Config{Host: "http://example.com"}); err == nil || !strings.Contains(err.Error(), "APIKey") || !strings.Contains(err.Error(), "OTLPKey") {
		t.Fatalf("NewClient without APIKey or OTLPKey should fail naming both keys, got %v", err)
	}

	server, _, _ := batchRecorderServer(t, nil)
	client := newTestClient(t, server.URL, nil)
	defer func() { _ = client.Close(context.Background()) }()

	if err := client.Capture(context.Background(), Event{DistinctID: "user"}); err == nil {
		t.Fatal("Capture with empty event should fail")
	}
	if err := client.Capture(context.Background(), Event{Event: "event"}); err == nil {
		t.Fatal("Capture with empty distinct_id should fail")
	}
	longIdentifier := strings.Repeat("x", maxIdentifierBytes+1)
	if err := client.Capture(context.Background(), Event{Event: longIdentifier, DistinctID: "user"}); err == nil {
		t.Fatal("Capture with overlong event should fail")
	}
}

func TestFlushRetriesHTTP429PreservingExactEventID(t *testing.T) {
	server, requests, calls := batchRecorderServer(t, []int{http.StatusTooManyRequests, http.StatusOK})
	client := newTestClient(t, server.URL, func(cfg *Config) {
		cfg.MaxRetries = 1
	})
	defer func() { _ = client.Close(context.Background()) }()

	eventID := NewUUIDv7()
	if err := client.Capture(context.Background(), Event{
		EventID:    eventID,
		Event:      "rate_limited_event",
		DistinctID: "user_42",
	}); err != nil {
		t.Fatalf("Capture: %v", err)
	}
	if err := client.Flush(context.Background()); err != nil {
		t.Fatalf("Flush: %v", err)
	}
	if got := calls.Load(); got != 2 {
		t.Fatalf("attempt count = %d, want 2", got)
	}

	first := receiveRequest(t, requests)
	second := receiveRequest(t, requests)
	firstEvent := decodeBatch(t, first.body)[0]
	secondEvent := decodeBatch(t, second.body)[0]
	if firstEvent["event_id"] != eventID || secondEvent["event_id"] != eventID {
		t.Fatalf("429 retry did not preserve exact event_id: first=%v second=%v want=%s", firstEvent["event_id"], secondEvent["event_id"], eventID)
	}
}

func TestParseRetryAfter(t *testing.T) {
	now := time.Date(2026, time.January, 2, 15, 4, 5, 0, time.UTC)

	delay, ok := parseRetryAfter("2", now)
	if !ok || delay != 2*time.Second {
		t.Fatalf("parseRetryAfter seconds = %s, %v; want 2s, true", delay, ok)
	}

	delay, ok = parseRetryAfter(now.Add(3*time.Second).UTC().Format(http.TimeFormat), now)
	if !ok || delay != 3*time.Second {
		t.Fatalf("parseRetryAfter HTTP date = %s, %v; want 3s, true", delay, ok)
	}

	delay, ok = parseRetryAfter(now.Add(-time.Minute).UTC().Format(http.TimeFormat), now)
	if !ok || delay != 0 {
		t.Fatalf("parseRetryAfter past HTTP date = %s, %v; want 0s, true", delay, ok)
	}

	if _, ok = parseRetryAfter("not-a-date", now); ok {
		t.Fatal("parseRetryAfter invalid value must report false")
	}
}

type countingRoundTripper struct {
	calls atomic.Int32
}

func (rt *countingRoundTripper) RoundTrip(*http.Request) (*http.Response, error) {
	rt.calls.Add(1)
	return nil, errors.New("network must not be used")
}

// pathRecorderServer answers every request with a valid response for its
// endpoint and counts requests per path.
func pathRecorderServer(t *testing.T) (*httptest.Server, func(path string) int32) {
	t.Helper()
	var mu sync.Mutex
	counts := map[string]int32{}
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.Copy(io.Discard, r.Body)
		mu.Lock()
		counts[r.URL.Path]++
		mu.Unlock()
		w.Header().Set("Content-Type", "application/json")
		switch r.URL.Path {
		case "/decide":
			_, _ = w.Write([]byte(`{"flags":{"beta":true}}`))
		case "/api/db/schema-snapshot":
			_, _ = w.Write([]byte(dbSchemaPushAck()))
		default:
			_, _ = w.Write([]byte(`{"status":"ok"}`))
		}
	}))
	t.Cleanup(server.Close)
	return server, func(path string) int32 {
		mu.Lock()
		defer mu.Unlock()
		return counts[path]
	}
}

func TestDisabledClientIsInertWithoutKeys(t *testing.T) {
	transport := &countingRoundTripper{}
	client, err := NewClient(Config{Disabled: true, HTTPClient: &http.Client{Transport: transport}})
	if err != nil {
		t.Fatalf("Disabled NewClient must not require Host or keys: %v", err)
	}
	ctx := context.Background()

	if err := client.Capture(ctx, Event{Event: "signup", DistinctID: "u1"}); err != nil {
		t.Fatalf("Capture: %v", err)
	}
	if err := client.Capture(ctx, Event{}); err != nil {
		t.Fatalf("disabled Capture must be a no-op even for invalid events: %v", err)
	}
	if err := client.Identify(ctx, "u1", "anon", nil, nil); err != nil {
		t.Fatalf("Identify: %v", err)
	}
	if err := client.GroupIdentify(ctx, "u1", "org", nil); err != nil {
		t.Fatalf("GroupIdentify: %v", err)
	}
	spanCtx, span := client.StartSpan(ctx, "work")
	if SpanIDFromContext(spanCtx) != span.SpanID() || span.TraceID() == "" {
		t.Fatal("disabled StartSpan must still propagate context IDs")
	}
	span.End()
	if err := client.RecordDBQuery(spanCtx, DBQuery{System: "postgresql", Statement: "SELECT 1"}); err != nil {
		t.Fatalf("RecordDBQuery: %v", err)
	}
	if err := client.Log(spanCtx, "error", "boom", nil); err != nil {
		t.Fatalf("Log: %v", err)
	}
	if !client.IsFeatureEnabled(ctx, "u1", "", "beta", true) || client.IsFeatureEnabled(ctx, "u1", "", "beta", false) {
		t.Fatal("IsFeatureEnabled must return the fallback")
	}
	if got := client.GetFeatureFlag(ctx, "u1", "", "variant", "control"); got != "control" {
		t.Fatalf("GetFeatureFlag = %v, want fallback", got)
	}
	flags, err := client.EvaluateFlags(ctx, "u1", "")
	if err != nil || flags == nil || len(flags) != 0 {
		t.Fatalf("EvaluateFlags = %v, %v; want empty map, nil", flags, err)
	}
	if _, err := client.PushDbSchemaSnapshot(ctx, dbSchemaSnapshotFixture()); !errors.Is(err, ErrDisabled) {
		t.Fatalf("PushDbSchemaSnapshot error = %v, want ErrDisabled", err)
	}
	handler := TraceMiddlewareWithClient(client)(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusNoContent)
	}))
	handler.ServeHTTP(httptest.NewRecorder(), httptest.NewRequest(http.MethodGet, "/health", nil))
	if err := client.Flush(ctx); err != nil {
		t.Fatalf("Flush: %v", err)
	}
	if err := client.Close(ctx); err != nil {
		t.Fatalf("Close: %v", err)
	}
	if err := client.Close(ctx); err != nil {
		t.Fatalf("second Close: %v", err)
	}

	client.mu.Lock()
	started, queued := client.workerStarted, len(client.queue)+len(client.spanQueue)+len(client.logQueue)
	client.mu.Unlock()
	if started || queued != 0 {
		t.Fatalf("disabled client started a worker (%v) or queued telemetry (%d)", started, queued)
	}
	if calls := transport.calls.Load(); calls != 0 {
		t.Fatalf("disabled client made %d network calls", calls)
	}
}

func TestServerOnlyClientWithoutAPIKey(t *testing.T) {
	server, count := pathRecorderServer(t)
	client, err := NewClient(Config{
		Host:          server.URL,
		OTLPKey:       "zn_ai_server",
		FlushInterval: time.Hour,
		MaxRetries:    1,
	})
	if err != nil {
		t.Fatalf("NewClient with only OTLPKey: %v", err)
	}
	defer func() { _ = client.Close(context.Background()) }()
	ctx := context.Background()

	// Schema snapshot upload works and never starts the flush worker.
	if _, err := client.PushDbSchemaSnapshot(ctx, dbSchemaSnapshotFixture()); err != nil {
		t.Fatalf("PushDbSchemaSnapshot: %v", err)
	}
	client.mu.Lock()
	started := client.workerStarted
	client.mu.Unlock()
	if started {
		t.Fatal("schema-only usage must not start the flush worker")
	}

	// Analytics and flags are clean no-ops.
	if err := client.Capture(ctx, Event{Event: "signup", DistinctID: "u1"}); err != nil {
		t.Fatalf("server-only Capture must return nil: %v", err)
	}
	if err := client.Identify(ctx, "u1", "", nil, nil); err != nil {
		t.Fatalf("server-only Identify must return nil: %v", err)
	}
	if client.IsFeatureEnabled(ctx, "u1", "", "beta", false) {
		t.Fatal("server-only IsFeatureEnabled must return the fallback")
	}
	if flags, err := client.EvaluateFlags(ctx, "u1", ""); err != nil || len(flags) != 0 {
		t.Fatalf("server-only EvaluateFlags = %v, %v", flags, err)
	}

	// OTLP export still works.
	if err := client.RecordDBQuery(ctx, DBQuery{System: "postgresql", Statement: "SELECT 1"}); err != nil {
		t.Fatalf("RecordDBQuery: %v", err)
	}
	if err := client.Flush(ctx); err != nil {
		t.Fatalf("Flush: %v", err)
	}

	if count("/batch") != 0 || count("/decide") != 0 {
		t.Fatalf("server-only client used browser endpoints: batch=%d decide=%d", count("/batch"), count("/decide"))
	}
	if count("/otlp/v1/traces") != 1 || count("/api/db/schema-snapshot") != 1 {
		t.Fatalf("expected one OTLP and one schema request: traces=%d schema=%d", count("/otlp/v1/traces"), count("/api/db/schema-snapshot"))
	}
}

func TestFlushWorkerStartsLazily(t *testing.T) {
	server, _, _ := batchRecorderServer(t, nil)
	client := newTestClient(t, server.URL, nil)
	client.mu.Lock()
	started := client.workerStarted
	client.mu.Unlock()
	if started {
		t.Fatal("worker must not start before telemetry is queued")
	}
	if err := client.Capture(context.Background(), Event{Event: "e", DistinctID: "u"}); err != nil {
		t.Fatalf("Capture: %v", err)
	}
	client.mu.Lock()
	started = client.workerStarted
	client.mu.Unlock()
	if !started {
		t.Fatal("worker must start on first Capture")
	}
	if err := client.Close(context.Background()); err != nil {
		t.Fatalf("Close: %v", err)
	}
	if err := client.Capture(context.Background(), Event{Event: "e", DistinctID: "u"}); !errors.Is(err, ErrClientClosed) {
		t.Fatalf("Capture after Close = %v, want ErrClientClosed", err)
	}

	// A client closed before any telemetry never starts a worker.
	idle := newTestClient(t, server.URL, nil)
	if err := idle.Close(context.Background()); err != nil {
		t.Fatalf("idle Close: %v", err)
	}
	idle.mu.Lock()
	started = idle.workerStarted
	idle.mu.Unlock()
	if started {
		t.Fatal("idle client must not start a worker")
	}
}
