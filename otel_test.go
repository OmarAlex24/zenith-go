package zenith

import (
	"bytes"
	"compress/gzip"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"
	"unicode/utf8"
)

type otlpRecordedRequest struct {
	path            string
	authorization   string
	contentType     string
	contentEncoding string
	body            []byte
	rawBody         []byte
}

func otlpRecorderServer(t *testing.T) (*httptest.Server, <-chan otlpRecordedRequest) {
	t.Helper()
	requests := make(chan otlpRecordedRequest, 64)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/otlp/v1/traces" && r.URL.Path != "/otlp/v1/logs" {
			http.NotFound(w, r)
			return
		}
		rawBody, err := io.ReadAll(r.Body)
		if err != nil {
			http.Error(w, err.Error(), http.StatusInternalServerError)
			return
		}
		encoding := r.Header.Get("Content-Encoding")
		body, err := decodeMaybeGzipBody(encoding, rawBody)
		if err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		requests <- otlpRecordedRequest{
			path:            r.URL.Path,
			authorization:   r.Header.Get("Authorization"),
			contentType:     r.Header.Get("Content-Type"),
			contentEncoding: encoding,
			body:            body,
			rawBody:         rawBody,
		}
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(`{"partialSuccess":{},"status":"ok"}`))
	}))
	t.Cleanup(server.Close)
	return server, requests
}

func decodeMaybeGzipBody(encoding string, rawBody []byte) ([]byte, error) {
	if encoding == "" {
		return rawBody, nil
	}
	if encoding != "gzip" {
		return nil, fmt.Errorf("unsupported content encoding %q", encoding)
	}
	reader, err := gzip.NewReader(bytes.NewReader(rawBody))
	if err != nil {
		return nil, err
	}
	defer func() { _ = reader.Close() }()
	return io.ReadAll(reader)
}

func newOTLPTestClient(t *testing.T, host string, mutate func(*Config)) *Client {
	t.Helper()
	cfg := Config{
		Host:          host,
		APIKey:        "zn_ingest_browser_key",
		OTLPKey:       "zn_ai_server_key",
		ServiceName:   "checkout-api",
		Release:       "v2.4.1",
		Environment:   "production",
		FlushInterval: time.Hour,
		MaxBatchSize:  100,
		MaxQueueSize:  100,
		MaxRetries:    0,
	}
	if mutate != nil {
		mutate(&cfg)
	}
	client, err := NewClient(cfg)
	if err != nil {
		t.Fatalf("NewClient: %v", err)
	}
	return client
}

func receiveOTLPRequest(t *testing.T, requests <-chan otlpRecordedRequest) otlpRecordedRequest {
	t.Helper()
	select {
	case req := <-requests:
		return req
	case <-time.After(3 * time.Second):
		t.Fatal("timed out waiting for OTLP request")
		return otlpRecordedRequest{}
	}
}

func decodeJSONMap(t *testing.T, body []byte) map[string]any {
	t.Helper()
	var decoded map[string]any
	if err := json.Unmarshal(body, &decoded); err != nil {
		t.Fatalf("decode JSON: %v\nbody: %s", err, body)
	}
	return decoded
}

func firstOfKind(t *testing.T, payload map[string]any, resourceKey, scopeKey, itemKey string) (resource map[string]any, item map[string]any) {
	t.Helper()
	resources, ok := payload[resourceKey].([]any)
	if !ok || len(resources) != 1 {
		t.Fatalf("%s length = %v, want one entry", resourceKey, payload[resourceKey])
	}
	resourceEnvelope, ok := resources[0].(map[string]any)
	if !ok {
		t.Fatalf("%s[0] has wrong type", resourceKey)
	}
	resource, _ = resourceEnvelope["resource"].(map[string]any)
	scopes, ok := resourceEnvelope[scopeKey].([]any)
	if !ok || len(scopes) != 1 {
		t.Fatalf("%s length = %v, want one entry", scopeKey, resourceEnvelope[scopeKey])
	}
	scope, ok := scopes[0].(map[string]any)
	if !ok {
		t.Fatalf("%s[0] has wrong type", scopeKey)
	}
	items, ok := scope[itemKey].([]any)
	if !ok || len(items) == 0 {
		t.Fatalf("%s is missing items", itemKey)
	}
	item, ok = items[0].(map[string]any)
	if !ok {
		t.Fatalf("%s[0] has wrong type", itemKey)
	}
	return resource, item
}

func allItems(t *testing.T, payload map[string]any, resourceKey, scopeKey, itemKey string) []map[string]any {
	t.Helper()
	resources, ok := payload[resourceKey].([]any)
	if !ok || len(resources) != 1 {
		t.Fatalf("%s length = %v, want one entry", resourceKey, payload[resourceKey])
	}
	resourceEnvelope := resources[0].(map[string]any)
	scopes := resourceEnvelope[scopeKey].([]any)
	scope := scopes[0].(map[string]any)
	rawItems, ok := scope[itemKey].([]any)
	if !ok {
		t.Fatalf("%s missing", itemKey)
	}
	items := make([]map[string]any, 0, len(rawItems))
	for _, raw := range rawItems {
		item, ok := raw.(map[string]any)
		if !ok {
			t.Fatalf("%s item has wrong type", itemKey)
		}
		items = append(items, item)
	}
	return items
}

func otlpAttrsToMap(t *testing.T, owner map[string]any) map[string]any {
	t.Helper()
	rawAttrs, ok := owner["attributes"].([]any)
	if !ok {
		t.Fatalf("attributes missing or wrong type in %#v", owner)
	}
	out := make(map[string]any, len(rawAttrs))
	for _, raw := range rawAttrs {
		attr, ok := raw.(map[string]any)
		if !ok {
			t.Fatalf("attribute has wrong type: %#v", raw)
		}
		key, _ := attr["key"].(string)
		value, _ := attr["value"].(map[string]any)
		switch {
		case value["stringValue"] != nil:
			out[key] = value["stringValue"]
		case value["intValue"] != nil:
			out[key] = value["intValue"]
		case value["doubleValue"] != nil:
			out[key] = value["doubleValue"]
		case value["boolValue"] != nil:
			out[key] = value["boolValue"]
		default:
			out[key] = value
		}
	}
	return out
}

func requireHexID(t *testing.T, id string, length int) {
	t.Helper()
	if !validLowerHex(id, length) || allZeroHex(id) {
		t.Fatalf("ID %q is not a non-zero %d-character lowercase hex ID", id, length)
	}
}

func TestContextHelpersAndStartSpanPropagateIDs(t *testing.T) {
	traceID := "4bf92f3577b34da6a3ce929d0e0e4736"
	parentID := "00f067aa0ba902b7"
	ctx := ContextWithTraceID(context.Background(), traceID)
	ctx = ContextWithSpanID(ctx, parentID)
	ctx = ContextWithOrgID(ctx, " org_acme ")
	ctx = ContextWithDistinctID(ctx, " user_42 ")

	childCtx, span := StartSpan(ctx, " load checkout ", WithSpanKind("client"), WithAttributes(map[string]any{"component": "test"}))
	if span == nil {
		t.Fatal("StartSpan returned nil span")
	}
	if span.TraceID() != traceID {
		t.Fatalf("TraceID = %q, want inherited %q", span.TraceID(), traceID)
	}
	requireHexID(t, span.SpanID(), 16)
	if span.SpanID() == parentID {
		t.Fatal("StartSpan reused parent span ID instead of generating a fresh child ID")
	}
	if TraceIDFromContext(childCtx) != traceID {
		t.Fatalf("child trace ID = %q", TraceIDFromContext(childCtx))
	}
	if SpanIDFromContext(childCtx) != span.SpanID() {
		t.Fatalf("child span ID = %q, want %q", SpanIDFromContext(childCtx), span.SpanID())
	}
	if OrgIDFromContext(childCtx) != "org_acme" || DistinctIDFromContext(childCtx) != "user_42" {
		t.Fatalf("identity context did not propagate: org=%q distinct=%q", OrgIDFromContext(childCtx), DistinctIDFromContext(childCtx))
	}
	span.End()
	span.End()
	var nilSpan *Span
	nilSpan.End()
	if nilSpan.TraceID() != "" || nilSpan.SpanID() != "" {
		t.Fatal("nil span methods must be safe no-ops")
	}
}

func TestStartSpanWithoutTraceGeneratesValidTraceAndNoopsWithoutClient(t *testing.T) {
	ctx, span := StartSpan(context.Background(), "standalone")
	requireHexID(t, span.TraceID(), 32)
	requireHexID(t, span.SpanID(), 16)
	if TraceIDFromContext(ctx) != span.TraceID() || SpanIDFromContext(ctx) != span.SpanID() {
		t.Fatal("standalone StartSpan did not propagate generated IDs into child context")
	}
	span.SetAttribute("key", "value")
	span.RecordError(errors.New("boom"))
	span.End()
}

func TestOTLPLargeTraceAndLogPayloadsUseGzip(t *testing.T) {
	server, requests := otlpRecorderServer(t)
	client := newOTLPTestClient(t, server.URL, nil)
	defer func() { _ = client.Close(context.Background()) }()

	large := strings.Repeat("x", 1500)
	spanCtx, span := client.StartSpan(context.Background(), "large trace", WithAttributes(map[string]any{
		"large_attribute": large,
	}))
	span.End()
	if err := client.Log(spanCtx, "INFO", large, nil); err != nil {
		t.Fatalf("Log: %v", err)
	}
	if err := client.Flush(context.Background()); err != nil {
		t.Fatalf("Flush: %v", err)
	}

	traceReq := receiveOTLPRequest(t, requests)
	if traceReq.contentEncoding != "gzip" {
		t.Fatalf("trace Content-Encoding = %q, want gzip", traceReq.contentEncoding)
	}
	if len(traceReq.rawBody) >= len(traceReq.body) {
		t.Fatalf("repetitive compressed trace body should be smaller: raw=%d plain=%d", len(traceReq.rawBody), len(traceReq.body))
	}
	tracePayload := decodeJSONMap(t, traceReq.body)
	_, exportedSpan := firstOfKind(t, tracePayload, "resourceSpans", "scopeSpans", "spans")
	if got := otlpAttrsToMap(t, exportedSpan)["large_attribute"]; got != large {
		t.Fatalf("round-tripped trace attribute length/value mismatch: %#v", got)
	}

	logReq := receiveOTLPRequest(t, requests)
	if logReq.contentEncoding != "gzip" {
		t.Fatalf("log Content-Encoding = %q, want gzip", logReq.contentEncoding)
	}
	logPayload := decodeJSONMap(t, logReq.body)
	_, exportedLog := firstOfKind(t, logPayload, "resourceLogs", "scopeLogs", "logRecords")
	if got := exportedLog["body"].(map[string]any)["stringValue"]; got != large {
		t.Fatalf("round-tripped log body length/value mismatch: %#v", got)
	}
}

func TestOTLPSmallPayloadsRemainUncompressed(t *testing.T) {
	type recorded struct {
		path     string
		encoding string
		body     []byte
	}
	requests := make(chan recorded, 8)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		requests <- recorded{path: r.URL.Path, encoding: r.Header.Get("Content-Encoding"), body: body}
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(`{"partialSuccess":{},"status":"ok"}`))
	}))
	defer server.Close()
	client := newOTLPTestClient(t, server.URL, nil)

	for _, tc := range []struct {
		signal string
		path   string
	}{
		{signal: "trace", path: "/otlp/v1/traces"},
		{signal: "log", path: "/otlp/v1/logs"},
		{signal: "metric", path: "/otlp/v1/metrics"},
	} {
		payload := []byte(`{"small":true}`)
		retryable, retryAfter, err := client.postOTLPOnce(context.Background(), server.URL+tc.path, payload, tc.signal)
		if err != nil || retryable || retryAfter != nil {
			t.Fatalf("%s postOTLPOnce = retryable %v retryAfter %v err %v", tc.signal, retryable, retryAfter, err)
		}
		got := <-requests
		if got.path != tc.path || got.encoding != "" || !bytes.Equal(got.body, payload) {
			t.Fatalf("%s small request = path %q encoding %q body %q", tc.signal, got.path, got.encoding, got.body)
		}
	}
}

func TestSpanAndLogExportUseOTLPJSONContractAndServerKey(t *testing.T) {
	server, requests := otlpRecorderServer(t)
	client := newOTLPTestClient(t, server.URL, nil)
	defer func() { _ = client.Close(context.Background()) }()

	traceID := "4bf92f3577b34da6a3ce929d0e0e4736"
	parentID := "00f067aa0ba902b7"
	ctx := ContextWithTraceID(context.Background(), traceID)
	ctx = ContextWithSpanID(ctx, parentID)
	ctx = ContextWithOrgID(ctx, "org_acme")
	ctx = ContextWithDistinctID(ctx, "user_42")

	spanCtx, span := client.StartSpan(ctx, "GET /checkout", WithSpanKind("server"), WithAttributes(map[string]any{
		"component": "http",
		"attempt":   2,
	}))
	span.SetAttribute("cache_hit", true)
	span.SetHTTP(http.MethodGet, "/checkout", http.StatusServiceUnavailable)
	span.RecordError(errors.New("upstream unavailable"))
	span.End()
	span.End()

	if err := client.Log(spanCtx, "ERROR", "checkout failed", map[string]any{"retryable": true}); err != nil {
		t.Fatalf("Log: %v", err)
	}
	if err := client.Flush(context.Background()); err != nil {
		t.Fatalf("Flush: %v", err)
	}

	traceReq := receiveOTLPRequest(t, requests)
	if traceReq.path != "/otlp/v1/traces" {
		t.Fatalf("trace path = %q", traceReq.path)
	}
	if traceReq.authorization != "Bearer zn_ai_server_key" {
		t.Fatalf("OTLP Authorization = %q; ingest key must not be used", traceReq.authorization)
	}
	if traceReq.contentType != "application/json" {
		t.Fatalf("trace Content-Type = %q", traceReq.contentType)
	}
	tracePayload := decodeJSONMap(t, traceReq.body)
	resource, exportedSpan := firstOfKind(t, tracePayload, "resourceSpans", "scopeSpans", "spans")
	resourceAttrs := otlpAttrsToMap(t, resource)
	if resourceAttrs["service.name"] != "checkout-api" {
		t.Fatalf("service.name = %v", resourceAttrs["service.name"])
	}
	if resourceAttrs["service.version"] != "v2.4.1" {
		t.Fatalf("service.version = %v", resourceAttrs["service.version"])
	}
	if resourceAttrs["deployment.environment"] != "production" {
		t.Fatalf("deployment.environment = %v", resourceAttrs["deployment.environment"])
	}

	if exportedSpan["traceId"] != traceID || exportedSpan["parentSpanId"] != parentID {
		t.Fatalf("trace/parent IDs = %v/%v", exportedSpan["traceId"], exportedSpan["parentSpanId"])
	}
	requireHexID(t, exportedSpan["spanId"].(string), 16)
	if exportedSpan["name"] != "GET /checkout" || exportedSpan["kind"] != float64(2) {
		t.Fatalf("span name/kind = %v/%v", exportedSpan["name"], exportedSpan["kind"])
	}
	if _, err := fmt.Sscanf(exportedSpan["startTimeUnixNano"].(string), "%d", new(int64)); err != nil {
		t.Fatalf("startTimeUnixNano is not numeric string: %v", err)
	}
	spanAttrs := otlpAttrsToMap(t, exportedSpan)
	if spanAttrs["component"] != "http" || spanAttrs["attempt"] != "2" || spanAttrs["cache_hit"] != true {
		t.Fatalf("custom span attributes incorrect: %#v", spanAttrs)
	}
	if spanAttrs["http.request.method"] != "GET" || spanAttrs["http.route"] != "/checkout" || spanAttrs["http.response.status_code"] != "503" {
		t.Fatalf("HTTP span attributes incorrect: %#v", spanAttrs)
	}
	if spanAttrs["zenith.org_id"] != "org_acme" || spanAttrs["zenith.distinct_id"] != "user_42" {
		t.Fatalf("identity span attributes incorrect: %#v", spanAttrs)
	}
	status := exportedSpan["status"].(map[string]any)
	if status["code"] != float64(2) || !strings.Contains(status["message"].(string), "upstream unavailable") {
		t.Fatalf("span status = %#v", status)
	}

	logReq := receiveOTLPRequest(t, requests)
	if logReq.path != "/otlp/v1/logs" {
		t.Fatalf("log path = %q", logReq.path)
	}
	if logReq.authorization != "Bearer zn_ai_server_key" {
		t.Fatalf("log Authorization = %q", logReq.authorization)
	}
	logPayload := decodeJSONMap(t, logReq.body)
	_, exportedLog := firstOfKind(t, logPayload, "resourceLogs", "scopeLogs", "logRecords")
	if exportedLog["severityNumber"] != float64(17) || exportedLog["severityText"] != "error" {
		t.Fatalf("severity = %v/%v", exportedLog["severityNumber"], exportedLog["severityText"])
	}
	if exportedLog["traceId"] != traceID || exportedLog["spanId"] != span.SpanID() {
		t.Fatalf("log correlation IDs = %v/%v, want span %s", exportedLog["traceId"], exportedLog["spanId"], span.SpanID())
	}
	body := exportedLog["body"].(map[string]any)
	if body["stringValue"] != "checkout failed" {
		t.Fatalf("log body = %#v", body)
	}
	logAttrs := otlpAttrsToMap(t, exportedLog)
	if logAttrs["retryable"] != true || logAttrs["zenith.org_id"] != "org_acme" {
		t.Fatalf("log attributes incorrect: %#v", logAttrs)
	}
}

func TestRecordDBQueryExportsClientSpanWithSQLAttributes(t *testing.T) {
	server, requests := otlpRecorderServer(t)
	client := newOTLPTestClient(t, server.URL, nil)
	defer func() { _ = client.Close(context.Background()) }()

	traceID := "4bf92f3577b34da6a3ce929d0e0e4736"
	parentID := "00f067aa0ba902b7"
	ctx := ContextWithSpanID(ContextWithTraceID(context.Background(), traceID), parentID)
	ctx = ContextWithOrgID(ctx, "org_acme")
	queryErr := errors.New("deadlock detected")
	if err := client.RecordDBQuery(ctx, DBQuery{
		System:       "postgresql",
		Statement:    "SELECT * FROM incidents WHERE org_id = $1",
		Operation:    "select",
		Table:        "incidents",
		Duration:     50 * time.Millisecond,
		RowsAffected: 12,
		Err:          queryErr,
		Attributes:   map[string]any{"pool": "primary"},
	}); err != nil {
		t.Fatalf("RecordDBQuery: %v", err)
	}
	if err := client.Flush(context.Background()); err != nil {
		t.Fatalf("Flush: %v", err)
	}

	req := receiveOTLPRequest(t, requests)
	payload := decodeJSONMap(t, req.body)
	_, span := firstOfKind(t, payload, "resourceSpans", "scopeSpans", "spans")
	if span["traceId"] != traceID || span["parentSpanId"] != parentID || span["kind"] != float64(3) {
		t.Fatalf("DB span correlation/kind incorrect: %#v", span)
	}
	attrs := otlpAttrsToMap(t, span)
	expected := map[string]any{
		"db.system":         "postgresql",
		"db.statement":      "SELECT * FROM incidents WHERE org_id = $1",
		"db.operation":      "SELECT",
		"db.sql.table":      "incidents",
		"db.rows_affected":  "12",
		"pool":              "primary",
		"zenith.org_id":     "org_acme",
		"exception.message": "deadlock detected",
	}
	for key, want := range expected {
		if attrs[key] != want {
			t.Fatalf("DB attr %s = %#v, want %#v (all attrs %#v)", key, attrs[key], want, attrs)
		}
	}
	status := span["status"].(map[string]any)
	if status["code"] != float64(2) {
		t.Fatalf("DB error status = %#v", status)
	}
	start, err1 := json.Number(span["startTimeUnixNano"].(string)).Int64()
	end, err2 := json.Number(span["endTimeUnixNano"].(string)).Int64()
	if err1 != nil || err2 != nil || end-start < int64(45*time.Millisecond) {
		t.Fatalf("DB span duration incorrect: start=%v end=%v err1=%v err2=%v", start, end, err1, err2)
	}
}

func TestOTLPEmptyKeyIsNoopButStillPropagatesContext(t *testing.T) {
	server, requests := otlpRecorderServer(t)
	client := newOTLPTestClient(t, server.URL, func(cfg *Config) { cfg.OTLPKey = "" })
	defer func() { _ = client.Close(context.Background()) }()

	ctx, span := client.StartSpan(context.Background(), "noop")
	if span.TraceID() == "" || SpanIDFromContext(ctx) != span.SpanID() {
		t.Fatal("no-key StartSpan must still propagate context IDs")
	}
	span.End()
	if err := client.RecordDBQuery(ctx, DBQuery{System: "sqlite", Statement: "SELECT 1"}); err != nil {
		t.Fatalf("no-key RecordDBQuery error = %v", err)
	}
	if err := client.Log(ctx, "info", "noop", nil); err != nil {
		t.Fatalf("no-key Log error = %v", err)
	}
	if err := client.Flush(context.Background()); err != nil {
		t.Fatalf("no-key Flush error = %v", err)
	}
	select {
	case req := <-requests:
		t.Fatalf("unexpected OTLP request without OTLPKey: %s %s", req.path, req.body)
	case <-time.After(30 * time.Millisecond):
	}
}

func TestOTLPQueuesAreSeparatelyBounded(t *testing.T) {
	server, _ := otlpRecorderServer(t)
	client := newOTLPTestClient(t, server.URL, func(cfg *Config) {
		cfg.MaxQueueSize = 1
		cfg.MaxBatchSize = 100
	})
	defer func() { _ = client.Close(context.Background()) }()

	if err := client.RecordDBQuery(context.Background(), DBQuery{System: "sqlite", Statement: "SELECT 1"}); err != nil {
		t.Fatalf("first DB span enqueue: %v", err)
	}
	if err := client.RecordDBQuery(context.Background(), DBQuery{System: "sqlite", Statement: "SELECT 2"}); !errors.Is(err, ErrQueueFull) {
		t.Fatalf("second DB span enqueue error = %v, want ErrQueueFull", err)
	}
	if err := client.Log(context.Background(), "info", "first", nil); err != nil {
		t.Fatalf("first log enqueue: %v", err)
	}
	if err := client.Log(context.Background(), "info", "second", nil); !errors.Is(err, ErrQueueFull) {
		t.Fatalf("second log enqueue error = %v, want ErrQueueFull", err)
	}
}

func TestTraceMiddlewareWithClientExportsServerSpanAndPropagatesContext(t *testing.T) {
	server, requests := otlpRecorderServer(t)
	client := newOTLPTestClient(t, server.URL, nil)
	defer func() { _ = client.Close(context.Background()) }()

	traceID := "4bf92f3577b34da6a3ce929d0e0e4736"
	incomingSpanID := "00f067aa0ba902b7"
	var handlerTraceID, handlerSpanID, nestedSpanID string
	handler := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		handlerTraceID = TraceIDFromContext(r.Context())
		handlerSpanID = SpanIDFromContext(r.Context())
		nestedCtx, nested := StartSpan(r.Context(), "nested work")
		nestedSpanID = nested.SpanID()
		if nested.TraceID() != traceID {
			t.Errorf("nested trace ID = %q", nested.TraceID())
		}
		nested.End()
		if err := client.Log(nestedCtx, "warn", "inside handler", nil); err != nil {
			t.Errorf("Log inside handler: %v", err)
		}
		if flusher, ok := w.(http.Flusher); !ok {
			t.Error("middleware did not preserve http.Flusher")
		} else {
			w.WriteHeader(http.StatusTeapot)
			flusher.Flush()
		}
	})

	req := httptest.NewRequest(http.MethodGet, "https://service.example.com/checkout?secret=1", nil)
	req.Header.Set("traceparent", "00-"+traceID+"-"+incomingSpanID+"-01")
	recorder := httptest.NewRecorder()
	TraceMiddlewareWithClient(client)(handler).ServeHTTP(recorder, req)

	if recorder.Header().Get("X-Zenith-Trace-Id") != traceID {
		t.Fatalf("X-Zenith-Trace-Id = %q", recorder.Header().Get("X-Zenith-Trace-Id"))
	}
	if handlerTraceID != traceID {
		t.Fatalf("handler trace ID = %q", handlerTraceID)
	}
	requireHexID(t, handlerSpanID, 16)
	if handlerSpanID == incomingSpanID {
		t.Fatal("handler span ID should be the server span ID, not the incoming caller span ID")
	}
	if !recorder.Flushed {
		t.Fatal("flushed response state was not preserved")
	}

	if err := client.Flush(context.Background()); err != nil {
		t.Fatalf("Flush: %v", err)
	}
	traceReq := receiveOTLPRequest(t, requests)
	payload := decodeJSONMap(t, traceReq.body)
	spans := allItems(t, payload, "resourceSpans", "scopeSpans", "spans")
	if len(spans) != 2 {
		t.Fatalf("exported span count = %d, want nested + server", len(spans))
	}
	var serverSpan, nestedSpan map[string]any
	for _, span := range spans {
		switch span["name"] {
		case "GET /checkout":
			serverSpan = span
		case "nested work":
			nestedSpan = span
		}
	}
	if serverSpan == nil || nestedSpan == nil {
		t.Fatalf("missing expected spans: %#v", spans)
	}
	if serverSpan["traceId"] != traceID || serverSpan["parentSpanId"] != incomingSpanID || serverSpan["kind"] != float64(2) {
		t.Fatalf("server span correlation/kind incorrect: %#v", serverSpan)
	}
	if nestedSpan["parentSpanId"] != handlerSpanID || nestedSpan["spanId"] != nestedSpanID {
		t.Fatalf("nested span parent incorrect: %#v handlerSpan=%s nestedID=%s", nestedSpan, handlerSpanID, nestedSpanID)
	}
	attrs := otlpAttrsToMap(t, serverSpan)
	if attrs["http.request.method"] != "GET" || attrs["http.route"] != "/checkout" || attrs["http.response.status_code"] != "418" {
		t.Fatalf("server HTTP attrs incorrect: %#v", attrs)
	}
	if strings.Contains(fmt.Sprint(attrs), "secret=1") {
		t.Fatalf("query string leaked into HTTP attrs: %#v", attrs)
	}

	logReq := receiveOTLPRequest(t, requests)
	logPayload := decodeJSONMap(t, logReq.body)
	_, logRecord := firstOfKind(t, logPayload, "resourceLogs", "scopeLogs", "logRecords")
	if logRecord["traceId"] != traceID || logRecord["spanId"] != nestedSpanID || logRecord["severityNumber"] != float64(13) {
		t.Fatalf("middleware log correlation incorrect: %#v", logRecord)
	}
}

func TestTraceMiddlewareWithClientGeneratesTraceparentWhenInvalid(t *testing.T) {
	server, _ := otlpRecorderServer(t)
	client := newOTLPTestClient(t, server.URL, nil)
	defer func() { _ = client.Close(context.Background()) }()

	var traceID string
	handler := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		traceID = TraceIDFromContext(r.Context())
		w.WriteHeader(http.StatusNoContent)
	})
	req := httptest.NewRequest(http.MethodPost, "/submit", nil)
	req.Header.Set("traceparent", "invalid")
	recorder := httptest.NewRecorder()
	TraceMiddlewareWithClient(client)(handler).ServeHTTP(recorder, req)
	requireHexID(t, traceID, 32)
	if recorder.Header().Get("X-Zenith-Trace-Id") != traceID {
		t.Fatalf("response trace header %q does not match generated %q", recorder.Header().Get("X-Zenith-Trace-Id"), traceID)
	}
}

func TestNormalizeOTLPSeverity(t *testing.T) {
	tests := []struct {
		input  string
		text   string
		number int
	}{
		{"trace", "trace", 1},
		{"debug", "debug", 5},
		{"info", "info", 9},
		{"warn", "warn", 13},
		{"ERROR", "error", 17},
		{"fatal", "fatal", 21},
		{"unknown", "info", 9},
		{"", "info", 9},
	}
	for _, tc := range tests {
		text, number := normalizeOTLPSeverity(tc.input)
		if text != tc.text || number != tc.number {
			t.Errorf("normalizeOTLPSeverity(%q) = %q/%d, want %q/%d", tc.input, text, number, tc.text, tc.number)
		}
	}
}

func TestOTLPBackgroundWorkerDrainsWithoutSynchronousFlush(t *testing.T) {
	server, requests := otlpRecorderServer(t)
	client := newOTLPTestClient(t, server.URL, func(cfg *Config) {
		cfg.FlushInterval = 15 * time.Millisecond
		cfg.MaxBatchSize = 100
	})
	defer func() { _ = client.Close(context.Background()) }()

	if err := client.RecordDBQuery(context.Background(), DBQuery{System: "sqlite", Statement: "SELECT 1", Duration: time.Millisecond}); err != nil {
		t.Fatalf("RecordDBQuery: %v", err)
	}
	if err := client.Log(context.Background(), "info", "worker log", nil); err != nil {
		t.Fatalf("Log: %v", err)
	}

	first := receiveOTLPRequest(t, requests)
	second := receiveOTLPRequest(t, requests)
	paths := map[string]bool{first.path: true, second.path: true}
	if !paths["/otlp/v1/traces"] || !paths["/otlp/v1/logs"] {
		t.Fatalf("background worker drained paths %v, want traces and logs", paths)
	}
}

func TestOTLPAPIsAreConcurrencySafe(t *testing.T) {
	server, _ := otlpRecorderServer(t)
	client := newOTLPTestClient(t, server.URL, func(cfg *Config) {
		cfg.MaxBatchSize = 20
		cfg.MaxQueueSize = 500
	})
	defer func() { _ = client.Close(context.Background()) }()

	ctx := ContextWithOrgID(ContextWithDistinctID(context.Background(), "user_42"), "org_acme")
	var wg sync.WaitGroup
	for worker := 0; worker < 12; worker++ {
		wg.Add(1)
		go func(worker int) {
			defer wg.Done()
			for i := 0; i < 12; i++ {
				spanCtx, span := client.StartSpan(ctx, "concurrent", WithAttributes(map[string]any{"worker": worker}))
				span.SetAttribute("iteration", i)
				span.SetHTTP(http.MethodGet, "/concurrent", 200)
				span.End()
				_ = client.Log(spanCtx, "info", "concurrent", map[string]any{"iteration": i})
			}
		}(worker)
	}
	wg.Wait()
	if err := client.Flush(context.Background()); err != nil {
		t.Fatalf("Flush after concurrent use: %v", err)
	}
}

func TestSpanAndOTLPHandleCyclicAndDeepAttributes(t *testing.T) {
	cyclicMap := map[string]any{"name": "root"}
	cyclicMap["self"] = cyclicMap

	cyclicSlice := make([]any, 1)
	cyclicSlice[0] = cyclicSlice

	deep := map[string]any{"leaf": "ok"}
	for i := 0; i < 40; i++ {
		deep = map[string]any{"next": deep}
	}

	clonedMap, ok := cloneJSONValue(cyclicMap).(map[string]any)
	if !ok {
		t.Fatalf("expected cloned map, got %T", clonedMap)
	}
	if clonedMap["self"] != "[Circular]" {
		t.Fatalf("expected [Circular] marker in cloned cyclic map, got %#v", clonedMap["self"])
	}

	clonedSlice, ok := cloneJSONValue(cyclicSlice).([]any)
	if !ok || len(clonedSlice) != 1 || clonedSlice[0] != "[Circular]" {
		t.Fatalf("expected [Circular] marker in cloned cyclic slice, got %#v", clonedSlice)
	}

	encodedMap := otlpAnyValue(cyclicMap)
	if _, ok := encodedMap["kvlistValue"]; !ok {
		t.Fatalf("expected kvlistValue for cyclic map, got %#v", encodedMap)
	}
	encodedSlice := otlpAnyValue(cyclicSlice)
	if _, ok := encodedSlice["arrayValue"]; !ok {
		t.Fatalf("expected arrayValue for cyclic slice, got %#v", encodedSlice)
	}
	encodedDeep := otlpAnyValue(deep)
	if encodedDeep == nil {
		t.Fatalf("expected non-nil encoded deep attribute")
	}

	// Verify end-to-end span attribute setting and export never stack-overflows.
	var received []byte
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		rawBody, _ := io.ReadAll(r.Body)
		decoded, err := decodeMaybeGzipBody(r.Header.Get("Content-Encoding"), rawBody)
		if err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		received = decoded
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(`{"partialSuccess":{}}`))
	}))
	defer server.Close()

	client := newOTLPTestClient(t, server.URL, nil)
	defer client.Close(context.Background())

	_, span := client.StartSpan(context.Background(), "cyclic.attr.test")
	span.SetAttribute("cyclic_map", cyclicMap)
	span.SetAttribute("cyclic_slice", cyclicSlice)
	span.SetAttribute("deep_map", deep)
	span.End()

	if err := client.Flush(context.Background()); err != nil {
		t.Fatalf("Flush cyclic attributes: %v", err)
	}
	if !strings.Contains(string(received), "[Circular]") || !strings.Contains(string(received), "[MaxDepth]") {
		t.Fatalf("expected [Circular] and [MaxDepth] markers in OTLP payload, got: %s", string(received))
	}
}

type failingReader struct{}

func (failingReader) Read([]byte) (int, error) {
	return 0, errors.New("entropy unavailable")
}

func TestRandReaderFailureFallsBackWithoutPanic(t *testing.T) {
	orig := randReader
	randReader = failingReader{}
	defer func() { randReader = orig }()

	id1 := NewUUIDv7()
	id2 := NewUUIDv7()
	if id1 == "" || id2 == "" || id1 == id2 {
		t.Fatalf("expected distinct non-empty fallback UUIDv7s, got %q and %q", id1, id2)
	}

	client := newOTLPTestClient(t, "http://127.0.0.1:1", nil)
	defer client.Close(context.Background())
	ctx, span := client.StartSpan(context.Background(), "fallback.span")
	if span.TraceID() == "" || span.SpanID() == "" {
		t.Fatalf("expected non-empty fallback trace/span IDs, got %q / %q", span.TraceID(), span.SpanID())
	}
	span.End()
	client.RecordDBQuery(ctx, DBQuery{
		System:    "postgresql",
		Statement: "SELECT 1",
		Duration:  time.Millisecond,
	})
}

func TestOTELSDKDisabledTurnsOffOTLPAndSchemaButNotAnalytics(t *testing.T) {
	t.Setenv("OTEL_SDK_DISABLED", " True ")
	server, count := pathRecorderServer(t)
	client := newOTLPTestClient(t, server.URL, nil)
	defer func() { _ = client.Close(context.Background()) }()
	ctx := context.Background()

	_, span := client.StartSpan(ctx, "work")
	span.End()
	if err := client.RecordDBQuery(ctx, DBQuery{System: "postgresql", Statement: "SELECT 1"}); err != nil {
		t.Fatalf("RecordDBQuery: %v", err)
	}
	if err := client.Log(ctx, "info", "hello", nil); err != nil {
		t.Fatalf("Log: %v", err)
	}
	if _, err := client.PushDbSchemaSnapshot(ctx, dbSchemaSnapshotFixture()); !errors.Is(err, ErrDisabled) {
		t.Fatalf("PushDbSchemaSnapshot error = %v, want ErrDisabled", err)
	}

	// Analytics and flags keep working.
	if err := client.Capture(ctx, Event{Event: "signup", DistinctID: "u1"}); err != nil {
		t.Fatalf("Capture: %v", err)
	}
	if !client.IsFeatureEnabled(ctx, "u1", "", "beta", false) {
		t.Fatal("flags must still be evaluated under OTEL_SDK_DISABLED")
	}
	if err := client.Flush(ctx); err != nil {
		t.Fatalf("Flush: %v", err)
	}

	if count("/otlp/v1/traces") != 0 || count("/otlp/v1/logs") != 0 || count("/api/db/schema-snapshot") != 0 {
		t.Fatalf("OTEL_SDK_DISABLED must stop OTLP/schema requests: traces=%d logs=%d schema=%d",
			count("/otlp/v1/traces"), count("/otlp/v1/logs"), count("/api/db/schema-snapshot"))
	}
	if count("/batch") != 1 || count("/decide") != 1 {
		t.Fatalf("analytics/flags must be unaffected: batch=%d decide=%d", count("/batch"), count("/decide"))
	}
}

func TestServiceNamespaceFromConfigOrOTELResourceAttributes(t *testing.T) {
	cases := []struct {
		name     string
		explicit string
		env      string
		want     string
	}{
		{"explicit wins", "meridian", "service.namespace=other", "meridian"},
		{"from env", "", "deployment.environment=prod, service.namespace = meridian ,team=core", "meridian"},
		{"percent-encoded", "", "service.namespace=api%20core%2Cworkers", "api core,workers"},
		{"last occurrence wins", "", "service.namespace=a,service.namespace=b", "b"},
		{"bad escape kept verbatim", "", "service.namespace=100%zz", "100%zz"},
		{"control characters dropped", "", "service.namespace=bad%0Aline", ""},
		{"malformed entries ignored", "", "=,,service.namespace,=x,service.namespacex=1", ""},
		{"absent", "", "", ""},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Setenv("OTEL_RESOURCE_ATTRIBUTES", tc.env)
			if got := resolveServiceNamespace(tc.explicit); got != tc.want {
				t.Fatalf("resolveServiceNamespace(%q) with env %q = %q, want %q", tc.explicit, tc.env, got, tc.want)
			}
		})
	}
	long := strings.Repeat("é", 200)
	if got := resourceAttributeFromEnv("service.namespace="+long, "service.namespace"); len(got) > maxResourceAttributeValueBytes || !utf8.ValidString(got) {
		t.Fatalf("long value not capped on a rune boundary: %d bytes", len(got))
	}
}

func TestServiceNamespaceIsExportedAsResourceAttribute(t *testing.T) {
	t.Setenv("OTEL_RESOURCE_ATTRIBUTES", "service.namespace=from-env")
	server, requests := otlpRecorderServer(t)
	client := newOTLPTestClient(t, server.URL, func(cfg *Config) { cfg.ServiceNamespace = "meridian" })
	defer func() { _ = client.Close(context.Background()) }()
	_, span := client.StartSpan(context.Background(), "UPDATE devices", WithSpanKind("client"))
	span.End()
	if err := client.Flush(context.Background()); err != nil {
		t.Fatalf("Flush: %v", err)
	}
	resource, _ := firstOfKind(t, decodeJSONMap(t, receiveOTLPRequest(t, requests).body), "resourceSpans", "scopeSpans", "spans")
	if got := otlpAttrsToMap(t, resource)["service.namespace"]; got != "meridian" {
		t.Fatalf("service.namespace = %v, want meridian", got)
	}

	// Without an explicit value the environment variable is used.
	server2, requests2 := otlpRecorderServer(t)
	client2 := newOTLPTestClient(t, server2.URL, nil)
	defer func() { _ = client2.Close(context.Background()) }()
	_, span2 := client2.StartSpan(context.Background(), "SELECT 1", WithSpanKind("client"))
	span2.End()
	if err := client2.Flush(context.Background()); err != nil {
		t.Fatalf("Flush: %v", err)
	}
	resource2, _ := firstOfKind(t, decodeJSONMap(t, receiveOTLPRequest(t, requests2).body), "resourceSpans", "scopeSpans", "spans")
	if got := otlpAttrsToMap(t, resource2)["service.namespace"]; got != "from-env" {
		t.Fatalf("service.namespace = %v, want from-env", got)
	}
}
