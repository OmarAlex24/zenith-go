package zenith

import (
	"context"
	"encoding/hex"
	"fmt"
	"net/http"
	"strings"
)

type traceIDContextKey struct{}

// ContextWithTraceID returns a context carrying a W3C trace ID.
func ContextWithTraceID(ctx context.Context, traceID string) context.Context {
	return context.WithValue(ctx, traceIDContextKey{}, traceID)
}

// TraceIDFromContext returns the W3C trace ID stored by ContextWithTraceID or
// TraceMiddleware, or an empty string when none is present.
func TraceIDFromContext(ctx context.Context) string {
	if ctx == nil {
		return ""
	}
	traceID, _ := ctx.Value(traceIDContextKey{}).(string)
	return traceID
}

// ParseTraceparent parses a W3C traceparent header in the standard version-00
// form: 00-<32 lowercase hex trace ID>-<16 lowercase hex span ID>-<flags>.
func ParseTraceparent(header string) (traceID string, ok bool) {
	parts := strings.Split(header, "-")
	if len(parts) != 4 || parts[0] != "00" {
		return "", false
	}
	if !validLowerHex(parts[1], 32) || allZeroHex(parts[1]) {
		return "", false
	}
	if !validLowerHex(parts[2], 16) || allZeroHex(parts[2]) {
		return "", false
	}
	if !validLowerHex(parts[3], 2) {
		return "", false
	}
	return parts[1], true
}

// TraceMiddleware extracts the trace ID from an incoming W3C traceparent
// header. If the header is absent or invalid, it generates a fresh valid trace
// ID. The trace ID is available to downstream handlers through
// TraceIDFromContext and is automatically attached by Capture.
func TraceMiddleware(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		traceID, ok := ParseTraceparent(r.Header.Get("traceparent"))
		if !ok {
			traceID = NewTraceID()
		}
		next.ServeHTTP(w, r.WithContext(ContextWithTraceID(r.Context(), traceID)))
	})
}

func parseTraceparentIDs(header string) (traceID, spanID string, ok bool) {
	parts := strings.Split(header, "-")
	if len(parts) != 4 || parts[0] != "00" {
		return "", "", false
	}
	if !validLowerHex(parts[1], 32) || allZeroHex(parts[1]) {
		return "", "", false
	}
	if !validLowerHex(parts[2], 16) || allZeroHex(parts[2]) {
		return "", "", false
	}
	if !validLowerHex(parts[3], 2) {
		return "", "", false
	}
	return parts[1], parts[2], true
}

type statusCaptureResponseWriter struct {
	http.ResponseWriter
	status      int
	wroteHeader bool
}

func (w *statusCaptureResponseWriter) WriteHeader(status int) {
	if w.wroteHeader {
		return
	}
	w.wroteHeader = true
	w.status = status
	w.ResponseWriter.WriteHeader(status)
}

func (w *statusCaptureResponseWriter) Write(body []byte) (int, error) {
	if !w.wroteHeader {
		w.WriteHeader(http.StatusOK)
	}
	return w.ResponseWriter.Write(body)
}

func (w *statusCaptureResponseWriter) statusCode() int {
	if !w.wroteHeader {
		return http.StatusOK
	}
	return w.status
}

type flushingStatusCaptureResponseWriter struct {
	*statusCaptureResponseWriter
}

func (w *flushingStatusCaptureResponseWriter) Flush() {
	if !w.wroteHeader {
		w.WriteHeader(http.StatusOK)
	}
	if flusher, ok := w.ResponseWriter.(http.Flusher); ok {
		flusher.Flush()
	}
}

// TraceMiddlewareWithClient returns middleware that continues or creates a W3C
// trace, propagates trace/span IDs through the request context, echoes the
// trace ID in X-Zenith-Trace-Id, and exports a server HTTP span through client.
// The existing TraceMiddleware remains available for trace propagation without
// OTLP export.
func TraceMiddlewareWithClient(client *Client) func(http.Handler) http.Handler {
	return func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			traceID, incomingSpanID, ok := parseTraceparentIDs(r.Header.Get("traceparent"))
			if !ok {
				traceID = NewTraceID()
				incomingSpanID = ""
			}
			w.Header().Set("X-Zenith-Trace-Id", traceID)

			ctx := ContextWithTraceID(r.Context(), traceID)
			if incomingSpanID != "" {
				ctx = ContextWithSpanID(ctx, incomingSpanID)
			}

			method := strings.ToUpper(strings.TrimSpace(r.Method))
			if method == "" {
				method = http.MethodGet
			}
			path := r.URL.Path
			if path == "" {
				path = "/"
			}
			spanName := method + " " + path

			var span *Span
			if client != nil {
				ctx, span = client.StartSpan(ctx, spanName, WithSpanKind("server"))
				span.SetHTTP(method, path, 0)
			} else {
				ctx = ContextWithSpanID(ctx, NewSpanID())
			}

			recorder := &statusCaptureResponseWriter{ResponseWriter: w, status: http.StatusOK}
			var responseWriter http.ResponseWriter = recorder
			if _, supportsFlush := w.(http.Flusher); supportsFlush {
				responseWriter = &flushingStatusCaptureResponseWriter{statusCaptureResponseWriter: recorder}
			}

			defer func() {
				panicValue := recover()
				status := recorder.statusCode()
				if panicValue != nil && !recorder.wroteHeader {
					status = http.StatusInternalServerError
				}
				if span != nil {
					span.SetHTTP(method, path, status)
					if panicValue != nil {
						span.markError(fmt.Sprintf("panic: %v", panicValue))
					}
					span.End()
				}
				if panicValue != nil {
					panic(panicValue)
				}
			}()

			next.ServeHTTP(responseWriter, r.WithContext(ctx))
		})
	}
}

// NewTraceID generates a random, non-zero W3C trace ID as 32 lowercase hex
// characters.
func NewTraceID() string {
	var random [16]byte
	for {
		mustReadRandom(random[:])
		if !allZeroBytes(random[:]) {
			return hex.EncodeToString(random[:])
		}
	}
}

func validLowerHex(s string, length int) bool {
	if len(s) != length {
		return false
	}
	for _, c := range s {
		if (c < '0' || c > '9') && (c < 'a' || c > 'f') {
			return false
		}
	}
	return true
}

func allZeroHex(s string) bool {
	for _, c := range s {
		if c != '0' {
			return false
		}
	}
	return true
}

func allZeroBytes(b []byte) bool {
	for _, v := range b {
		if v != 0 {
			return false
		}
	}
	return true
}
