package zenith

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

type decideRequest struct {
	authorization string
	zenithKey     string
	contentType   string
	body          []byte
}

func newFlagTestClient(t *testing.T, host string, mutator func(*Config)) *Client {
	t.Helper()
	cfg := Config{
		Host:          host,
		APIKey:        "zn_ing_test",
		FlushInterval: time.Hour,
		FlagCacheTTL:  time.Minute,
		FlagTimeout:   time.Second,
	}
	if mutator != nil {
		mutator(&cfg)
	}
	client, err := NewClient(cfg)
	if err != nil {
		t.Fatalf("NewClient: %v", err)
	}
	return client
}

func TestEvaluateFlagsPostsDecideContract(t *testing.T) {
	requests := make(chan decideRequest, 1)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/decide" {
			http.NotFound(w, r)
			return
		}
		body, err := io.ReadAll(r.Body)
		if err != nil {
			http.Error(w, err.Error(), http.StatusInternalServerError)
			return
		}
		requests <- decideRequest{
			authorization: r.Header.Get("Authorization"),
			zenithKey:     r.Header.Get("X-Zenith-Key"),
			contentType:   r.Header.Get("Content-Type"),
			body:          body,
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"status":"ok","flags":{"new_checkout":true,"checkout_copy":"treatment","disabled":false}}`))
	}))
	defer server.Close()

	client := newFlagTestClient(t, server.URL, nil)
	defer func() { _ = client.Close(context.Background()) }()

	flags, err := client.EvaluateFlags(context.Background(), "  user_1  ", "  org_1  ")
	if err != nil {
		t.Fatalf("EvaluateFlags: %v", err)
	}
	if flags["new_checkout"] != true || flags["checkout_copy"] != "treatment" || flags["disabled"] != false {
		t.Fatalf("unexpected flags: %#v", flags)
	}

	var req decideRequest
	select {
	case req = <-requests:
	case <-time.After(time.Second):
		t.Fatal("timed out waiting for decide request")
	}
	if req.authorization != "Bearer zn_ing_test" {
		t.Fatalf("Authorization = %q", req.authorization)
	}
	if req.zenithKey != "zn_ing_test" {
		t.Fatalf("X-Zenith-Key = %q", req.zenithKey)
	}
	if req.contentType != "application/json" {
		t.Fatalf("Content-Type = %q", req.contentType)
	}
	var body map[string]any
	if err := json.Unmarshal(req.body, &body); err != nil {
		t.Fatalf("decode decide request: %v", err)
	}
	if body["distinct_id"] != "user_1" || body["org_id"] != "org_1" || body["send_exposure"] != false {
		t.Fatalf("unexpected decide body: %#v", body)
	}
	if _, exists := body["api_key"]; exists {
		t.Fatalf("api_key must not be duplicated in body: %#v", body)
	}
}

func TestEvaluateFlagsTTLCacheIsolationAndDefensiveCopies(t *testing.T) {
	var calls atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"flags":{"cached_flag":true}}`))
	}))
	defer server.Close()

	client := newFlagTestClient(t, server.URL, func(cfg *Config) {
		cfg.FlagCacheTTL = 35 * time.Millisecond
	})
	defer func() { _ = client.Close(context.Background()) }()

	first, err := client.EvaluateFlags(context.Background(), "user", "org")
	if err != nil {
		t.Fatalf("first EvaluateFlags: %v", err)
	}
	first["cached_flag"] = false
	first["caller_mutation"] = true

	second, err := client.EvaluateFlags(context.Background(), "user", "org")
	if err != nil {
		t.Fatalf("second EvaluateFlags: %v", err)
	}
	if second["cached_flag"] != true {
		t.Fatalf("caller mutation polluted cache: %#v", second)
	}
	if _, exists := second["caller_mutation"]; exists {
		t.Fatalf("caller-added key polluted cache: %#v", second)
	}
	if got := calls.Load(); got != 1 {
		t.Fatalf("fresh cache should avoid a second request, calls = %d", got)
	}

	if _, err := client.EvaluateFlags(context.Background(), "user", "other_org"); err != nil {
		t.Fatalf("other org EvaluateFlags: %v", err)
	}
	if got := calls.Load(); got != 2 {
		t.Fatalf("cache key must include org, calls = %d", got)
	}

	time.Sleep(60 * time.Millisecond)
	if _, err := client.EvaluateFlags(context.Background(), "user", "org"); err != nil {
		t.Fatalf("expired EvaluateFlags: %v", err)
	}
	if got := calls.Load(); got != 3 {
		t.Fatalf("expired cache should refresh, calls = %d", got)
	}
}

func TestFailSafeHelpersUseStaleCacheAfterRefreshFailure(t *testing.T) {
	var fail atomic.Bool
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if fail.Load() {
			http.Error(w, "decide unavailable", http.StatusInternalServerError)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"flags":{"enabled_flag":true,"copy_flag":"treatment","disabled_flag":false}}`))
	}))
	defer server.Close()

	client := newFlagTestClient(t, server.URL, func(cfg *Config) {
		cfg.FlagCacheTTL = 20 * time.Millisecond
	})
	defer func() { _ = client.Close(context.Background()) }()

	if got := client.IsFeatureEnabled(context.Background(), "user", "org", "enabled_flag", false); got != true {
		t.Fatalf("initial IsFeatureEnabled = %v, want true", got)
	}
	time.Sleep(40 * time.Millisecond)
	fail.Store(true)

	stale, err := client.EvaluateFlags(context.Background(), "user", "org")
	if err == nil {
		t.Fatal("EvaluateFlags should return the refresh error")
	}
	if stale["enabled_flag"] != true || stale["copy_flag"] != "treatment" {
		t.Fatalf("EvaluateFlags should return stale flags with the error: %#v", stale)
	}
	if got := client.IsFeatureEnabled(context.Background(), "user", "org", "enabled_flag", false); got != true {
		t.Fatalf("stale IsFeatureEnabled = %v, want true", got)
	}
	if got := client.GetFeatureFlag(context.Background(), "user", "org", "copy_flag", "control"); got != "treatment" {
		t.Fatalf("stale GetFeatureFlag = %v, want treatment", got)
	}
	if got := client.IsFeatureEnabled(context.Background(), "user", "org", "disabled_flag", true); got != false {
		t.Fatalf("stale false flag must override true default: %v", got)
	}
}

func TestFailSafeHelpersUseDefaultsWithoutUsableCache(t *testing.T) {
	var malformed atomic.Bool
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if malformed.Load() {
			_, _ = w.Write([]byte(`not json`))
			return
		}
		http.Error(w, "decide unavailable", http.StatusInternalServerError)
	}))
	defer server.Close()

	client := newFlagTestClient(t, server.URL, nil)
	defer func() { _ = client.Close(context.Background()) }()

	if got := client.IsFeatureEnabled(context.Background(), "user", "org", "missing", true); got != true {
		t.Fatalf("HTTP failure default = %v, want true", got)
	}
	if got := client.GetFeatureFlag(context.Background(), "user", "org", "missing", "fallback"); got != "fallback" {
		t.Fatalf("HTTP failure GetFeatureFlag = %v, want fallback", got)
	}
	if _, err := client.EvaluateFlags(context.Background(), "user", "org"); err == nil {
		t.Fatal("EvaluateFlags should expose HTTP failure when no cache exists")
	}

	malformed.Store(true)
	if got := client.IsFeatureEnabled(context.Background(), "user2", "org", "missing", false); got != false {
		t.Fatalf("malformed response default = %v, want false", got)
	}
}

func TestFeatureFlagRefreshRespectsFlagTimeout(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusOK)
		if flusher, ok := w.(http.Flusher); ok {
			flusher.Flush()
		}
		select {
		case <-r.Context().Done():
		case <-time.After(500 * time.Millisecond):
		}
		_, _ = w.Write([]byte(`{"flags":{"slow_flag":true}}`))
	}))
	defer server.Close()

	client := newFlagTestClient(t, server.URL, func(cfg *Config) {
		cfg.FlagTimeout = 25 * time.Millisecond
	})
	defer func() { _ = client.Close(context.Background()) }()

	started := time.Now()
	got := client.IsFeatureEnabled(context.Background(), "user", "org", "slow_flag", true)
	elapsed := time.Since(started)
	if got != true {
		t.Fatalf("timeout fallback = %v, want true", got)
	}
	if elapsed > 200*time.Millisecond {
		t.Fatalf("feature flag refresh exceeded timeout budget: %s", elapsed)
	}
}

func TestFeatureFlagHelpersTreatStringVariantsAsEnabled(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"flags":{"copy_flag":"treatment"}}`))
	}))
	defer server.Close()

	client := newFlagTestClient(t, server.URL, nil)
	defer func() { _ = client.Close(context.Background()) }()

	if got := client.IsFeatureEnabled(context.Background(), "user", "org", "copy_flag", false); got != true {
		t.Fatalf("string variant IsFeatureEnabled = %v, want true", got)
	}
	if got := client.GetFeatureFlag(context.Background(), "user", "org", "copy_flag", "control"); got != "treatment" {
		t.Fatalf("GetFeatureFlag = %v, want treatment", got)
	}
}

func TestFeatureFlagEvaluationValidation(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"flags":{}}`))
	}))
	defer server.Close()
	client := newFlagTestClient(t, server.URL, nil)
	defer func() { _ = client.Close(context.Background()) }()

	if _, err := client.EvaluateFlags(context.Background(), " ", "org"); err == nil {
		t.Fatal("empty distinct ID should fail validation")
	}
	if _, err := client.EvaluateFlags(context.Background(), "user", strings.Repeat("x", maxIdentifierBytes+1)); err == nil {
		t.Fatal("overlong org ID should fail validation")
	}
	if got := client.IsFeatureEnabled(context.Background(), " ", "org", "flag", true); got != true {
		t.Fatalf("invalid identity must fail safe to default: %v", got)
	}
}

func TestFeatureFlagConfigValidation(t *testing.T) {
	if _, err := NewClient(Config{Host: "http://example.com", APIKey: "key", FlagCacheTTL: -time.Second}); err == nil {
		t.Fatal("negative FlagCacheTTL should fail validation")
	}
	if _, err := NewClient(Config{Host: "http://example.com", APIKey: "key", FlagTimeout: -time.Second}); err == nil {
		t.Fatal("negative FlagTimeout should fail validation")
	}
}

func TestConcurrentFeatureFlagEvaluationIsRaceSafe(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"flags":{"shared_flag":true,"copy_flag":"variant"}}`))
	}))
	defer server.Close()

	client := newFlagTestClient(t, server.URL, nil)
	defer func() { _ = client.Close(context.Background()) }()

	const workers = 32
	var wg sync.WaitGroup
	errs := make(chan error, workers*2)
	for i := 0; i < workers; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			distinct := "user"
			if i%2 == 1 {
				distinct = "other_user"
			}
			if _, err := client.EvaluateFlags(context.Background(), distinct, "org"); err != nil {
				errs <- err
			}
			if !client.IsFeatureEnabled(context.Background(), distinct, "org", "shared_flag", false) {
				errs <- errString("shared_flag did not evaluate true")
			}
			if got := client.GetFeatureFlag(context.Background(), distinct, "org", "copy_flag", "control"); got != "variant" {
				errs <- errString("copy_flag did not evaluate variant")
			}
		}(i)
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		if err != nil {
			t.Fatalf("concurrent evaluation: %v", err)
		}
	}
}

type errString string

func (e errString) Error() string { return string(e) }
