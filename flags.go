package zenith

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"strings"
	"time"
)

const (
	maxDecideResponseBytes = 1 << 20
	maxFlagCacheEntries    = 10_000
	flagFailureBackoff     = 5 * time.Second
)

type featureFlagCacheEntry struct {
	flags     map[string]any
	fetchedAt time.Time
}

func featureFlagCacheKey(distinctID, orgID string) string {
	return distinctID + "\x00" + orgID
}

// EvaluateFlags evaluates all feature flags for a distinct/org pair through
// POST /decide. Successful responses are cached per identity for FlagCacheTTL.
// When a refresh fails and an expired cached response exists, the stale flags
// are returned together with the refresh error.
//
// When the client is disabled or has no APIKey (server-only mode),
// EvaluateFlags returns an empty map and a nil error without calling /decide.
func (c *Client) EvaluateFlags(ctx context.Context, distinctID, orgID string) (map[string]any, error) {
	if !c.analyticsEnabled() {
		return map[string]any{}, nil
	}
	if ctx == nil {
		ctx = context.Background()
	}
	distinctID = strings.TrimSpace(distinctID)
	orgID = strings.TrimSpace(orgID)
	if distinctID == "" || len(distinctID) > maxIdentifierBytes {
		return nil, fmt.Errorf("zenith: distinct_id must be a non-empty string up to %d bytes", maxIdentifierBytes)
	}
	if len(orgID) > maxIdentifierBytes {
		return nil, fmt.Errorf("zenith: org_id must be at most %d bytes", maxIdentifierBytes)
	}

	cacheKey := featureFlagCacheKey(distinctID, orgID)
	fresh, hasFresh, stale, hasStale := c.readFeatureFlagCache(cacheKey)
	if hasFresh {
		return fresh, nil
	}

	flags, err := c.fetchFeatureFlags(ctx, distinctID, orgID)
	if err != nil {
		c.recordFlagFailure(cacheKey)
		if hasStale {
			return stale, err
		}
		return nil, err
	}

	c.writeFeatureFlagCache(cacheKey, flags)
	return cloneMap(flags), nil
}

// evaluateFlagsFailSafe returns fresh or stale cached flags immediately without
// blocking the caller on expired entries (triggering a single-flight background
// refresh instead, respecting failure backoff). Only a completely cold cache
// performs a bounded foreground fetch.
func (c *Client) evaluateFlagsFailSafe(ctx context.Context, distinctID, orgID string) map[string]any {
	if !c.analyticsEnabled() {
		return nil
	}
	if ctx == nil {
		ctx = context.Background()
	}
	distinctID = strings.TrimSpace(distinctID)
	orgID = strings.TrimSpace(orgID)
	if distinctID == "" || len(distinctID) > maxIdentifierBytes || len(orgID) > maxIdentifierBytes {
		return nil
	}

	cacheKey := featureFlagCacheKey(distinctID, orgID)
	fresh, hasFresh, stale, hasStale := c.readFeatureFlagCache(cacheKey)
	if hasFresh {
		return fresh
	}
	if hasStale {
		c.triggerBackgroundFlagRefresh(cacheKey, distinctID, orgID)
		return stale
	}
	if c.isInFailureBackoff(cacheKey) {
		return nil
	}

	flags, err := c.fetchFeatureFlags(ctx, distinctID, orgID)
	if err != nil {
		c.recordFlagFailure(cacheKey)
		return nil
	}
	c.writeFeatureFlagCache(cacheKey, flags)
	return cloneMap(flags)
}

// IsFeatureEnabled is a fail-safe boolean feature flag helper. Refresh and
// evaluation failures never propagate: a stale cached value is returned
// immediately (with background refresh), then defaultValue. A disabled or
// server-only (no APIKey) client always returns defaultValue.
func (c *Client) IsFeatureEnabled(ctx context.Context, distinctID, orgID, flagKey string, defaultValue bool) (result bool) {
	result = defaultValue
	defer func() {
		if recover() != nil {
			result = defaultValue
		}
	}()

	flags := c.evaluateFlagsFailSafe(ctx, distinctID, orgID)
	if flags == nil {
		return defaultValue
	}
	value, ok := flags[strings.TrimSpace(flagKey)]
	if !ok {
		return defaultValue
	}
	switch typed := value.(type) {
	case bool:
		return typed
	case string:
		return typed != ""
	default:
		return defaultValue
	}
}

// GetFeatureFlag is a fail-safe feature flag helper returning boolean flag
// values or multivariate variant keys. Refresh and evaluation failures never
// propagate: a stale cached value is returned immediately (with background
// refresh), then defaultValue. A disabled or server-only (no APIKey) client
// always returns defaultValue.
func (c *Client) GetFeatureFlag(ctx context.Context, distinctID, orgID, flagKey string, defaultValue any) (result any) {
	result = defaultValue
	defer func() {
		if recover() != nil {
			result = defaultValue
		}
	}()

	flags := c.evaluateFlagsFailSafe(ctx, distinctID, orgID)
	if flags == nil {
		return defaultValue
	}
	if value, ok := flags[strings.TrimSpace(flagKey)]; ok {
		return value
	}
	return defaultValue
}

func (c *Client) isInFailureBackoff(key string) bool {
	c.flagCacheMu.RLock()
	until, ok := c.flagFailureUntil[key]
	c.flagCacheMu.RUnlock()
	return ok && time.Now().Before(until)
}

func (c *Client) recordFlagFailure(key string) {
	c.flagCacheMu.Lock()
	if len(c.flagFailureUntil) >= maxFlagCacheEntries {
		clear(c.flagFailureUntil)
	}
	c.flagFailureUntil[key] = time.Now().Add(flagFailureBackoff)
	c.flagCacheMu.Unlock()
}

func (c *Client) triggerBackgroundFlagRefresh(cacheKey, distinctID, orgID string) {
	c.flagCacheMu.Lock()
	if until, ok := c.flagFailureUntil[cacheKey]; ok && time.Now().Before(until) {
		c.flagCacheMu.Unlock()
		return
	}
	if _, active := c.flagRefreshInFlight[cacheKey]; active {
		c.flagCacheMu.Unlock()
		return
	}
	c.flagRefreshInFlight[cacheKey] = struct{}{}
	c.flagCacheMu.Unlock()

	go func() {
		defer func() {
			c.flagCacheMu.Lock()
			delete(c.flagRefreshInFlight, cacheKey)
			c.flagCacheMu.Unlock()
		}()
		flags, err := c.fetchFeatureFlags(c.workerCtx, distinctID, orgID)
		if err != nil {
			c.recordFlagFailure(cacheKey)
			return
		}
		c.writeFeatureFlagCache(cacheKey, flags)
	}()
}

func (c *Client) readFeatureFlagCache(key string) (fresh map[string]any, hasFresh bool, stale map[string]any, hasStale bool) {
	c.flagCacheMu.RLock()
	entry, ok := c.flagCache[key]
	c.flagCacheMu.RUnlock()
	if !ok {
		return nil, false, nil, false
	}

	cloned := cloneMap(entry.flags)
	if time.Since(entry.fetchedAt) < c.flagCacheTTL {
		return cloned, true, cloned, true
	}
	return nil, false, cloned, true
}

func (c *Client) writeFeatureFlagCache(key string, flags map[string]any) {
	c.flagCacheMu.Lock()
	if _, exists := c.flagCache[key]; !exists && len(c.flagCache) >= maxFlagCacheEntries {
		var oldestKey string
		var oldestTime time.Time
		for k, v := range c.flagCache {
			if oldestKey == "" || v.fetchedAt.Before(oldestTime) {
				oldestKey = k
				oldestTime = v.fetchedAt
			}
		}
		if oldestKey != "" {
			delete(c.flagCache, oldestKey)
		}
	}
	c.flagCache[key] = featureFlagCacheEntry{
		flags:     cloneMap(flags),
		fetchedAt: time.Now(),
	}
	delete(c.flagFailureUntil, key)
	c.flagCacheMu.Unlock()
}

func (c *Client) fetchFeatureFlags(ctx context.Context, distinctID, orgID string) (map[string]any, error) {
	requestCtx, cancel := context.WithTimeout(ctx, c.flagTimeout)
	defer cancel()

	payload, err := json.Marshal(struct {
		DistinctID   string `json:"distinct_id"`
		OrgID        string `json:"org_id,omitempty"`
		SendExposure bool   `json:"send_exposure"`
	}{
		DistinctID:   distinctID,
		OrgID:        orgID,
		SendExposure: false,
	})
	if err != nil {
		return nil, fmt.Errorf("zenith: encode decide request: %w", err)
	}

	req, err := http.NewRequestWithContext(requestCtx, http.MethodPost, c.decideEndpoint, bytes.NewReader(payload))
	if err != nil {
		return nil, fmt.Errorf("zenith: create decide request: %w", err)
	}
	req.Header.Set("Authorization", "Bearer "+c.apiKey)
	req.Header.Set("X-Zenith-Key", c.apiKey)
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Accept", "application/json")

	resp, err := c.httpClient.Do(req)
	if err != nil {
		if requestCtx.Err() != nil {
			return nil, fmt.Errorf("zenith: decide request canceled or timed out: %w", requestCtx.Err())
		}
		return nil, fmt.Errorf("zenith: decide request network error: %w", err)
	}
	defer func() {
		_ = resp.Body.Close()
	}()

	body, err := io.ReadAll(io.LimitReader(resp.Body, maxDecideResponseBytes+1))
	if err != nil {
		return nil, fmt.Errorf("zenith: read decide response: %w", err)
	}
	if len(body) > maxDecideResponseBytes {
		return nil, fmt.Errorf("zenith: decide response exceeds %d bytes", maxDecideResponseBytes)
	}
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		message := strings.TrimSpace(string(body))
		if len(message) > 512 {
			message = message[:512]
		}
		return nil, fmt.Errorf("zenith: decide request returned HTTP %d: %s", resp.StatusCode, message)
	}

	var decoded struct {
		Flags map[string]any `json:"flags"`
	}
	if err := json.Unmarshal(body, &decoded); err != nil {
		return nil, fmt.Errorf("zenith: decode decide response: %w", err)
	}
	if decoded.Flags == nil {
		return nil, fmt.Errorf("zenith: decide response missing flags object")
	}
	return cloneMap(decoded.Flags), nil
}
