package rest

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"math"
	"math/rand"
	"net/http"
	"time"
)

// RetryableFunc decides whether a failed attempt should be retried.
// It receives the transport error (nil if the request succeeded at the HTTP
// level) and the HTTP response (nil on transport error).
// Return true to retry, false to stop immediately.
type RetryableFunc func(err error, resp *Response) bool

// DefaultRetryable retries on any transport error and on HTTP 5xx responses.
// This is the behaviour used when no WithRetryIf option is provided.
func DefaultRetryable(err error, resp *Response) bool {
	if err != nil {
		return true
	}
	return resp != nil && resp.StatusCode >= 500
}

// RetryConfig holds retry behaviour settings.
type RetryConfig struct {
	MaxAttempts int
	BaseDelay   time.Duration
	MaxDelay    time.Duration
	// JitterFraction is the fraction of the computed delay to add as random jitter.
	// 0 = no jitter, 1.0 = up to 100% of delay added as jitter.
	JitterFraction float64
	// IsRetryable overrides the default retry decision logic.
	// Defaults to DefaultRetryable when nil.
	IsRetryable RetryableFunc
}

// options holds all optional configuration for the Client.
type options struct {
	httpClient     *http.Client
	retry          *RetryConfig
	circuitBreaker *CircuitBreaker
	headers        map[string]string
	baseURL        string
}

// Option is a functional option for the Client.
type Option func(*options)

// WithHTTPClient replaces the default http.Client.
func WithHTTPClient(c *http.Client) Option {
	return func(o *options) {
		o.httpClient = c
	}
}

// WithBaseURL sets a base URL prepended to every request path.
func WithBaseURL(url string) Option {
	return func(o *options) {
		o.baseURL = url
	}
}

// WithHeader adds a default header sent on every request.
func WithHeader(key, value string) Option {
	return func(o *options) {
		if o.headers == nil {
			o.headers = make(map[string]string)
		}
		o.headers[key] = value
	}
}

// WithRetry enables retry logic with jitter back-off.
//
//	maxAttempts  – total attempts including the first one
//	baseDelay    – initial back-off delay
//	maxDelay     – cap on computed delay
//	jitter       – fraction of jitter (0 = none, 0.5 = ±50 %)
func WithRetry(maxAttempts int, baseDelay, maxDelay time.Duration, jitter float64) Option {
	return func(o *options) {
		o.retry = &RetryConfig{
			MaxAttempts:    maxAttempts,
			BaseDelay:      baseDelay,
			MaxDelay:       maxDelay,
			JitterFraction: jitter,
		}
	}
}

// WithRetryIf sets a custom function that decides whether an attempt should be
// retried. It is called after every failed attempt (transport error or any HTTP
// response). When not set, DefaultRetryable is used.
//
// Example – retry only on 429 and 503:
//
//	WithRetryIf(func(err error, resp *restclient.Response) bool {
//	    if err != nil { return true }
//	    return resp.StatusCode == 429 || resp.StatusCode == 503
//	})
func WithRetryIf(fn RetryableFunc) Option {
	return func(o *options) {
		if o.retry == nil {
			o.retry = &RetryConfig{MaxAttempts: 1}
		}
		o.retry.IsRetryable = fn
	}
}

// WithCircuitBreaker enables a circuit breaker.
//
//	maxFailures   – consecutive failures before the circuit opens
//	resetTimeout  – how long to wait before allowing a probe request
func WithCircuitBreaker(maxFailures int, resetTimeout time.Duration) Option {
	return func(o *options) {
		o.circuitBreaker = newCircuitBreaker(maxFailures, resetTimeout)
	}
}

// Client is a configurable REST client.
type Client struct {
	opts options
}

// New creates a new Client with the provided options.
func New(opts ...Option) *Client {
	o := options{
		httpClient: &http.Client{Timeout: 30 * time.Second},
	}
	for _, opt := range opts {
		opt(&o)
	}
	return &Client{opts: o}
}

// Response wraps an HTTP response with a decoded body helper.
type Response struct {
	StatusCode int
	Headers    http.Header
	Body       []byte
}

// Decode unmarshals the response body into v.
func (r *Response) Decode(v any) error {
	return json.Unmarshal(r.Body, v)
}

// Do executes an HTTP request, applying retry and circuit breaker logic.
func (c *Client) Do(ctx context.Context, method, path string, body any, reqHeaders map[string]string) (*Response, error) {
	url := c.opts.baseURL + path

	maxAttempts := 1
	if c.opts.retry != nil {
		maxAttempts = c.opts.retry.MaxAttempts
	}

	retryable := DefaultRetryable
	if c.opts.retry != nil && c.opts.retry.IsRetryable != nil {
		retryable = c.opts.retry.IsRetryable
	}

	var lastErr error
	for attempt := 0; attempt < maxAttempts; attempt++ {
		if attempt > 0 {
			delay := c.backoff(attempt)
			select {
			case <-ctx.Done():
				return nil, ctx.Err()
			case <-time.After(delay):
			}
		}

		if cb := c.opts.circuitBreaker; cb != nil {
			if !cb.allow() {
				return nil, fmt.Errorf("circuit breaker open: too many failures")
			}
		}

		resp, err := c.doOnce(ctx, method, url, body, reqHeaders)
		if !retryable(err, resp) {
			// Not retryable: record circuit state and return immediately.
			if err != nil {
				if cb := c.opts.circuitBreaker; cb != nil {
					cb.onFailure()
				}
				return nil, err
			}
			if cb := c.opts.circuitBreaker; cb != nil {
				cb.onSuccess()
			}
			return resp, nil
		}

		// Retryable failure — record the error, update circuit, and loop.
		if err != nil {
			lastErr = err
		} else {
			lastErr = fmt.Errorf("server error: status %d", resp.StatusCode)
		}
		if cb := c.opts.circuitBreaker; cb != nil {
			cb.onFailure()
		}
	}

	return nil, fmt.Errorf("all %d attempts failed: %w", maxAttempts, lastErr)
}

func (c *Client) doOnce(ctx context.Context, method, url string, body any, extraHeaders map[string]string) (*Response, error) {
	var bodyReader io.Reader
	if body != nil {
		b, err := json.Marshal(body)
		if err != nil {
			return nil, fmt.Errorf("marshal request body: %w", err)
		}
		bodyReader = bytes.NewReader(b)
	}

	req, err := http.NewRequestWithContext(ctx, method, url, bodyReader)
	if err != nil {
		return nil, fmt.Errorf("create request: %w", err)
	}

	if body != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	req.Header.Set("Accept", "application/json")

	for k, v := range c.opts.headers {
		req.Header.Set(k, v)
	}
	for k, v := range extraHeaders {
		req.Header.Set(k, v)
	}

	httpResp, err := c.opts.httpClient.Do(req)
	if err != nil {
		return nil, err
	}
	defer httpResp.Body.Close()

	respBody, err := io.ReadAll(httpResp.Body)
	if err != nil {
		return nil, fmt.Errorf("read response body: %w", err)
	}

	return &Response{
		StatusCode: httpResp.StatusCode,
		Headers:    httpResp.Header,
		Body:       respBody,
	}, nil
}

// backoff computes a jittered exponential back-off for the given attempt.
func (c *Client) backoff(attempt int) time.Duration {
	r := c.opts.retry
	exp := math.Pow(2, float64(attempt-1))
	delay := time.Duration(float64(r.BaseDelay) * exp)
	if delay > r.MaxDelay {
		delay = r.MaxDelay
	}
	if r.JitterFraction > 0 {
		jitter := time.Duration(float64(delay) * r.JitterFraction * rand.Float64())
		delay += jitter
	}
	return delay
}

// Convenience methods

func (c *Client) Get(ctx context.Context, path string, headers map[string]string) (*Response, error) {
	return c.Do(ctx, http.MethodGet, path, nil, headers)
}

func (c *Client) Post(ctx context.Context, path string, body any, headers map[string]string) (*Response, error) {
	return c.Do(ctx, http.MethodPost, path, body, headers)
}

func (c *Client) Put(ctx context.Context, path string, body any, headers map[string]string) (*Response, error) {
	return c.Do(ctx, http.MethodPut, path, body, headers)
}

func (c *Client) Patch(ctx context.Context, path string, body any, headers map[string]string) (*Response, error) {
	return c.Do(ctx, http.MethodPatch, path, body, headers)
}

func (c *Client) Delete(ctx context.Context, path string, headers map[string]string) (*Response, error) {
	return c.Do(ctx, http.MethodDelete, path, nil, headers)
}
