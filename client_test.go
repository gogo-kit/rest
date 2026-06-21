package rest

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"
)

// ---------------------------------------------------------------------------
// Helpers
// ---------------------------------------------------------------------------

func newTestServer(handler http.HandlerFunc) *httptest.Server {
	return httptest.NewServer(handler)
}

// ---------------------------------------------------------------------------
// Basic GET
// ---------------------------------------------------------------------------

func TestGet(t *testing.T) {
	srv := newTestServer(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet {
			t.Errorf("expected GET, got %s", r.Method)
		}
		w.Header().Set("Content-Type", "application/json")
		json.NewEncoder(w).Encode(map[string]string{"hello": "world"})
	})
	defer srv.Close()

	client := New(WithBaseURL(srv.URL))
	resp, err := client.Get(context.Background(), "/test", nil)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("expected 200, got %d", resp.StatusCode)
	}

	var body map[string]string
	if err := resp.Decode(&body); err != nil {
		t.Fatalf("decode: %v", err)
	}
	if body["hello"] != "world" {
		t.Fatalf("unexpected body: %v", body)
	}
}

// ---------------------------------------------------------------------------
// Custom HTTP client
// ---------------------------------------------------------------------------

func TestWithHTTPClient(t *testing.T) {
	srv := newTestServer(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
	})
	defer srv.Close()

	custom := &http.Client{Timeout: 5 * time.Second}
	client := New(WithBaseURL(srv.URL), WithHTTPClient(custom))

	resp, err := client.Get(context.Background(), "/", nil)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("expected 200, got %d", resp.StatusCode)
	}
}

// ---------------------------------------------------------------------------
// Default headers
// ---------------------------------------------------------------------------

func TestWithHeader(t *testing.T) {
	srv := newTestServer(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("X-Api-Key") != "secret" {
			t.Error("missing X-Api-Key header")
		}
		w.WriteHeader(http.StatusOK)
	})
	defer srv.Close()

	client := New(
		WithBaseURL(srv.URL),
		WithHeader("X-Api-Key", "secret"),
	)
	if _, err := client.Get(context.Background(), "/", nil); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
}

// ---------------------------------------------------------------------------
// Retry with jitter
// ---------------------------------------------------------------------------

func TestWithRetry(t *testing.T) {
	var calls atomic.Int32

	srv := newTestServer(func(w http.ResponseWriter, r *http.Request) {
		n := calls.Add(1)
		if n < 3 {
			// first two calls return a 500 to trigger retry
			w.WriteHeader(http.StatusInternalServerError)
			return
		}
		w.WriteHeader(http.StatusOK)
	})
	defer srv.Close()

	client := New(
		WithBaseURL(srv.URL),
		WithRetry(4, 10*time.Millisecond, 50*time.Millisecond, 0.1),
	)

	resp, err := client.Get(context.Background(), "/", nil)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("expected 200 after retries, got %d", resp.StatusCode)
	}
	if n := calls.Load(); n != 3 {
		t.Fatalf("expected 3 calls, got %d", n)
	}
}

// ---------------------------------------------------------------------------
// Circuit breaker
// ---------------------------------------------------------------------------

func TestWithCircuitBreaker(t *testing.T) {
	var calls atomic.Int32

	srv := newTestServer(func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		w.WriteHeader(http.StatusInternalServerError)
	})
	defer srv.Close()

	// circuit opens after 2 failures; very short reset window
	client := New(
		WithBaseURL(srv.URL),
		WithRetry(5, 1*time.Millisecond, 5*time.Millisecond, 0),
		WithCircuitBreaker(2, 10*time.Second),
	)

	_, err := client.Get(context.Background(), "/", nil)
	if err == nil {
		t.Fatal("expected an error, got nil")
	}

	// The circuit should have opened after 2 failures, stopping further calls.
	if n := calls.Load(); n > 3 {
		t.Fatalf("circuit breaker did not trip: %d calls made", n)
	}
}

// ---------------------------------------------------------------------------
// POST with body
// ---------------------------------------------------------------------------

func TestPost(t *testing.T) {
	type payload struct {
		Name string `json:"name"`
	}

	srv := newTestServer(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost {
			t.Errorf("expected POST, got %s", r.Method)
		}
		var p payload
		if err := json.NewDecoder(r.Body).Decode(&p); err != nil {
			t.Errorf("decode body: %v", err)
		}
		if p.Name != "gopher" {
			t.Errorf("unexpected name: %s", p.Name)
		}
		w.WriteHeader(http.StatusCreated)
	})
	defer srv.Close()

	client := New(WithBaseURL(srv.URL))
	resp, err := client.Post(context.Background(), "/items", payload{Name: "gopher"}, nil)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if resp.StatusCode != http.StatusCreated {
		t.Fatalf("expected 201, got %d", resp.StatusCode)
	}
}

// ---------------------------------------------------------------------------
// WithRetryIf – custom retryable function
// ---------------------------------------------------------------------------

func TestWithRetryIf_CustomStatus(t *testing.T) {
	var calls atomic.Int32

	srv := newTestServer(func(w http.ResponseWriter, r *http.Request) {
		n := calls.Add(1)
		if n < 3 {
			// Return 429 Too Many Requests on the first two calls.
			w.WriteHeader(http.StatusTooManyRequests)
			return
		}
		w.WriteHeader(http.StatusOK)
	})
	defer srv.Close()

	client := New(
		WithBaseURL(srv.URL),
		WithRetry(5, 5*time.Millisecond, 20*time.Millisecond, 0),
		// Only retry on 429; stop on 500 or any other error.
		WithRetryIf(func(err error, resp *Response) bool {
			if err != nil {
				return true
			}
			return resp.StatusCode == http.StatusTooManyRequests
		}),
	)

	resp, err := client.Get(context.Background(), "/", nil)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("expected 200, got %d", resp.StatusCode)
	}
	if n := calls.Load(); n != 3 {
		t.Fatalf("expected 3 calls, got %d", n)
	}
}

func TestWithRetryIf_NoRetryOn500(t *testing.T) {
	var calls atomic.Int32

	srv := newTestServer(func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		w.WriteHeader(http.StatusInternalServerError)
	})
	defer srv.Close()

	client := New(
		WithBaseURL(srv.URL),
		WithRetry(5, 5*time.Millisecond, 20*time.Millisecond, 0),
		// Never retry – stop on the very first response.
		WithRetryIf(func(err error, resp *Response) bool {
			return false
		}),
	)

	resp, err := client.Get(context.Background(), "/", nil)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if resp.StatusCode != http.StatusInternalServerError {
		t.Fatalf("expected 500, got %d", resp.StatusCode)
	}
	if n := calls.Load(); n != 1 {
		t.Fatalf("expected exactly 1 call, got %d", n)
	}
}
