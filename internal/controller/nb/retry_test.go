/*
Copyright 2026 The Crossplane Authors.

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

    http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
*/

package auth

import (
	"context"
	"io"
	"math"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	netbird "github.com/netbirdio/netbird/shared/management/client/rest"
	"github.com/pkg/errors"
)

const testRetries = 2

// retryConfig retries quickly and has no timeout.
func retryConfig() HTTPConfig {
	return HTTPConfig{
		MaxRetries:      testRetries,
		Backoff:         time.Millisecond,
		MaxBackoff:      10 * time.Millisecond,
		HonorRetryAfter: true,
	}
}

// recorder is a server that remembers the requests it received.
type recorder struct {
	*httptest.Server
	mu     sync.Mutex
	bodies []string
}

// newRecorder calls respond for each request with its number, counted from 1.
func newRecorder(t *testing.T, respond func(n int, w http.ResponseWriter, r *http.Request)) *recorder {
	t.Helper()
	rec := &recorder{}
	rec.Server = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		rec.mu.Lock()
		rec.bodies = append(rec.bodies, string(body))
		n := len(rec.bodies)
		rec.mu.Unlock()
		respond(n, w, r)
	}))
	t.Cleanup(rec.Close)
	return rec
}

func (rec *recorder) requests() []string {
	rec.mu.Lock()
	defer rec.mu.Unlock()
	return append([]string(nil), rec.bodies...)
}

func reply(w http.ResponseWriter, status int) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_, _ = w.Write([]byte(`{"message":"` + http.StatusText(status) + `","code":0}`))
}

func always(status int) func(int, http.ResponseWriter, *http.Request) {
	return func(_ int, w http.ResponseWriter, _ *http.Request) { reply(w, status) }
}

// sdkDo sends a request through the SDK client that an AuthManager builds.
func sdkDo(ctx context.Context, t *testing.T, url, method, body string) error {
	t.Helper()
	c, err := NewAuthManager(url, "token", "token", "").GetClient(ctx)
	if err != nil {
		t.Fatalf("GetClient: %v", err)
	}
	var r io.Reader
	if body != "" {
		r = strings.NewReader(body)
	}
	res, err := c.NewRequest(ctx, method, "/api/groups", r, nil)
	if err == nil {
		_ = res.Body.Close()
	}
	return err
}

func assertAPIError(t *testing.T, err error, status int) {
	t.Helper()
	var apiErr *netbird.APIError
	if !errors.As(err, &apiErr) || apiErr.StatusCode != status {
		t.Fatalf("expected an APIError with status %d, got %v", status, err)
	}
}

func assertRequests(t *testing.T, rec *recorder, want int) {
	t.Helper()
	if got := len(rec.requests()); got != want {
		t.Fatalf("server received %d requests, want %d", got, want)
	}
}

var (
	reads     = []string{http.MethodGet, http.MethodHead}
	mutations = []string{http.MethodPost, http.MethodPut, http.MethodDelete}
)

// TestRetryStatusTable covers the status columns of the retry table.
func TestRetryStatusTable(t *testing.T) {
	configureForTest(t, retryConfig())

	const all, once = testRetries + 1, 1
	cases := []struct {
		status          int
		read, mutations int
	}{
		{http.StatusTooManyRequests, all, all},
		{http.StatusBadGateway, all, once},
		{http.StatusServiceUnavailable, all, once},
		{http.StatusGatewayTimeout, all, once},
		// Statuses outside the table are never retried.
		{http.StatusInternalServerError, once, once},
		{http.StatusNotFound, once, once},
	}
	for _, tc := range cases {
		for _, method := range append(append([]string(nil), reads...), mutations...) {
			t.Run(method+" "+http.StatusText(tc.status), func(t *testing.T) {
				want := tc.mutations
				if isRead(method) {
					want = tc.read
				}
				rec := newRecorder(t, always(tc.status))
				err := sdkDo(guardContext(t), t, rec.URL, method, "")
				assertRequests(t, rec, want)
				// A HEAD response has no body for the SDK to build the error from.
				if method != http.MethodHead {
					assertAPIError(t, err, tc.status)
				}
			})
		}
	}
}

// resetConnection closes the connection with a TCP reset instead of answering.
func resetConnection(t *testing.T) func(int, http.ResponseWriter, *http.Request) {
	t.Helper()
	return func(_ int, w http.ResponseWriter, _ *http.Request) {
		conn, _, err := w.(http.Hijacker).Hijack()
		if err != nil {
			t.Errorf("Hijack: %v", err)
			return
		}
		if tcp, ok := conn.(*net.TCPConn); ok {
			_ = tcp.SetLinger(0)
		}
		_ = conn.Close()
	}
}

// TestRetryConnectionError covers the connection error cells of the table.
func TestRetryConnectionError(t *testing.T) {
	configureForTest(t, retryConfig())

	for _, method := range append(append([]string(nil), reads...), mutations...) {
		t.Run(method, func(t *testing.T) {
			want := 1
			if isRead(method) {
				want = testRetries + 1
			}
			rec := newRecorder(t, resetConnection(t))
			if err := sdkDo(guardContext(t), t, rec.URL, method, ""); err == nil {
				t.Fatal("expected an error")
			}
			assertRequests(t, rec, want)
		})
	}
}

// TestRetryTimeout covers the timeout cells of the table. Mutations have no
// client timeout, so the transport's is used to time them out while their
// context is still live.
func TestRetryTimeout(t *testing.T) {
	cfg := retryConfig()
	cfg.Timeout = testTimeout
	configureForTest(t, cfg)
	transport := &http.Transport{ResponseHeaderTimeout: testTimeout}
	sharedHTTP.unbounded.Transport = transport
	t.Cleanup(transport.CloseIdleConnections)

	for _, method := range append(append([]string(nil), reads...), mutations...) {
		t.Run(method, func(t *testing.T) {
			want := 1
			if isRead(method) {
				want = testRetries + 1
			}
			release := make(chan struct{})
			rec := newRecorder(t, func(int, http.ResponseWriter, *http.Request) { <-release })
			t.Cleanup(func() { close(release) })

			ctx := guardContext(t)
			assertClientTimeout(ctx, t, sdkDo(ctx, t, rec.URL, method, ""))
			assertRequests(t, rec, want)
		})
	}
}

// TestRetryIncompleteBody: a response can fail after its headers have arrived.
// That is a timeout or connection error too, so only reads are sent again.
func TestRetryIncompleteBody(t *testing.T) {
	cfg := retryConfig()
	cfg.Timeout = testTimeout
	configureForTest(t, cfg)

	const body = `{"name":"group"}`
	cases := map[string]struct {
		method string
		stall  bool // Keep the connection open instead of breaking it.
		want   int
	}{
		"StalledRead":    {method: http.MethodGet, stall: true, want: 2},
		"BrokenRead":     {method: http.MethodGet, want: 2},
		"BrokenMutation": {method: http.MethodPost, want: 1},
	}
	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			release := make(chan struct{})
			rec := newRecorder(t, func(n int, w http.ResponseWriter, _ *http.Request) {
				if n > 1 {
					_, _ = io.WriteString(w, body)
					return
				}
				_, _ = io.WriteString(w, body[:5])
				_ = http.NewResponseController(w).Flush()
				if tc.stall {
					<-release
				}
				panic(http.ErrAbortHandler)
			})
			t.Cleanup(func() { close(release) })

			req, err := http.NewRequestWithContext(guardContext(t), tc.method, rec.URL, nil)
			if err != nil {
				t.Fatalf("NewRequest: %v", err)
			}
			res, err := sharedHTTP.Do(req)
			if err != nil {
				t.Fatalf("Do: %v", err)
			}
			got, err := io.ReadAll(res.Body)
			_ = res.Body.Close()
			assertRequests(t, rec, tc.want)
			if !isRead(tc.method) {
				if err == nil {
					t.Fatal("expected the broken body to surface as an error")
				}
				return
			}
			if err != nil || string(got) != body {
				t.Fatalf("got body %q and error %v, want the retried response", got, err)
			}
		})
	}
}

func TestRetryAfterIncompleteBody(t *testing.T) {
	configureForTest(t, retryConfig())
	rec := newRecorder(t, func(_ int, w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Retry-After", "3600")
		w.Header().Set("Content-Length", "10")
		w.WriteHeader(http.StatusTooManyRequests)
		_, _ = io.WriteString(w, "short")
	})

	req, err := http.NewRequestWithContext(guardContext(t), http.MethodGet, rec.URL, nil)
	if err != nil {
		t.Fatal(err)
	}
	res, err := sharedHTTP.Do(req)
	assertRequests(t, rec, 1)
	if res != nil || !errors.Is(err, io.ErrUnexpectedEOF) {
		t.Fatalf("got response %v and error %v, want only the body-read error", res, err)
	}
}

func TestRetryWriteWithStalled429Body(t *testing.T) {
	configureForTest(t, retryConfig())
	const body = `{"name":"group"}`
	release := make(chan struct{})
	rec := newRecorder(t, func(n int, w http.ResponseWriter, _ *http.Request) {
		if n == 1 {
			w.WriteHeader(http.StatusTooManyRequests)
			if err := http.NewResponseController(w).Flush(); err != nil {
				t.Errorf("flush 429 headers: %v", err)
				return
			}
			<-release
			return
		}
		reply(w, http.StatusOK)
	})
	// Keep the first body stalled until the retry finishes, even if the
	// client closes its connection. Release it before the server shuts down.
	t.Cleanup(func() { close(release) })

	if err := sdkDo(guardContext(t), t, rec.URL, http.MethodPost, body); err != nil {
		t.Fatalf("expected the retry to succeed while the 429 body stalled: %v", err)
	}
	assertRequests(t, rec, 2)
	for i, got := range rec.requests() {
		if got != body {
			t.Errorf("attempt %d sent body %q, want %q", i+1, got, body)
		}
	}
}

func TestRetryRewindsBody(t *testing.T) {
	configureForTest(t, retryConfig())
	const body = `{"name":"group"}`

	for _, method := range []string{http.MethodPost, http.MethodPut} {
		t.Run(method, func(t *testing.T) {
			rec := newRecorder(t, func(n int, w http.ResponseWriter, _ *http.Request) {
				if n <= testRetries {
					reply(w, http.StatusTooManyRequests)
					return
				}
				reply(w, http.StatusOK)
			})
			if err := sdkDo(guardContext(t), t, rec.URL, method, body); err != nil {
				t.Fatalf("expected the last attempt to succeed: %v", err)
			}
			assertRequests(t, rec, testRetries+1)
			for i, got := range rec.requests() {
				if got != body {
					t.Errorf("attempt %d sent body %q, want %q", i+1, got, body)
				}
			}
		})
	}
}

func TestBodyThatCannotRewindIsNotRetried(t *testing.T) {
	configureForTest(t, retryConfig())
	rec := newRecorder(t, always(http.StatusTooManyRequests))

	// Hiding the reader's type leaves GetBody unset.
	body := struct{ io.Reader }{strings.NewReader("{}")}
	req, err := http.NewRequestWithContext(guardContext(t), http.MethodPost, rec.URL, body)
	if err != nil {
		t.Fatalf("NewRequest: %v", err)
	}
	res, err := sharedHTTP.Do(req)
	if err != nil {
		t.Fatalf("Do: %v", err)
	}
	_ = res.Body.Close()
	assertRequests(t, rec, 1)
}

// TestRedirectedMutationIsNotReplayed: after a 303 the server has accepted the
// POST, so a 429 on the redirected GET must not send the POST again.
func TestRedirectedMutationIsNotReplayed(t *testing.T) {
	configureForTest(t, retryConfig())
	rec := newRecorder(t, func(_ int, w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodPost {
			http.Redirect(w, r, "/result", http.StatusSeeOther)
			return
		}
		reply(w, http.StatusTooManyRequests)
	})

	err := sdkDo(guardContext(t), t, rec.URL, http.MethodPost, "{}")
	assertAPIError(t, err, http.StatusTooManyRequests)
	// The POST and the redirected GET.
	assertRequests(t, rec, 2)
}

func TestRetryAfter(t *testing.T) {
	rateLimited := func(after string) func(int, http.ResponseWriter, *http.Request) {
		return func(n int, w http.ResponseWriter, _ *http.Request) {
			if n == 1 {
				w.Header().Set("Retry-After", after)
				reply(w, http.StatusTooManyRequests)
				return
			}
			reply(w, http.StatusOK)
		}
	}

	t.Run("IsWaitedFor", func(t *testing.T) {
		cfg := retryConfig()
		cfg.MaxBackoff = time.Second
		configureForTest(t, cfg)
		rec := newRecorder(t, rateLimited("1"))

		start := time.Now()
		if err := sdkDo(guardContext(t), t, rec.URL, http.MethodPost, "{}"); err != nil {
			t.Fatalf("expected the retry to succeed: %v", err)
		}
		if waited := time.Since(start); waited < time.Second {
			t.Fatalf("retried after %s, want at least 1s", waited)
		}
		assertRequests(t, rec, 2)
	})

	t.Run("LongerThanMaxBackoffIsNotRetried", func(t *testing.T) {
		configureForTest(t, retryConfig())
		rec := newRecorder(t, rateLimited("3600"))

		err := sdkDo(guardContext(t), t, rec.URL, http.MethodGet, "")
		assertAPIError(t, err, http.StatusTooManyRequests)
		assertRequests(t, rec, 1)
	})

	t.Run("IgnoredWhenNotHonored", func(t *testing.T) {
		cfg := retryConfig()
		cfg.HonorRetryAfter = false
		configureForTest(t, cfg)
		rec := newRecorder(t, rateLimited("3600"))

		if err := sdkDo(guardContext(t), t, rec.URL, http.MethodGet, ""); err != nil {
			t.Fatalf("expected the retry to succeed: %v", err)
		}
		assertRequests(t, rec, 2)
	})
}

func TestContextEndsBackoff(t *testing.T) {
	cfg := retryConfig()
	cfg.Backoff, cfg.MaxBackoff = time.Hour, time.Hour
	configureForTest(t, cfg)

	ctx, cancel := context.WithCancel(guardContext(t))
	rec := newRecorder(t, always(http.StatusTooManyRequests))
	timer := time.AfterFunc(testTimeout, cancel)
	defer timer.Stop()

	err := sdkDo(ctx, t, rec.URL, http.MethodPost, "{}")
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("expected the cancellation, got %v", err)
	}
	assertRequests(t, rec, 1)
}

func TestBackoff(t *testing.T) {
	cfg := HTTPConfig{Backoff: 100 * time.Millisecond, MaxBackoff: 500 * time.Millisecond}
	for retry, base := range []time.Duration{100, 200, 400, 500, 500} {
		base *= time.Millisecond
		upper := min(base+base/2, cfg.MaxBackoff)
		for range 100 {
			if got := cfg.backoff(retry); got < base || got > upper {
				t.Fatalf("backoff(%d) = %s, want between %s and %s", retry, got, base, upper)
			}
		}
	}

	huge := HTTPConfig{Backoff: time.Hour, MaxBackoff: math.MaxInt64}
	if got := huge.backoff(1000); got <= 0 {
		t.Fatalf("backoff overflowed: %s", got)
	}
}

func TestParseRetryAfter(t *testing.T) {
	now := time.Date(2026, time.January, 1, 12, 0, 0, 0, time.UTC)
	cases := map[string]struct {
		want time.Duration
		ok   bool
	}{
		"":                              {0, false},
		"soon":                          {0, false},
		"-1":                            {0, false},
		"0":                             {0, true},
		"7":                             {7 * time.Second, true},
		"99999999999":                   {math.MaxInt64, true},
		"99999999999999999999999":       {math.MaxInt64, true},
		"Thu, 01 Jan 2026 12:00:30 GMT": {30 * time.Second, true},
		"Thu, 01 Jan 2026 11:00:00 GMT": {0, true},
	}
	for value, tc := range cases {
		got, ok := parseRetryAfter(value, now)
		if got != tc.want || ok != tc.ok {
			t.Errorf("parseRetryAfter(%q) = %s, %t; want %s, %t", value, got, ok, tc.want, tc.ok)
		}
	}
}
