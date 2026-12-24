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
	"net"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/pkg/errors"
)

const (
	testTimeout = 50 * time.Millisecond
	// testSlow is how long the server takes when it should outlast testTimeout
	// but still answer.
	testSlow = 4 * testTimeout
)

// configureForTest replaces the shared client and restores the previous one when
// the test ends.
func configureForTest(t *testing.T, cfg HTTPConfig) {
	t.Helper()
	previous := sharedHTTP
	t.Cleanup(func() { sharedHTTP = previous })
	if err := Configure(cfg); err != nil {
		t.Fatalf("Configure: %v", err)
	}
}

// hungServer never answers. Its handlers return when the test ends, so that
// Close does not block.
func hungServer(t *testing.T) *httptest.Server {
	t.Helper()
	release := make(chan struct{})
	srv := httptest.NewServer(http.HandlerFunc(func(_ http.ResponseWriter, _ *http.Request) {
		<-release
	}))
	t.Cleanup(func() {
		close(release)
		srv.Close()
	})
	return srv
}

func slowServer(t *testing.T, body string) *httptest.Server {
	t.Helper()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		time.Sleep(testSlow)
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(body))
	}))
	t.Cleanup(srv.Close)
	return srv
}

// guardContext fails a hung request long before the test binary's own timeout
// would, if the client's timeout is not applied.
func guardContext(t *testing.T) context.Context {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	t.Cleanup(cancel)
	return ctx
}

func assertClientTimeout(ctx context.Context, t *testing.T, err error) {
	t.Helper()
	var netErr net.Error
	if !errors.As(err, &netErr) || !netErr.Timeout() {
		t.Fatalf("expected a timeout error, got %v", err)
	}
	if ctx.Err() != nil {
		t.Fatalf("the request was ended by the caller's context, not the client timeout: %v", err)
	}
}

// TestHungReadTimesOut goes through the AuthManager's SDK client, so it also
// covers the wiring of the shared client into it.
func TestHungReadTimesOut(t *testing.T) {
	configureForTest(t, HTTPConfig{Timeout: testTimeout})
	srv := hungServer(t)

	for _, method := range []string{http.MethodGet, http.MethodHead} {
		t.Run(method, func(t *testing.T) {
			ctx := guardContext(t)
			c, err := NewAuthManager(srv.URL, "token", "token", "").GetClient(ctx)
			if err != nil {
				t.Fatalf("GetClient: %v", err)
			}
			res, err := c.NewRequest(ctx, method, "/api/groups", nil, nil)
			if err == nil {
				_ = res.Body.Close()
			}
			assertClientTimeout(ctx, t, err)
		})
	}
}

func TestMutationIsNotCutOff(t *testing.T) {
	configureForTest(t, HTTPConfig{Timeout: testTimeout})
	srv := slowServer(t, `{}`)

	for _, method := range []string{http.MethodPost, http.MethodPut, http.MethodDelete} {
		t.Run(method, func(t *testing.T) {
			ctx := guardContext(t)
			c, err := NewAuthManager(srv.URL, "token", "token", "").GetClient(ctx)
			if err != nil {
				t.Fatalf("GetClient: %v", err)
			}
			res, err := c.NewRequest(ctx, method, "/api/groups", nil, nil)
			if err != nil {
				t.Fatalf("a mutation slower than the HTTP timeout must succeed: %v", err)
			}
			_ = res.Body.Close()
		})
	}
}

func TestHungTokenRequestTimesOut(t *testing.T) {
	configureForTest(t, HTTPConfig{Timeout: testTimeout})
	srv := hungServer(t)

	ctx := guardContext(t)
	_, err := NewAuthManager("", `{}`, "oauth", srv.URL).GetClient(ctx)
	assertClientTimeout(ctx, t, errors.Cause(err))
}

func TestZeroTimeoutDisablesIt(t *testing.T) {
	configureForTest(t, HTTPConfig{})
	srv := slowServer(t, `{}`)

	req, err := http.NewRequestWithContext(guardContext(t), http.MethodGet, srv.URL, nil)
	if err != nil {
		t.Fatalf("NewRequest: %v", err)
	}
	res, err := sharedHTTP.Do(req)
	if err != nil {
		t.Fatalf("Do: %v", err)
	}
	_ = res.Body.Close()
}

func TestConfigureRejectsNegativeValues(t *testing.T) {
	previous := sharedHTTP
	for name, cfg := range map[string]HTTPConfig{
		"Timeout":    {Timeout: -time.Second},
		"MaxRetries": {MaxRetries: -1},
		"Backoff":    {Backoff: -time.Second},
		"MaxBackoff": {MaxBackoff: -time.Second},
	} {
		if err := Configure(cfg); err == nil {
			t.Errorf("%s: expected an error for a negative value", name)
		}
	}
	if sharedHTTP != previous {
		t.Fatal("a rejected configuration must not replace the shared client")
	}
}
