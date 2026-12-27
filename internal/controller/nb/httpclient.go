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
	"bytes"
	"context"
	"io"
	"math"
	"net/http"
	"time"

	"github.com/pkg/errors"
	"golang.org/x/time/rate"
)

// Defaults of the HTTPConfig fields.
const (
	DefaultHTTPTimeout         = 10 * time.Second
	DefaultHTTPMaxRetries      = 2
	DefaultHTTPBackoff         = 500 * time.Millisecond
	DefaultHTTPMaxBackoff      = 5 * time.Second
	DefaultHTTPHonorRetryAfter = true
)

// HTTPConfig configures the HTTP client shared by the whole process.
type HTTPConfig struct {
	// Timeout bounds each attempt of a GET or HEAD request to the NetBird API,
	// and the OAuth token request. Zero disables it.
	Timeout time.Duration

	// MaxRetries is how many times a NetBird API request may be sent again
	// after the first attempt. Zero disables retries.
	MaxRetries int

	// Backoff is the delay before the first retry. It doubles for each further
	// one.
	Backoff time.Duration

	// MaxBackoff is the longest the client sleeps between two attempts.
	MaxBackoff time.Duration

	// HonorRetryAfter makes a 429 response's Retry-After header set the delay.
	HonorRetryAfter bool

	// RateLimit is how many NetBird API requests per second the whole process
	// may send, retries included. Zero disables the limit.
	RateLimit float64

	// RateBurst is how many requests may be sent at once before RateLimit
	// applies. Zero picks ten times RateLimit, and at least one.
	RateBurst int
}

// limiter returns the token bucket for the configured rate, or nil if there is
// no limit.
func (cfg HTTPConfig) limiter() *rate.Limiter {
	if cfg.RateLimit == 0 {
		return nil
	}
	burst := cfg.RateBurst
	if burst == 0 {
		burst = int(max(1, min(cfg.RateLimit*10, math.MaxInt32)))
	}
	return rate.NewLimiter(rate.Limit(cfg.RateLimit), burst)
}

// DefaultHTTPConfig returns the configuration used until Configure is called.
func DefaultHTTPConfig() HTTPConfig {
	return HTTPConfig{
		Timeout:         DefaultHTTPTimeout,
		MaxRetries:      DefaultHTTPMaxRetries,
		Backoff:         DefaultHTTPBackoff,
		MaxBackoff:      DefaultHTTPMaxBackoff,
		HonorRetryAfter: DefaultHTTPHonorRetryAfter,
	}
}

func (cfg HTTPConfig) validate() error {
	switch {
	case cfg.Timeout < 0:
		return errors.Errorf("HTTP timeout must not be negative: %s", cfg.Timeout)
	case cfg.MaxRetries < 0:
		return errors.Errorf("HTTP max retries must not be negative: %d", cfg.MaxRetries)
	case cfg.Backoff < 0:
		return errors.Errorf("HTTP backoff must not be negative: %s", cfg.Backoff)
	case cfg.MaxBackoff < 0:
		return errors.Errorf("HTTP max backoff must not be negative: %s", cfg.MaxBackoff)
	case cfg.RateLimit < 0 || math.IsNaN(cfg.RateLimit) || math.IsInf(cfg.RateLimit, 0):
		return errors.Errorf("HTTP rate limit must be zero or a positive number: %v", cfg.RateLimit)
	case cfg.RateBurst < 0:
		return errors.Errorf("HTTP rate burst must not be negative: %d", cfg.RateBurst)
	}
	return nil
}

// sharedHTTP is the one client every AuthManager uses.
var sharedHTTP = newResilientHTTPClient(DefaultHTTPConfig())

// Configure replaces the shared HTTP client. It is not safe for concurrent use:
// call it once, before the controllers are set up.
func Configure(cfg HTTPConfig) error {
	if err := cfg.validate(); err != nil {
		return err
	}
	sharedHTTP = newResilientHTTPClient(cfg)
	return nil
}

// resilientHTTPClient implements the NetBird SDK's HttpClient interface. Both of
// its clients use http.DefaultTransport, so they share one connection pool.
type resilientHTTPClient struct {
	cfg HTTPConfig

	// limiter is nil if there is no rate limit.
	limiter *rate.Limiter

	// bounded is for requests that can be abandoned and sent again.
	bounded *http.Client

	// unbounded is for NetBird mutations. Cutting one off raises the chance of
	// losing the response to a write that succeeded, so only the request's
	// context (the reconcile deadline) limits it.
	unbounded *http.Client
}

func newResilientHTTPClient(cfg HTTPConfig) *resilientHTTPClient {
	return &resilientHTTPClient{
		cfg:       cfg,
		limiter:   cfg.limiter(),
		bounded:   &http.Client{Timeout: cfg.Timeout},
		unbounded: &http.Client{},
	}
}

// Do sends the request, waiting for the rate limit before each attempt and
// retrying as far as the retry policy allows. When the retries are used up it
// returns the last response or error unchanged, so the SDK still builds its
// APIError from the response.
func (c *resilientHTTPClient) Do(req *http.Request) (*http.Response, error) {
	attempt := req
	for retry := 0; ; retry++ {
		if err := c.wait(req.Context()); err != nil {
			return nil, err
		}
		res, err := c.send(attempt)
		delay, ok := c.cfg.retryDelay(retry, res)
		if !ok || retry >= c.cfg.MaxRetries || !canRewind(req) || !shouldRetry(req, res, err) {
			if err != nil {
				return nil, err
			}
			return res, nil
		}
		if err == nil {
			// A discarded write response can stall after the 429 headers.
			// Close it without draining so the retry can start on time.
			_ = res.Body.Close()
		}
		if err := sleep(req.Context(), delay); err != nil {
			return nil, errors.Wrap(err, "stopped waiting to retry")
		}
		if attempt, err = rewind(req); err != nil {
			return nil, err
		}
	}
}

// wait blocks until the rate limit allows another request. It returns early if
// the context ends, or at once if the wait would outlast the context's deadline.
func (c *resilientHTTPClient) wait(ctx context.Context) error {
	if c.limiter == nil {
		return nil
	}
	return errors.Wrap(c.limiter.Wait(ctx), "cannot wait for the HTTP rate limit")
}

// send makes one attempt, applying the timeout to reads only. It also reads the
// whole response to a read, so that a body that stalls or breaks off fails the
// attempt and can be retried. The SDK reads the whole body anyway.
func (c *resilientHTTPClient) send(req *http.Request) (*http.Response, error) {
	if !isRead(req.Method) {
		return c.unbounded.Do(req)
	}
	res, err := c.bounded.Do(req)
	if err != nil {
		return nil, err
	}
	body, err := io.ReadAll(res.Body)
	_ = res.Body.Close()
	if err != nil {
		// Keep the headers for the retry decision even though the body is unusable.
		return res, errors.Wrap(err, "cannot read response body")
	}
	res.Body = io.NopCloser(bytes.NewReader(body))
	return res, nil
}
