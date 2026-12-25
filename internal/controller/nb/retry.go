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

// This file holds the retry policy. Its rule is: never send a mutation again
// unless it is certain that the server did not process it. Getting this wrong
// creates duplicate resources.

package auth

import (
	"context"
	"io"
	"math"
	"math/rand/v2"
	"net/http"
	"strconv"
	"time"

	"github.com/pkg/errors"
)

// maxDrain is how much of a discarded response is read so that its connection
// can be reused.
const maxDrain = 4 << 10

// isRead reports whether a request with this method changes nothing, so that it
// is safe to abandon and to send again. Every other method is a mutation.
func isRead(method string) bool {
	return method == http.MethodGet || method == http.MethodHead
}

// shouldRetry reports whether the outcome of an attempt at req may be retried.
func shouldRetry(req *http.Request, res *http.Response, err error) bool {
	// The caller has given up.
	if req.Context().Err() != nil {
		return false
	}
	// A timeout or broken connection says nothing about whether the server
	// processed the request, so only reads are sent again.
	if err != nil {
		return isRead(req.Method)
	}
	switch res.StatusCode {
	case http.StatusTooManyRequests:
		// A 429 is a rejection: nothing was processed. That does not hold if
		// the client followed a redirect that changed the method (a POST
		// answered with 303 becomes a GET): the original request was accepted,
		// and the 429 is about the request that followed it.
		return res.Request == nil || res.Request.Method == req.Method
	case http.StatusBadGateway, http.StatusServiceUnavailable, http.StatusGatewayTimeout:
		return isRead(req.Method)
	default:
		return false
	}
}

// retryDelay returns how long to wait before the given retry, counted from
// zero. It returns false if the server asked for a longer wait than the client
// is allowed to sleep, in which case the request must not be retried here.
func (cfg HTTPConfig) retryDelay(retry int, res *http.Response) (time.Duration, bool) {
	if cfg.HonorRetryAfter && res != nil && res.StatusCode == http.StatusTooManyRequests {
		if after, ok := parseRetryAfter(res.Header.Get("Retry-After"), time.Now()); ok {
			return after, after <= cfg.MaxBackoff
		}
	}
	return cfg.backoff(retry), true
}

// backoff doubles the base delay for each retry and adds up to half as much
// again in jitter, never exceeding MaxBackoff.
func (cfg HTTPConfig) backoff(retry int) time.Duration {
	d := min(cfg.Backoff, cfg.MaxBackoff)
	for i := 0; i < retry && d > 0 && d < cfg.MaxBackoff; i++ {
		// Written so that it cannot overflow.
		d += min(d, cfg.MaxBackoff-d)
	}
	if half := int64(d / 2); half > 0 {
		jitter := time.Duration(rand.Int64N(half)) //nolint:gosec // Jitter needs no secure randomness.
		d += min(jitter, cfg.MaxBackoff-d)
	}
	return d
}

// parseRetryAfter reads a Retry-After header, which holds either a number of
// seconds or an HTTP date.
func parseRetryAfter(value string, now time.Time) (time.Duration, bool) {
	seconds, err := strconv.ParseUint(value, 10, 64)
	// A number too large to parse is still a request to wait, and a long one.
	if err == nil || errors.Is(err, strconv.ErrRange) {
		if seconds > uint64(math.MaxInt64/time.Second) {
			return math.MaxInt64, true
		}
		return time.Duration(seconds) * time.Second, true
	}
	date, err := http.ParseTime(value)
	if err != nil {
		return 0, false
	}
	return max(date.Sub(now), 0), true
}

// canRewind reports whether the request body, if any, can be sent again.
func canRewind(req *http.Request) bool {
	return req.Body == nil || req.Body == http.NoBody || req.GetBody != nil
}

// rewind returns a copy of req with an unread body.
func rewind(req *http.Request) (*http.Request, error) {
	next := req.Clone(req.Context())
	if req.GetBody == nil {
		return next, nil
	}
	body, err := req.GetBody()
	if err != nil {
		return nil, errors.Wrap(err, "cannot rewind request body")
	}
	next.Body = body
	return next, nil
}

// discard drains and closes the body of a response that will be retried.
func discard(res *http.Response) {
	_, _ = io.Copy(io.Discard, io.LimitReader(res.Body, maxDrain))
	_ = res.Body.Close()
}

// sleep waits for d, or until the context ends.
func sleep(ctx context.Context, d time.Duration) error {
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-t.C:
		return nil
	}
}
