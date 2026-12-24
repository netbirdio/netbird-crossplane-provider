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
	"net/http"
	"time"

	"github.com/pkg/errors"
)

// DefaultHTTPTimeout is the default timeout for requests that are safe to cut
// off.
const DefaultHTTPTimeout = 10 * time.Second

// HTTPConfig configures the HTTP client shared by the whole process.
type HTTPConfig struct {
	// Timeout bounds GET and HEAD requests to the NetBird API, and the OAuth
	// token request. Zero disables it.
	Timeout time.Duration
}

// sharedHTTP is the one client every AuthManager uses. It holds the default
// configuration until Configure is called.
var sharedHTTP = newResilientHTTPClient(HTTPConfig{Timeout: DefaultHTTPTimeout})

// Configure replaces the shared HTTP client. It is not safe for concurrent use:
// call it once, before the controllers are set up.
func Configure(cfg HTTPConfig) error {
	if cfg.Timeout < 0 {
		return errors.Errorf("HTTP timeout must not be negative: %s", cfg.Timeout)
	}
	sharedHTTP = newResilientHTTPClient(cfg)
	return nil
}

// resilientHTTPClient implements the NetBird SDK's HttpClient interface. Both of
// its clients use http.DefaultTransport, so they share one connection pool.
type resilientHTTPClient struct {
	// bounded is for requests that can be abandoned and sent again.
	bounded *http.Client

	// unbounded is for NetBird mutations. Cutting one off raises the chance of
	// losing the response to a write that succeeded, so only the request's
	// context (the reconcile deadline) limits it.
	unbounded *http.Client
}

func newResilientHTTPClient(cfg HTTPConfig) *resilientHTTPClient {
	return &resilientHTTPClient{
		bounded:   &http.Client{Timeout: cfg.Timeout},
		unbounded: &http.Client{},
	}
}

// Do sends the request, applying the timeout to GET and HEAD only.
func (c *resilientHTTPClient) Do(req *http.Request) (*http.Response, error) {
	switch req.Method {
	case http.MethodGet, http.MethodHead:
		return c.bounded.Do(req)
	default:
		return c.unbounded.Do(req)
	}
}
