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

// Package settings holds provider-wide controller settings that
// controller.Options has no field for. They are set once by main, before the
// controllers are set up.
package settings

import (
	"time"

	"github.com/pkg/errors"
)

// PollJitter is the maximum random offset added to or subtracted from the poll
// interval of every controller. Zero disables jitter.
var PollJitter time.Duration

// PollJitterFor returns the jitter to use with the supplied poll interval. A
// jitter that is not smaller than the interval could produce a delay of zero or
// less, which would stop the resource from being requeued, so it is lowered to
// half of the interval. A negative jitter is an error.
func PollJitterFor(jitter, pollInterval time.Duration) (time.Duration, error) {
	if jitter < 0 {
		return 0, errors.Errorf("poll jitter must not be negative: %s", jitter)
	}
	if jitter > 0 && jitter >= pollInterval {
		return max(pollInterval/2, 0), nil
	}
	return jitter, nil
}
