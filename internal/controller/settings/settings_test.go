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

package settings

import (
	"testing"
	"time"
)

func TestPollJitterFor(t *testing.T) {
	cases := map[string]struct {
		jitter  time.Duration
		poll    time.Duration
		want    time.Duration
		wantErr bool
	}{
		"Disabled":           {jitter: 0, poll: time.Minute, want: 0},
		"SmallerThanPoll":    {jitter: 10 * time.Second, poll: time.Minute, want: 10 * time.Second},
		"EqualToPoll":        {jitter: time.Minute, poll: time.Minute, want: 30 * time.Second},
		"LargerThanPoll":     {jitter: 10 * time.Second, poll: 5 * time.Second, want: 2500 * time.Millisecond},
		"NonPositivePoll":    {jitter: 10 * time.Second, poll: -time.Second, want: 0},
		"NegativeIsRejected": {jitter: -time.Second, poll: time.Minute, wantErr: true},
	}

	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			got, err := PollJitterFor(tc.jitter, tc.poll)
			if (err != nil) != tc.wantErr {
				t.Fatalf("PollJitterFor(%s, %s): unexpected error: %v", tc.jitter, tc.poll, err)
			}
			if got != tc.want {
				t.Errorf("PollJitterFor(%s, %s) = %s, want %s", tc.jitter, tc.poll, got, tc.want)
			}
		})
	}
}
