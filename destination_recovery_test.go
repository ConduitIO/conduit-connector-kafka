// Copyright © 2026 Meroxa, Inc.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package kafka

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/conduitio/conduit-connector-kafka/common"
	"github.com/conduitio/conduit-connector-kafka/destination"
	"github.com/matryer/is"
)

// recoveryTestConfig is a mirror destination config whose broker is
// unreachable on purpose: a refusal at Open must come before any dial, and a
// pass of the check must be told apart from it by failing at the dial instead.
func recoveryTestConfig(bound string) destination.Config {
	return destination.Config{
		Config:                     common.Config{Servers: []string{"127.0.0.1:1"}},
		Topic:                      "dst",
		Acks:                       "all",
		Mirror:                     true,
		ProduceTimeout:             time.Minute,
		TopicConfigRefreshInterval: time.Minute,
		RecoveryBound:              bound,
	}
}

func TestMirrorOpenRefusesWithoutRecoveryBound(t *testing.T) {
	for name, bound := range map[string]string{
		"not provided (an engine that predates the setting)": "",
		"engine default, unbounded":                          "-1",
		"zero":                                               "0",
		"not a number":                                       "ten",
	} {
		t.Run(name, func(t *testing.T) {
			is := is.New(t)
			d := &Destination{config: recoveryTestConfig(bound)}

			err := d.Open(context.Background())
			is.True(errors.Is(err, destination.ErrCodeMirrorRecoveryUnbounded))
			// The fix names the engine setting and a value.
			is.True(strings.Contains(err.Error(), "pipelines.error-recovery.max-same-record-retries"))
			is.True(strings.Contains(err.Error(), "10"))
			is.True(d.producer == nil) // nothing was opened
		})
	}

	for _, bound := range []string{"1", "10", " 3 "} {
		t.Run("bounded "+bound, func(t *testing.T) {
			is := is.New(t)
			d := &Destination{config: recoveryTestConfig(bound)}

			// The bound is accepted, so Open goes on and fails at the dial.
			ctx, cancel := context.WithTimeout(context.Background(), time.Second)
			defer cancel()
			err := d.Open(ctx)
			is.True(err != nil)
			is.True(!errors.Is(err, destination.ErrCodeMirrorRecoveryUnbounded))
		})
	}

	t.Run("a destination that is not a mirror is not asked", func(t *testing.T) {
		is := is.New(t)
		cfg := recoveryTestConfig("")
		cfg.Mirror = false
		d := &Destination{config: cfg}

		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()
		err := d.Open(ctx)
		is.True(err != nil)
		is.True(!errors.Is(err, destination.ErrCodeMirrorRecoveryUnbounded))
	})
}
