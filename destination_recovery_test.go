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
	"github.com/twmb/franz-go/pkg/kfake"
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

// A refused Open must leave Teardown safe. NewFranzProducer returns a nil
// *FranzProducer with the error, and assigning that to the Producer interface
// made d.producer a non-nil interface holding a nil pointer, so the nil check in
// Teardown passed and Close dereferenced it: the engine tears a connector down
// after a failed Open, and a refusal (here: the destination topic does not
// exist, so its configuration cannot be read) became a panic that hid the coded
// error.
func TestMirrorTeardownAfterRefusedOpenIsSafe(t *testing.T) {
	is := is.New(t)
	c, err := kfake.NewCluster(kfake.NumBrokers(1)) // no destination topic
	is.NoErr(err)
	t.Cleanup(c.Close)

	cfg := recoveryTestConfig("10")
	cfg.Config.Servers = c.ListenAddrs()
	cfg.BatchBytes = 1000012
	d := &Destination{config: cfg}

	err = d.Open(context.Background())
	is.True(err != nil) // refused: the topic's configuration cannot be read
	t.Logf("Open: %v", err)
	is.True(errors.Is(err, destination.ErrCodeDestinationTopicMissing) ||
		errors.Is(err, destination.ErrCodeTopicConfigUnreadable))
	is.True(d.producer == nil) // nothing half-open is kept

	is.NoErr(d.Teardown(context.Background())) // no panic, a clean close
	is.NoErr(d.Teardown(context.Background())) // and idempotent
}
