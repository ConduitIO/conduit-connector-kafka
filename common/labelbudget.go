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

package common

import (
	"context"
	"sync"

	sdk "github.com/conduitio/conduit-connector-sdk"
)

// OtherLabel is the metric label value reported once a LabelBudget is spent.
const OtherLabel = "_other"

// DefaultMetricLabelBudget is the number of distinct values of one metric label
// (a topic, or a topic and partition pair) the connector reports individually.
const DefaultMetricLabelBudget = 256

// LabelBudget bounds the number of distinct values of a Prometheus label in one
// process. With a templated topic the names come from record data, so without a
// bound an attacker, or a bug, creates one series per record in the default
// registry, which only ever grows. The first limit distinct values are reported
// as themselves; every later new value is reported as OtherLabel, and the first
// time that happens it is logged once (the same shape as maxWarnedHeaderKeys in
// the source). Values already admitted keep their own series.
type LabelBudget struct {
	name  string
	limit int

	mu     sync.Mutex
	seen   map[string]struct{}
	warned bool
}

// NewLabelBudget returns a budget of limit distinct values. name says what the
// label is, for the log line.
func NewLabelBudget(name string, limit int) *LabelBudget {
	return &LabelBudget{name: name, limit: limit, seen: make(map[string]struct{})}
}

// Value returns the label value to report for v.
func (b *LabelBudget) Value(ctx context.Context, v string) string {
	b.mu.Lock()
	if _, ok := b.seen[v]; ok {
		b.mu.Unlock()
		return v
	}
	if len(b.seen) < b.limit {
		b.seen[v] = struct{}{}
		b.mu.Unlock()
		return v
	}
	first := !b.warned
	b.warned = true
	b.mu.Unlock()

	if first {
		sdk.Logger(ctx).Warn().
			Str("label", b.name).
			Int("budget", b.limit).
			Msg("more distinct metric label values than the budget allows: new values are reported as " +
				OtherLabel + ", so their series are merged. Existing series are unchanged. Logged once")
	}
	return OtherLabel
}

// Len is the number of values admitted so far.
func (b *LabelBudget) Len() int {
	b.mu.Lock()
	defer b.mu.Unlock()
	return len(b.seen)
}
