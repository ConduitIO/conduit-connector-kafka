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

package destination

import (
	"context"
	"encoding/base64"
	"errors"
	"fmt"
	"strings"
	"testing"

	"github.com/conduitio/conduit-commons/opencdc"
	"github.com/matryer/is"
	"github.com/twmb/franz-go/pkg/kgo"
)

func b64(s string) *string {
	out := base64.StdEncoding.EncodeToString([]byte(s))
	return &out
}

func planRecord(frame string) opencdc.Record {
	return opencdc.Record{
		Operation: opencdc.OperationDelete,
		Metadata:  opencdc.Metadata{MetaMessagesVersion: "1"},
		Payload:   opencdc.Change{After: opencdc.RawData(frame)},
	}
}

func TestParsePlan(t *testing.T) {
	t.Parallel()
	is := is.New(t)

	kb := *b64("key")
	frame := fmt.Sprintf(`{"version":1,"messages":[
		{"topic":"t.one","key":%q,"value":%q,"headers":[{"key":"h1","value":%q},{"key":"h2","value":null}]},
		{"topic":"t.one","key":%q,"value":null},
		{"topic":"t.two","key":null,"value":""}]}`, kb, *b64("v"), *b64("hv"), kb)
	recs, err := parsePlan(planRecord(frame))
	is.NoErr(err)
	is.Equal(len(recs), 3)

	is.Equal(recs[0].Topic, "t.one")
	is.Equal(string(recs[0].Key), "key")
	is.Equal(string(recs[0].Value), "v")
	is.Equal(len(recs[0].Headers), 2)
	is.Equal(string(recs[0].Headers[0].Value), "hv")
	is.True(recs[0].Headers[1].Value == nil) // a header with no value stays nil

	// a tombstone: null value, not empty
	is.Equal(string(recs[1].Key), "key")
	is.True(recs[1].Value == nil)

	// null key is nil, empty value is non-nil and empty
	is.True(recs[2].Key == nil)
	is.True(recs[2].Value != nil)
	is.Equal(len(recs[2].Value), 0)
}

func TestParsePlanRefusals(t *testing.T) {
	t.Parallel()
	good := fmt.Sprintf(`{"topic":"t","key":%q,"value":%q}`, *b64("k"), *b64("v"))
	cases := map[string]opencdc.Record{
		"no marker version":       {Metadata: opencdc.Metadata{MetaMessagesVersion: "2"}, Payload: opencdc.Change{After: opencdc.RawData(`{"version":1,"messages":[` + good + `]}`)}},
		"no payload":              {Metadata: opencdc.Metadata{MetaMessagesVersion: "1"}},
		"not json":                planRecord(`not json`),
		"frame version":           planRecord(`{"version":2,"messages":[` + good + `]}`),
		"unknown frame field":     planRecord(`{"version":1,"messages":[` + good + `],"extra":1}`),
		"unknown message field":   planRecord(`{"version":1,"messages":[{"topic":"t","key":null,"value":null,"x":1}]}`),
		"no messages":             planRecord(`{"version":1,"messages":[]}`),
		"too many messages":       planRecord(`{"version":1,"messages":[` + strings.Repeat(good+",", 64) + good + `]}`),
		"bad base64 key":          planRecord(`{"version":1,"messages":[{"topic":"t","key":"%%%","value":null}]}`),
		"bad base64 value":        planRecord(`{"version":1,"messages":[{"topic":"t","key":null,"value":"!!"}]}`),
		"bad base64 header":       planRecord(`{"version":1,"messages":[{"topic":"t","key":null,"value":null,"headers":[{"key":"h","value":"!!"}]}]}`),
		"empty header key":        planRecord(`{"version":1,"messages":[{"topic":"t","key":null,"value":null,"headers":[{"key":"","value":null}]}]}`),
		"empty topic":             planRecord(`{"version":1,"messages":[{"topic":"","key":null,"value":null}]}`),
		"topic dot":               planRecord(`{"version":1,"messages":[{"topic":"..","key":null,"value":null}]}`),
		"topic slash":             planRecord(`{"version":1,"messages":[{"topic":"a/b","key":null,"value":null}]}`),
		"topic too long":          planRecord(`{"version":1,"messages":[{"topic":"` + strings.Repeat("a", 250) + `","key":null,"value":null}]}`),
		"wrong type":              planRecord(`{"version":1,"messages":[{"topic":5,"key":null,"value":null}]}`),
		"trailing garbage object": planRecord(`{"version":1,"messages":"x"}`),
	}
	for name, rec := range cases {
		t.Run(name, func(t *testing.T) {
			is := is.New(t)
			_, err := parsePlan(rec)
			is.True(err != nil)
			is.True(errors.Is(err, ErrCodePlanInvalid))
		})
	}
}

// TestParsePlanErrorDoesNotEchoRecordBytes: a refusal names what is wrong, never
// quotes the record, which can hold row data.
func TestParsePlanErrorDoesNotEchoRecordBytes(t *testing.T) {
	t.Parallel()
	is := is.New(t)
	_, err := parsePlan(planRecord(`{"version":1,"messages":[{"topic":"t","secret-field-SECRET":"SECRETVALUE"}]}`))
	is.True(err != nil)
	is.True(!strings.Contains(err.Error(), "SECRET"))
}

func TestIsUnencodedDebezium(t *testing.T) {
	t.Parallel()
	is := is.New(t)
	for _, k := range []string{metaDebeziumTopic, metaDebeziumOp, metaDebeziumDescriptor} {
		is.True(isUnencodedDebezium(opencdc.Record{Metadata: opencdc.Metadata{k: "x"}}))
		// with the plan marker it is a plan, not an unencoded record
		is.True(!isUnencodedDebezium(opencdc.Record{Metadata: opencdc.Metadata{k: "x", MetaMessagesVersion: "1"}}))
	}
	is.True(!isUnencodedDebezium(opencdc.Record{Metadata: opencdc.Metadata{"opencdc.collection": "t"}}))
	is.True(!isUnencodedDebezium(opencdc.Record{}))
}

// TestMessageWireBound pins that the up-front bound never falls below what the
// record really needs: it is at least the exact count franz-go makes for a
// record alone in a batch (batch overhead, record fields at their real varint
// widths, key, value, headers), so a message under the bound is never refused
// for size by franz-go. The exact count here follows franz-go v1.22.2
// sink.go recordNumbersAt and recordBatchOverhead.
func TestMessageWireBound(t *testing.T) {
	t.Parallel()
	varint := func(n int) int { // zigzag varint length of an int32
		u := uint32(n<<1) ^ uint32(n>>31)
		l := 1
		for u >= 0x80 {
			u >>= 7
			l++
		}
		return l
	}
	exact := func(r *kgo.Record) int64 {
		const batchOverhead = 61 + 4 // franz-go recordBatchOverhead
		l := 1 + 1 + 1 + varint(len(r.Key)) + len(r.Key) + varint(len(r.Value)) + len(r.Value) + varint(len(r.Headers))
		for _, h := range r.Headers {
			l += varint(len(h.Key)) + len(h.Key) + varint(len(h.Value)) + len(h.Value)
		}
		return int64(batchOverhead + varint(l) + l)
	}
	for _, size := range []int{0, 1, 63, 64, 127, 128, 8191, 8192, 100000, 1_000_000} {
		r := &kgo.Record{Key: make([]byte, size), Value: make([]byte, size), Headers: []kgo.RecordHeader{{Key: "k", Value: make([]byte, size)}}}
		got, want := maxMessageWireBound(r), exact(r)
		if got < want {
			t.Fatalf("size %d: bound %d is below the exact count %d", size, got, want)
		}
		if got-want > 128 {
			t.Fatalf("size %d: bound %d is %d bytes above the exact count %d; the refusal window is too wide", size, got, got-want, want)
		}
	}
}

// Invariant 1: a mirror producer never writes a batch that holds a message plan.
// The plan path skips the mirror produce timeout and confirmed-offset tracking,
// so the ordinary record that shares the batch must not be written through it.
// The refusal needs no client: nothing is prepared or produced, and n is 0.
func TestProduce_MirrorRefusesPlanBatches(t *testing.T) {
	plan := planRecord("{}")
	ordinary := opencdc.Record{Key: opencdc.RawData("k"), Payload: opencdc.Change{After: opencdc.RawData("v")}}
	unencoded := opencdc.Record{Metadata: opencdc.Metadata{metaDebeziumTopic: "t"}}

	for name, batch := range map[string][]opencdc.Record{
		"plan alone":              {plan},
		"ordinary then plan":      {ordinary, plan},
		"plan then ordinary":      {plan, ordinary},
		"ordinary then unencoded": {ordinary, unencoded},
	} {
		t.Run(name, func(t *testing.T) {
			is := is.New(t)
			p := &FranzProducer{mirror: true}
			n, err := p.Produce(context.Background(), batch)
			is.Equal(n, 0)
			is.True(errors.Is(err, ErrCodePlanWithMirror) || errors.Is(err, ErrCodeDebeziumRecordUnencoded))
		})
	}
}
