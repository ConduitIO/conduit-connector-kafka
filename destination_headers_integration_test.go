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
	"strings"
	"testing"
	"time"

	"github.com/conduitio/conduit-commons/opencdc"
	"github.com/conduitio/conduit-connector-kafka/mirror"
	"github.com/conduitio/conduit-connector-kafka/test"
	sdk "github.com/conduitio/conduit-connector-sdk"
	"github.com/google/uuid"
	"github.com/matryer/is"
	"github.com/twmb/franz-go/pkg/kgo"
)

// copyNonMirror runs src records through a Kafka source and a non-mirror Kafka
// destination, one record at a time, and returns what arrived in dstTopic.
func copyNonMirror(t *testing.T, srcExtra map[string]string, in []*kgo.Record, edit func(*opencdc.Record)) []*kgo.Record {
	is := is.New(t)
	ctx := context.Background()

	srcTopic := "hdr-src-" + uuid.NewString()
	dstTopic := "hdr-dst-" + uuid.NewString()
	createTopicWithPartitions(t, srcTopic, 1)
	createTopicWithPartitions(t, dstTopic, 1)
	for _, r := range in {
		r.Topic = srcTopic
	}
	produceToPartitions(t, test.ServerList(), in)

	srcCfg := map[string]string{
		"servers":           test.Servers(),
		"topics":            srcTopic,
		"readFromBeginning": "true",
	}
	for k, v := range srcExtra {
		srcCfg[k] = v
	}
	src := NewSource()
	is.NoErr(sdk.Util.ParseConfig(ctx, srcCfg, src.Config(), Connector.NewSpecification().SourceParams))
	is.NoErr(src.Open(ctx, nil))
	defer func() { is.NoErr(src.Teardown(ctx)) }()

	dst := NewDestination()
	dstCfg := map[string]string{"servers": test.Servers(), "topic": dstTopic}
	is.NoErr(sdk.Util.ParseConfig(ctx, dstCfg, dst.Config(), Connector.NewSpecification().DestinationParams))
	is.NoErr(dst.Open(ctx))
	defer func() { is.NoErr(dst.Teardown(ctx)) }()

	for range in {
		readCtx, cancel := context.WithTimeout(ctx, 30*time.Second)
		rec, err := src.Read(readCtx)
		cancel()
		is.NoErr(err)
		if edit != nil {
			edit(&rec) // what a processor between source and destination does
		}
		n, err := dst.Write(ctx, []opencdc.Record{rec})
		is.NoErr(err)
		is.Equal(n, 1)
		is.NoErr(src.Ack(ctx, rec.Position))
	}
	return consumeAll(t, test.ServerList(), dstTopic, len(in))
}

// TestDestination_Integration_HeadersNonMirror is the regression test for
// #380 and #382: a non-mirror Kafka-to-Kafka pipeline with the default source
// dropped every header, and the source collapsed a repeated key. The header
// list arrives identical: order, a repeated key, a binary value, an empty
// value and a null value. It runs on Kafka and Redpanda (see the Makefile).
func TestDestination_Integration_HeadersNonMirror(t *testing.T) {
	is := is.New(t)
	want := []kgo.RecordHeader{
		{Key: "text", Value: []byte("hello")},
		{Key: "r", Value: []byte("1")},
		{Key: "bin", Value: []byte{0xff, 0xfe, 0x00, 0x80}},
		{Key: "r", Value: []byte("2")},
		{Key: "empty", Value: []byte{}},
		{Key: "null", Value: nil},
	}
	got := copyNonMirror(t, nil, []*kgo.Record{{
		Key: []byte("k"), Value: []byte("v"), Headers: want,
	}}, nil)
	is.Equal(len(got), 1)
	is.Equal(got[0].Headers, want)
}

// TestDestination_Integration_HeadersNonMirrorExact: with the source's
// emitMirrorMetadata on, the header list arrives identical, order, a repeated
// key, a binary value, an empty value and a null value included, although the
// destination is not in mirror mode.
func TestDestination_Integration_HeadersNonMirrorExact(t *testing.T) {
	is := is.New(t)
	want := []kgo.RecordHeader{
		{Key: "r", Value: []byte("1")},
		{Key: "bin", Value: []byte{0xff, 0xfe, 0x00, 0x80}},
		{Key: "r", Value: []byte("2")},
		{Key: "empty", Value: []byte{}},
		{Key: "null", Value: nil},
		{Key: "text", Value: []byte("hello")},
	}
	got := copyNonMirror(t, map[string]string{"emitMirrorMetadata": "true"}, []*kgo.Record{{
		Key: []byte("k"), Value: []byte("v"), Headers: want,
	}}, nil)
	is.Equal(len(got), 1)
	is.Equal(got[0].Headers, want)
}

// TestDestination_Integration_HeadersNonMirrorProcessorEdit: a processor that
// edits, adds and removes kafka.header.<key> entries between the default
// source and the destination changes the headers accordingly and the rest of
// the list arrives unchanged. Before the reconciliation such a record failed.
func TestDestination_Integration_HeadersNonMirrorProcessorEdit(t *testing.T) {
	is := is.New(t)
	in := []kgo.RecordHeader{
		{Key: "r", Value: []byte("1")},
		{Key: "keep", Value: []byte{0xff, 0x00}},
		{Key: "r", Value: []byte("2")},
		{Key: "drop", Value: []byte("d")},
		{Key: "edit", Value: []byte("old")},
	}
	got := copyNonMirror(t, nil, []*kgo.Record{{
		Key: []byte("k"), Value: []byte("v"), Headers: in,
	}}, func(rec *opencdc.Record) {
		delete(rec.Metadata, "kafka.header.drop")
		rec.Metadata["kafka.header.edit"] = "new"
		rec.Metadata["kafka.header.added"] = "a"
	})
	is.Equal(len(got), 1)
	is.Equal(got[0].Headers, []kgo.RecordHeader{
		{Key: "r", Value: []byte("1")},
		{Key: "keep", Value: []byte{0xff, 0x00}},
		{Key: "r", Value: []byte("2")},
		{Key: "edit", Value: []byte("new")},
		{Key: "added", Value: []byte("a")},
	})
}

// TestDestination_Integration_HeadersNonMirrorRemoval: removing kafka.header.*
// entries removes the headers, in the default output (binary ones included) and
// with emitMirrorMetadata on (a key the source left out of the entries is not
// removed by its absence).
func TestDestination_Integration_HeadersNonMirrorRemoval(t *testing.T) {
	in := []kgo.RecordHeader{
		{Key: "secret", Value: []byte("s")},
		{Key: "bin", Value: []byte{0xff, 0x00}},
		{Key: "keep", Value: []byte("k")},
	}
	for name, tc := range map[string]struct {
		src    map[string]string
		edit   func(*opencdc.Record)
		expect []kgo.RecordHeader
	}{
		"default: delete one": {
			nil,
			func(r *opencdc.Record) { delete(r.Metadata, "kafka.header.secret") },
			in[1:],
		},
		"default: delete every entry": {
			nil,
			func(r *opencdc.Record) {
				for k := range r.Metadata {
					if strings.HasPrefix(k, "kafka.header.") {
						delete(r.Metadata, k)
					}
				}
			},
			nil,
		},
		"mirror: delete every entry": {
			map[string]string{"emitMirrorMetadata": "true"},
			func(r *opencdc.Record) {
				for k := range r.Metadata {
					if strings.HasPrefix(k, "kafka.header.") {
						delete(r.Metadata, k)
					}
				}
			},
			nil,
		},
		"mirror: delete the binary entry": {
			map[string]string{"emitMirrorMetadata": "true"},
			func(r *opencdc.Record) { delete(r.Metadata, "kafka.header.bin") },
			[]kgo.RecordHeader{in[0], in[2]},
		},
		"mirror: delete secret": {
			map[string]string{"emitMirrorMetadata": "true"},
			func(r *opencdc.Record) { delete(r.Metadata, "kafka.header.secret") },
			in[1:],
		},
	} {
		t.Run(name, func(t *testing.T) {
			is := is.New(t)
			got := copyNonMirror(t, tc.src, []*kgo.Record{{Key: []byte("k"), Value: []byte("v"), Headers: in}}, tc.edit)
			is.Equal(len(got), 1)
			is.Equal(len(got[0].Headers), len(tc.expect))
			if len(tc.expect) > 0 {
				is.Equal(got[0].Headers, tc.expect)
			}
		})
	}
}

// TestDestination_Integration_HeadersNonMirrorListRewrite: a processor that
// rewrites kafka.headers and leaves the entries wins (the list was the only
// view that changed). A processor that changes both fails the record.
func TestDestination_Integration_HeadersNonMirrorListRewrite(t *testing.T) {
	is := is.New(t)
	in := []kgo.RecordHeader{{Key: "a", Value: []byte("1")}, {Key: "b", Value: []byte("2")}}
	rewritten := []kgo.RecordHeader{{Key: "a", Value: []byte("1")}, {Key: "a", Value: []byte("9")}}
	got := copyNonMirror(t, nil, []*kgo.Record{{Key: []byte("k"), Value: []byte("v"), Headers: in}},
		func(r *opencdc.Record) { r.Metadata["kafka.headers"] = mirror.EncodeHeaders(rewritten) })
	is.Equal(len(got), 1)
	is.Equal(got[0].Headers, rewritten)
}
