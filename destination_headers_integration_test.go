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

// TestDestination_Integration_HeadersNonMirrorRemoval: removing a per-key entry
// removes its header, whatever the header: a text one, a binary value and a
// binary key, in the default output and with emitMirrorMetadata on (where the
// last two are in the kafka.headerb64. and kafka.headerkey. namespaces).
func TestDestination_Integration_HeadersNonMirrorRemoval(t *testing.T) {
	binKey := string([]byte{0xff, 0xfe})
	in := []kgo.RecordHeader{
		{Key: "secret", Value: []byte("s")},
		{Key: "bin", Value: []byte{0xff, 0x00}},
		{Key: "keep", Value: []byte("k")},
		{Key: binKey, Value: []byte("kv")},
	}
	deleteWhere := func(match func(string) bool) func(*opencdc.Record) {
		return func(r *opencdc.Record) {
			for k := range r.Metadata {
				if match(k) {
					delete(r.Metadata, k)
				}
			}
		}
	}
	perKey := func(k string) bool {
		return strings.HasPrefix(k, "kafka.header.") || strings.HasPrefix(k, "kafka.headerb64.") || strings.HasPrefix(k, "kafka.headerkey.")
	}
	mirrorSrc := map[string]string{"emitMirrorMetadata": "true"}
	for name, tc := range map[string]struct {
		src    map[string]string
		edit   func(*opencdc.Record)
		expect []kgo.RecordHeader
	}{
		"default: delete one":             {nil, deleteWhere(func(k string) bool { return k == "kafka.header.secret" }), []kgo.RecordHeader{in[1], in[2], in[3]}},
		"default: delete every entry":     {nil, deleteWhere(perKey), nil},
		"mirror: delete secret":           {mirrorSrc, deleteWhere(func(k string) bool { return k == "kafka.header.secret" }), []kgo.RecordHeader{in[1], in[2], in[3]}},
		"mirror: delete the binary value": {mirrorSrc, deleteWhere(func(k string) bool { return k == "kafka.headerb64.bin" }), []kgo.RecordHeader{in[0], in[2], in[3]}},
		"mirror: delete the binary key":   {mirrorSrc, deleteWhere(func(k string) bool { return strings.HasPrefix(k, "kafka.headerkey.") }), in[:3]},
		"mirror: delete every entry":      {mirrorSrc, deleteWhere(perKey), nil},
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

// TestDestination_Integration_HeadersNonMirrorEditAddBase64: with
// emitMirrorMetadata on, a processor edits a binary value through its
// kafka.headerb64.<key> entry (the destination writes the decoded bytes) and
// adds a new binary header and a binary-key header through the base64
// namespaces.
func TestDestination_Integration_HeadersNonMirrorEditAddBase64(t *testing.T) {
	is := is.New(t)
	got := copyNonMirror(t, map[string]string{"emitMirrorMetadata": "true"}, []*kgo.Record{{
		Key: []byte("k"), Value: []byte("v"),
		Headers: []kgo.RecordHeader{{Key: "text", Value: []byte("t")}, {Key: "bin", Value: []byte{0xff, 0x00}}},
	}}, func(r *opencdc.Record) {
		r.Metadata["kafka.headerb64.bin"] = "//4="  // edit: 0xff 0xfe
		r.Metadata["kafka.headerb64.addb"] = "gAE=" // add: 0x80 0x01
		r.Metadata["kafka.headerkey._g"] = "AQI="   // add, key 0xfe: 0x01 0x02
	})
	is.Equal(len(got), 1)
	is.Equal(got[0].Headers, []kgo.RecordHeader{
		{Key: "text", Value: []byte("t")},
		{Key: "bin", Value: []byte{0xff, 0xfe}},
		{Key: "addb", Value: []byte{0x80, 0x01}},
		{Key: "\xfe", Value: []byte{1, 2}},
	})
}
