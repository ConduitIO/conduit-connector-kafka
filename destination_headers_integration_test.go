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
	"testing"
	"time"

	"github.com/conduitio/conduit-commons/opencdc"
	"github.com/conduitio/conduit-connector-kafka/test"
	sdk "github.com/conduitio/conduit-connector-sdk"
	"github.com/google/uuid"
	"github.com/matryer/is"
	"github.com/twmb/franz-go/pkg/kgo"
)

// copyNonMirror runs src records through a Kafka source and a non-mirror Kafka
// destination, one record at a time, and returns what arrived in dstTopic.
func copyNonMirror(t *testing.T, srcExtra map[string]string, in []*kgo.Record) []*kgo.Record {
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
		n, err := dst.Write(ctx, []opencdc.Record{rec})
		is.NoErr(err)
		is.Equal(n, 1)
		is.NoErr(src.Ack(ctx, rec.Position))
	}
	return consumeAll(t, test.ServerList(), dstTopic, len(in))
}

// TestDestination_Integration_HeadersNonMirror is the regression test for
// #380: a non-mirror Kafka-to-Kafka pipeline with the default source dropped
// every header. With the default source, each key arrives once (the source
// keeps the last value of a repeated key), binary and empty values byte for
// byte. It runs on Kafka and Redpanda (see the Makefile).
func TestDestination_Integration_HeadersNonMirror(t *testing.T) {
	is := is.New(t)
	got := copyNonMirror(t, nil, []*kgo.Record{{
		Key:   []byte("k"),
		Value: []byte("v"),
		Headers: []kgo.RecordHeader{
			{Key: "text", Value: []byte("hello")},
			{Key: "bin", Value: []byte{0xff, 0xfe, 0x00, 0x80}},
			{Key: "empty", Value: []byte{}},
			{Key: "r", Value: []byte("1")},
			{Key: "r", Value: []byte("2")},
		},
	}})
	is.Equal(len(got), 1)
	// Ordered by key, one entry per key; r is the last value.
	is.Equal(got[0].Headers, []kgo.RecordHeader{
		{Key: "bin", Value: []byte{0xff, 0xfe, 0x00, 0x80}},
		{Key: "empty", Value: []byte{}},
		{Key: "r", Value: []byte("2")},
		{Key: "text", Value: []byte("hello")},
	})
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
	}})
	is.Equal(len(got), 1)
	is.Equal(got[0].Headers, want)
}
