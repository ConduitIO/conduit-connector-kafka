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
	"errors"
	"testing"

	"github.com/conduitio/conduit-commons/opencdc"
	"github.com/conduitio/conduit-connector-kafka/mirror"
	"github.com/matryer/is"
	"github.com/twmb/franz-go/pkg/kgo"
)

func hdrRecord(md opencdc.Metadata) opencdc.Record {
	return opencdc.Record{
		Key:      opencdc.RawData("k"),
		Payload:  opencdc.Change{After: opencdc.RawData("v")},
		Metadata: md,
	}
}

// TestPrepareRecord_WritesHeaders is the regression test for #380: outside
// mirror mode prepareRecord wrote only key, value and topic, so every
// kafka.header.<k> entry the source emits was dropped.
func TestPrepareRecord_WritesHeaders(t *testing.T) {
	is := is.New(t)
	p := &FranzProducer{keyEncoder: bytesEncoder{}}
	rec, err := p.prepareRecord(context.Background(), hdrRecord(opencdc.Metadata{
		"kafka.header.a":   "b",
		"kafka.header.bin": "\xff\xfe\x00",
		"kafka.header.e":   "",
	}))
	is.NoErr(err)
	is.Equal(rec.Headers, []kgo.RecordHeader{
		{Key: "a", Value: []byte("b")},
		{Key: "bin", Value: []byte{0xff, 0xfe, 0x00}},
		{Key: "e", Value: []byte{}},
	})
}

func TestRecordHeaders_NeverWritesInternalMetadata(t *testing.T) {
	is := is.New(t)
	got, err := recordHeaders(hdrRecord(opencdc.Metadata{
		opencdc.MetadataCreatedAt:    "1",
		opencdc.MetadataCollection:   "t",
		"conduit.source.plugin.name": "kafka",
		"kafka.partition":            "1",
		"kafka.offset":               "2",
		"header.x":                   "no",
		"kafka.header.keep":          "yes",
	}))
	is.NoErr(err)
	is.Equal(got, []kgo.RecordHeader{{Key: "keep", Value: []byte("yes")}})
}

func TestRecordHeaders_None(t *testing.T) {
	is := is.New(t)
	got, err := recordHeaders(hdrRecord(opencdc.Metadata{opencdc.MetadataCollection: "t"}))
	is.NoErr(err)
	is.Equal(len(got), 0)
	got, err = recordHeaders(hdrRecord(nil))
	is.NoErr(err)
	is.Equal(len(got), 0)
}

// TestRecordHeaders_ExactList: with kafka.headers, a repeated key, a null
// value, an empty value, binary bytes and the order all survive.
func TestRecordHeaders_ExactList(t *testing.T) {
	is := is.New(t)
	want := []kgo.RecordHeader{
		{Key: "r", Value: []byte("1")},
		{Key: "bin", Value: []byte{0xff, 0xfe, 0x00}},
		{Key: "r", Value: []byte("2")},
		{Key: "null", Value: nil},
		{Key: "empty", Value: []byte{}},
	}
	got, err := recordHeaders(hdrRecord(opencdc.Metadata{
		mirror.Headers:       mirror.EncodeHeaders(want),
		"kafka.header.r":     "2",
		"kafka.header.null":  "",
		"kafka.header.empty": "",
		// "bin" is omitted by the source: not valid UTF-8.
	}))
	is.NoErr(err)
	is.Equal(got, want)
}

func TestRecordHeaders_Fails(t *testing.T) {
	exact := mirror.EncodeHeaders([]kgo.RecordHeader{{Key: "a", Value: []byte("1")}})
	for name, tc := range map[string]struct {
		md   opencdc.Metadata
		code error
	}{
		"malformed kafka.headers": {opencdc.Metadata{mirror.Headers: "not json"}, ErrCodeHeadersInvalid},
		"legacy edited":           {opencdc.Metadata{mirror.Headers: exact, "kafka.header.a": "2"}, ErrCodeHeadersConflict},
		"legacy added":            {opencdc.Metadata{mirror.Headers: exact, "kafka.header.a": "1", "kafka.header.b": "x"}, ErrCodeHeadersConflict},
		"legacy removed":          {opencdc.Metadata{mirror.Headers: exact}, ErrCodeHeadersConflict},
	} {
		t.Run(name, func(t *testing.T) {
			is := is.New(t)
			got, err := recordHeaders(hdrRecord(tc.md))
			is.True(errors.Is(err, tc.code))
			is.Equal(got, nil)
		})
	}
}
