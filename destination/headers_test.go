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

func TestRecordHeaders_MalformedListFails(t *testing.T) {
	is := is.New(t)
	got, err := recordHeaders(hdrRecord(opencdc.Metadata{mirror.Headers: "not json"}))
	is.True(errors.Is(err, ErrCodeHeadersInvalid))
	is.Equal(got, nil)
}

// TestRecordHeaders_Reconcile covers a processor editing the kafka.header.<k>
// entries of a record that also carries kafka.headers. Before the
// reconciliation these records failed (an edit and the list disagreed).
func TestRecordHeaders_Reconcile(t *testing.T) {
	list := []kgo.RecordHeader{
		{Key: "r", Value: []byte("1")},
		{Key: "x", Value: []byte("x1")},
		{Key: "r", Value: []byte("2")},
		{Key: "bin", Value: []byte{0xff, 0xfe}},
		{Key: "null", Value: nil},
	}
	// What the source emits: the list, the last-value entries (bin omitted: not
	// valid UTF-8 and the mirror-metadata source omits it) and the marker.
	base := func() opencdc.Metadata {
		return opencdc.Metadata{
			mirror.Headers:       mirror.EncodeHeaders(list),
			mirror.HeadersPaired: "true",
			"kafka.header.r":     "2",
			"kafka.header.x":     "x1",
			"kafka.header.null":  "",
		}
	}
	for name, tc := range map[string]struct {
		edit func(opencdc.Metadata)
		want []kgo.RecordHeader
	}{
		"unchanged keeps the list": {
			func(opencdc.Metadata) {},
			list,
		},
		"edited entry replaces the key at its first position": {
			func(m opencdc.Metadata) { m["kafka.header.r"] = "new" },
			[]kgo.RecordHeader{
				{Key: "r", Value: []byte("new")},
				{Key: "x", Value: []byte("x1")},
				{Key: "bin", Value: []byte{0xff, 0xfe}},
				{Key: "null", Value: nil},
			},
		},
		"added entry is appended": {
			func(m opencdc.Metadata) { m["kafka.header.zz"] = "z"; m["kafka.header.aa"] = "a" },
			append(append([]kgo.RecordHeader{}, list...),
				kgo.RecordHeader{Key: "aa", Value: []byte("a")}, kgo.RecordHeader{Key: "zz", Value: []byte("z")}),
		},
		"removed entry drops every element of the key": {
			func(m opencdc.Metadata) { delete(m, "kafka.header.r") },
			[]kgo.RecordHeader{
				{Key: "x", Value: []byte("x1")},
				{Key: "bin", Value: []byte{0xff, 0xfe}},
				{Key: "null", Value: nil},
			},
		},
		"edit to empty is an edit, not null": {
			func(m opencdc.Metadata) { m["kafka.header.x"] = "" },
			[]kgo.RecordHeader{
				{Key: "r", Value: []byte("1")},
				{Key: "x", Value: []byte{}},
				{Key: "r", Value: []byte("2")},
				{Key: "bin", Value: []byte{0xff, 0xfe}},
				{Key: "null", Value: nil},
			},
		},
		"without the marker a missing entry is not a removal": {
			func(m opencdc.Metadata) { delete(m, mirror.HeadersPaired); delete(m, "kafka.header.r") },
			list,
		},
	} {
		t.Run(name, func(t *testing.T) {
			is := is.New(t)
			md := base()
			tc.edit(md)
			got, err := recordHeaders(hdrRecord(md))
			is.NoErr(err)
			is.Equal(got, tc.want)
		})
	}
}
