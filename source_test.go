// Copyright © 2022 Meroxa, Inc.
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
	"strconv"
	"testing"
	"unicode/utf8"

	"github.com/conduitio/conduit-commons/opencdc"
	"github.com/conduitio/conduit-connector-kafka/mirror"
	"github.com/conduitio/conduit-connector-kafka/source"
	"github.com/conduitio/conduit-connector-kafka/test"
	"github.com/google/go-cmp/cmp"
	"github.com/google/go-cmp/cmp/cmpopts"
	"github.com/matryer/is"
	"github.com/twmb/franz-go/pkg/kgo"
	"go.uber.org/mock/gomock"
)

func TestSource_Teardown_Success(t *testing.T) {
	is := is.New(t)
	ctrl := gomock.NewController(t)

	consumerMock := source.NewMockConsumer(ctrl)
	consumerMock.
		EXPECT().
		Close(context.Background()).
		Return(nil)

	cfg := test.ParseConfigMap[source.Config](t, test.SourceConfigMap(t, true, false))

	underTest := Source{consumer: consumerMock, config: cfg}
	is.NoErr(underTest.Teardown(context.Background()))
}

func TestSource_Teardown_NoOpen(t *testing.T) {
	is := is.New(t)
	underTest := NewSource()
	is.NoErr(underTest.Teardown(context.Background()))
}

func TestSource_Read(t *testing.T) {
	is := is.New(t)
	ctrl := gomock.NewController(t)

	rec := test.GenerateFranzRecords(0, 0, "foo")[0]
	rec.Headers = []kgo.RecordHeader{
		{Key: "header-a", Value: []byte("value-a")},
		{Key: "header-b", Value: []byte{0, 1, 2}},
	}
	want := opencdc.Record{
		Position: source.Position{
			GroupID:   "",
			Topic:     rec.Topic,
			Partition: rec.Partition,
			Offset:    rec.Offset,
		}.ToSDKPosition(),
		Operation: opencdc.OperationCreate,
		Metadata: map[string]string{
			opencdc.MetadataCollection: rec.Topic,
			opencdc.MetadataCreatedAt:  strconv.FormatInt(rec.Timestamp.UnixNano(), 10),
			"kafka.header.header-a":    "value-a",
			"kafka.header.header-b":    string([]byte{0, 1, 2}),
			"kafka.headers":            mirror.EncodeHeaders(rec.Headers),
		},
		Key: opencdc.RawData(rec.Key),
		Payload: opencdc.Change{
			After: opencdc.RawData(rec.Value),
		},
	}

	consumerMock := source.NewMockConsumer(ctrl)
	consumerMock.
		EXPECT().
		Consume(gomock.Any()).
		Return((*source.Record)(rec), nil)

	cfg := test.ParseConfigMap[source.Config](t, test.SourceConfigMap(t, false, false))
	underTest := Source{consumer: consumerMock, config: cfg}
	got, err := underTest.Read(context.Background())
	is.NoErr(err)
	is.True(got.Metadata[opencdc.MetadataReadAt] != "")
	want.Metadata[opencdc.MetadataReadAt] = got.Metadata[opencdc.MetadataReadAt]
	want.Metadata["kafka.headers.marker"] = mirror.EncodeHeadersMarker(want.Metadata)
	is.Equal(cmp.Diff(want, got, cmpopts.IgnoreUnexported(opencdc.Record{})), "")
}

// TestSource_BuildRecord_EmitsFullHeaders is the regression test for #382: the
// default output kept one kafka.header.<name> entry per key, so a repeated key
// collapsed to its last value and a null value became an empty one.
// kafka.headers must carry the full ordered list; the legacy entries stay the
// last-value view.
func TestSource_BuildRecord_EmitsFullHeaders(t *testing.T) {
	is := is.New(t)
	headers := []kgo.RecordHeader{
		{Key: "r", Value: []byte("1")},
		{Key: "bin", Value: []byte{0xff, 0xfe, 0x00}},
		{Key: "r", Value: []byte("2")},
		{Key: "empty", Value: []byte{}},
		{Key: "null", Value: nil},
	}
	rec := test.GenerateFranzRecords(0, 0, "foo")[0]
	rec.Headers = headers

	s := &Source{config: test.ParseConfigMap[source.Config](t, test.SourceConfigMap(t, false, false))}
	got := s.buildRecord(context.Background(), (*source.Record)(rec))

	decoded, err := mirror.DecodeHeaders(got.Metadata["kafka.headers"])
	is.NoErr(err)
	is.Equal(decoded, headers)
	st, err := mirror.DecodeHeadersMarker(got.Metadata["kafka.headers.marker"])
	is.NoErr(err)
	is.Equal(st.List, mirror.ListDigest(got.Metadata["kafka.headers"]))
	is.Equal(st.Entries, mirror.EntriesDigest(got.Metadata, st.Version))
	is.Equal(st.Version, 2)
	is.Equal(got.Metadata["kafka.header.r"], "2")
	is.Equal(got.Metadata["kafka.header.bin"], string([]byte{0xff, 0xfe, 0x00}))

	// No headers, no kafka.headers entry.
	rec.Headers = nil
	got = s.buildRecord(context.Background(), (*source.Record)(rec))
	_, ok := got.Metadata["kafka.headers"]
	is.True(!ok)
}

// TestSource_BuildRecord_MirrorMarker: with emitMirrorMetadata on every header
// has a per-key entry and the record is protobuf-safe: a binary value is in
// kafka.headerb64.<key> as base64, a binary key in kafka.headerkey.<base64url
// key>, and nothing is left out.
func TestSource_BuildRecord_MirrorMarker(t *testing.T) {
	is := is.New(t)
	rec := test.GenerateFranzRecords(0, 0, "foo")[0]
	binKey := string([]byte{0xff})
	rec.Headers = []kgo.RecordHeader{
		{Key: "text", Value: []byte("t")},
		{Key: "bin", Value: []byte{0xff, 0xfe}},
		{Key: binKey, Value: []byte("v")},
		{Key: "late", Value: []byte("1")},
		{Key: "late", Value: []byte{0xff}}, // the last value decides the namespace
	}
	consumer := source.NewMockConsumer(gomock.NewController(t))
	consumer.EXPECT().PartitionCount(gomock.Any(), rec.Topic).Return(int32(1), nil).AnyTimes()
	cfgMap := test.SourceConfigMap(t, false, false)
	cfgMap["emitMirrorMetadata"] = "true"
	s := &Source{consumer: consumer, config: test.ParseConfigMap[source.Config](t, cfgMap)}
	got := s.buildRecord(context.Background(), (*source.Record)(rec))

	is.Equal(got.Metadata["kafka.header.text"], "t")
	is.Equal(got.Metadata["kafka.headerb64.bin"], mirror.EncodeEntryValue([]byte{0xff, 0xfe}))
	is.Equal(got.Metadata["kafka.headerkey."+mirror.EncodeEntryKey(binKey)], mirror.EncodeEntryValue([]byte("v")))
	is.Equal(got.Metadata["kafka.headerb64.late"], mirror.EncodeEntryValue([]byte{0xff}))
	_, hasText := got.Metadata["kafka.header.late"]
	is.True(!hasText)
	_, hasRaw := got.Metadata["kafka.header.bin"]
	is.True(!hasRaw)

	st, err := mirror.DecodeHeadersMarker(got.Metadata["kafka.headers.marker"])
	is.NoErr(err)
	is.Equal(st.List, mirror.ListDigest(got.Metadata["kafka.headers"]))
	is.Equal(st.Entries, mirror.EntriesDigest(got.Metadata, 2))
	for k, v := range got.Metadata {
		is.True(utf8.ValidString(k) && utf8.ValidString(v)) // protobuf-safe
	}
}
