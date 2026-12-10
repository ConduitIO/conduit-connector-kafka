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
	"errors"
	"testing"

	"github.com/conduitio/conduit-commons/opencdc"
	"github.com/matryer/is"
	"github.com/twmb/franz-go/pkg/kgo"
)

// These tests use literal metadata keys and only functions that exist on main
// (recordHeaders, buildMirrorRecord), so they compile and run against the code
// before the base64 namespaces: they fail there, pass with them.

// TestBehaviour_NoMarkerBase64NeverWrittenAsText: a record that lost kafka.headers
// and the marker but keeps its per-key entries gets the base64 entries decoded,
// never written as the header value.
func TestBehaviour_NoMarkerBase64NeverWrittenAsText(t *testing.T) {
	is := is.New(t)
	got, err := recordHeaders(opencdc.Record{Metadata: opencdc.Metadata{
		"kafka.header.a":      "1",
		"kafka.headerb64.bin": "//4AgA==",
		"kafka.headerkey._w":  "AQ==", // key 0xff
	}})
	is.NoErr(err)
	is.Equal(got, []kgo.RecordHeader{
		{Key: "a", Value: []byte("1")},
		{Key: "bin", Value: []byte{0xff, 0xfe, 0x00, 0x80}},
		{Key: "\xff", Value: []byte{1}},
	})
}

func TestBehaviour_NoMarkerInvalidBase64Fails(t *testing.T) {
	is := is.New(t)
	_, err := recordHeaders(opencdc.Record{Metadata: opencdc.Metadata{"kafka.headerb64.bin": "not base64!"}})
	is.True(errors.Is(err, ErrCodeHeadersInvalid))
}

// TestBehaviour_LossyHeadersNeverWriteEncodedText: allowLossyHeaders decodes the
// base64 namespaces instead of writing their text as a value.
func TestBehaviour_LossyHeadersNeverWriteEncodedText(t *testing.T) {
	is := is.New(t)
	md := validMirrorMetadata()
	delete(md, "kafka.headers")
	md["kafka.header.a"] = "1"
	md["kafka.headerb64.bin"] = "//4AgA=="
	got, err := buildMirrorRecord(opencdc.Record{
		Key: opencdc.RawData("k"), Payload: opencdc.Change{After: opencdc.RawData("v")}, Metadata: md,
	}, true)
	is.NoErr(err)
	is.Equal(got.Headers, []kgo.RecordHeader{
		{Key: "a", Value: []byte("1")},
		{Key: "bin", Value: []byte{0xff, 0xfe, 0x00, 0x80}},
	})
}

// TestBehaviour_DuplicateEntryIsConflictOnBothPaths: one header in two
// namespaces is KAFKA_HEADERS_CONFLICT on the non-mirror path and on the lossy
// mirror path, not KAFKA_HEADERS_INVALID on the second.
func TestBehaviour_DuplicateEntryIsConflictOnBothPaths(t *testing.T) {
	dup := func(md opencdc.Metadata) opencdc.Metadata {
		md["kafka.header.bin"] = "x"
		md["kafka.headerb64.bin"] = "//4="
		return md
	}

	t.Run("non-mirror", func(t *testing.T) {
		is := is.New(t)
		_, err := recordHeaders(opencdc.Record{Metadata: dup(opencdc.Metadata{})})
		is.True(errors.Is(err, ErrCodeHeadersConflict))
		is.True(!errors.Is(err, ErrCodeHeadersInvalid))
	})

	t.Run("lossy mirror", func(t *testing.T) {
		is := is.New(t)
		md := validMirrorMetadata()
		delete(md, "kafka.headers")
		_, err := buildMirrorRecord(opencdc.Record{
			Key: opencdc.RawData("k"), Payload: opencdc.Change{After: opencdc.RawData("v")}, Metadata: dup(md),
		}, true)
		is.True(errors.Is(err, ErrCodeHeadersConflict))
		is.True(!errors.Is(err, ErrCodeHeadersInvalid))
	})
}
