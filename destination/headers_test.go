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
	"testing"
	"unicode/utf8"

	"github.com/conduitio/conduit-commons/opencdc"
	"github.com/conduitio/conduit-connector-kafka/mirror"
	"github.com/goccy/go-json"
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

// emitted builds the metadata the Kafka source emits for headers: the list, the
// per-key entries (with emitMirrorMetadata the source omits those whose key or
// value is not valid UTF-8) and the marker.
func emitted(headers []kgo.RecordHeader, mirrorMode bool) opencdc.Metadata {
	md := opencdc.Metadata{mirror.Headers: mirror.EncodeHeaders(headers)}
	var encoded []string
	for _, h := range headers {
		switch {
		case mirrorMode && !utf8.ValidString(h.Key):
			// no entry
		case mirrorMode && !utf8.Valid(h.Value):
			md[mirror.HeaderPrefix+h.Key] = mirror.EncodeEntryValue(h.Value)
			encoded = append(encoded, h.Key)
		default:
			md[mirror.HeaderPrefix+h.Key] = string(h.Value)
		}
	}
	md[mirror.HeadersMarker] = mirror.EncodeHeadersMarker(md, headers, encoded)
	return md
}

var testList = []kgo.RecordHeader{
	{Key: "r", Value: []byte("1")},
	{Key: "x", Value: []byte("x1")},
	{Key: "r", Value: []byte("2")},
	{Key: "bin", Value: []byte{0xff, 0xfe}},
	{Key: "null", Value: nil},
	{Key: "secret", Value: []byte("s")},
}

func without(list []kgo.RecordHeader, key string) []kgo.RecordHeader {
	var out []kgo.RecordHeader
	for _, h := range list {
		if h.Key != key {
			out = append(out, h)
		}
	}
	return out
}

// TestRecordHeaders_Marker covers every combination of changed and unchanged
// views, in the default output and with emitMirrorMetadata on. A record in
// which both views changed, or whose marker does not describe it, fails: the
// destination never guesses.
func TestRecordHeaders_Marker(t *testing.T) {
	editedList := mirror.EncodeHeaders([]kgo.RecordHeader{{Key: "only", Value: []byte("list")}})
	for _, mirrorMode := range []bool{false, true} {
		mode := map[bool]string{false: "default", true: "mirror"}[mirrorMode]
		for name, tc := range map[string]struct {
			edit    func(opencdc.Metadata)
			want    []kgo.RecordHeader
			wantErr error
		}{
			"neither changed writes the list": {
				func(opencdc.Metadata) {}, testList, nil,
			},
			"entry edited": {
				func(m opencdc.Metadata) { m["kafka.header.r"] = "new" },
				[]kgo.RecordHeader{
					{Key: "r", Value: []byte("new")}, {Key: "x", Value: []byte("x1")},
					{Key: "bin", Value: []byte{0xff, 0xfe}}, {Key: "null", Value: nil}, {Key: "secret", Value: []byte("s")},
				}, nil,
			},
			"entry added": {
				func(m opencdc.Metadata) { m["kafka.header.zz"] = "z"; m["kafka.header.aa"] = "a" },
				append(append([]kgo.RecordHeader{}, testList...),
					kgo.RecordHeader{Key: "aa", Value: []byte("a")}, kgo.RecordHeader{Key: "zz", Value: []byte("z")}), nil,
			},
			"entry removed": {
				func(m opencdc.Metadata) { delete(m, "kafka.header.secret") },
				without(testList, "secret"), nil,
			},
			"binary entry removed": {
				func(m opencdc.Metadata) { delete(m, "kafka.header.bin") },
				without(testList, "bin"), nil,
			},
			"binary entry edited": {
				func(m opencdc.Metadata) {
					m["kafka.header.bin"] = map[bool]string{false: "text", true: mirror.EncodeEntryValue([]byte("text"))}[mirrorMode]
				},
				func() []kgo.RecordHeader {
					out := without(testList, "bin")
					return append(out[:3:3], append([]kgo.RecordHeader{{Key: "bin", Value: []byte("text")}}, out[3:]...)...)
				}(), nil,
			},
			"every entry removed removes every header the entries carry": {
				func(m opencdc.Metadata) {
					for k := range m {
						if len(k) > len(mirror.HeaderPrefix) && k[:len(mirror.HeaderPrefix)] == mirror.HeaderPrefix {
							delete(m, k)
						}
					}
				},
				// Binary values too, in both modes: with emitMirrorMetadata the
				// entry holds the base64 of the value.
				nil, nil,
			},
			"only the list changed writes the list": {
				func(m opencdc.Metadata) { m[mirror.Headers] = editedList },
				[]kgo.RecordHeader{{Key: "only", Value: []byte("list")}}, nil,
			},
			"both changed fails": {
				func(m opencdc.Metadata) { m[mirror.Headers] = editedList; delete(m, "kafka.header.secret") },
				nil, ErrCodeHeadersConflict,
			},
			"list removed fails": {
				func(m opencdc.Metadata) { delete(m, mirror.Headers) },
				nil, ErrCodeHeadersConflict,
			},
			"stale marker fails": {
				func(m opencdc.Metadata) {
					other := emitted([]kgo.RecordHeader{{Key: "another", Value: []byte("o")}}, mirrorMode)
					m[mirror.HeadersMarker] = other[mirror.HeadersMarker]
				},
				nil, ErrCodeHeadersConflict,
			},
			"malformed marker fails": {
				func(m opencdc.Metadata) { m[mirror.HeadersMarker] = "{" },
				nil, ErrCodeHeadersMarkerInvalid,
			},
			"marker of another version fails": {
				func(m opencdc.Metadata) { m[mirror.HeadersMarker] = `{"v":3,"list":"","entries":"","omitted":[]}` },
				nil, ErrCodeHeadersMarkerInvalid,
			},
			"malformed list fails": {
				func(m opencdc.Metadata) { m[mirror.Headers] = "not json" },
				nil, ErrCodeHeadersInvalid,
			},
		} {
			t.Run(mode+"/"+name, func(t *testing.T) {
				is := is.New(t)
				md := emitted(testList, mirrorMode)
				tc.edit(md)
				got, err := recordHeaders(hdrRecord(md))
				if tc.wantErr != nil {
					is.True(errors.Is(err, tc.wantErr))
					is.Equal(got, nil)
					return
				}
				is.NoErr(err)
				is.Equal(got, tc.want)
			})
		}
	}
}

// TestRecordHeaders_NoMarker: a record from a producer that predates the marker
// keeps the entries-agree-with-the-list rule.
func TestRecordHeaders_NoMarker(t *testing.T) {
	exact := mirror.EncodeHeaders([]kgo.RecordHeader{{Key: "a", Value: []byte("1")}, {Key: "bin", Value: []byte{0xff}}})
	for name, tc := range map[string]struct {
		md      opencdc.Metadata
		want    []kgo.RecordHeader
		wantErr error
	}{
		"agree (binary entry omitted)": {
			opencdc.Metadata{mirror.Headers: exact, "kafka.header.a": "1"},
			[]kgo.RecordHeader{{Key: "a", Value: []byte("1")}, {Key: "bin", Value: []byte{0xff}}}, nil,
		},
		"entry edited":  {opencdc.Metadata{mirror.Headers: exact, "kafka.header.a": "2"}, nil, ErrCodeHeadersConflict},
		"entry added":   {opencdc.Metadata{mirror.Headers: exact, "kafka.header.a": "1", "kafka.header.b": "x"}, nil, ErrCodeHeadersConflict},
		"entry removed": {opencdc.Metadata{mirror.Headers: exact}, nil, ErrCodeHeadersConflict},
		"entries only": {
			opencdc.Metadata{"kafka.header.z": "1", "kafka.header.a": "2"},
			[]kgo.RecordHeader{{Key: "a", Value: []byte("2")}, {Key: "z", Value: []byte("1")}}, nil,
		},
	} {
		t.Run(name, func(t *testing.T) {
			is := is.New(t)
			got, err := recordHeaders(hdrRecord(tc.md))
			if tc.wantErr != nil {
				is.True(errors.Is(err, tc.wantErr))
				is.Equal(got, nil)
				return
			}
			is.NoErr(err)
			is.Equal(got, tc.want)
		})
	}
}

// v1Marker builds a version 1 marker (no "b64"), as #383 emitted it.
func v1Marker(md opencdc.Metadata, headers []kgo.RecordHeader, omitted ...string) string {
	enc := make([]string, len(omitted))
	for i, k := range omitted {
		enc[i] = base64.StdEncoding.EncodeToString([]byte(k))
	}
	b, _ := json.Marshal(map[string]any{
		"v": 1, "list": mirror.ListDigest(md[mirror.Headers]), "entries": mirror.EntriesDigest(md), "omitted": enc,
	})
	return string(b)
}

// TestRecordHeaders_MarkerV1 keeps the version 1 semantics: a key the marker
// lists as omitted has no entry, its absence says nothing, and every other
// entry is the raw value.
func TestRecordHeaders_MarkerV1(t *testing.T) {
	is := is.New(t)
	list := []kgo.RecordHeader{{Key: "a", Value: []byte("1")}, {Key: "bin", Value: []byte{0xff}}, {Key: "b", Value: []byte("2")}}
	md := opencdc.Metadata{mirror.Headers: mirror.EncodeHeaders(list), "kafka.header.a": "1", "kafka.header.b": "2"}
	md[mirror.HeadersMarker] = v1Marker(md, list, "bin")

	got, err := recordHeaders(hdrRecord(md))
	is.NoErr(err)
	is.Equal(got, list)

	delete(md, "kafka.header.a")
	got, err = recordHeaders(hdrRecord(md))
	is.NoErr(err)
	is.Equal(got, []kgo.RecordHeader{{Key: "bin", Value: []byte{0xff}}, {Key: "b", Value: []byte("2")}})
}

func TestRecordHeaders_InvalidBase64InListedKeyFails(t *testing.T) {
	is := is.New(t)
	md := emitted(testList, true)
	md["kafka.header.bin"] = "not base64!"
	got, err := recordHeaders(hdrRecord(md))
	is.True(errors.Is(err, ErrCodeHeadersInvalid))
	is.Equal(got, nil)
}
