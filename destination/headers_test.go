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
	"strings"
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

// entryName returns the metadata key of a header's per-key entry and its value
// the way the Kafka source emits it (emitMirrorMetadata puts a value or key
// that is not valid UTF-8 in a base64 namespace; the default output keeps the
// raw bytes under kafka.header.).
func entryName(h kgo.RecordHeader, mirrorMode bool) (string, string) {
	switch {
	case mirrorMode && !utf8.ValidString(h.Key):
		return mirror.HeaderKeyPrefix + mirror.EncodeEntryKey(h.Key), mirror.EncodeEntryValue(h.Value)
	case mirrorMode && !utf8.Valid(h.Value):
		return mirror.HeaderB64Prefix + h.Key, mirror.EncodeEntryValue(h.Value)
	default:
		return mirror.HeaderPrefix + h.Key, string(h.Value)
	}
}

// emitted builds the metadata the Kafka source emits for headers: the list, the
// per-key entries (last value of each key) and the marker.
func emitted(headers []kgo.RecordHeader, mirrorMode bool) opencdc.Metadata {
	md := opencdc.Metadata{mirror.Headers: mirror.EncodeHeaders(headers)}
	last := map[string]kgo.RecordHeader{}
	for _, h := range headers {
		last[h.Key] = h
	}
	for _, h := range last {
		k, v := entryName(h, mirrorMode)
		md[k] = v
	}
	md[mirror.HeadersMarker] = mirror.EncodeHeadersMarker(md)
	return md
}

var binKey = string([]byte{0xff, 0xfe})

var testList = []kgo.RecordHeader{
	{Key: "r", Value: []byte("1")},
	{Key: "x", Value: []byte("x1")},
	{Key: "r", Value: []byte("2")},
	{Key: "bin", Value: []byte{0xff, 0xfe}},
	{Key: "null", Value: nil},
	{Key: "secret", Value: []byte("s")},
	{Key: binKey, Value: []byte("kv")},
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

// replaced returns list with every value of key replaced by value, at the key's
// first position.
func replaced(list []kgo.RecordHeader, key string, value []byte) []kgo.RecordHeader {
	var out []kgo.RecordHeader
	done := false
	for _, h := range list {
		switch {
		case h.Key != key:
			out = append(out, h)
		case !done:
			out = append(out, kgo.RecordHeader{Key: key, Value: value})
			done = true
		}
	}
	return out
}

// TestRecordHeaders_Marker covers every combination of changed and unchanged
// views, in the default output and with emitMirrorMetadata on (binary values and
// keys in the base64 namespaces). A record in which both views changed, or whose
// marker does not describe it, fails: the destination never guesses.
func TestRecordHeaders_Marker(t *testing.T) {
	editedList := mirror.EncodeHeaders([]kgo.RecordHeader{{Key: "only", Value: []byte("list")}})
	for _, mirrorMode := range []bool{false, true} {
		mode := map[bool]string{false: "default", true: "mirror"}[mirrorMode]
		name := func(h kgo.RecordHeader) string { k, _ := entryName(h, mirrorMode); return k }
		binEntry := name(kgo.RecordHeader{Key: "bin", Value: []byte{0xff}})
		keyEntry := name(kgo.RecordHeader{Key: binKey})
		for tname, tc := range map[string]struct {
			edit    func(opencdc.Metadata)
			want    []kgo.RecordHeader
			wantErr error
		}{
			"neither changed writes the list": {
				func(opencdc.Metadata) {}, testList, nil,
			},
			"entry edited": {
				func(m opencdc.Metadata) { m["kafka.header.r"] = "new" },
				replaced(testList, "r", []byte("new")), nil,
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
			"binary value entry removed": {
				func(m opencdc.Metadata) { delete(m, binEntry) },
				without(testList, "bin"), nil,
			},
			"binary key entry removed": {
				func(m opencdc.Metadata) { delete(m, keyEntry) },
				without(testList, binKey), nil,
			},
			"binary value entry edited": {
				func(m opencdc.Metadata) {
					m[binEntry] = map[bool]string{false: "text", true: mirror.EncodeEntryValue([]byte("text"))}[mirrorMode]
				},
				replaced(testList, "bin", []byte("text")), nil,
			},
			"binary key entry edited": {
				func(m opencdc.Metadata) {
					m[keyEntry] = map[bool]string{false: "kv2", true: mirror.EncodeEntryValue([]byte("kv2"))}[mirrorMode]
				},
				replaced(testList, binKey, []byte("kv2")), nil,
			},
			"binary entries added in the base64 namespaces": {
				func(m opencdc.Metadata) {
					m[mirror.HeaderB64Prefix+"addb"] = mirror.EncodeEntryValue([]byte{0xff, 0x00})
					m[mirror.HeaderKeyPrefix+mirror.EncodeEntryKey("\xfe\xfd")] = mirror.EncodeEntryValue([]byte("v"))
				},
				append(append([]kgo.RecordHeader{}, testList...),
					kgo.RecordHeader{Key: "addb", Value: []byte{0xff, 0x00}}, kgo.RecordHeader{Key: "\xfe\xfd", Value: []byte("v")}), nil,
			},
			"every entry removed removes every header": {
				func(m opencdc.Metadata) {
					for k := range m {
						if k != mirror.Headers && k != mirror.HeadersMarker {
							delete(m, k)
						}
					}
				},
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
					another := emitted([]kgo.RecordHeader{{Key: "another", Value: []byte("o")}}, mirrorMode)
					m[mirror.HeadersMarker] = another[mirror.HeadersMarker]
				},
				nil, ErrCodeHeadersConflict,
			},
			"malformed marker fails": {
				func(m opencdc.Metadata) { m[mirror.HeadersMarker] = "{" },
				nil, ErrCodeHeadersMarkerInvalid,
			},
			"marker of another version fails": {
				func(m opencdc.Metadata) { m[mirror.HeadersMarker] = `{"v":3,"list":"","entries":""}` },
				nil, ErrCodeHeadersMarkerInvalid,
			},
			"malformed list fails": {
				func(m opencdc.Metadata) { m[mirror.Headers] = "not json" },
				nil, ErrCodeHeadersInvalid,
			},
			"invalid base64 in a base64 entry fails": {
				func(m opencdc.Metadata) { m[mirror.HeaderB64Prefix+"x"] = "not base64!" },
				nil, ErrCodeHeadersInvalid,
			},
			"a key in two namespaces fails": {
				func(m opencdc.Metadata) { m[mirror.HeaderB64Prefix+"x"] = "AA==" },
				nil, ErrCodeHeadersConflict,
			},
		} {
			t.Run(mode+"/"+tname, func(t *testing.T) {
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

// TestRecordHeaders_NoMarker: a record without a marker never gets the base64
// namespaces written as text, and the entries must agree with the list.
func TestRecordHeaders_NoMarker(t *testing.T) {
	exact := mirror.EncodeHeaders([]kgo.RecordHeader{{Key: "a", Value: []byte("1")}, {Key: "bin", Value: []byte{0xff}}})
	for name, tc := range map[string]struct {
		md      opencdc.Metadata
		want    []kgo.RecordHeader
		wantErr error
	}{
		"agree (binary entry omitted by an older source)": {
			opencdc.Metadata{mirror.Headers: exact, "kafka.header.a": "1"},
			[]kgo.RecordHeader{{Key: "a", Value: []byte("1")}, {Key: "bin", Value: []byte{0xff}}}, nil,
		},
		"agree (base64 entry)": {
			opencdc.Metadata{mirror.Headers: exact, "kafka.header.a": "1", mirror.HeaderB64Prefix + "bin": "/w=="},
			[]kgo.RecordHeader{{Key: "a", Value: []byte("1")}, {Key: "bin", Value: []byte{0xff}}}, nil,
		},
		"base64 entry edited": {
			opencdc.Metadata{mirror.Headers: exact, "kafka.header.a": "1", mirror.HeaderB64Prefix + "bin": "/g=="},
			nil, ErrCodeHeadersConflict,
		},
		"entry edited":  {opencdc.Metadata{mirror.Headers: exact, "kafka.header.a": "2"}, nil, ErrCodeHeadersConflict},
		"entry added":   {opencdc.Metadata{mirror.Headers: exact, "kafka.header.a": "1", "kafka.header.b": "x"}, nil, ErrCodeHeadersConflict},
		"entry removed": {opencdc.Metadata{mirror.Headers: exact}, nil, ErrCodeHeadersConflict},
		"entries only": {
			opencdc.Metadata{"kafka.header.z": "1", "kafka.header.a": "2"},
			[]kgo.RecordHeader{{Key: "a", Value: []byte("2")}, {Key: "z", Value: []byte("1")}}, nil,
		},
		"base64 entries only decode, never written as text": {
			opencdc.Metadata{mirror.HeaderB64Prefix + "bin": "//4AgA==", mirror.HeaderKeyPrefix + mirror.EncodeEntryKey("\xff"): "AQ=="},
			[]kgo.RecordHeader{{Key: "bin", Value: []byte{0xff, 0xfe, 0x00, 0x80}}, {Key: "\xff", Value: []byte{1}}}, nil,
		},
		"base64 entry that is not base64 fails": {
			opencdc.Metadata{mirror.HeaderB64Prefix + "bin": "not base64!"}, nil, ErrCodeHeadersInvalid,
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

// v1Marker builds a version 1 marker, as the first release emitted it (digest of
// the kafka.header.<key> entries only, with the keys it left out).
func v1Marker(md opencdc.Metadata, omitted ...string) string {
	enc := make([]string, len(omitted))
	for i, k := range omitted {
		enc[i] = base64.StdEncoding.EncodeToString([]byte(k))
	}
	b, _ := json.Marshal(map[string]any{
		"v": 1, "list": mirror.ListDigest(md[mirror.Headers]), "entries": mirror.EntriesDigest(md, 1), "omitted": enc,
	})
	return string(b)
}

// TestRecordHeaders_MarkerV1 keeps the version 1 semantics: a key the marker
// lists as omitted has no entry and its absence says nothing; every other
// entry is the raw value. An entry in a base64 namespace on a version 1 record
// is an added entry, and is decoded.
func TestRecordHeaders_MarkerV1(t *testing.T) {
	is := is.New(t)
	list := []kgo.RecordHeader{{Key: "a", Value: []byte("1")}, {Key: "bin", Value: []byte{0xff}}, {Key: "b", Value: []byte("2")}}
	md := opencdc.Metadata{mirror.Headers: mirror.EncodeHeaders(list), "kafka.header.a": "1", "kafka.header.b": "2"}
	md[mirror.HeadersMarker] = v1Marker(md, "bin")

	got, err := recordHeaders(hdrRecord(md))
	is.NoErr(err)
	is.Equal(got, list)

	edited := opencdc.Metadata{}
	for k, v := range md {
		edited[k] = v
	}
	delete(edited, "kafka.header.a")
	got, err = recordHeaders(hdrRecord(edited))
	is.NoErr(err)
	is.Equal(got, []kgo.RecordHeader{{Key: "bin", Value: []byte{0xff}}, {Key: "b", Value: []byte("2")}})

	md[mirror.HeaderB64Prefix+"added"] = "AQI="
	got, err = recordHeaders(hdrRecord(md))
	is.NoErr(err)
	is.Equal(got, append(append([]kgo.RecordHeader{}, list...), kgo.RecordHeader{Key: "added", Value: []byte{1, 2}}))
}

// TestRecordHeaders_ConflictMessageIsAccurate pins the advice in the
// KAFKA_HEADERS_CONFLICT error of a record whose list and entries both changed.
// The text once said to remove kafka.headers.marker "to write what is there";
// without a marker the entries must still agree with the list, so that advice
// failed with the same code. The test asserts the wording and that each
// action it names does what it says.
func TestRecordHeaders_ConflictMessageIsAccurate(t *testing.T) {
	editedList := mirror.EncodeHeaders([]kgo.RecordHeader{{Key: "only", Value: []byte("list")}})
	bothChanged := func() opencdc.Metadata {
		md := emitted(testList, false)
		md[mirror.Headers] = editedList
		delete(md, "kafka.header.secret")
		return md
	}

	t.Run("message", func(t *testing.T) {
		is := is.New(t)
		_, err := recordHeaders(hdrRecord(bothChanged()))
		is.True(errors.Is(err, ErrCodeHeadersConflict))
		msg := err.Error()
		is.True(strings.Contains(msg, "undo the edit to one of them"))
		is.True(strings.Contains(msg, "Removing kafka.headers.marker alone does not help"))
		is.True(!strings.Contains(msg, "to write what is there"))
	})

	t.Run("removing the marker alone still conflicts", func(t *testing.T) {
		is := is.New(t)
		md := bothChanged()
		delete(md, mirror.HeadersMarker)
		_, err := recordHeaders(hdrRecord(md))
		is.True(errors.Is(err, ErrCodeHeadersConflict))
	})

	t.Run("undoing the entry edit writes the list", func(t *testing.T) {
		is := is.New(t)
		md := emitted(testList, false)
		md[mirror.Headers] = editedList
		got, err := recordHeaders(hdrRecord(md))
		is.NoErr(err)
		is.Equal(got, []kgo.RecordHeader{{Key: "only", Value: []byte("list")}})
	})

	t.Run("undoing the list edit applies the entry edit", func(t *testing.T) {
		is := is.New(t)
		md := emitted(testList, false)
		delete(md, "kafka.header.secret")
		got, err := recordHeaders(hdrRecord(md))
		is.NoErr(err)
		is.Equal(got, without(testList, "secret"))
	})

	t.Run("removing the list and the marker writes the entries only", func(t *testing.T) {
		is := is.New(t)
		md := bothChanged()
		delete(md, mirror.Headers)
		delete(md, mirror.HeadersMarker)
		got, err := recordHeaders(hdrRecord(md))
		is.NoErr(err)
		is.True(len(got) > 0)
	})

	t.Run("list gone with the marker present says to remove both", func(t *testing.T) {
		is := is.New(t)
		md := emitted(testList, false)
		delete(md, mirror.Headers)
		_, err := recordHeaders(hdrRecord(md))
		is.True(errors.Is(err, ErrCodeHeadersConflict))
		is.True(strings.Contains(err.Error(), "to write the kafka.header.<key> entries only"))
		delete(md, mirror.HeadersMarker)
		_, err = recordHeaders(hdrRecord(md))
		is.NoErr(err)
	})
}
