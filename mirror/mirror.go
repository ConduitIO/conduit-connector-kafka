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

// Package mirror holds the shared lossless Kafka-to-Kafka mirror metadata
// format: the metadata key names, the strict codec for kafka.headers, and the
// parsers for the other keys. The source writes the keys and the destination
// reads them, so the format is defined once here. See the kafka mirror
// passthrough design in ConduitIO/conduit.
package mirror

import (
	"crypto/sha256"
	"encoding/base64"
	"encoding/binary"
	"encoding/hex"
	"fmt"
	"io"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/goccy/go-json"
	"github.com/twmb/franz-go/pkg/kgo"
)

// Metadata keys. The source emits these only when emitMirrorMetadata is on,
// and the destination reads them only when mirror is on.
const (
	Partition     = "kafka.partition"
	Partitions    = "kafka.partitions"
	Offset        = "kafka.offset"
	Timestamp     = "kafka.timestamp"
	TimestampType = "kafka.timestamp.type"
	Headers       = "kafka.headers"
	KeyNull       = "kafka.key.null"
	ValueNull     = "kafka.value.null"

	// HeadersMarker records what the source emitted for the headers of a
	// record, so a destination can tell which view a processor changed: a
	// digest of kafka.headers, a digest of the kafka.header.<key> entries, and
	// the keys the source left out of the entries. See HeadersMarkerValue. It
	// does not start with HeaderPrefix, so it is never a header.
	HeadersMarker = "kafka.headers.marker"

	// HeaderPrefix is the prefix of the lossy kafka.header.<key> metadata
	// entries, which the destination reads only under allowLossyHeaders.
	HeaderPrefix = "kafka.header."
)

// header is one element of the kafka.headers JSON array. K is base64 of the
// header key bytes; V is base64 of the header value bytes, or nil for a null
// header value. Pointers distinguish a missing field (nil) from a field whose
// base64 encoding is the empty string (an empty key or value).
type header struct {
	K *string `json:"k"`
	V *string `json:"v"`
}

// EncodeHeaders encodes headers into the kafka.headers JSON value. The order is
// preserved and repeated keys are separate elements. A null header value
// encodes as JSON null; an empty one as the empty string. It panics only on
// conditions that cannot happen (base64 of bytes and JSON marshaling of strings
// cannot fail).
func EncodeHeaders(headers []kgo.RecordHeader) string {
	out := make([]header, len(headers))
	for i, h := range headers {
		k := base64.StdEncoding.EncodeToString([]byte(h.Key))
		out[i].K = &k
		if h.Value != nil {
			v := base64.StdEncoding.EncodeToString(h.Value)
			out[i].V = &v
		}
	}
	b, err := json.Marshal(out)
	if err != nil {
		panic(fmt.Errorf("error marshaling kafka.headers: %w", err))
	}
	return string(b)
}

// DecodeHeaders decodes the kafka.headers JSON value strictly. Malformed input
// fails: invalid JSON, unknown fields, a missing "k", a non-string "k"/"v"
// (other than a null "v"), base64 that is not standard padded, and any trailing
// content after the array. A null "v" decodes to a nil header value; the empty
// string decodes to an empty non-nil value.
func DecodeHeaders(s string) ([]kgo.RecordHeader, error) {
	dec := json.NewDecoder(strings.NewReader(s))
	dec.DisallowUnknownFields()

	var hs []header
	if err := dec.Decode(&hs); err != nil {
		return nil, fmt.Errorf("invalid kafka.headers: %w", err)
	}
	// The second Decode must find nothing: it rejects trailing data after the
	// array, which Decode alone would leave unread.
	var extra any
	if err := dec.Decode(&extra); err != io.EOF {
		return nil, fmt.Errorf("invalid kafka.headers: trailing data after the array")
	}

	out := make([]kgo.RecordHeader, len(hs))
	for i, h := range hs {
		if h.K == nil {
			return nil, fmt.Errorf("invalid kafka.headers: element %d has no \"k\"", i)
		}
		key, err := base64.StdEncoding.Strict().DecodeString(*h.K)
		if err != nil {
			return nil, fmt.Errorf("invalid kafka.headers: element %d key is not standard padded base64: %w", i, err)
		}
		out[i].Key = string(key)
		if h.V != nil {
			value, err := base64.StdEncoding.Strict().DecodeString(*h.V)
			if err != nil {
				return nil, fmt.Errorf("invalid kafka.headers: element %d value is not standard padded base64: %w", i, err)
			}
			out[i].Value = value
		}
	}
	return out, nil
}

// ParsePartition parses a decimal Kafka partition number.
func ParsePartition(s string) (int32, error) {
	n, err := strconv.ParseInt(s, 10, 32)
	if err != nil {
		return 0, fmt.Errorf("not a decimal partition number: %w", err)
	}
	if n < 0 {
		return 0, fmt.Errorf("negative partition number")
	}
	return int32(n), nil
}

// ParseTimestamp parses kafka.timestamp, milliseconds since epoch.
func ParseTimestamp(s string) (time.Time, error) {
	ms, err := strconv.ParseInt(s, 10, 64)
	if err != nil {
		return time.Time{}, fmt.Errorf("not a decimal millisecond timestamp: %w", err)
	}
	return time.UnixMilli(ms), nil
}

// ParseNullMarker parses a kafka.key.null / kafka.value.null value.
func ParseNullMarker(s string) (bool, error) {
	switch s {
	case "true":
		return true, nil
	case "false":
		return false, nil
	default:
		return false, fmt.Errorf("not a boolean null marker")
	}
}

// headersMarkerVersion is the version of the HeadersMarker format the source
// writes. Version 1 (no "b64") is still read.
const headersMarkerVersion = 2

// headersMarker is the JSON value of the HeadersMarker metadata entry.
type headersMarker struct {
	Version int `json:"v"`
	// List is the hex SHA-256 of the kafka.headers value as emitted.
	List string `json:"list"`
	// Entries is the hex SHA-256 of the kafka.header.<key> entries as emitted
	// (see EntriesDigest).
	Entries string `json:"entries"`
	// Omitted is the base64 of each header key that has no kafka.header.<key>
	// entry as emitted, sorted: with emitMirrorMetadata on the source omits
	// the entry of a key or value that is not valid UTF-8.
	Omitted []string `json:"omitted"`
	// Encoded is the base64 of each header key whose kafka.header.<key> entry
	// holds the standard padded base64 of the header value instead of its bytes,
	// sorted: with emitMirrorMetadata on, a value that is not valid UTF-8 cannot
	// be a protobuf string, so it is emitted this way and a processor can still
	// edit or delete the entry. Version 2.
	Encoded []string `json:"b64,omitempty"`
}

// HeadersState is what a HeadersMarker says the source emitted.
type HeadersState struct {
	// List and Entries are the digests of the emitted kafka.headers value and
	// of the emitted kafka.header.<key> entries.
	List, Entries string
	// Omitted holds the header keys with no kafka.header.<key> entry.
	Omitted map[string]bool
	// Encoded holds the header keys whose entry is base64 of the value.
	Encoded map[string]bool
}

// ListDigest returns the digest of a kafka.headers value.
func ListDigest(headers string) string {
	sum := sha256.Sum256([]byte(headers))
	return hex.EncodeToString(sum[:])
}

// EntriesDigest returns the digest of the kafka.header.<key> entries of a
// metadata map: SHA-256 over the entries sorted by key, each as a length
// prefixed key and value, so no two different sets of entries share a digest
// by concatenation.
func EntriesDigest(metadata map[string]string) string {
	keys := make([]string, 0, len(metadata))
	for k := range metadata {
		if strings.HasPrefix(k, HeaderPrefix) {
			keys = append(keys, k)
		}
	}
	sort.Strings(keys)
	h := sha256.New()
	var n [binary.MaxVarintLen64]byte
	for _, k := range keys {
		for _, part := range []string{k, metadata[k]} {
			h.Write(n[:binary.PutUvarint(n[:], uint64(len(part)))])
			h.Write([]byte(part))
		}
	}
	return hex.EncodeToString(h.Sum(nil))
}

// EncodeHeadersMarker returns the HeadersMarker value for a record whose
// metadata the source has finished building: metadata must already hold
// kafka.headers and the kafka.header.<key> entries it will emit, and headers
// are the record's Kafka headers. encoded lists the header keys whose entry the
// source emitted as base64 of the value (see EncodeEntryValue).
func EncodeHeadersMarker(metadata map[string]string, headers []kgo.RecordHeader, encoded []string) string {
	m := headersMarker{
		Version: headersMarkerVersion,
		List:    ListDigest(metadata[Headers]),
		Entries: EntriesDigest(metadata),
		Omitted: []string{},
	}
	seen := make(map[string]bool, len(headers))
	for _, h := range headers {
		if seen[h.Key] {
			continue
		}
		seen[h.Key] = true
		if _, ok := metadata[HeaderPrefix+h.Key]; !ok {
			m.Omitted = append(m.Omitted, base64.StdEncoding.EncodeToString([]byte(h.Key)))
		}
	}
	sort.Strings(m.Omitted)
	for _, k := range encoded {
		m.Encoded = append(m.Encoded, base64.StdEncoding.EncodeToString([]byte(k)))
	}
	sort.Strings(m.Encoded)
	b, err := json.Marshal(m)
	if err != nil {
		panic(fmt.Errorf("error marshaling %s: %w", HeadersMarker, err)) // cannot happen: strings and ints
	}
	return string(b)
}

// DecodeHeadersMarker decodes a HeadersMarker value strictly: unknown fields,
// another version, a digest that is not 64 hex characters, a key that is not
// standard padded base64 and trailing content all fail.
func DecodeHeadersMarker(s string) (HeadersState, error) {
	dec := json.NewDecoder(strings.NewReader(s))
	dec.DisallowUnknownFields()
	var m headersMarker
	if err := dec.Decode(&m); err != nil {
		return HeadersState{}, fmt.Errorf("invalid %s: %w", HeadersMarker, err)
	}
	var extra any
	if err := dec.Decode(&extra); err != io.EOF {
		return HeadersState{}, fmt.Errorf("invalid %s: trailing data", HeadersMarker)
	}
	if m.Version != 1 && m.Version != headersMarkerVersion {
		return HeadersState{}, fmt.Errorf("invalid %s: unsupported version %d", HeadersMarker, m.Version)
	}
	for _, d := range []string{m.List, m.Entries} {
		if b, err := hex.DecodeString(d); err != nil || len(b) != sha256.Size {
			return HeadersState{}, fmt.Errorf("invalid %s: digest %q is not a SHA-256 in hex", HeadersMarker, d)
		}
	}
	st := HeadersState{List: m.List, Entries: m.Entries, Omitted: make(map[string]bool, len(m.Omitted))}
	for _, k := range m.Omitted {
		key, err := base64.StdEncoding.Strict().DecodeString(k)
		if err != nil {
			return HeadersState{}, fmt.Errorf("invalid %s: omitted key is not standard padded base64: %w", HeadersMarker, err)
		}
		st.Omitted[string(key)] = true
	}
	if len(m.Encoded) > 0 {
		if m.Version < 2 {
			return HeadersState{}, fmt.Errorf("invalid %s: \"b64\" needs version 2", HeadersMarker)
		}
		st.Encoded = make(map[string]bool, len(m.Encoded))
		for _, k := range m.Encoded {
			key, err := base64.StdEncoding.Strict().DecodeString(k)
			if err != nil {
				return HeadersState{}, fmt.Errorf("invalid %s: b64 key is not standard padded base64: %w", HeadersMarker, err)
			}
			st.Encoded[string(key)] = true
		}
	}
	return st, nil
}

// EncodeEntryValue returns the kafka.header.<key> entry value for a header
// value that is not valid UTF-8: its standard padded base64. DecodeEntryValue
// reverses it.
func EncodeEntryValue(value []byte) string { return base64.StdEncoding.EncodeToString(value) }

// DecodeEntryValue reverses EncodeEntryValue and fails on anything that is not
// standard padded base64.
func DecodeEntryValue(s string) ([]byte, error) {
	b, err := base64.StdEncoding.Strict().DecodeString(s)
	if err != nil {
		return nil, fmt.Errorf("not standard padded base64: %w", err)
	}
	return b, nil
}
