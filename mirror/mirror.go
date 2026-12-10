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
	"errors"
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
	// digest of kafka.headers and a digest of the per-key entries. It does not
	// start with HeaderPrefix, so it is never a header.
	HeadersMarker = "kafka.headers.marker"

	// HeaderPrefix is the prefix of the lossy kafka.header.<key> metadata
	// entries, which the destination reads only under allowLossyHeaders.
	HeaderPrefix = "kafka.header."

	// HeaderB64Prefix is the prefix of the entries of a header whose value is
	// not valid UTF-8 (emitMirrorMetadata on): kafka.headerb64.<name> holds the
	// standard padded base64 of the value. The destination always decodes this
	// namespace and never writes its text as a value. It does not start with
	// HeaderPrefix.
	HeaderB64Prefix = "kafka.headerb64."

	// HeaderKeyPrefix is the prefix of the entries of a header whose key is not
	// valid UTF-8 (emitMirrorMetadata on): kafka.headerkey.<key> carries the
	// key as unpadded base64url, and the value is the standard padded base64 of
	// the header value.
	HeaderKeyPrefix = "kafka.headerkey."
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

// Errors of DecodeEntries.
var (
	// ErrEntryInvalid is wrapped by DecodeEntries for an entry whose name or
	// value is not valid base64 where it must be.
	ErrEntryInvalid = errors.New("invalid kafka.header entry")
	// ErrEntryDuplicate is wrapped by DecodeEntries when one header key has
	// entries in more than one namespace, or twice in one.
	ErrEntryDuplicate = errors.New("duplicate kafka.header entry")
)

// DecodeEntries returns the per-key view of a record's metadata: header key to
// header value, from the three namespaces (kafka.header.<name>,
// kafka.headerb64.<name>, kafka.headerkey.<base64url key>). The base64 ones are
// decoded here, always, whether or not the record carries a marker, so encoded
// text is never taken for a value. A key in two namespaces fails with
// ErrEntryDuplicate and bad base64 with ErrEntryInvalid. nil when there are no
// entries.
func DecodeEntries(metadata map[string]string) (map[string]string, error) {
	var out map[string]string
	put := func(key, value string, from string) error {
		if _, dup := out[key]; dup {
			return fmt.Errorf("%w: a header has more than one entry (%s is one of them); keep one", ErrEntryDuplicate, from)
		}
		if out == nil {
			out = make(map[string]string)
		}
		out[key] = value
		return nil
	}
	for k, v := range metadata {
		switch {
		case strings.HasPrefix(k, HeaderPrefix):
			if err := put(strings.TrimPrefix(k, HeaderPrefix), v, k); err != nil {
				return nil, err
			}
		case strings.HasPrefix(k, HeaderB64Prefix):
			raw, err := base64.StdEncoding.Strict().DecodeString(v)
			if err != nil {
				return nil, fmt.Errorf("%w: %s must hold standard padded base64: %v", ErrEntryInvalid, k, err)
			}
			if err := put(strings.TrimPrefix(k, HeaderB64Prefix), string(raw), k); err != nil {
				return nil, err
			}
		case strings.HasPrefix(k, HeaderKeyPrefix):
			key, err := base64.RawURLEncoding.Strict().DecodeString(strings.TrimPrefix(k, HeaderKeyPrefix))
			if err != nil {
				return nil, fmt.Errorf("%w: the name of %s must be the unpadded base64url of the header key: %v", ErrEntryInvalid, k, err)
			}
			raw, err := base64.StdEncoding.Strict().DecodeString(v)
			if err != nil {
				return nil, fmt.Errorf("%w: %s must hold standard padded base64: %v", ErrEntryInvalid, k, err)
			}
			if err := put(string(key), string(raw), k); err != nil {
				return nil, err
			}
		}
	}
	return out, nil
}

// HasEncodedEntries reports whether the metadata has an entry in the
// kafka.headerb64. or kafka.headerkey. namespace.
func HasEncodedEntries(metadata map[string]string) bool {
	for k := range metadata {
		if strings.HasPrefix(k, HeaderB64Prefix) || strings.HasPrefix(k, HeaderKeyPrefix) {
			return true
		}
	}
	return false
}

// Marker versions. Version 1 (the first release) digests only the
// kafka.header.<name> entries and lists the keys the source left out of them.
// Version 2 digests the three namespaces and leaves nothing out. Both are read;
// the source writes version 2.
const (
	headersMarkerV1 = 1
	headersMarkerV2 = 2
)

// headersMarker is the JSON value of the HeadersMarker metadata entry.
type headersMarker struct {
	Version int `json:"v"`
	// List is the hex SHA-256 of the kafka.headers value as emitted.
	List string `json:"list"`
	// Entries is the hex SHA-256 of the per-key entries as emitted (see
	// EntriesDigest).
	Entries string `json:"entries"`
	// Omitted (version 1 only) is the base64 of each header key that has no
	// kafka.header.<key> entry as emitted, sorted.
	Omitted []string `json:"omitted,omitempty"`
}

// HeadersState is what a HeadersMarker says the source emitted.
type HeadersState struct {
	// Version is the marker version, 1 or 2.
	Version int
	// List and Entries are the digests of the emitted kafka.headers value and
	// of the emitted per-key entries.
	List, Entries string
	// Omitted (version 1) holds the header keys with no kafka.header.<key>
	// entry, whose absence says nothing.
	Omitted map[string]bool
}

// ListDigest returns the digest of a kafka.headers value.
func ListDigest(headers string) string {
	sum := sha256.Sum256([]byte(headers))
	return hex.EncodeToString(sum[:])
}

// EntriesDigest returns the digest of the per-key entries of a metadata map for
// a marker version: SHA-256 over the entries sorted by key, each as a length
// prefixed key and value, so no two different sets of entries share a digest
// by concatenation. Version 1 covers kafka.header.<key> only, version 2 all
// three namespaces.
func EntriesDigest(metadata map[string]string, version int) string {
	keys := make([]string, 0, len(metadata))
	for k := range metadata {
		if strings.HasPrefix(k, HeaderPrefix) ||
			(version >= headersMarkerV2 && (strings.HasPrefix(k, HeaderB64Prefix) || strings.HasPrefix(k, HeaderKeyPrefix))) {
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

// EncodeHeadersMarker returns the version 2 HeadersMarker value for a record
// whose metadata the source has finished building: metadata must already hold
// kafka.headers and every per-key entry it will emit.
func EncodeHeadersMarker(metadata map[string]string) string {
	b, err := json.Marshal(headersMarker{
		Version: headersMarkerV2,
		List:    ListDigest(metadata[Headers]),
		Entries: EntriesDigest(metadata, headersMarkerV2),
	})
	if err != nil {
		panic(fmt.Errorf("error marshaling %s: %w", HeadersMarker, err)) // cannot happen: strings and ints
	}
	return string(b)
}

// DecodeHeadersMarker decodes a HeadersMarker value strictly: unknown fields,
// another version, a digest that is not 64 hex characters, "omitted" in version
// 2, a key that is not standard padded base64 and trailing content all fail.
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
	if m.Version != headersMarkerV1 && m.Version != headersMarkerV2 {
		return HeadersState{}, fmt.Errorf("invalid %s: unsupported version %d", HeadersMarker, m.Version)
	}
	if m.Version == headersMarkerV2 && len(m.Omitted) > 0 {
		return HeadersState{}, fmt.Errorf("invalid %s: \"omitted\" is a version 1 field", HeadersMarker)
	}
	for _, d := range []string{m.List, m.Entries} {
		if b, err := hex.DecodeString(d); err != nil || len(b) != sha256.Size {
			return HeadersState{}, fmt.Errorf("invalid %s: digest %q is not a SHA-256 in hex", HeadersMarker, d)
		}
	}
	st := HeadersState{Version: m.Version, List: m.List, Entries: m.Entries, Omitted: make(map[string]bool, len(m.Omitted))}
	for _, k := range m.Omitted {
		key, err := base64.StdEncoding.Strict().DecodeString(k)
		if err != nil {
			return HeadersState{}, fmt.Errorf("invalid %s: omitted key is not standard padded base64: %w", HeadersMarker, err)
		}
		st.Omitted[string(key)] = true
	}
	return st, nil
}

// EncodeEntryValue returns the standard padded base64 of a header value, the
// value of a kafka.headerb64.<name> or kafka.headerkey.<key> entry.
func EncodeEntryValue(value []byte) string { return base64.StdEncoding.EncodeToString(value) }

// EncodeEntryKey returns the name part of a kafka.headerkey.<key> entry: the
// unpadded base64url of the header key.
func EncodeEntryKey(key string) string { return base64.RawURLEncoding.EncodeToString([]byte(key)) }
