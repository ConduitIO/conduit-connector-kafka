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
	"fmt"
	"sort"
	"unicode/utf8"

	"github.com/conduitio/conduit-commons/opencdc"
	"github.com/conduitio/conduit-connector-kafka/mirror"
	"github.com/twmb/franz-go/pkg/kgo"
)

// recordHeaders builds the Kafka headers of a record outside mirror mode.
//
// Only the per-key entries (`kafka.header.<name>`, `kafka.headerb64.<name>`
// and `kafka.headerkey.<base64url key>`, see mirror.DecodeEntries),
// `kafka.headers` and `kafka.headers.marker` are read. Conduit-internal metadata (opencdc.*,
// conduit.*) and every other metadata key are never written as a header.
//
// There are two encodings, the two the source emits:
//
//   - kafka.headers: the exact header list. Order, repeated keys, binary keys
//     and values and a null value (nil) against an empty one all round-trip
//     exactly.
//   - kafka.header.<k>: one entry per key. The source keeps the last value of
//     a repeated key and cannot tell a null value from an empty one.
//
// Without kafka.headers (a record from another producer) the entries are all
// there is: one header per entry, ordered by key, each value the entry's bytes
// verbatim (binary included), an empty entry an empty non-nil value.
//
// With kafka.headers the source also emitted kafka.headers.marker: a digest of
// each view as emitted and the keys it left out of the entries. The
// destination compares the digests with what it received, so it never guesses
// which view a processor meant:
//
//   - neither changed: the list is written;
//   - only the entries changed: the edit, add or remove is applied to the list
//     (reconcileHeaders);
//   - only the list changed: the list is written;
//   - both changed, a marker that does not match this record, or a missing
//     list: ErrCodeHeadersConflict.
//
// A kafka.headers without a marker (written by a source that predates it) has
// no digest to compare, so the entries must agree with it, as far as the
// source emits them (see checkEntriesAgree), or the record fails with
// ErrCodeHeadersConflict. A malformed list is ErrCodeHeadersInvalid and a
// malformed marker ErrCodeHeadersMarkerInvalid.
//
// Invariant 6: headers are data. There is no path that drops or rewrites one
// the user did not edit, and none that guesses between two edits.
func recordHeaders(r opencdc.Record) ([]kgo.RecordHeader, error) {
	entries, err := decodeEntries(r.Metadata)
	if err != nil {
		return nil, err
	}

	markerValue, hasMarker := r.Metadata[mirror.HeadersMarker]
	listValue, hasList := r.Metadata[mirror.Headers]

	var state mirror.HeadersState
	if hasMarker {
		state, err = mirror.DecodeHeadersMarker(markerValue)
		if err != nil {
			return nil, fmt.Errorf("%w: %v; fix or remove the %s metadata entry",
				ErrCodeHeadersMarkerInvalid, err, mirror.HeadersMarker)
		}
		if !hasList {
			return nil, fmt.Errorf("%w: %s is gone but %s says the source emitted it; remove %s too to write the %s<key> entries only (remove them as well to send no headers)",
				ErrCodeHeadersConflict, mirror.Headers, mirror.HeadersMarker, mirror.HeadersMarker, mirror.HeaderPrefix)
		}
	}
	if !hasList {
		return entryHeaders(entries, nil), nil
	}

	list, err := mirror.DecodeHeaders(listValue)
	if err != nil {
		return nil, fmt.Errorf("%w: %v; fix or remove the %s metadata entry",
			ErrCodeHeadersInvalid, err, mirror.Headers)
	}
	if !hasMarker {
		if err := checkEntriesAgree(entries, list); err != nil {
			return nil, err
		}
		return list, nil
	}

	listChanged := mirror.ListDigest(listValue) != state.List
	entriesChanged := mirror.EntriesDigest(r.Metadata, state.Version) != state.Entries
	// A version 1 digest covers kafka.header.<key> only, so an entry in another
	// namespace is an entry the source did not emit.
	if state.Version == 1 && mirror.HasEncodedEntries(r.Metadata) {
		entriesChanged = true
	}
	switch {
	case listChanged && entriesChanged:
		// Removing the marker is not a way out: without one the list is written
		// only if the entries agree with it (checkEntriesAgree), so a record
		// whose two views differ fails there with the same code. The two ways
		// out are to undo the edit to one view, which leaves one changed view
		// (the cases below), or to remove the list and the marker, which writes
		// the entries only. headers_test.go asserts this text.
		return nil, fmt.Errorf("%w: both %s and the %s<key> entries changed since the source emitted them; "+
			"undo the edit to one of them so only one view differs from what the source emitted. "+
			"Removing %s alone does not help: without it the list is written only if the entries agree with it",
			ErrCodeHeadersConflict, mirror.Headers, mirror.HeaderPrefix, mirror.HeadersMarker)
	case entriesChanged:
		return reconcileHeaders(list, entries, state.Omitted), nil
	default:
		return list, nil
	}
}

// checkEntriesAgree fails a record whose kafka.header.<k> entries disagree
// with its kafka.headers when there is no marker to say which of them changed.
// The last value of each key is the entry the source emits; an absent entry
// agrees only for a key or value that is not valid UTF-8, which the source
// omits with emitMirrorMetadata on.
func checkEntriesAgree(entries map[string]string, list []kgo.RecordHeader) error {
	last := make(map[string][]byte, len(list))
	for _, h := range list {
		last[h.Key] = h.Value
	}
	for k, v := range entries {
		if want, ok := last[k]; !ok || string(want) != v {
			return fmt.Errorf("%w: %s%s does not match %s and there is no %s to say which changed; edit both or remove %s",
				ErrCodeHeadersConflict, mirror.HeaderPrefix, k, mirror.Headers, mirror.HeadersMarker, mirror.Headers)
		}
	}
	for k, v := range last {
		if !utf8.ValidString(k) || !utf8.ValidString(string(v)) {
			continue
		}
		if _, ok := entries[k]; !ok {
			return fmt.Errorf("%w: %s%s is missing but %s carries it and there is no %s to say which changed; edit both or remove %s",
				ErrCodeHeadersConflict, mirror.HeaderPrefix, k, mirror.Headers, mirror.HeadersMarker, mirror.Headers)
		}
	}
	return nil
}

// decodeEntries decodes the per-key entries of a record (mirror.DecodeEntries)
// and gives a failure its code: one key in more than one namespace is
// ErrCodeHeadersConflict, anything else ErrCodeHeadersInvalid. Every path that
// reads the entries goes through it, so a record gets one code on all of them.
func decodeEntries(metadata opencdc.Metadata) (map[string]string, error) {
	entries, err := mirror.DecodeEntries(metadata)
	if err != nil {
		code := ErrCodeHeadersInvalid
		if errors.Is(err, mirror.ErrEntryDuplicate) {
			code = ErrCodeHeadersConflict
		}
		return nil, fmt.Errorf("%w: %v", code, err)
	}
	return entries, nil
}

// entryHeaders returns one header per entry, ordered by key, skipping the keys
// in skip.
func entryHeaders(entries map[string]string, skip map[string]bool) []kgo.RecordHeader {
	keys := make([]string, 0, len(entries))
	for k := range entries {
		if !skip[k] {
			keys = append(keys, k)
		}
	}
	if len(keys) == 0 {
		return nil
	}
	sort.Strings(keys)
	out := make([]kgo.RecordHeader, len(keys))
	for i, k := range keys {
		out[i] = kgo.RecordHeader{Key: k, Value: []byte(entries[k])}
	}
	return out
}

// reconcileHeaders merges the exact list with the per-key entries a processor
// may have edited:
//
//   - an entry equal to the last value of its key in the list is unchanged:
//     the list's elements for that key are kept, repeats and all;
//   - an entry that differs from it was edited: that one value is written for
//     the key, at the position of the key's first element;
//   - an entry whose key is not in the list was added: it is appended, ordered
//     by key;
//   - a key of the list with no entry was removed, unless the source never
//     emitted an entry for it (omitted): that absence says nothing.
func reconcileHeaders(list []kgo.RecordHeader, entries map[string]string, omitted map[string]bool) []kgo.RecordHeader {
	last := make(map[string][]byte, len(list))
	for _, h := range list {
		last[h.Key] = h.Value
	}

	out := make([]kgo.RecordHeader, 0, len(list)+len(entries))
	edited := make(map[string]bool)
	for _, h := range list {
		entry, hasEntry := entries[h.Key]
		switch {
		case !hasEntry:
			if !omitted[h.Key] {
				continue // removed by the user
			}
			out = append(out, h)
		case entry == string(last[h.Key]):
			out = append(out, h)
		case !edited[h.Key]:
			edited[h.Key] = true
			out = append(out, kgo.RecordHeader{Key: h.Key, Value: []byte(entry)})
		}
	}
	inList := make(map[string]bool, len(last))
	for k := range last {
		inList[k] = true
	}
	out = append(out, entryHeaders(entries, inList)...)
	if len(out) == 0 {
		return nil
	}
	return out
}
