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
	"fmt"
	"sort"
	"strings"
	"unicode/utf8"

	"github.com/conduitio/conduit-commons/opencdc"
	"github.com/conduitio/conduit-connector-kafka/mirror"
	"github.com/twmb/franz-go/pkg/kgo"
)

// recordHeaders builds the Kafka headers of a record outside mirror mode.
//
// Only the `kafka.header.` metadata prefix, `kafka.headers` and the
// `kafka.headers.paired` marker are read. Conduit-internal metadata (opencdc.*,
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
// With both, the list is the source of truth and the entries are the edit
// surface for processors, reconciled by reconcileHeaders. Every combination
// has one result, so the only failure is a malformed list
// (ErrCodeHeadersInvalid). A header is written, replaced by an edit or removed
// by the user; it is never dropped by accident.
//
// Invariant 6: headers are data. There is no path that drops or rewrites one
// the user did not edit.
func recordHeaders(r opencdc.Record) ([]kgo.RecordHeader, error) {
	var entries map[string]string
	for k, v := range r.Metadata {
		if strings.HasPrefix(k, mirror.HeaderPrefix) {
			if entries == nil {
				entries = make(map[string]string)
			}
			entries[strings.TrimPrefix(k, mirror.HeaderPrefix)] = v
		}
	}

	s, ok := r.Metadata[mirror.Headers]
	if !ok {
		return entryHeaders(entries, nil), nil
	}
	list, err := mirror.DecodeHeaders(s)
	if err != nil {
		return nil, fmt.Errorf("%w: %v; fix or remove the %s metadata entry",
			ErrCodeHeadersInvalid, err, mirror.Headers)
	}
	_, paired := r.Metadata[mirror.HeadersPaired]
	return reconcileHeaders(list, entries, paired), nil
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
//   - a key of the list with no entry was removed, but only when paired is set,
//     because only then did the producer emit an entry for every key. The
//     source omits the entry of a key or value that is not valid UTF-8 (with
//     emitMirrorMetadata on), so that absence is never a removal.
func reconcileHeaders(list []kgo.RecordHeader, entries map[string]string, paired bool) []kgo.RecordHeader {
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
			if paired && utf8.ValidString(h.Key) && utf8.ValidString(string(last[h.Key])) {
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
	return append(out, entryHeaders(entries, inList)...)
}
