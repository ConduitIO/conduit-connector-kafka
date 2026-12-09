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
// Only the `kafka.header.` metadata prefix and `kafka.headers` are read.
// Conduit-internal metadata (opencdc.*, conduit.*) and every other metadata key
// are never written as a header.
//
// There are two encodings, the two the source emits:
//
//   - kafka.headers (the source's emitMirrorMetadata option): the exact header
//     list. Order, repeated keys, binary keys and values and a null value
//     (nil) against an empty one all round-trip exactly. When it is present
//     the kafka.header.<k> entries are not a second source of truth, they must
//     agree with it (see checkLegacyAgrees), otherwise the record fails.
//   - kafka.header.<k> only (the source default): one entry per key. The
//     source keeps the last value of a repeated key and cannot tell a null
//     value from an empty one, so that is all the destination can write: one
//     header per key, ordered by key, each value the entry's bytes verbatim
//     (binary included), an empty entry as an empty non-nil value.
//
// A header that cannot be represented fails the record with a coded error. It
// is never dropped.
//
// Invariant 6: headers are data. They are written unchanged or the record
// fails; there is no path that drops or rewrites one silently.
func recordHeaders(r opencdc.Record) ([]kgo.RecordHeader, error) {
	if s, ok := r.Metadata[mirror.Headers]; ok {
		exact, err := mirror.DecodeHeaders(s)
		if err != nil {
			return nil, fmt.Errorf("%w: %v; fix or remove the %s metadata entry",
				ErrCodeHeadersInvalid, err, mirror.Headers)
		}
		if err := checkLegacyAgrees(r.Metadata, exact); err != nil {
			return nil, err
		}
		return exact, nil
	}

	var keys []string
	for k := range r.Metadata {
		if strings.HasPrefix(k, mirror.HeaderPrefix) {
			keys = append(keys, k)
		}
	}
	if len(keys) == 0 {
		return nil, nil
	}
	sort.Strings(keys)
	out := make([]kgo.RecordHeader, len(keys))
	for i, k := range keys {
		out[i] = kgo.RecordHeader{
			Key:   strings.TrimPrefix(k, mirror.HeaderPrefix),
			Value: []byte(r.Metadata[k]),
		}
	}
	return out, nil
}

// checkLegacyAgrees fails a record whose kafka.header.<k> entries disagree
// with its kafka.headers. A processor that edits or removes a kafka.header.<k>
// entry means the header to change, but kafka.headers would still be written
// and the edit would be lost, or a header the user removed would be written
// anyway. The destination cannot tell which of the two is intended, so it
// stops.
//
// The legacy view of a header list is the last value of each key, and the
// source omits an entry whose key or value is not valid UTF-8 (the raw bytes
// stay in kafka.headers), so an absent entry agrees only in that case.
func checkLegacyAgrees(metadata opencdc.Metadata, exact []kgo.RecordHeader) error {
	last := make(map[string][]byte, len(exact))
	for _, h := range exact {
		last[h.Key] = h.Value
	}
	for k, v := range metadata {
		if !strings.HasPrefix(k, mirror.HeaderPrefix) {
			continue
		}
		name := strings.TrimPrefix(k, mirror.HeaderPrefix)
		want, ok := last[name]
		if !ok || string(want) != v {
			return fmt.Errorf("%w: %s does not match %s; edit both or remove %s",
				ErrCodeHeadersConflict, k, mirror.Headers, mirror.Headers)
		}
	}
	for name, v := range last {
		if !utf8.ValidString(name) || !utf8.ValidString(string(v)) {
			continue // the source omits these from the legacy entries
		}
		if _, ok := metadata[mirror.HeaderPrefix+name]; !ok {
			return fmt.Errorf("%w: %s%s is missing but %s carries it; edit both or remove %s",
				ErrCodeHeadersConflict, mirror.HeaderPrefix, name, mirror.Headers, mirror.Headers)
		}
	}
	return nil
}
