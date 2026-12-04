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

package common

import (
	"bytes"
	"context"
	"fmt"
	"strings"
	"testing"

	"github.com/matryer/is"
	"github.com/rs/zerolog"
)

func TestLabelBudget(t *testing.T) {
	is := is.New(t)
	var buf bytes.Buffer
	ctx := zerolog.New(&buf).WithContext(context.Background())
	b := NewLabelBudget("topic", 3)

	for _, v := range []string{"a", "b", "c"} {
		is.Equal(b.Value(ctx, v), v)
	}
	is.Equal(buf.Len(), 0) // nothing logged inside the budget

	// Past the budget new values are "_other", and it is logged exactly once.
	for i := 0; i < 100; i++ {
		is.Equal(b.Value(ctx, fmt.Sprintf("new-%d", i)), OtherLabel)
	}
	is.Equal(strings.Count(buf.String(), "more distinct metric label values"), 1)

	// Values admitted earlier keep their own series.
	is.Equal(b.Value(ctx, "a"), "a")
	is.Equal(b.Len(), 3) // an overflow value is never remembered
}

func TestLabelBudget_ConcurrentUse(t *testing.T) {
	is := is.New(t)
	b := NewLabelBudget("topic", 50)
	done := make(chan struct{})
	for g := 0; g < 8; g++ {
		go func(g int) {
			defer func() { done <- struct{}{} }()
			for i := 0; i < 1000; i++ {
				b.Value(context.Background(), fmt.Sprintf("t-%d-%d", g, i))
			}
		}(g)
	}
	for g := 0; g < 8; g++ {
		<-done
	}
	is.Equal(b.Len(), 50)
}
