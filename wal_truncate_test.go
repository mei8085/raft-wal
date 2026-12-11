// Copyright (c) HashiCorp, Inc
// SPDX-License-Identifier: MPL-2.0

package wal

import (
	"fmt"
	"testing"

	"github.com/hashicorp/raft"
	"github.com/stretchr/testify/require"
)

// TestTailTruncateAppendReopen verifies that tail truncations are durable:
// after truncating the tail, appending new logs and then closing and
// re-opening the WAL, all retained logs must still be readable by their
// original index with unchanged content, newly appended logs must join up
// with the truncated log exactly, and truncated content must never reappear.
func TestTailTruncateAppendReopen(t *testing.T) {
	cases := []struct {
		name string
		// segmentSize is tiny to exercise segment rotation between
		// truncations, or huge to exercise in-segment truncation only.
		segmentSize int
	}{
		{"single-segment", 1 * 1024 * 1024},
		{"with-rotation", 4 * 1024},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()

			nextIdx := uint64(1)
			// expected records the data that should be returned for each live
			// index so we can tell stale (truncated) content apart from newly
			// appended content.
			expected := make(map[uint64]string)

			appendLogs := func(w *WAL, n int, round int) {
				logs := make([]*raft.Log, 0, n)
				for i := 0; i < n; i++ {
					data := fmt.Sprintf("round-%d-log-%d", round, nextIdx)
					logs = append(logs, &raft.Log{
						Index: nextIdx,
						Term:  1,
						Type:  raft.LogCommand,
						Data:  []byte(data),
					})
					expected[nextIdx] = data
					nextIdx++
				}
				require.NoError(t, w.StoreLogs(logs))
			}

			verifyRange := func(w *WAL, first, last uint64) {
				t.Helper()
				fi, err := w.FirstIndex()
				require.NoError(t, err)
				require.Equal(t, first, fi)
				li, err := w.LastIndex()
				require.NoError(t, err)
				require.Equal(t, last, li)
				for i := first; i <= last; i++ {
					var log raft.Log
					require.NoError(t, w.GetLog(i, &log), "GetLog(%d)", i)
					require.Equal(t, i, log.Index)
					require.Equal(t, expected[i], string(log.Data), "log %d content", i)
				}
				// Anything beyond the last index must not exist.
				var log raft.Log
				require.ErrorIs(t, w.GetLog(last+1, &log), ErrNotFound)
			}

			w, err := Open(dir, WithSegmentSize(tc.segmentSize))
			require.NoError(t, err)

			for round := 0; round < 50; round++ {
				// Append 10 logs
				appendLogs(w, 10, round)

				last, err := w.LastIndex()
				require.NoError(t, err)

				// Truncate the tail keeping only the first 5 of this batch
				keep := last - 5
				require.NoError(t, w.DeleteRange(keep+1, last))
				for i := keep + 1; i <= last; i++ {
					delete(expected, i)
				}

				// Append 5 more logs after the truncation point (as raft would
				// after finding conflicting entries).
				nextIdx = keep + 1
				appendLogs(w, 5, round)

				// Verify everything retained is readable while running
				verifyRange(w, 1, keep+5)

				// Close and reopen
				require.NoError(t, w.Close())
				w, err = Open(dir, WithSegmentSize(tc.segmentSize))
				require.NoError(t, err)

				// Verify everything retained is still readable after reopen
				verifyRange(w, 1, keep+5)
			}

			// Final truncation without re-appending: the truncated entries must
			// stay gone after a reopen.
			last, err := w.LastIndex()
			require.NoError(t, err)
			require.NoError(t, w.DeleteRange(last-2, last))
			for i := last - 2; i <= last; i++ {
				delete(expected, i)
			}
			require.NoError(t, w.Close())
			w, err = Open(dir, WithSegmentSize(tc.segmentSize))
			require.NoError(t, err)
			verifyRange(w, 1, last-3)
			for i := last - 2; i <= last; i++ {
				var log raft.Log
				require.ErrorIs(t, w.GetLog(i, &log), ErrNotFound, "truncated log %d reappeared", i)
			}
			require.NoError(t, w.Close())
		})
	}
}
