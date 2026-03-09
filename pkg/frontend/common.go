package frontend

// Copyright (c) Microsoft Corporation.
// Licensed under the Apache License 2.0.

import (
	"fmt"
	"io"
	"time"
)

const (
	// execOutputLimit is the per-stream output cap for limitedWriter (exec
	// stdout/stderr, pod logs).
	execOutputLimit int64 = 1 << 20

	// adminActionStreamTimeout is the maximum duration for a streaming admin
	// action (exec, runjob, etcdkeycount, etcdanalysis). Without this bound,
	// a stuck pod or long-running command would hold the goroutine and HTTP
	// connection until the client disconnects.
	adminActionStreamTimeout = 10 * time.Minute

	// adminActionCleanupTimeout is the timeout for cleanup operations that use
	// a fresh context, independent of the caller's request context.
	adminActionCleanupTimeout = 30 * time.Second
)

// limitedWriter wraps an io.Writer and silently truncates output once n bytes
// have been written, emitting a single truncation notice at that point.
type limitedWriter struct {
	w        io.Writer
	n        int64
	label    string
	exceeded bool
}

func newLimitedWriter(w io.Writer, label string) *limitedWriter {
	return &limitedWriter{w: w, n: execOutputLimit, label: label}
}

func (lw *limitedWriter) Write(p []byte) (int, error) {
	if lw.exceeded {
		return len(p), nil
	}
	toWrite := p
	truncated := false
	if lw.n == 0 {
		lw.exceeded = true
		_, _ = fmt.Fprintf(lw.w, "\n[%s truncated at 1 MiB]\n", lw.label)
		return len(p), nil
	}
	if int64(len(p)) > lw.n {
		toWrite = p[:lw.n]
		truncated = true
	}
	n, err := lw.w.Write(toWrite)
	lw.n -= int64(n)
	if truncated && err == nil && n == len(toWrite) {
		lw.exceeded = true
		_, _ = fmt.Fprintf(lw.w, "\n[%s truncated at 1 MiB]\n", lw.label)
	}
	return len(p), err
}

// nopWriteCloser wraps an io.Writer with a no-op Close, allowing functions
// that close their writer (e.g. runJobStream) to be composed into a larger
// stream without prematurely closing the underlying writer.
type nopWriteCloser struct{ io.Writer }

func (nopWriteCloser) Close() error { return nil }
