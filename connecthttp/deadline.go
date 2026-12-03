// Copyright 2021-2026 The Connect Authors
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//      http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package connecthttp

import (
	"errors"
	"io"
	"net/http"
	"time"
)

// ReadDeadlineFunc returns the maximum time a handler may spend reading a
// single request message from the client. It is called before every read, so
// returning a fresh duration renews the read deadline for each message: a
// long-lived stream that receives messages periodically is never cut off by
// the deadline of an earlier message, while a client that stalls mid-message
// is detected after the returned duration elapses.
//
// The function receives the in-flight request, which carries the procedure and
// any request metadata. Returning zero disables the per-message read deadline.
//
// The returned duration is always bounded by the deadline of the request's
// context, so a deadline negotiated with the client (via the Connect-Timeout-Ms
// or Grpc-Timeout header) or set by the caller still applies.
type ReadDeadlineFunc func(*http.Request) time.Duration

// WriteDeadlineFunc returns the maximum time a handler may spend writing a
// single response message to the client. It is called before every write, so
// returning a fresh duration renews the write deadline for each message.
//
// The function receives the in-flight request, which carries the procedure and
// any request metadata. Returning zero disables the per-message write deadline.
//
// The returned duration is always bounded by the deadline of the request's
// context, so a deadline negotiated with the client or set by the caller still
// applies.
type WriteDeadlineFunc func(*http.Request) time.Duration

// deadlineManager applies per-message read and write deadlines to an HTTP
// request using an [http.ResponseController]. A nil deadlineManager is a
// no-op, so streams without deadline options need no special casing.
//
// ResponseController sets deadlines on the underlying connection. For HTTP/2
// the deadlines are scoped to the request's stream; for HTTP/1.1 they apply to
// the whole connection, which only carries one in-flight request at a time.
// Deadlines are renewed before every message read or write, and the context's
// deadline always wins over the configured duration.
type deadlineManager struct {
	request          *http.Request
	controller       *http.ResponseController
	readDeadline     ReadDeadlineFunc
	writeDeadline    WriteDeadlineFunc
	readUnsupported  bool
	writeUnsupported bool
}

// newDeadlineManager builds the deadlineManager for a request. When neither
// deadline function is configured it returns nil, so the stream's read and
// write paths stay allocation-free.
func newDeadlineManager(
	responseWriter http.ResponseWriter,
	request *http.Request,
	readDeadline ReadDeadlineFunc,
	writeDeadline WriteDeadlineFunc,
) *deadlineManager {
	if readDeadline == nil && writeDeadline == nil {
		return nil
	}
	return &deadlineManager{
		request:       request,
		controller:    http.NewResponseController(responseWriter),
		readDeadline:  readDeadline,
		writeDeadline: writeDeadline,
	}
}

// resetRead renews the read deadline before reading a request message. The
// deadline is the earlier of the configured per-message duration and the
// request context's deadline.
func (m *deadlineManager) resetRead() {
	if m == nil || m.readDeadline == nil || m.readUnsupported {
		return
	}
	deadline, ok := m.deadline(m.readDeadline(m.request))
	if !ok {
		return
	}
	if err := m.controller.SetReadDeadline(deadline); err != nil {
		// Some ResponseWriter wrappers (for example, ResponseRecorder in
		// tests) don't support dynamic deadlines. Degrade gracefully rather
		// than failing the RPC: the context deadline still applies.
		if isDeadlineUnsupported(err) {
			m.readUnsupported = true
		}
	}
}

// resetWrite renews the write deadline before writing a response message. The
// deadline is the earlier of the configured per-message duration and the
// request context's deadline.
func (m *deadlineManager) resetWrite() {
	if m == nil || m.writeDeadline == nil || m.writeUnsupported {
		return
	}
	deadline, ok := m.deadline(m.writeDeadline(m.request))
	if !ok {
		return
	}
	if err := m.controller.SetWriteDeadline(deadline); err != nil {
		if isDeadlineUnsupported(err) {
			m.writeUnsupported = true
		}
	}
}

// deadline resolves the absolute deadline for an operation with the configured
// duration. It reports false when no deadline should be set. When the request
// context carries a deadline, the returned time never exceeds it, keeping the
// call's overall deadline authoritative.
func (m *deadlineManager) deadline(duration time.Duration) (time.Time, bool) {
	if duration <= 0 {
		return time.Time{}, false
	}
	deadline := time.Now().Add(duration)
	if ctxDeadline, ok := m.request.Context().Deadline(); ok && ctxDeadline.Before(deadline) {
		deadline = ctxDeadline
	}
	return deadline, true
}

// isDeadlineUnsupported reports whether the ResponseWriter (or one of its
// wrappers) cannot set dynamic deadlines. http.ResponseController returns
// http.ErrNotSupported, which matches errors.ErrUnsupported, when neither the
// ResponseWriter nor any value reached via Unwrap implements the deadline
// methods.
func isDeadlineUnsupported(err error) bool {
	return errors.Is(err, http.ErrNotSupported)
}

// A deadlineReader renews the stream's read deadline before every Read from the
// request body. Reads are serialized by the stream's receive path, so no
// synchronization is needed.
type deadlineReader struct {
	manager *deadlineManager
	reader  io.ReadCloser
}

func (r deadlineReader) Read(data []byte) (int, error) {
	r.manager.resetRead()
	return r.reader.Read(data)
}

func (r deadlineReader) Close() error {
	return r.reader.Close()
}

// A deadlineWriter renews the stream's write deadline before every Write to the
// response. Writes are serialized by the stream's send path, so no
// synchronization is needed.
type deadlineWriter struct {
	manager *deadlineManager
	writer  io.Writer
}

func (w deadlineWriter) Write(data []byte) (int, error) {
	w.manager.resetWrite()
	return w.writer.Write(data)
}
