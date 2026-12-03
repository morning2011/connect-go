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
	"context"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"connectrpc.com/connect/v2/internal/assert"
)

func TestDeadlineManager_NoOptionsIsNil(t *testing.T) {
	t.Parallel()
	recorder := httptest.NewRecorder()
	request := httptest.NewRequest(http.MethodPost, "/", nil)
	assert.Nil(t, newDeadlineManager(recorder, request, nil, nil))
}

func TestDeadlineManager_UnsupportedWriterDegrades(t *testing.T) {
	t.Parallel()
	recorder := httptest.NewRecorder()
	request := httptest.NewRequest(http.MethodPost, "/", nil)
	manager := newDeadlineManager(
		recorder,
		request,
		func(*http.Request) time.Duration { return time.Second },
		func(*http.Request) time.Duration { return time.Second },
	)
	assert.NotNil(t, manager)

	// httptest.ResponseRecorder supports neither deadline method, so both
	// calls observe http.ErrNotSupported and flip the unsupported flags rather
	// than failing the RPC.
	manager.resetRead()
	manager.resetWrite()
	assert.True(t, manager.readUnsupported)
	assert.True(t, manager.writeUnsupported)

	// Subsequent calls are short-circuited and stay harmless.
	manager.resetRead()
	manager.resetWrite()
}

func TestDeadlineManager_ZeroDurationSkipsDeadline(t *testing.T) {
	t.Parallel()
	recorder := newDeadlineRecordingWriter()
	request := httptest.NewRequest(http.MethodPost, "/", nil)
	var calls int
	manager := newDeadlineManager(
		recorder,
		request,
		func(*http.Request) time.Duration {
			calls++
			return 0
		},
		nil,
	)
	manager.resetRead()
	assert.Equal(t, calls, 1)
	assert.True(t, recorder.readDeadline.IsZero(), assert.Sprintf("got %v", recorder.readDeadline))
	assert.False(t, manager.readUnsupported)
}

func TestDeadlineManager_ContextDeadlineCapsDuration(t *testing.T) {
	t.Parallel()
	recorder := newDeadlineRecordingWriter()
	request := httptest.NewRequest(http.MethodPost, "/", nil)
	// The context expires in 50ms, but the configured duration is an hour: the
	// applied deadline must be the context's, not an hour from now.
	ctx, cancel := context.WithTimeout(request.Context(), 50*time.Millisecond)
	defer cancel()
	request = request.WithContext(ctx)

	manager := newDeadlineManager(
		recorder,
		request,
		func(*http.Request) time.Duration { return time.Hour },
		func(*http.Request) time.Duration { return time.Hour },
	)
	manager.resetRead()
	manager.resetWrite()

	ctxDeadline, ok := ctx.Deadline()
	assert.True(t, ok)
	assert.True(t, !recorder.readDeadline.After(ctxDeadline), assert.Sprintf("read deadline %v exceeds context deadline %v", recorder.readDeadline, ctxDeadline))
	assert.True(t, !recorder.writeDeadline.After(ctxDeadline), assert.Sprintf("write deadline %v exceeds context deadline %v", recorder.writeDeadline, ctxDeadline))
}

func TestDeadlineManager_RenewsEachCall(t *testing.T) {
	t.Parallel()
	recorder := newDeadlineRecordingWriter()
	request := httptest.NewRequest(http.MethodPost, "/", nil)
	manager := newDeadlineManager(
		recorder,
		request,
		func(*http.Request) time.Duration { return 100 * time.Millisecond },
		nil,
	)
	manager.resetRead()
	first := recorder.readDeadline
	time.Sleep(10 * time.Millisecond)
	manager.resetRead()
	second := recorder.readDeadline
	assert.True(t, second.After(first), assert.Sprintf("deadline was not renewed: %v then %v", first, second))
}

// deadlineRecordingWriter is an http.ResponseWriter that records the deadlines
// set through the ResponseController interfaces.
type deadlineRecordingWriter struct {
	header        http.Header
	readDeadline  time.Time
	writeDeadline time.Time
}

func newDeadlineRecordingWriter() *deadlineRecordingWriter {
	return &deadlineRecordingWriter{header: make(http.Header)}
}

func (w *deadlineRecordingWriter) Header() http.Header { return w.header }

func (w *deadlineRecordingWriter) Write(data []byte) (int, error) { return len(data), nil }

func (w *deadlineRecordingWriter) WriteHeader(int) {}

func (w *deadlineRecordingWriter) SetReadDeadline(deadline time.Time) error {
	w.readDeadline = deadline
	return nil
}

func (w *deadlineRecordingWriter) SetWriteDeadline(deadline time.Time) error {
	w.writeDeadline = deadline
	return nil
}
