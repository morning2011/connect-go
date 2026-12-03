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

package connecthttp_test

import (
	"bufio"
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"strconv"
	"sync/atomic"
	"testing"
	"time"

	"connectrpc.com/connect/v2"
	"connectrpc.com/connect/v2/connecthttp"
	"connectrpc.com/connect/v2/connectproto"
	"connectrpc.com/connect/v2/internal/assert"
	pingv1 "connectrpc.com/connect/v2/internal/gen/connect/ping/v1"
	"connectrpc.com/connect/v2/internal/gen/connect/ping/v1/pingv1connect"
	"connectrpc.com/connect/v2/internal/memhttp"
	"connectrpc.com/connect/v2/internal/memhttp/memhttptest"
	"google.golang.org/protobuf/proto"
)

func newDeadlineServer(t *testing.T, svc pingv1connect.PingServiceHandler, options ...connecthttp.Option) *memhttp.Server {
	t.Helper()
	srv := connect.NewServer()
	pingv1connect.RegisterPingServiceHandler(srv, svc)
	mux := http.NewServeMux()
	connecthttp.Mount(mux, srv, options...)
	return memhttptest.NewServer(t, mux)
}

func newPingClient(server *memhttp.Server, httpClient *http.Client) pingv1connect.PingServiceClient {
	if httpClient == nil {
		httpClient = server.Client()
	}
	return pingv1connect.NewPingServiceClient(connect.NewClient(connecthttp.NewTransport(httpClient, server.URL())))
}

// marshalProtoEnvelope frames msg as a length-prefixed binary Protobuf
// envelope used by the gRPC and Connect streaming protocols.
func marshalProtoEnvelope(t *testing.T, msg proto.Message) []byte {
	t.Helper()
	data, err := proto.Marshal(msg)
	assert.Nil(t, err)
	envelope := make([]byte, 5+len(data))
	binary.BigEndian.PutUint32(envelope[1:5], uint32(len(data)))
	copy(envelope[5:], data)
	return envelope
}

// marshalConnectJSON marshals msg with the JSON codec for a unary Connect
// request body.
func marshalConnectJSON(t *testing.T, msg any) []byte {
	t.Helper()
	var buffer bytes.Buffer
	err := connectproto.NewJSONCodec().MarshalWrite(t.Context(), &buffer, msg)
	assert.Nil(t, err)
	return buffer.Bytes()
}

// pipeRequestBody returns the write end of an io.Pipe used as an HTTP request
// body, giving a test direct control over when (and whether) bytes reach the
// server.
func pipeRequestBody(t *testing.T) (*http.Request, *io.PipeWriter) {
	t.Helper()
	reader, writer := io.Pipe()
	request, err := http.NewRequestWithContext(t.Context(), http.MethodPost, "", reader)
	assert.Nil(t, err)
	return request, writer
}

// TestHandlerReadDeadline_StalledUnaryRequest verifies that a configured read
// deadline aborts a unary RPC whose request body never fully arrives, for
// every supported wire protocol.
func TestHandlerReadDeadline_StalledUnaryRequest(t *testing.T) {
	t.Parallel()
	const readTimeout = 100 * time.Millisecond
	server := newDeadlineServer(t,
		successPingServer{},
		connecthttp.WithReadDeadline(func(*http.Request) time.Duration { return readTimeout }),
	)
	contentTypes := map[string]string{
		"connect": "application/json",
		"grpc":    "application/grpc",
		"grpcweb": "application/grpc-web",
	}
	for name, contentType := range contentTypes {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			request, writer := pipeRequestBody(t)
			request.URL.Scheme = "http"
			request.URL.Host = server.URL()[len("http://"):]
			request.URL.Path = pingv1connect.PingServicePingProcedure
			request.Header.Set("Content-Type", contentType)
			if contentType != "application/json" {
				// Send only the five-byte envelope prefix, promising a payload
				// that never arrives.
				go func() {
					_, _ = writer.Write(make([]byte, 5))
				}()
			}
			start := time.Now()
			response, err := server.Client().Do(request)
			elapsed := time.Since(start)
			if err == nil {
				body, readErr := io.ReadAll(response.Body)
				assert.Nil(t, readErr)
				_ = response.Body.Close()
				// The deadline must surface to the client as
				// DeadlineExceeded in every protocol's error encoding.
				assert.Equal(t, readErrorCode(t, response, body), connect.CodeDeadlineExceeded)
			}
			_ = writer.Close()
			assert.True(t, elapsed >= readTimeout, assert.Sprintf("elapsed %s before deadline %s", elapsed, readTimeout))
			assert.True(t, elapsed < 2*time.Second, assert.Sprintf("read deadline did not fire: elapsed %s", elapsed))
		})
	}
}

// TestHandlerReadDeadline_RenewsPerMessage verifies that each incoming
// message on a long-lived bidi stream gets a fresh read deadline. The first
// message must still arrive within the deadline, but gaps between messages
// that are individually shorter than the deadline do not accumulate: the
// stream stays open far longer than a single deadline window as long as every
// message arrives within its own renewed window.
func TestHandlerReadDeadline_RenewsPerMessage(t *testing.T) {
	t.Parallel()
	const readTimeout = 500 * time.Millisecond
	const gap = readTimeout / 3 // each gap is well inside one deadline window
	const messages = 4
	var received atomic.Int32
	svc := &pluggablePingServer{
		cumSum: func(_ context.Context, stream pingv1connect.PingServiceCumSumServerStream) error {
			for {
				msg, err := stream.Receive()
				if err != nil {
					if errors.Is(err, io.EOF) {
						return nil
					}
					return err
				}
				received.Add(1)
				if err := stream.Send(&pingv1.CumSumResponse{Sum: msg.Number}); err != nil {
					return err
				}
			}
		},
	}
	server := newDeadlineServer(t,
		svc,
		connecthttp.WithReadDeadline(func(*http.Request) time.Duration { return readTimeout }),
	)
	client := newPingClient(server, nil)

	stream, err := client.CumSum(t.Context())
	assert.Nil(t, err)
	// Total runtime (3 gaps plus RTTs) exceeds one read deadline window, but no
	// individual message waits longer than the window, so renewal keeps the
	// stream alive.
	for i := range messages {
		if i > 0 {
			time.Sleep(gap)
		}
		assert.Nil(t, stream.Send(&pingv1.CumSumRequest{Number: int64(i + 1)}))
		response, recvErr := stream.Receive()
		assert.Nil(t, recvErr)
		assert.Equal(t, response.Sum, int64(i+1))
	}
	assert.Nil(t, stream.CloseSend())
	_, err = stream.Receive()
	assert.True(t, errors.Is(err, io.EOF), assert.Sprintf("expected EOF, got %v", err))
	assert.Equal(t, int(received.Load()), messages)
}

// TestHandlerReadDeadline_StalledStreamMessage verifies the deadline fires
// when a bidi stream stalls mid-message, even though the request opened
// successfully and earlier bytes were exchanged.
func TestHandlerReadDeadline_StalledStreamMessage(t *testing.T) {
	t.Parallel()
	const readTimeout = 100 * time.Millisecond
	var handlerReturned atomic.Bool
	server := newDeadlineServer(t,
		&pluggablePingServer{
			cumSum: func(_ context.Context, stream pingv1connect.PingServiceCumSumServerStream) error {
				_, err := stream.Receive()
				handlerReturned.Store(true)
				return err
			},
		},
		connecthttp.WithReadDeadline(func(*http.Request) time.Duration { return readTimeout }),
	)
	request, writer := pipeRequestBody(t)
	request.URL.Scheme = "http"
	request.URL.Host = server.URL()[len("http://"):]
	request.URL.Path = pingv1connect.PingServiceCumSumProcedure
	request.Header.Set("Content-Type", "application/connect+proto")
	// Promise a 16-byte payload, send only the prefix.
	go func() {
		prefix := make([]byte, 5)
		binary.BigEndian.PutUint32(prefix[1:5], 16)
		_, _ = writer.Write(prefix)
	}()

	start := time.Now()
	response, err := server.Client().Do(request)
	elapsed := time.Since(start)
	if err == nil {
		body, readErr := io.ReadAll(response.Body)
		assert.Nil(t, readErr)
		_ = response.Body.Close()
		assert.Equal(t, readErrorCode(t, response, body), connect.CodeDeadlineExceeded)
	}
	_ = writer.Close()
	assert.True(t, elapsed >= readTimeout, assert.Sprintf("elapsed %s before deadline %s", elapsed, readTimeout))
	assert.True(t, elapsed < 2*time.Second, assert.Sprintf("read deadline did not fire: elapsed %s", elapsed))
	assert.True(t, handlerReturned.Load(), assert.Sprintf("handler never returned"))
}

// TestHandlerWriteDeadline_StalledClient verifies that a client which stops
// reading a server-streaming response is disconnected after the write
// deadline. It speaks HTTP/1.1 over a raw in-memory connection: because the
// transport is unbuffered, the handler's first response write blocks until the
// client reads, so the write deadline must fire deterministically.
func TestHandlerWriteDeadline_StalledClient(t *testing.T) {
	t.Parallel()
	const writeTimeout = 100 * time.Millisecond
	var handlerReturned atomic.Bool
	svc := &pluggablePingServer{
		countUp: func(_ context.Context, _ *pingv1.CountUpRequest, stream pingv1connect.PingServiceCountUpServerStream) error {
			defer handlerReturned.Store(true)
			if err := stream.SendHeaders(); err != nil {
				return err
			}
			// The first Send blocks on the unread client until the write
			// deadline fires.
			return stream.Send(&pingv1.CountUpResponse{Number: 1})
		},
	}
	server := newDeadlineServer(t,
		svc,
		connecthttp.WithWriteDeadline(func(*http.Request) time.Duration { return writeTimeout }),
	)
	clientConn, err := server.TransportHTTP1().DialContext(t.Context(), "tcp", "1.2.3.4")
	assert.Nil(t, err)
	defer clientConn.Close()
	body := marshalProtoEnvelope(t, &pingv1.CountUpRequest{})
	writeRawHTTP1Request(t, clientConn, pingv1connect.PingServiceCountUpProcedure, "application/grpc-web", body)

	// Read just the response headers, then stop: the handler's message write
	// blocks on the unbuffered connection.
	responseReader := bufio.NewReader(clientConn)
	resp, err := http.ReadResponse(responseReader, nil)
	assert.Nil(t, err)
	assert.Equal(t, resp.StatusCode, http.StatusOK)
	_ = resp.Body.Close()

	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		if handlerReturned.Load() {
			return
		}
		time.Sleep(20 * time.Millisecond)
	}
	t.Fatalf("write deadline did not disconnect the stalled client")
}

// writeRawHTTP1Request writes a minimal HTTP/1.1 POST request with the given
// gRPC-Web framed body directly to conn.
func writeRawHTTP1Request(t *testing.T, conn net.Conn, path, contentType string, body []byte) {
	t.Helper()
	var buffer bytes.Buffer
	buffer.WriteString("POST " + path + " HTTP/1.1\r\n")
	buffer.WriteString("Host: 1.2.3.4\r\n")
	buffer.WriteString("Content-Type: " + contentType + "\r\n")
	buffer.WriteString("Content-Length: " + strconv.Itoa(len(body)) + "\r\n")
	buffer.WriteString("Te: trailers\r\n")
	buffer.WriteString("\r\n")
	buffer.Write(body)
	_, err := conn.Write(buffer.Bytes())
	assert.Nil(t, err)
}

// TestHandlerWriteDeadline_ResponsiveClient verifies a client that reads
// promptly is unaffected by the write deadline, even on a stream longer than
// the configured per-message duration.
func TestHandlerWriteDeadline_ResponsiveClient(t *testing.T) {
	t.Parallel()
	const writeTimeout = 100 * time.Millisecond
	const messages = 5
	server := newDeadlineServer(t,
		&pluggablePingServer{
			countUp: func(_ context.Context, _ *pingv1.CountUpRequest, stream pingv1connect.PingServiceCountUpServerStream) error {
				for i := range int64(messages) {
					if err := stream.Send(&pingv1.CountUpResponse{Number: i}); err != nil {
						return err
					}
				}
				return nil
			},
		},
		connecthttp.WithWriteDeadline(func(*http.Request) time.Duration { return writeTimeout }),
	)
	client := newPingClient(server, nil)
	stream, err := client.CountUp(t.Context(), &pingv1.CountUpRequest{})
	assert.Nil(t, err)
	got := 0
	for {
		_, recvErr := stream.Receive()
		if errors.Is(recvErr, io.EOF) {
			break
		}
		assert.Nil(t, recvErr)
		got++
	}
	assert.Nil(t, stream.Close())
	assert.Equal(t, got, messages)
}

// TestHandlerDeadline_CoordinatesWithContext verifies the request context's
// deadline always wins over a longer per-message deadline: once the context
// expires, the RPC fails with DeadlineExceeded even though the configured
// per-message duration would allow more time.
func TestHandlerDeadline_CoordinatesWithContext(t *testing.T) {
	t.Parallel()
	server := newDeadlineServer(t,
		&pluggablePingServer{
			ping: func(ctx context.Context, _ *pingv1.PingRequest) (*pingv1.PingResponse, error) {
				<-ctx.Done()
				return nil, ctx.Err()
			},
		},
		connecthttp.WithReadDeadline(func(*http.Request) time.Duration { return time.Hour }),
		connecthttp.WithWriteDeadline(func(*http.Request) time.Duration { return time.Hour }),
	)
	client := newPingClient(server, nil)
	ctx, cancel := context.WithTimeout(t.Context(), 100*time.Millisecond)
	defer cancel()
	_, err := client.Ping(ctx, &pingv1.PingRequest{})
	assert.Equal(t, connect.CodeOf(err), connect.CodeDeadlineExceeded)
}

// TestHandlerDeadline_PerRequestCallback verifies the deadline functions
// receive the in-flight request and can vary the deadline per request,
// including returning zero to disable the deadline for a request.
func TestHandlerDeadline_PerRequestCallback(t *testing.T) {
	t.Parallel()
	var sawRequests atomic.Int32
	server := newDeadlineServer(t,
		successPingServer{},
		connecthttp.WithReadDeadline(func(request *http.Request) time.Duration {
			sawRequests.Add(1)
			assert.Equal(t, request.URL.Path, pingv1connect.PingServicePingProcedure)
			if request.Header.Get("X-Disable-Deadline") == "1" {
				return 0
			}
			return time.Hour
		}),
	)
	client := newPingClient(server, nil)

	// A generated-client call exercises the callback and succeeds.
	_, err := client.Ping(t.Context(), &pingv1.PingRequest{Number: 1})
	assert.Nil(t, err)

	// A second request that disables the deadline through the callback also
	// succeeds.
	request, err := http.NewRequestWithContext(t.Context(), http.MethodPost,
		server.URL()+pingv1connect.PingServicePingProcedure,
		bytes.NewReader(marshalConnectJSON(t, &pingv1.PingRequest{Number: 2})),
	)
	assert.Nil(t, err)
	request.Header.Set("Content-Type", "application/json")
	request.Header.Set("X-Disable-Deadline", "1")
	response, err := server.Client().Do(request)
	assert.Nil(t, err)
	assert.Equal(t, response.StatusCode, http.StatusOK)
	_ = response.Body.Close()
	assert.True(t, sawRequests.Load() >= 2)
}

// TestHandlerDeadline_UnsupportedResponseWriter verifies that a
// ResponseWriter which does not support dynamic deadlines does not break the
// RPC: setting the deadline fails with http.ErrNotSupported once and the call
// completes normally.
func TestHandlerDeadline_UnsupportedResponseWriter(t *testing.T) {
	t.Parallel()
	srv := connect.NewServer()
	pingv1connect.RegisterPingServiceHandler(srv, successPingServer{})
	mux := http.NewServeMux()
	connecthttp.Mount(mux, srv,
		connecthttp.WithReadDeadline(func(*http.Request) time.Duration { return time.Hour }),
		connecthttp.WithWriteDeadline(func(*http.Request) time.Duration { return time.Hour }),
	)
	// httptest's ResponseRecorder neither implements the deadline methods nor
	// Unwrap, so ResponseController returns http.ErrNotSupported.
	recorder := httptest.NewRecorder()
	request := httptest.NewRequest(
		http.MethodPost,
		pingv1connect.PingServicePingProcedure,
		bytes.NewReader(marshalConnectJSON(t, &pingv1.PingRequest{})),
	)
	request.Header.Set("Content-Type", "application/json")
	mux.ServeHTTP(recorder, request)
	assert.Equal(t, recorder.Code, http.StatusOK)
}

// TestHandlerDeadline_HTTP1AndHTTP2 runs a unary RPC over both cleartext
// HTTP/1.1 and h2c with deadlines configured, ensuring both transports apply
// the deadlines.
func TestHandlerDeadline_HTTP1AndHTTP2(t *testing.T) {
	t.Parallel()
	server := newDeadlineServer(t,
		successPingServer{},
		connecthttp.WithReadDeadline(func(*http.Request) time.Duration { return 5 * time.Second }),
		connecthttp.WithWriteDeadline(func(*http.Request) time.Duration { return 5 * time.Second }),
	)
	t.Run("http2", func(t *testing.T) {
		t.Parallel()
		client := newPingClient(server, nil)
		_, err := client.Ping(t.Context(), &pingv1.PingRequest{Number: 7})
		assert.Nil(t, err)
	})
	t.Run("http1", func(t *testing.T) {
		t.Parallel()
		http1Client := &http.Client{Transport: server.TransportHTTP1()}
		client := newPingClient(server, http1Client)
		_, err := client.Ping(t.Context(), &pingv1.PingRequest{Number: 7})
		assert.Nil(t, err)
	})
}
