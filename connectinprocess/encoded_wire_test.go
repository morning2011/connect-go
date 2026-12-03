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

package connectinprocess_test

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"strings"
	"testing"
	"time"

	"connectrpc.com/connect/v2"
	"connectrpc.com/connect/v2/connectinprocess"
	"connectrpc.com/connect/v2/connectproto"
	pingv1 "connectrpc.com/connect/v2/internal/gen/connect/ping/v1"
	pingv1connect "connectrpc.com/connect/v2/internal/gen/connect/ping/v1/pingv1connect"
	"google.golang.org/protobuf/proto"
)

// encodedWireSpec is a raw procedure used by the encoded-path tests that need
// direct control over the server stream and CallInfo.
var encodedWireSpec = connect.Spec{
	Procedure:  "/test.EncodedWire/Call",
	StreamType: connect.StreamTypeUnary,
}

// encodedEchoHandler is a raw unary handler that receives a PingRequest and
// sends a PingResponse, recording the server-side CallInfo fields the encoded
// transport populates.
type encodedEchoHandler struct {
	serverInfo connect.CallInfo
}

func (h *encodedEchoHandler) handle(ctx context.Context, _ connect.Spec, stream connect.ServerStream) error {
	var req pingv1.PingRequest
	if err := stream.Receive(&req); err != nil {
		return err
	}
	if info, ok := connect.CallInfoForServerContext(ctx); ok {
		h.serverInfo.Protocol = info.Protocol
		h.serverInfo.Codec = info.Codec
		h.serverInfo.RequestEncoding = info.RequestEncoding
		h.serverInfo.ResponseEncoding = info.ResponseEncoding
		h.serverInfo.ReceiveStats = info.ReceiveStats
	}
	if err := stream.Send(&pingv1.PingResponse{Number: req.GetNumber(), Text: req.GetText()}); err != nil {
		return err
	}
	if info, ok := connect.CallInfoForServerContext(ctx); ok {
		h.serverInfo.SendStats = info.SendStats
	}
	return nil
}

// encodedCall bundles the context and CallInfo created together by
// connect.NewClientContext.
type encodedCall struct {
	ctx  context.Context
	info *connect.CallInfo
}

func newEncodedCall(t *testing.T) encodedCall {
	t.Helper()
	ctx, info := connect.NewClientContext(t.Context())
	return encodedCall{ctx: ctx, info: info}
}

func TestEncodedWireUnaryRoundTripAndStats(t *testing.T) {
	t.Parallel()
	call := newEncodedCall(t)
	handler := &encodedEchoHandler{}
	server := connect.NewServer()
	server.Register(connect.Method{Spec: encodedWireSpec, Handler: handler.handle})
	client := connect.NewClient(connectinprocess.New(server, connectinprocess.WithEncoding()))

	req := &pingv1.PingRequest{Number: 42, Text: "hello"}
	var res pingv1.PingResponse
	if err := client.CallUnary(call.ctx, encodedWireSpec, req, &res); err != nil {
		t.Fatalf("CallUnary: %v", err)
	}
	if res.GetNumber() != 42 || res.GetText() != "hello" {
		t.Errorf("response = %d %q, want 42 %q", res.GetNumber(), res.GetText(), "hello")
	}

	if got, want := call.info.Protocol, connect.ProtocolNameConnect; got != want {
		t.Errorf("client Protocol = %q, want %q", got, want)
	}
	if got, want := call.info.Codec, connect.CodecNameProto; got != want {
		t.Errorf("client Codec = %q, want %q", got, want)
	}
	if got, want := call.info.RequestEncoding, connect.CompressionNameIdentity; got != want {
		t.Errorf("client RequestEncoding = %q, want %q", got, want)
	}
	if got, want := call.info.ResponseEncoding, connect.CompressionNameIdentity; got != want {
		t.Errorf("client ResponseEncoding = %q, want %q", got, want)
	}

	reqBytes, err := proto.Marshal(req)
	if err != nil {
		t.Fatalf("proto.Marshal request: %v", err)
	}
	resBytes, err := proto.Marshal(&res)
	if err != nil {
		t.Fatalf("proto.Marshal response: %v", err)
	}
	wantSend := connect.MessageStats{Size: len(reqBytes)}
	if call.info.SendStats != wantSend {
		t.Errorf("client SendStats = %+v, want %+v", call.info.SendStats, wantSend)
	}
	wantRecv := connect.MessageStats{Size: len(resBytes)}
	if call.info.ReceiveStats != wantRecv {
		t.Errorf("client ReceiveStats = %+v, want %+v", call.info.ReceiveStats, wantRecv)
	}

	if handler.serverInfo.Codec != connect.CodecNameProto ||
		handler.serverInfo.Protocol != connect.ProtocolNameConnect {
		t.Errorf("server CallInfo protocol/codec = %q/%q, want connect/proto",
			handler.serverInfo.Protocol, handler.serverInfo.Codec)
	}
	if handler.serverInfo.ReceiveStats != wantSend {
		t.Errorf("server ReceiveStats = %+v, want request stats %+v",
			handler.serverInfo.ReceiveStats, wantSend)
	}
	if handler.serverInfo.SendStats != wantRecv {
		t.Errorf("server SendStats = %+v, want response stats %+v",
			handler.serverInfo.SendStats, wantRecv)
	}
}

// TestEncodedWireGeneratedClient verifies the generated typed client works
// over the encoded transport for every stream shape.
func TestEncodedWireGeneratedClient(t *testing.T) {
	t.Parallel()
	server := connect.NewServer()
	pingv1connect.RegisterPingServiceHandler(server, pingServer{})
	client := pingv1connect.NewPingServiceClient(
		connect.NewClient(connectinprocess.New(server, connectinprocess.WithEncoding())),
	)

	t.Run("unary", func(t *testing.T) {
		t.Parallel()
		resp, err := client.Ping(t.Context(), &pingv1.PingRequest{Number: 7, Text: "encoded"})
		if err != nil {
			t.Fatalf("Ping: %v", err)
		}
		if resp.GetNumber() != 7 || resp.GetText() != "encoded" {
			t.Errorf("Ping = %d %q", resp.GetNumber(), resp.GetText())
		}
	})

	t.Run("server_stream", func(t *testing.T) {
		t.Parallel()
		stream, err := client.CountUp(t.Context(), &pingv1.CountUpRequest{Number: 4})
		if err != nil {
			t.Fatalf("CountUp: %v", err)
		}
		var got []int64
		for {
			msg, err := stream.Receive()
			if errors.Is(err, io.EOF) {
				break
			}
			if err != nil {
				t.Fatalf("Receive: %v", err)
			}
			got = append(got, msg.GetNumber())
		}
		want := []int64{1, 2, 3, 4}
		if len(got) != len(want) {
			t.Fatalf("CountUp numbers = %v, want %v", got, want)
		}
		for i := range want {
			if got[i] != want[i] {
				t.Errorf("CountUp[%d] = %d, want %d (all: %v)", i, got[i], want[i], got)
			}
		}
	})

	t.Run("client_stream", func(t *testing.T) {
		t.Parallel()
		stream, err := client.Sum(t.Context())
		if err != nil {
			t.Fatalf("Sum: %v", err)
		}
		for _, n := range []int64{1, 2, 3} {
			if err := stream.Send(&pingv1.SumRequest{Number: n}); err != nil {
				t.Fatalf("Send: %v", err)
			}
		}
		res, err := stream.CloseAndReceive()
		if err != nil {
			t.Fatalf("CloseAndReceive: %v", err)
		}
		if res.GetSum() != 6 {
			t.Errorf("Sum = %d, want 6", res.GetSum())
		}
	})

	t.Run("bidi", func(t *testing.T) {
		t.Parallel()
		stream, err := client.CumSum(t.Context())
		if err != nil {
			t.Fatalf("CumSum: %v", err)
		}
		inputs := []int64{10, 20, 30}
		wants := []int64{10, 30, 60}
		for i, n := range inputs {
			if err := stream.Send(&pingv1.CumSumRequest{Number: n}); err != nil {
				t.Fatalf("Send[%d]: %v", i, err)
			}
			res, err := stream.Receive()
			if err != nil {
				t.Fatalf("Receive[%d]: %v", i, err)
			}
			if res.GetSum() != wants[i] {
				t.Errorf("CumSum[%d] = %d, want %d", i, res.GetSum(), wants[i])
			}
		}
		if err := stream.CloseSend(); err != nil {
			t.Fatalf("CloseSend: %v", err)
		}
		if _, err := stream.Receive(); !errors.Is(err, io.EOF) {
			t.Errorf("final Receive = %v, want io.EOF", err)
		}
	})
}

// TestEncodedWireStreamingStats verifies the most-recent-message stats are
// recorded for each streamed message on the client CallInfo.
func TestEncodedWireStreamingStats(t *testing.T) {
	t.Parallel()
	server := connect.NewServer()
	pingv1connect.RegisterPingServiceHandler(server, pingServer{})
	call := newEncodedCall(t)
	client := pingv1connect.NewPingServiceClient(
		connect.NewClient(connectinprocess.New(server, connectinprocess.WithEncoding())),
	)

	stream, err := client.CountUp(call.ctx, &pingv1.CountUpRequest{Number: 5})
	if err != nil {
		t.Fatalf("CountUp: %v", err)
	}
	var last *pingv1.CountUpResponse
	for {
		msg, err := stream.Receive()
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			t.Fatalf("Receive: %v", err)
		}
		last = msg
	}
	if last.GetNumber() != 5 {
		t.Fatalf("last number = %d, want 5", last.GetNumber())
	}
	reqBytes, _ := proto.Marshal(&pingv1.CountUpRequest{Number: 5})
	if call.info.SendStats != (connect.MessageStats{Size: len(reqBytes)}) {
		t.Errorf("SendStats = %+v, want Size=%d", call.info.SendStats, len(reqBytes))
	}
	lastBytes, _ := proto.Marshal(last)
	if call.info.ReceiveStats != (connect.MessageStats{Size: len(lastBytes)}) {
		t.Errorf("ReceiveStats = %+v, want Size=%d", call.info.ReceiveStats, len(lastBytes))
	}
}

// TestEncodedWireReadMaxBytesResponse verifies the receiver-side per-message
// limit rejects an oversized response with the HTTP transport's code and
// message.
func TestEncodedWireReadMaxBytesResponse(t *testing.T) {
	t.Parallel()
	big := &pingv1.PingResponse{Text: strings.Repeat("x", 4096)}
	server := connect.NewServer()
	server.Register(connect.Method{Spec: encodedWireSpec, Handler: func(
		_ context.Context, _ connect.Spec, stream connect.ServerStream,
	) error {
		if err := stream.Receive(&pingv1.PingRequest{}); err != nil {
			return err
		}
		return stream.Send(big)
	}})
	client := connect.NewClient(connectinprocess.New(server,
		connectinprocess.WithEncoding(),
		connectinprocess.WithReadMaxBytes(64),
	))
	call := newEncodedCall(t)
	err := client.CallUnary(call.ctx, encodedWireSpec, &pingv1.PingRequest{}, &pingv1.PingResponse{})
	if got := connect.CodeOf(err); got != connect.CodeResourceExhausted {
		t.Fatalf("CallUnary = %v, want CodeResourceExhausted", err)
	}
	if !strings.Contains(err.Error(), "larger than configured max 64") {
		t.Errorf("error %q does not contain the HTTP size-limit message", err.Error())
	}
}

// TestEncodedWireReadMaxBytesRequest verifies an oversized request is rejected
// by the server-side decoder and the verdict reaches the client with the same
// code and message, as over HTTP.
func TestEncodedWireReadMaxBytesRequest(t *testing.T) {
	t.Parallel()
	server := connect.NewServer()
	server.Register(connect.Method{Spec: encodedWireSpec, Handler: func(
		_ context.Context, _ connect.Spec, stream connect.ServerStream,
	) error {
		var req pingv1.PingRequest
		if err := stream.Receive(&req); err != nil {
			return err
		}
		return stream.Send(&pingv1.PingResponse{Number: 1})
	}})
	client := connect.NewClient(connectinprocess.New(server,
		connectinprocess.WithEncoding(),
		connectinprocess.WithReadMaxBytes(64),
	))
	call := newEncodedCall(t)
	bigReq := &pingv1.PingRequest{Text: strings.Repeat("y", 4096)}
	err := client.CallUnary(call.ctx, encodedWireSpec, bigReq, &pingv1.PingResponse{})
	if got := connect.CodeOf(err); got != connect.CodeResourceExhausted {
		t.Fatalf("CallUnary = %v, want CodeResourceExhausted", err)
	}
	if !strings.Contains(err.Error(), "larger than configured max 64") {
		t.Errorf("error %q does not contain the HTTP size-limit message", err.Error())
	}
}

// TestEncodedWireSendMaxBytes verifies a sender-side limit fails the caller
// of Send directly, with the HTTP transport's message.
func TestEncodedWireSendMaxBytes(t *testing.T) {
	t.Parallel()
	server := connect.NewServer()
	server.Register(connect.Method{Spec: encodedWireSpec, Handler: func(
		_ context.Context, _ connect.Spec, stream connect.ServerStream,
	) error {
		var req pingv1.PingRequest
		if err := stream.Receive(&req); err != nil {
			return err
		}
		return stream.Send(&pingv1.PingResponse{})
	}})
	transport := connectinprocess.New(server,
		connectinprocess.WithEncoding(),
		connectinprocess.WithSendMaxBytes(64),
	)
	client := connect.NewClient(transport)
	call := newEncodedCall(t)
	err := client.CallUnary(call.ctx, encodedWireSpec,
		&pingv1.PingRequest{Text: strings.Repeat("z", 4096)},
		&pingv1.PingResponse{})
	if got := connect.CodeOf(err); got != connect.CodeResourceExhausted {
		t.Fatalf("CallUnary = %v, want CodeResourceExhausted", err)
	}
	if !strings.Contains(err.Error(), "exceeds sendMaxBytes 64") {
		t.Errorf("error %q does not contain the send-limit message", err.Error())
	}
}

// TestEncodedWireReadMaxBytesZeroDisables verifies WithReadMaxBytes(0) lifts
// the default 4 MiB cap.
func TestEncodedWireReadMaxBytesZeroDisables(t *testing.T) {
	t.Parallel()
	// ~5 MiB of text exceeds the default 4 MiB read limit but fits when the
	// limit is disabled.
	bigText := strings.Repeat("a", 5*1024*1024)
	server := connect.NewServer()
	server.Register(connect.Method{Spec: encodedWireSpec, Handler: func(
		_ context.Context, _ connect.Spec, stream connect.ServerStream,
	) error {
		var req pingv1.PingRequest
		if err := stream.Receive(&req); err != nil {
			return err
		}
		return stream.Send(&pingv1.PingResponse{Text: req.GetText()})
	}})
	client := connect.NewClient(connectinprocess.New(server,
		connectinprocess.WithEncoding(),
		connectinprocess.WithReadMaxBytes(0),
	))
	call := newEncodedCall(t)
	res := &pingv1.PingResponse{}
	if err := client.CallUnary(call.ctx, encodedWireSpec,
		&pingv1.PingRequest{Text: bigText}, res); err != nil {
		t.Fatalf("CallUnary with read limit disabled: %v", err)
	}
	if res.GetText() != bigText {
		t.Errorf("echoed text length = %d, want %d", len(res.GetText()), len(bigText))
	}
}

// TestEncodedWireGzip verifies compression is applied, counted in stats, and
// transparently round-tripped.
func TestEncodedWireGzip(t *testing.T) {
	t.Parallel()
	call := newEncodedCall(t)
	handler := &encodedEchoHandler{}
	server := connect.NewServer()
	server.Register(connect.Method{Spec: encodedWireSpec, Handler: handler.handle})
	client := connect.NewClient(connectinprocess.New(server,
		connectinprocess.WithEncoding(
			connectinprocess.WithSendGzip(),
			connectinprocess.WithCompressMinBytes(0),
		),
	))
	bigText := strings.Repeat("connect-gzip-boundary-", 4000) // ~92 KiB, highly repetitive
	req := &pingv1.PingRequest{Number: 1, Text: bigText}
	var res pingv1.PingResponse
	if err := client.CallUnary(call.ctx, encodedWireSpec, req, &res); err != nil {
		t.Fatalf("CallUnary: %v", err)
	}
	if res.GetText() != bigText {
		t.Fatalf("echoed text mismatch: got %d bytes, want %d", len(res.GetText()), len(bigText))
	}
	if got := call.info.RequestEncoding; got != connect.CompressionNameGzip {
		t.Errorf("RequestEncoding = %q, want gzip", got)
	}
	if call.info.SendStats.CompressedSize == 0 {
		t.Error("SendStats.CompressedSize = 0, want compressed request bytes")
	}
	if call.info.SendStats.CompressedSize >= call.info.SendStats.Size {
		t.Errorf("compressed request %d >= uncompressed %d",
			call.info.SendStats.CompressedSize, call.info.SendStats.Size)
	}
	if call.info.ReceiveStats.CompressedSize == 0 {
		t.Error("ReceiveStats.CompressedSize = 0, want compressed response bytes")
	}
	if call.info.ReceiveStats.CompressedSize >= call.info.ReceiveStats.Size {
		t.Errorf("compressed response %d >= uncompressed %d",
			call.info.ReceiveStats.CompressedSize, call.info.ReceiveStats.Size)
	}
	if handler.serverInfo.RequestEncoding != connect.CompressionNameGzip ||
		handler.serverInfo.ResponseEncoding != connect.CompressionNameGzip {
		t.Errorf("server encodings = %q/%q, want gzip/gzip",
			handler.serverInfo.RequestEncoding, handler.serverInfo.ResponseEncoding)
	}
}

// TestEncodedWireCompressedDecompressLimit verifies the decompressed-size cap
// rejects a highly compressible payload whose compressed envelope fits the
// declared-size check.
func TestEncodedWireCompressedDecompressLimit(t *testing.T) {
	t.Parallel()
	server := connect.NewServer()
	server.Register(connect.Method{Spec: encodedWireSpec, Handler: func(
		_ context.Context, _ connect.Spec, stream connect.ServerStream,
	) error {
		if err := stream.Receive(&pingv1.PingRequest{}); err != nil {
			return err
		}
		// 2 KiB of identical bytes gzips to a tiny frame.
		return stream.Send(&pingv1.PingResponse{Text: strings.Repeat("A", 2048)})
	}})
	client := connect.NewClient(connectinprocess.New(server,
		connectinprocess.WithEncoding(),
		connectinprocess.WithSendGzip(),
		connectinprocess.WithReadMaxBytes(128),
	))
	call := newEncodedCall(t)
	err := client.CallUnary(call.ctx, encodedWireSpec,
		&pingv1.PingRequest{}, &pingv1.PingResponse{})
	if got := connect.CodeOf(err); got != connect.CodeResourceExhausted {
		t.Fatalf("CallUnary = %v, want CodeResourceExhausted", err)
	}
	if !strings.Contains(err.Error(), "configured max 128") {
		t.Errorf("error %q does not mention the decompression limit", err.Error())
	}
}

// TestEncodedWireJSONCodec verifies the JSON codec selected by name and by
// WithProtoJSON round-trips messages and reports the json codec.
func TestEncodedWireJSONCodec(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name string
		opts []connectinprocess.Option
	}{
		{name: "with_send_codec", opts: []connectinprocess.Option{
			connectinprocess.WithEncoding(),
			connectinprocess.WithSendCodec(connect.CodecNameJSON),
		}},
		{name: "with_proto_json", opts: []connectinprocess.Option{
			connectinprocess.WithEncoding(connectinprocess.WithProtoJSON()),
		}},
		{name: "option_alone_enables", opts: []connectinprocess.Option{
			connectinprocess.WithProtoJSON(),
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			call := newEncodedCall(t)
			server := connect.NewServer()
			pingv1connect.RegisterPingServiceHandler(server, pingServer{})
			client := pingv1connect.NewPingServiceClient(
				connect.NewClient(connectinprocess.New(server, tc.opts...)),
			)
			req := &pingv1.PingRequest{Number: 11, Text: "json"}
			resp, err := client.Ping(call.ctx, req)
			if err != nil {
				t.Fatalf("Ping: %v", err)
			}
			if resp.GetNumber() != 11 || resp.GetText() != "json" {
				t.Errorf("Ping = %d %q", resp.GetNumber(), resp.GetText())
			}
			if call.info.Codec != connect.CodecNameJSON {
				t.Errorf("Codec = %q, want json", call.info.Codec)
			}
			var buf bytes.Buffer
			if err := connectproto.NewJSONCodec().MarshalWrite(t.Context(), &buf, req); err != nil {
				t.Fatalf("marshal JSON: %v", err)
			}
			if call.info.SendStats.Size != buf.Len() {
				t.Errorf("SendStats.Size = %d, want JSON bytes %d",
					call.info.SendStats.Size, buf.Len())
			}
		})
	}
}

// encodedWireNumber is a non-protobuf message used by the custom codec test.
type encodedWireNumber struct{ N int }

// encodedNumberCodec is a trivial binary codec for encodedWireNumber, proving
// the encoded path works with user-supplied codecs and non-protobuf messages.
type encodedNumberCodec struct{}

func (encodedNumberCodec) Name() string { return "encoded-number" }

func (encodedNumberCodec) MarshalWrite(_ context.Context, w io.Writer, msg any) error {
	n, ok := msg.(*encodedWireNumber)
	if !ok {
		return fmt.Errorf("encodedNumberCodec: src is %T, not *encodedWireNumber", msg)
	}
	var buf [8]byte
	binary.BigEndian.PutUint64(buf[:], uint64(n.N))
	_, err := w.Write(buf[:])
	return err
}

func (encodedNumberCodec) UnmarshalRead(_ context.Context, r io.Reader, msg any) error {
	n, ok := msg.(*encodedWireNumber)
	if !ok {
		return fmt.Errorf("encodedNumberCodec: dst is %T, not *encodedWireNumber", msg)
	}
	var buf [8]byte
	if _, err := io.ReadFull(r, buf[:]); err != nil {
		return err
	}
	n.N = int(binary.BigEndian.Uint64(buf[:]))
	return nil
}

// TestEncodedWireCustomCodec verifies WithCodec routes an arbitrary
// connect.Codec through the envelope pipeline.
func TestEncodedWireCustomCodec(t *testing.T) {
	t.Parallel()
	spec := connect.Spec{Procedure: "/test.EncodedWire/Number", StreamType: connect.StreamTypeUnary}
	server := connect.NewServer()
	server.Register(connect.Method{Spec: spec, Handler: func(
		_ context.Context, _ connect.Spec, stream connect.ServerStream,
	) error {
		req := &encodedWireNumber{}
		if err := stream.Receive(req); err != nil {
			return err
		}
		return stream.Send(&encodedWireNumber{N: req.N * 3})
	}})
	client := connect.NewClient(connectinprocess.New(server,
		connectinprocess.WithCodec(encodedNumberCodec{}),
	))
	var res encodedWireNumber
	err := client.CallUnary(t.Context(), spec, &encodedWireNumber{N: 21}, &res)
	if err != nil {
		t.Fatalf("CallUnary: %v", err)
	}
	if res.N != 63 {
		t.Errorf("result N = %d, want 63", res.N)
	}
}

// TestEncodedWireMisconfiguredCodec verifies an unknown codec name fails when
// the stream opens, rather than mid-call.
func TestEncodedWireMisconfiguredCodec(t *testing.T) {
	t.Parallel()
	server := connect.NewServer()
	client := connect.NewClient(connectinprocess.New(server,
		connectinprocess.WithEncoding(connectinprocess.WithSendCodec("does-not-exist")),
	))
	err := client.CallUnary(t.Context(), encodedWireSpec,
		&pingv1.PingRequest{}, &pingv1.PingResponse{})
	if got := connect.CodeOf(err); got != connect.CodeUnknown {
		t.Fatalf("CallUnary = %v, want CodeUnknown", err)
	}
	if !strings.Contains(err.Error(), `unknown codec "does-not-exist"`) {
		t.Errorf("error %q does not mention the unknown codec", err.Error())
	}
}

// TestEncodedWireMisconfiguredCompression verifies an unknown compression name
// fails at stream open.
func TestEncodedWireMisconfiguredCompression(t *testing.T) {
	t.Parallel()
	server := connect.NewServer()
	client := connect.NewClient(connectinprocess.New(server,
		connectinprocess.WithEncoding(connectinprocess.WithSendCompression("br")),
	))
	err := client.CallUnary(t.Context(), encodedWireSpec,
		&pingv1.PingRequest{}, &pingv1.PingResponse{})
	if got := connect.CodeOf(err); got != connect.CodeUnknown {
		t.Fatalf("CallUnary = %v, want CodeUnknown", err)
	}
	if !strings.Contains(err.Error(), `unknown compression "br"`) {
		t.Errorf("error %q does not mention the unknown compression", err.Error())
	}
}

// TestEncodedWireDefaultPathHasNoWireMetadata locks the default direct-copy
// path to zero encoding metadata and stats, preserving its original behavior.
func TestEncodedWireDefaultPathHasNoWireMetadata(t *testing.T) {
	t.Parallel()
	call := newEncodedCall(t)
	server := connect.NewServer()
	pingv1connect.RegisterPingServiceHandler(server, pingServer{})
	client := pingv1connect.NewPingServiceClient(connect.NewClient(connectinprocess.New(server)))

	if _, err := client.Ping(call.ctx, &pingv1.PingRequest{Number: 1}); err != nil {
		t.Fatalf("Ping: %v", err)
	}
	if call.info.Protocol != "" || call.info.Codec != "" ||
		call.info.RequestEncoding != "" || call.info.ResponseEncoding != "" {
		t.Errorf("default path populated wire metadata: protocol=%q codec=%q reqEnc=%q respEnc=%q",
			call.info.Protocol, call.info.Codec,
			call.info.RequestEncoding, call.info.ResponseEncoding)
	}
	if call.info.SendStats != (connect.MessageStats{}) || call.info.ReceiveStats != (connect.MessageStats{}) {
		t.Errorf("default path recorded stats: send=%+v recv=%+v",
			call.info.SendStats, call.info.ReceiveStats)
	}
}

// TestEncodedWireNewEncodedConstructor verifies the NewEncoded shorthand and
// the alias options all enable the encoded path.
func TestEncodedWireNewEncodedConstructor(t *testing.T) {
	t.Parallel()
	for _, newTransport := range []func(*connect.Server) connect.Transport{
		func(s *connect.Server) connect.Transport {
			return connectinprocess.NewEncoded(s)
		},
		func(s *connect.Server) connect.Transport {
			return connectinprocess.NewEncodedTransport(s)
		},
		func(s *connect.Server) connect.Transport {
			return connectinprocess.New(s, connectinprocess.WithEncodedTransport())
		},
		func(s *connect.Server) connect.Transport {
			return connectinprocess.New(s, connectinprocess.WithWireEncoding())
		},
		func(s *connect.Server) connect.Transport {
			return connectinprocess.New(s, connectinprocess.WithWire())
		},
		func(s *connect.Server) connect.Transport {
			return connectinprocess.New(s, connectinprocess.WithEncoded())
		},
		func(s *connect.Server) connect.Transport {
			return connectinprocess.New(s, connectinprocess.WithMaxMessageBytes(0))
		},
	} {
		server := connect.NewServer()
		pingv1connect.RegisterPingServiceHandler(server, pingServer{})
		client := pingv1connect.NewPingServiceClient(connect.NewClient(newTransport(server)))
		resp, err := client.Ping(t.Context(), &pingv1.PingRequest{Number: 3})
		if err != nil {
			t.Fatalf("Ping via alias constructor: %v", err)
		}
		if resp.GetNumber() != 3 {
			t.Errorf("Number = %d, want 3", resp.GetNumber())
		}
	}
}

// TestEncodedWireMutationAfterSendIsolated verifies encoding copies the
// message: mutating the caller's message after Send cannot change what the
// handler receives.
func TestEncodedWireMutationAfterSendIsolated(t *testing.T) {
	t.Parallel()
	received := make(chan int64, 1)
	spec := connect.Spec{Procedure: "/test.EncodedWire/Mutate", StreamType: connect.StreamTypeUnary}
	server := connect.NewServer()
	server.Register(connect.Method{Spec: spec, Handler: func(
		_ context.Context, _ connect.Spec, stream connect.ServerStream,
	) error {
		var req pingv1.PingRequest
		if err := stream.Receive(&req); err != nil {
			return err
		}
		received <- req.GetNumber()
		return stream.Send(&pingv1.PingResponse{Number: req.GetNumber()})
	}})
	stream, err := connect.NewClient(connectinprocess.New(server,
		connectinprocess.WithEncoding())).CallClientStream(t.Context(), spec)
	if err != nil {
		t.Fatalf("CallClientStream: %v", err)
	}
	defer stream.Close()
	req := &pingv1.PingRequest{Number: 42}
	if err := stream.Send(req); err != nil {
		t.Fatalf("Send: %v", err)
	}
	req.Number = -1
	if err := stream.CloseSend(); err != nil {
		t.Fatalf("CloseSend: %v", err)
	}
	select {
	case got := <-received:
		if got != 42 {
			t.Errorf("handler received Number=%d, want 42 (encoding did not isolate)", got)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("handler did not receive the request")
	}
	var res pingv1.PingResponse
	if err := stream.Receive(&res); err != nil {
		t.Fatalf("Receive: %v", err)
	}
	if res.GetNumber() != 42 {
		t.Errorf("response Number = %d, want 42", res.GetNumber())
	}
}

// TestEncodedWireClientStreamCardinality verifies the encoded path keeps the
// same single-response cardinality verdicts as the HTTP transport and the
// default in-process path: zero or multiple responses are CodeUnimplemented,
// and a handler error after a message keeps its code.
func TestEncodedWireClientStreamCardinality(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name     string
		handler  connect.ServerFunc
		wantCode connect.Code
		wantMsg  string
	}{
		{
			name: "zero_messages",
			handler: func(context.Context, connect.Spec, connect.ServerStream) error {
				return nil
			},
			wantCode: connect.CodeUnimplemented,
			wantMsg:  "unary stream has zero messages",
		},
		{
			name: "multiple_messages",
			handler: func(_ context.Context, _ connect.Spec, stream connect.ServerStream) error {
				if err := stream.Send(&pingv1.SumResponse{Sum: 1}); err != nil {
					return err
				}
				return stream.Send(&pingv1.SumResponse{Sum: 2})
			},
			wantCode: connect.CodeUnimplemented,
			wantMsg:  "unary stream has multiple messages",
		},
		{
			name: "error_after_message",
			handler: func(_ context.Context, _ connect.Spec, stream connect.ServerStream) error {
				if err := stream.Send(&pingv1.SumResponse{Sum: 1}); err != nil {
					return err
				}
				return connect.NewError(connect.CodeAborted, "aborted after response")
			},
			wantCode: connect.CodeAborted,
			wantMsg:  "aborted after response",
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			t.Parallel()
			handlerDone := make(chan struct{})
			server := connect.NewServer()
			server.Register(connect.Method{
				Spec: connect.Spec{
					StreamType: connect.StreamTypeClient,
					Procedure:  pingv1connect.PingServiceSumProcedure,
				},
				Handler: func(ctx context.Context, spec connect.Spec, stream connect.ServerStream) error {
					defer close(handlerDone)
					return test.handler(ctx, spec, stream)
				},
			})
			client := pingv1connect.NewPingServiceClient(
				connect.NewClient(connectinprocess.New(server, connectinprocess.WithEncoding())),
			)
			stream, err := client.Sum(t.Context())
			if err != nil {
				t.Fatalf("Sum: %v", err)
			}
			_, err = stream.CloseAndReceive()
			if got := connect.CodeOf(err); got != test.wantCode {
				t.Fatalf("CloseAndReceive = %v, want code %v", err, test.wantCode)
			}
			if test.wantMsg != "" && !strings.Contains(err.Error(), test.wantMsg) {
				t.Errorf("error %q does not contain %q", err.Error(), test.wantMsg)
			}
			select {
			case <-handlerDone:
			case <-time.After(10 * time.Second):
				t.Error("handler still running after CloseAndReceive")
			}
		})
	}
}
