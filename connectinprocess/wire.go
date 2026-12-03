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

package connectinprocess

import (
	"bytes"
	"context"
	"encoding/binary"
	"io"
	"math"
	"slices"

	"connectrpc.com/connect/v2"
	"connectrpc.com/connect/v2/connectgzip"
	"connectrpc.com/connect/v2/connectproto"
)

const (
	// wireFlagCompressed marks an envelope payload as compressed. It has the
	// same meaning as flagEnvelopeCompressed in connecthttp.
	wireFlagCompressed = 0b00000001

	// wirePrefixSize is the 5-byte envelope prefix: one flag byte followed
	// by a big-endian uint32 payload length.
	wirePrefixSize = 5

	// defaultWireReadMaxBytes is the default per-message decode limit for
	// the encoded path, matching connecthttp's default (and gRPC's): 4 MiB.
	// A zero [WithReadMaxBytes] disables the limit.
	defaultWireReadMaxBytes = 1024 * 1024 * 4 // 4 MiB
)

// wireDir identifies one direction of a streamPair. The direction decides
// which [connect.CallInfo] owns the sender and receiver stats.
type wireDir int

const (
	// wireRequest is the client -> server direction carried by request.
	wireRequest wireDir = iota
	// wireResponse is the server -> client direction carried by response.
	wireResponse
)

// wireConfig is the optional serialization pipeline used by an encoded
// transport. Its rules mirror connecthttp's Connect envelope path: each
// message is codec-encoded, optionally compressed, framed with the 5-byte
// prefix, checked against the per-message send/read limits, and counted in
// [connect.CallInfo.SendStats] and [connect.CallInfo.ReceiveStats] using the
// same definitions (uncompressed payload size excluding the prefix, plus the
// compressed payload size when compression is applied).
//
// The zero value is not usable; construct one with defaultWireConfig.
type wireConfig struct {
	codecs           []connect.Codec
	codecByName      map[string]connect.Codec
	sendCodecName    string
	compressorByName map[string]connect.Compressor
	compression      string // active compression token; "" or identity means none
	compressMinBytes int

	readMaxBytes int
	sendMaxBytes int
}

// defaultWireConfig returns the HTTP-compatible defaults: the binary Protobuf
// and JSON codecs, the gzip compressor registered but not active, and the
// 4 MiB read limit. Send limits stay unlimited, as in connecthttp.
func defaultWireConfig() *wireConfig {
	codecs := []connect.Codec{
		connectproto.NewBinaryCodec(),
		connectproto.NewJSONCodec(),
	}
	compressors := []connect.Compressor{connectgzip.New()}
	cfg := &wireConfig{
		codecs:           codecs,
		codecByName:      make(map[string]connect.Codec, len(codecs)),
		sendCodecName:    connect.CodecNameProto,
		compressorByName: make(map[string]connect.Compressor, len(compressors)),
		readMaxBytes:     defaultWireReadMaxBytes,
	}
	for _, codec := range codecs {
		if _, exists := cfg.codecByName[codec.Name()]; !exists {
			cfg.codecByName[codec.Name()] = codec
		}
	}
	for _, compressor := range compressors {
		if _, exists := cfg.compressorByName[compressor.Name()]; !exists {
			cfg.compressorByName[compressor.Name()] = compressor
		}
	}
	return cfg
}

// codec resolves the codec used to encode and decode messages on both sides.
// The two halves of an in-process RPC agree by construction, so the configured
// send codec is the only codec used.
func (c *wireConfig) codec() connect.Codec {
	if codec := c.codecByName[c.sendCodecName]; codec != nil {
		return codec
	}
	if len(c.codecs) > 0 {
		return c.codecs[0]
	}
	return connectproto.NewBinaryCodec()
}

// compressor resolves the active compressor, or nil when compression is
// disabled (the default).
func (c *wireConfig) compressor() connect.Compressor {
	if c.compression == "" || c.compression == connect.CompressionNameIdentity {
		return nil
	}
	return c.compressorByName[c.compression]
}

// encodingName reports the CallInfo encoding token for the active compression.
func (c *wireConfig) encodingName() string {
	if c.compression == "" {
		return connect.CompressionNameIdentity
	}
	return c.compression
}

// validate checks that the configured codec and compression names resolve.
// It runs when a client stream opens, so misconfiguration is reported from
// [connect.Transport.NewClientStream] instead of failing mid-RPC.
func (c *wireConfig) validate() error {
	if c.sendCodecName == "" {
		if len(c.codecs) == 0 {
			return connect.Errorf(connect.CodeUnknown, "connectinprocess: no codecs registered")
		}
		return nil
	}
	if c.codecByName[c.sendCodecName] == nil {
		return connect.Errorf(connect.CodeUnknown, "connectinprocess: unknown codec %q", c.sendCodecName)
	}
	if c.compression != "" &&
		c.compression != connect.CompressionNameIdentity &&
		c.compressorByName[c.compression] == nil {
		return connect.Errorf(connect.CodeUnknown, "connectinprocess: unknown compression %q", c.compression)
	}
	return nil
}

// encodeFrame serializes msg into a complete Connect-style envelope frame.
// It applies the sender-side sendMaxBytes rule and returns the stats to record
// on the sender CallInfo. A non-nil *connect.Error is the sender's verdict
// and is returned to the caller of Send, mirroring connecthttp's
// envelopeWriter.
func (c *wireConfig) encodeFrame(
	ctx context.Context,
	msg any,
) (frame []byte, stats connect.MessageStats, connectErr *connect.Error) {
	var buffer bytes.Buffer
	// Reserve the envelope prefix so the codec's append fast path writes the
	// payload straight after it; the prefix is filled in once the size is known.
	var prefix [wirePrefixSize]byte
	_, _ = buffer.Write(prefix[:])
	if err := c.codec().MarshalWrite(ctx, &buffer, msg); err != nil {
		return nil, stats, connect.Errorf(connect.CodeInternal, "marshal message: %s", err).WithCause(err)
	}
	size := buffer.Len() - wirePrefixSize

	flags := byte(0)
	compressedSize := 0
	frameBuffer := &buffer
	if compressor := c.compressor(); compressor != nil && size >= c.compressMinBytes {
		var compressed bytes.Buffer
		_, _ = compressed.Write(prefix[:])
		writer, err := compressor.Compress(&compressed)
		if err != nil {
			return nil, stats, connect.Errorf(connect.CodeUnknown, "get compressor: %s", err).WithCause(err)
		}
		if _, err := io.Copy(writer, bytes.NewReader(buffer.Bytes()[wirePrefixSize:])); err != nil {
			_ = writer.Close()
			return nil, stats, connect.Errorf(connect.CodeInternal, "compress: %s", err).WithCause(err)
		}
		// Capture Close errors, as connecthttp's envelope writer does: a
		// buffered compressor only surfaces flush failures on Close.
		if err := writer.Close(); err != nil {
			return nil, stats, connect.Errorf(connect.CodeInternal, "compress: %s", err).WithCause(err)
		}
		compressedSize = compressed.Len() - wirePrefixSize
		flags |= wireFlagCompressed
		if c.sendMaxBytes > 0 && compressedSize > c.sendMaxBytes {
			return nil, stats, connect.Errorf(
				connect.CodeResourceExhausted,
				"compressed message size %d exceeds sendMaxBytes %d",
				compressedSize,
				c.sendMaxBytes,
			)
		}
		frameBuffer = &compressed
		stats = connect.MessageStats{Size: size, CompressedSize: compressedSize}
	} else {
		if c.sendMaxBytes > 0 && size > c.sendMaxBytes {
			return nil, stats, connect.Errorf(
				connect.CodeResourceExhausted,
				"message size %d exceeds sendMaxBytes %d",
				size,
				c.sendMaxBytes,
			)
		}
		stats = connect.MessageStats{Size: size}
	}

	data := frameBuffer.Bytes()
	payloadSize := len(data) - wirePrefixSize
	// Cast as 64-bit to ensure the comparison works on all architectures.
	if int64(payloadSize) > math.MaxUint32 {
		return nil, stats, connect.Errorf(connect.CodeInternal, "envelope size %d out of bounds", payloadSize)
	}
	data[0] = flags
	binary.BigEndian.PutUint32(data[1:wirePrefixSize], uint32(payloadSize))
	return data, stats, nil
}

// decodeFrame parses an envelope frame and decodes its payload into dst. It
// applies the receiver-side readMaxBytes rule to both the declared envelope
// size and the decompressed payload, mirroring connecthttp's envelopeReader,
// and returns the stats to record on the receiver CallInfo.
func (c *wireConfig) decodeFrame(
	ctx context.Context,
	frame []byte,
	dst any,
) (stats connect.MessageStats, connectErr *connect.Error) {
	if len(frame) < wirePrefixSize {
		return stats, connect.Errorf(
			connect.CodeInternal,
			"protocol error: incomplete envelope: %s",
			io.ErrUnexpectedEOF,
		).WithCause(io.ErrUnexpectedEOF)
	}
	flags := frame[0]
	declaredSize := int64(binary.BigEndian.Uint32(frame[1:wirePrefixSize]))
	payload := frame[wirePrefixSize:]
	if int64(len(payload)) != declaredSize {
		return stats, connect.Errorf(
			connect.CodeInternal,
			"protocol error: promised %d bytes in enveloped message, got %d bytes",
			declaredSize,
			len(payload),
		).WithCause(io.ErrUnexpectedEOF)
	}
	if c.readMaxBytes > 0 && declaredSize > int64(c.readMaxBytes) {
		return stats, connect.Errorf(
			connect.CodeResourceExhausted,
			"message size %d is larger than configured max %d",
			declaredSize,
			c.readMaxBytes,
		)
	}

	compressedSize := 0
	payloadBytes := payload
	if flags&wireFlagCompressed != 0 {
		compressor := c.compressor()
		if compressor == nil {
			return stats, connect.Errorf(connect.CodeInternal,
				"protocol error: sent compressed message without compression support")
		}
		compressedSize = len(payload)
		decompressed, err := c.decompressPayload(payload, compressor)
		if err != nil {
			return stats, err
		}
		payloadBytes = decompressed
	}
	stats = connect.MessageStats{Size: len(payloadBytes), CompressedSize: compressedSize}

	// An empty payload decodes to the zero value, matching envelopeReader.unmarshal.
	if len(payloadBytes) == 0 {
		return stats, nil
	}
	if err := c.codec().UnmarshalRead(ctx, bytes.NewReader(payloadBytes), dst); err != nil {
		return stats, connect.Errorf(connect.CodeInvalidArgument, "unmarshal message: %s", err).WithCause(err)
	}
	return stats, nil
}

// decompressPayload decompresses src and enforces the configured read limit
// on the decompressed size, mirroring connecthttp's compressionPool.Decompress.
func (c *wireConfig) decompressPayload(
	src []byte,
	compressor connect.Compressor,
) ([]byte, *connect.Error) {
	reader, err := compressor.Decompress(bytes.NewReader(src))
	if err != nil {
		return nil, connect.Errorf(connect.CodeInvalidArgument, "get decompressor: %s", err).WithCause(err)
	}
	defer func() { _ = reader.Close() }()

	var readerLimited io.Reader = reader
	if c.readMaxBytes > 0 && c.readMaxBytes < math.MaxInt64 {
		readerLimited = io.LimitReader(reader, int64(c.readMaxBytes)+1)
	}
	var decompressed bytes.Buffer
	bytesRead, err := decompressed.ReadFrom(readerLimited)
	if err != nil {
		return nil, connect.Errorf(connect.CodeInvalidArgument, "decompress: %s", err).WithCause(err)
	}
	if c.readMaxBytes > 0 && bytesRead > int64(c.readMaxBytes) {
		return nil, connect.Errorf(
			connect.CodeResourceExhausted,
			"message is larger than configured max %d",
			c.readMaxBytes,
		)
	}
	return decompressed.Bytes(), nil
}

// ensureWire enables the encoded path with HTTP-compatible defaults.
func (o *options) ensureWire() *wireConfig {
	if o.wire == nil {
		o.wire = defaultWireConfig()
	}
	return o.wire
}

// WithEncoding enables the optional wire-encoded transport. Once enabled,
// every message crossing the in-process boundary is codec-encoded and
// decoded through the same envelope, size-limit, compression, and stats rules
// as the Connect transport in
// [connectrpc.com/connect/v2/connecthttp]: the default codec is binary
// Protobuf (with JSON also registered), incoming messages are limited to
// 4 MiB per message, and [connect.CallInfo.SendStats] /
// [connect.CallInfo.ReceiveStats] record the wire payload sizes.
//
// The default transport (without WithEncoding) transfers messages by direct
// deep copy with zero encoding overhead and keeps the original single-message
// cardinality checks.
//
// The optional opts are applied to the encoded configuration after enabling
// it, so WithEncoding can be grouped with the other wire options:
//
//	connectinprocess.New(server, connectinprocess.WithEncoding(
//	    connectinprocess.WithReadMaxBytes(1<<20),
//	))
//
// Wire configuration options may also be passed to [New] on their own; any
// such option enables the encoded path.
func WithEncoding(opts ...Option) Option {
	return optionFunc(func(o *options) {
		o.ensureWire()
		for _, opt := range opts {
			opt.apply(o)
		}
	})
}

// WithEncodedTransport is an alias for [WithEncoding].
func WithEncodedTransport(opts ...Option) Option {
	return WithEncoding(opts...)
}

// WithWireEncoding is an alias for [WithEncoding].
func WithWireEncoding(opts ...Option) Option {
	return WithEncoding(opts...)
}

// WithWire is an alias for [WithEncoding].
func WithWire(opts ...Option) Option {
	return WithEncoding(opts...)
}

// WithEncoded is an alias for [WithEncoding].
func WithEncoded(opts ...Option) Option {
	return WithEncoding(opts...)
}

// NewEncoded is shorthand for [New] with [WithEncoding] prepended to opts.
func NewEncoded(server *connect.Server, opts ...Option) connect.Transport {
	return New(server, append([]Option{WithEncoding()}, opts...)...)
}

// NewEncodedTransport is an alias for [NewEncoded].
func NewEncodedTransport(server *connect.Server, opts ...Option) connect.Transport {
	return NewEncoded(server, opts...)
}

// WithCodecs configures the codecs available to the encoded path, replacing
// the default binary Protobuf and JSON codecs. The active send codec defaults
// to the first registered codec unless [WithSendCodec] selects another.
// It mirrors [connecthttp.WithCodecs].
func WithCodecs(codecs ...connect.Codec) Option {
	return optionFunc(func(o *options) {
		w := o.ensureWire()
		w.codecs = slices.Clone(codecs)
		w.codecByName = make(map[string]connect.Codec, len(codecs))
		for _, codec := range codecs {
			if _, exists := w.codecByName[codec.Name()]; !exists {
				w.codecByName[codec.Name()] = codec
			}
		}
		if w.codecByName[w.sendCodecName] == nil {
			if len(codecs) > 0 {
				w.sendCodecName = codecs[0].Name()
			} else {
				w.sendCodecName = ""
			}
		}
	})
}

// WithSendCodec selects the codec used to encode and decode messages on the
// encoded path by name. The named codec must be registered via [WithCodecs]
// (or be one of the default "proto" and "json" codecs). It mirrors
// [connecthttp.WithSendCodec].
func WithSendCodec(name string) Option {
	return optionFunc(func(o *options) {
		o.ensureWire().sendCodecName = name
	})
}

// WithProtoJSON selects the Protobuf JSON codec ("json") for the encoded
// path. The default codec registry already includes the JSON codec. It
// mirrors [connecthttp.WithProtoJSON].
func WithProtoJSON() Option {
	return WithSendCodec(connect.CodecNameJSON)
}

// WithCodec enables the encoded path and uses codec as its single codec.
func WithCodec(codec connect.Codec) Option {
	return optionFunc(func(o *options) {
		w := o.ensureWire()
		if codec == nil {
			return
		}
		w.codecs = []connect.Codec{codec}
		w.codecByName = map[string]connect.Codec{codec.Name(): codec}
		w.sendCodecName = codec.Name()
	})
}

// WithCompressors configures the compressors available to the encoded path,
// replacing the default gzip compressor. It mirrors
// [connecthttp.WithCompressors].
func WithCompressors(compressors ...connect.Compressor) Option {
	return optionFunc(func(o *options) {
		w := o.ensureWire()
		w.compressorByName = make(map[string]connect.Compressor, len(compressors))
		for _, compressor := range compressors {
			if _, exists := w.compressorByName[compressor.Name()]; !exists {
				w.compressorByName[compressor.Name()] = compressor
			}
		}
	})
}

// WithSendCompression selects the compression algorithm applied to encoded
// messages by name. The named compressor must be registered via
// [WithCompressors] (or be the default gzip). It mirrors
// [connecthttp.WithSendCompression].
func WithSendCompression(name string) Option {
	return optionFunc(func(o *options) {
		o.ensureWire().compression = name
	})
}

// WithSendGzip enables gzip compression for encoded messages. gzip is
// registered by default, so no matching [WithCompressors] is required. It
// mirrors [connecthttp.WithSendGzip].
func WithSendGzip() Option {
	return WithSendCompression(connect.CompressionNameGzip)
}

// WithCompressMinBytes sets the minimum uncompressed payload size that triggers
// compression. Smaller messages are sent uncompressed. The default is zero,
// which compresses every message when a compressor is active. It mirrors
// [connecthttp.WithCompressMinBytes].
func WithCompressMinBytes(n int) Option {
	return optionFunc(func(o *options) {
		o.ensureWire().compressMinBytes = n
	})
}

// WithReadMaxBytes limits the size of each decoded message, matching the
// HTTP transport's per-message read limit. The default is 4 MiB; setting n
// to zero allows any message size. The limit applies to the envelope payload
// size and, for compressed messages, to the decompressed size. It mirrors
// [connecthttp.WithReadMaxBytes].
func WithReadMaxBytes(n int) Option {
	return optionFunc(func(o *options) {
		o.ensureWire().readMaxBytes = n
	})
}

// WithMaxMessageBytes is an alias for [WithReadMaxBytes].
func WithMaxMessageBytes(n int) Option {
	return WithReadMaxBytes(n)
}

// WithSendMaxBytes prevents encoding messages larger than n bytes. The limit
// applies to each message's uncompressed payload, or its compressed payload
// when compression is active. Setting n to zero allows any message size,
// which is the default. It mirrors [connecthttp.WithSendMaxBytes].
func WithSendMaxBytes(n int) Option {
	return optionFunc(func(o *options) {
		o.ensureWire().sendMaxBytes = n
	})
}
