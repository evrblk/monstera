package grpc

import (
	"fmt"

	"google.golang.org/grpc/encoding"
	_ "google.golang.org/grpc/encoding/proto"
	"google.golang.org/grpc/mem"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/protoadapt"
)

// codecName is the name of the default gRPC codec for the application/grpc+proto
// content subtype. Registering under this name replaces the codec for every gRPC
// client and server in the process, not just for monstera's own connections.
const codecName = "proto"

type vtprotoMessage interface {
	SizeVT() int
	MarshalToSizedBufferVT([]byte) (int, error)
	UnmarshalVT([]byte) error
}

// vtprotoCodec marshals messages with their vtprotobuf generated helpers when they
// have them, and falls back to the standard protobuf runtime when they do not.
//
// It is an encoding.CodecV2 so that, like grpc-go's own protobuf codec, it
// marshals into buffers borrowed from grpc's buffer pool (released by grpc once
// the message is written) and unmarshals straight from the received buffers. The
// legacy []byte codec interface would instead allocate a fresh slice per
// marshal and copy the received message into a fresh slice per unmarshal, which
// for the multi-kilobyte Raft and payload messages is most of the allocation
// volume of a call.
//
// The fallback is what makes global registration safe. Anything importing this
// package also serves its own gRPC services, health checks and reflection through
// this codec, and those messages are generated without vtprotobuf helpers. A codec
// that errored on them would silently break every other gRPC service in the process.
type vtprotoCodec struct{}

func (vtprotoCodec) Marshal(v any) (mem.BufferSlice, error) {
	if vt, ok := v.(vtprotoMessage); ok {
		return marshalVT(vt)
	}

	m := messageV2Of(v)
	if m == nil {
		return nil, fmt.Errorf("failed to marshal, message is %T, want proto.Message", v)
	}
	return marshalProto(m)
}

func (vtprotoCodec) Unmarshal(data mem.BufferSlice, v any) error {
	if vt, ok := v.(vtprotoMessage); ok {
		buf := data.MaterializeToBuffer(mem.DefaultBufferPool())
		defer buf.Free()
		// UnmarshalVT copies every bytes field out of buf, so releasing it on
		// return is safe.
		return vt.UnmarshalVT(buf.ReadOnlyData())
	}

	m := messageV2Of(v)
	if m == nil {
		return fmt.Errorf("failed to unmarshal, message is %T, want proto.Message", v)
	}
	buf := data.MaterializeToBuffer(mem.DefaultBufferPool())
	defer buf.Free()
	return proto.Unmarshal(buf.ReadOnlyData(), m)
}

func (vtprotoCodec) Name() string {
	return codecName
}

// marshalVT encodes vt into a pooled buffer sized exactly for it. Small messages
// skip the pool, as grpc-go's own codec does: pooling costs more than it saves.
func marshalVT(vt vtprotoMessage) (mem.BufferSlice, error) {
	size := vt.SizeVT()
	if mem.IsBelowBufferPoolingThreshold(size) {
		buf := make([]byte, size)
		n, err := vt.MarshalToSizedBufferVT(buf)
		if err != nil {
			return nil, err
		}
		return mem.BufferSlice{mem.SliceBuffer(buf[len(buf)-n:])}, nil
	}

	pool := mem.DefaultBufferPool()
	buf := pool.Get(size)
	// MarshalToSizedBufferVT fills the slice from its end, so the encoding is the
	// last n bytes.
	n, err := vt.MarshalToSizedBufferVT(*buf)
	if err != nil {
		pool.Put(buf)
		return nil, err
	}
	*buf = (*buf)[len(*buf)-n:]
	return mem.BufferSlice{mem.NewBuffer(buf, pool)}, nil
}

// marshalProto encodes a message without vtprotobuf helpers with the protobuf
// runtime, the same way grpc-go's own codec does.
func marshalProto(m proto.Message) (mem.BufferSlice, error) {
	size := proto.Size(m)
	// The size was just computed and the message is not mutated concurrently, so
	// the cached size can be reused by MarshalAppend.
	opts := proto.MarshalOptions{UseCachedSize: true}

	if mem.IsBelowBufferPoolingThreshold(size) {
		buf, err := opts.Marshal(m)
		if err != nil {
			return nil, err
		}
		return mem.BufferSlice{mem.SliceBuffer(buf)}, nil
	}

	pool := mem.DefaultBufferPool()
	buf := pool.Get(size)
	if _, err := opts.MarshalAppend((*buf)[:0], m); err != nil {
		pool.Put(buf)
		return nil, err
	}
	return mem.BufferSlice{mem.NewBuffer(buf, pool)}, nil
}

// messageV2Of returns v as a protobuf v2 message, adapting v1 messages, or nil if v
// is not a protobuf message at all.
func messageV2Of(v any) proto.Message {
	switch v := v.(type) {
	case protoadapt.MessageV1:
		return protoadapt.MessageV2Of(v)
	case protoadapt.MessageV2:
		return v
	}
	return nil
}

func init() {
	encoding.RegisterCodecV2(vtprotoCodec{})
}
