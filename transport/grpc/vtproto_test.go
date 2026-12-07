package grpc

import (
	"testing"

	"github.com/evrblk/monstera/transport/grpc/monsterapb"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/encoding"
	"google.golang.org/grpc/mem"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/wrapperspb"
)

// vtSpy is a proto message whose vtprotobuf helpers record that they ran, so tests can
// tell which of the codec's two paths was taken. A generated message cannot show this:
// both paths produce identical bytes.
type vtSpy struct {
	*wrapperspb.StringValue
	marshalVTCalled   bool
	unmarshalVTCalled bool
}

func (s *vtSpy) SizeVT() int {
	return proto.Size(s.StringValue)
}

func (s *vtSpy) MarshalToSizedBufferVT(dAtA []byte) (int, error) {
	s.marshalVTCalled = true
	data, err := proto.Marshal(s.StringValue)
	if err != nil {
		return 0, err
	}
	return copy(dAtA[len(dAtA)-len(data):], data), nil
}

func (s *vtSpy) UnmarshalVT(data []byte) error {
	s.unmarshalVTCalled = true
	return proto.Unmarshal(data, s.StringValue)
}

func TestCodecIsRegisteredAsProto(t *testing.T) {
	require.IsType(t, vtprotoCodec{}, encoding.GetCodecV2(codecName))
}

func TestCodecPrefersVtprotoHelpers(t *testing.T) {
	require := require.New(t)

	codec := vtprotoCodec{}

	msg := &vtSpy{StringValue: wrapperspb.String("hello")}
	data, err := codec.Marshal(msg)
	require.NoError(err)
	require.True(msg.marshalVTCalled)
	defer data.Free()

	got := &vtSpy{StringValue: &wrapperspb.StringValue{}}
	require.NoError(codec.Unmarshal(data, got))
	require.True(got.unmarshalVTCalled)
	require.Equal("hello", got.Value)
}

func TestCodecRoundTripsVtprotoMessage(t *testing.T) {
	require := require.New(t)

	codec := vtprotoCodec{}
	msg := &monsterapb.ReadRequest{
		Payload:         []byte("payload"),
		ApplicationName: "test",
		ShardId:         "shard-1",
		Hops:            2,
	}

	data, err := codec.Marshal(msg)
	require.NoError(err)
	defer data.Free()

	got := &monsterapb.ReadRequest{}
	require.NoError(codec.Unmarshal(data, got))
	require.True(proto.Equal(msg, got))
}

// A message above grpc's buffer-pooling threshold takes the pooled path; it must
// round-trip, and what is on the wire must be plain protobuf.
func TestCodecRoundTripsLargeMessageThroughPool(t *testing.T) {
	require := require.New(t)

	codec := vtprotoCodec{}
	payload := make([]byte, 64*1024)
	for i := range payload {
		payload[i] = byte(i)
	}
	msg := &monsterapb.UpdateRequest{Payload: payload, ApplicationName: "app", ShardId: "s", Hops: 1}
	require.Greater(msg.SizeVT(), 1024) // above mem.IsBelowBufferPoolingThreshold

	data, err := codec.Marshal(msg)
	require.NoError(err)

	wire := data.Materialize()
	expected, err := proto.Marshal(msg)
	require.NoError(err)
	require.Equal(expected, wire)

	got := &monsterapb.UpdateRequest{}
	require.NoError(codec.Unmarshal(data, got))
	data.Free()
	require.True(proto.Equal(msg, got))
	// The message must not alias the pooled buffer that was just released.
	for i := range got.Payload[:16] {
		require.Equal(byte(i), got.Payload[i])
	}
}

// A message split across several received buffers must decode the same as one
// contiguous buffer.
func TestCodecUnmarshalsFragmentedBuffers(t *testing.T) {
	require := require.New(t)

	msg := &monsterapb.ReadRequest{Payload: make([]byte, 5000), ApplicationName: "app", ShardId: "s"}
	wire, err := proto.Marshal(msg)
	require.NoError(err)

	var fragments mem.BufferSlice
	for len(wire) > 0 {
		n := min(len(wire), 700)
		fragments = append(fragments, mem.SliceBuffer(append([]byte(nil), wire[:n]...)))
		wire = wire[n:]
	}

	got := &monsterapb.ReadRequest{}
	require.NoError(vtprotoCodec{}.Unmarshal(fragments, got))
	require.True(proto.Equal(msg, got))
}

// Messages generated without vtprotobuf helpers — everything else the importing
// process serves or calls over gRPC, including health checks and reflection — must
// still go through.
func TestCodecFallsBackToProtoForMessagesWithoutVtprotoHelpers(t *testing.T) {
	require := require.New(t)

	msg := wrapperspb.String("no vtprotobuf helpers here")
	require.NotImplements((*vtprotoMessage)(nil), msg)

	codec := vtprotoCodec{}
	data, err := codec.Marshal(msg)
	require.NoError(err)
	defer data.Free()

	expected, err := proto.Marshal(msg)
	require.NoError(err)
	require.Equal(expected, data.Materialize())

	got := &wrapperspb.StringValue{}
	require.NoError(codec.Unmarshal(data, got))
	require.True(proto.Equal(msg, got))
}

func TestCodecRejectsNonProtoMessages(t *testing.T) {
	require := require.New(t)

	codec := vtprotoCodec{}

	_, err := codec.Marshal("not a proto message")
	require.ErrorContains(err, "want proto.Message")

	require.ErrorContains(codec.Unmarshal(nil, &struct{}{}), "want proto.Message")
}
