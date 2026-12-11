// Copyright 2025 LiveKit, Inc.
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

package relaylink

import (
	"bytes"
	"encoding/binary"
	"errors"
	"io"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/livekit/livekit-server/pkg/rtc/relaylink/fbs"
)

func TestWriteReadEnvelope_Heartbeat(t *testing.T) {
	in := &fbs.RelayEnvelopeT{
		Seq:    42,
		RoomId: 0,
		Body: &fbs.EnvelopeBodyT{
			Type: fbs.EnvelopeBodyHeartbeat,
			Value: &fbs.HeartbeatT{
				SentAtUs: 1_700_000_000_000_123,
			},
		},
	}

	var buf bytes.Buffer
	require.NoError(t, WriteEnvelope(&buf, in))

	out, err := ReadEnvelope(&buf)
	require.NoError(t, err)
	require.Equal(t, in.Seq, out.Seq)
	require.Equal(t, in.RoomId, out.RoomId)
	require.Equal(t, fbs.EnvelopeBodyHeartbeat, out.Body.Type)

	hb, ok := out.Body.Value.(*fbs.HeartbeatT)
	require.True(t, ok)
	require.Equal(t, uint64(1_700_000_000_000_123), hb.SentAtUs)
}

func TestWriteReadEnvelope_LinkHello(t *testing.T) {
	in := &fbs.RelayEnvelopeT{
		Seq:    7,
		RoomId: 0,
		Body: &fbs.EnvelopeBodyT{
			Type: fbs.EnvelopeBodyLinkHello,
			Value: &fbs.LinkHelloT{
				NodeId:       "ND_alpha",
				Version:      1,
				AuthToken:    "tok-xyz",
				Epoch:        99,
				MediaConnIds: []uint32{1, 2, 3},
			},
		},
	}

	var buf bytes.Buffer
	require.NoError(t, WriteEnvelope(&buf, in))

	out, err := ReadEnvelope(&buf)
	require.NoError(t, err)
	require.Equal(t, in.Seq, out.Seq)
	require.Equal(t, fbs.EnvelopeBodyLinkHello, out.Body.Type)

	hello, ok := out.Body.Value.(*fbs.LinkHelloT)
	require.True(t, ok)
	require.Equal(t, "ND_alpha", hello.NodeId)
	require.Equal(t, uint32(1), hello.Version)
	require.Equal(t, "tok-xyz", hello.AuthToken)
	require.Equal(t, uint64(99), hello.Epoch)
	require.Equal(t, []uint32{1, 2, 3}, hello.MediaConnIds)
}

func TestWriteReadEnvelope_SequentialFrames(t *testing.T) {
	frames := []*fbs.RelayEnvelopeT{
		{
			Seq: 1,
			Body: &fbs.EnvelopeBodyT{
				Type:  fbs.EnvelopeBodyHeartbeat,
				Value: &fbs.HeartbeatT{SentAtUs: 11},
			},
		},
		{
			Seq: 2,
			Body: &fbs.EnvelopeBodyT{
				Type: fbs.EnvelopeBodyLinkHello,
				Value: &fbs.LinkHelloT{
					NodeId:  "ND_b",
					Version: 2,
					Epoch:   3,
				},
			},
		},
	}

	var buf bytes.Buffer
	for _, env := range frames {
		require.NoError(t, WriteEnvelope(&buf, env))
	}

	got1, err := ReadEnvelope(&buf)
	require.NoError(t, err)
	require.Equal(t, uint64(1), got1.Seq)
	require.Equal(t, fbs.EnvelopeBodyHeartbeat, got1.Body.Type)

	got2, err := ReadEnvelope(&buf)
	require.NoError(t, err)
	require.Equal(t, uint64(2), got2.Seq)
	require.Equal(t, fbs.EnvelopeBodyLinkHello, got2.Body.Type)

	_, err = ReadEnvelope(&buf)
	require.ErrorIs(t, err, io.EOF)
}

func TestReadEnvelope_RejectsTooLargeLength(t *testing.T) {
	var buf bytes.Buffer
	var hdr [4]byte
	binary.LittleEndian.PutUint32(hdr[:], MaxEnvelopeSize+1)
	_, _ = buf.Write(hdr[:])

	_, err := ReadEnvelope(&buf)
	require.ErrorIs(t, err, ErrEnvelopeTooLarge)
}

func TestReadEnvelope_RejectsEmptyLength(t *testing.T) {
	var buf bytes.Buffer
	var hdr [4]byte
	binary.LittleEndian.PutUint32(hdr[:], 0)
	_, _ = buf.Write(hdr[:])

	_, err := ReadEnvelope(&buf)
	require.ErrorIs(t, err, ErrEnvelopeEmpty)
}

func TestWriteEnvelope_Nil(t *testing.T) {
	err := WriteEnvelope(io.Discard, nil)
	require.True(t, errors.Is(err, ErrNilEnvelope))
}

func TestEncodeDecodeEnvelope_RoundTrip(t *testing.T) {
	in := &fbs.RelayEnvelopeT{
		Seq:    9,
		RoomId: 5,
		Body: &fbs.EnvelopeBodyT{
			Type:  fbs.EnvelopeBodyHeartbeat,
			Value: &fbs.HeartbeatT{SentAtUs: 55},
		},
	}
	payload, err := EncodeEnvelope(in)
	require.NoError(t, err)
	require.NotEmpty(t, payload)
	require.LessOrEqual(t, len(payload), MaxEnvelopeSize)

	out, err := DecodeEnvelope(payload)
	require.NoError(t, err)
	require.Equal(t, in.Seq, out.Seq)
	require.Equal(t, in.RoomId, out.RoomId)
	hb := out.Body.Value.(*fbs.HeartbeatT)
	require.Equal(t, uint64(55), hb.SentAtUs)
}
