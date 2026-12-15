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
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/livekit/protocol/livekit"

	"github.com/livekit/livekit-server/pkg/rtc/relaylink/fbs"
)

func TestDataPacketRelay_RoundTrip(t *testing.T) {
	in := DataPacketRelayDTO{
		RoomID:                42,
		Kind:                  livekit.DataPacket_RELIABLE,
		SenderIdentity:        "alice",
		SenderSID:             "PA_alice",
		DestinationIdentities: []string{"bob", "carol"},
		DestinationSIDs:       []string{"PA_bob"},
		Nonce:                 []byte{1, 2, 3, 4},
		PacketValueType:       DataPacketValueChat,
		DataPacketProto:       []byte("proto-bytes"),
	}
	env := EncodeDataPacketRelay(5, in)
	require.Equal(t, fbs.EnvelopeBodyDataPacketRelay, env.Body.Type)
	require.Equal(t, uint32(42), env.RoomId)

	out, err := DecodeDataPacketRelay(roundTripEnvelope(t, env))
	require.NoError(t, err)
	require.Equal(t, in, out)
}

func TestDataPacketRelay_LossyKindAndEmptyFields(t *testing.T) {
	in := DataPacketRelayDTO{
		RoomID:          7,
		Kind:            livekit.DataPacket_LOSSY,
		PacketValueType: DataPacketValueUser,
		DataPacketProto: []byte{0x0a},
	}
	out, err := DecodeDataPacketRelay(roundTripEnvelope(t, EncodeDataPacketRelay(1, in)))
	require.NoError(t, err)
	require.Equal(t, livekit.DataPacket_LOSSY, out.Kind)
	require.Equal(t, DataPacketValueUser, out.PacketValueType)
	require.Empty(t, out.SenderIdentity)
	require.Empty(t, out.DestinationIdentities)
	require.Empty(t, out.Nonce)
}

func TestDataPacketRelay_WrongBodyType(t *testing.T) {
	env := EncodeKeyFrameRequest(1, 1, KeyFrameRequestDTO{ChannelID: 2})
	_, err := DecodeDataPacketRelay(env)
	require.ErrorIs(t, err, ErrBadEnvelope)
}
