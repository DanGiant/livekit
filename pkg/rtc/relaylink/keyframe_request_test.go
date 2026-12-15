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

	"github.com/livekit/livekit-server/pkg/rtc/relaylink/fbs"
)

func TestKeyFrameRequest_RoundTrip(t *testing.T) {
	env := EncodeKeyFrameRequest(7, 42, KeyFrameRequestDTO{ChannelID: 9})
	require.Equal(t, fbs.EnvelopeBodyKeyFrameRequest, env.Body.Type)
	require.Equal(t, uint32(42), env.RoomId)

	dto, err := DecodeKeyFrameRequest(roundTripEnvelope(t, env))
	require.NoError(t, err)
	require.Equal(t, uint32(9), dto.ChannelID)
}

func TestKeyFrameRequest_WrongBodyType(t *testing.T) {
	env := EncodeParticipantLeave(1, ParticipantLeaveDTO{RoomID: 1, ParticipantSID: "PA_x"})
	_, err := DecodeKeyFrameRequest(env)
	require.ErrorIs(t, err, ErrBadEnvelope)
}
