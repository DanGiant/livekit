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

func TestConnectionQualityUpdate_RoundTrip(t *testing.T) {
	in := ConnectionQualityUpdateDTO{
		RoomID: 9,
		Updates: []*livekit.ConnectionQualityInfo{
			{ParticipantSid: "PA_alice", Quality: livekit.ConnectionQuality_POOR, Score: 1.5},
			{ParticipantSid: "PA_bob", Quality: livekit.ConnectionQuality_LOST, Score: 0},
		},
	}
	env := EncodeConnectionQualityUpdate(4, in)
	require.Equal(t, fbs.EnvelopeBodyConnectionQualityUpdate, env.Body.Type)
	require.Equal(t, uint32(9), env.RoomId)

	out, err := DecodeConnectionQualityUpdate(roundTripEnvelope(t, env))
	require.NoError(t, err)
	require.Equal(t, in.RoomID, out.RoomID)
	require.Len(t, out.Updates, 2)
	require.Equal(t, "PA_alice", out.Updates[0].ParticipantSid)
	require.Equal(t, livekit.ConnectionQuality_POOR, out.Updates[0].Quality)
	require.InDelta(t, 1.5, out.Updates[0].Score, 0.0001)
	require.Equal(t, "PA_bob", out.Updates[1].ParticipantSid)
	require.Equal(t, livekit.ConnectionQuality_LOST, out.Updates[1].Quality)
}

func TestConnectionQualityUpdate_DropsEmptyEntries(t *testing.T) {
	env := EncodeConnectionQualityUpdate(1, ConnectionQualityUpdateDTO{
		RoomID: 1,
		Updates: []*livekit.ConnectionQualityInfo{
			nil,
			{ParticipantSid: "", Quality: livekit.ConnectionQuality_GOOD},
			{ParticipantSid: "PA_x", Quality: livekit.ConnectionQuality_EXCELLENT, Score: 4.5},
		},
	})
	out, err := DecodeConnectionQualityUpdate(roundTripEnvelope(t, env))
	require.NoError(t, err)
	require.Len(t, out.Updates, 1)
	require.Equal(t, "PA_x", out.Updates[0].ParticipantSid)
	require.Equal(t, livekit.ConnectionQuality_EXCELLENT, out.Updates[0].Quality)
}

func TestConnectionQualityUpdate_WrongBodyType(t *testing.T) {
	env := EncodeTrackMuted(1, TrackMutedDTO{RoomID: 1, TrackSID: "TR_x", Muted: true})
	_, err := DecodeConnectionQualityUpdate(roundTripEnvelope(t, env))
	require.ErrorIs(t, err, ErrBadEnvelope)
}
