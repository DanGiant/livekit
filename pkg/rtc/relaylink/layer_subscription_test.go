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

func TestLayerSubscription_RoundTrip(t *testing.T) {
	env := EncodeLayerSubscription(3, 42, LayerSubscriptionDTO{
		TrackSID:  "TR_cam",
		Qualities: []livekit.VideoQuality{livekit.VideoQuality_LOW, livekit.VideoQuality_MEDIUM},
	})
	require.Equal(t, fbs.EnvelopeBodyLayerSubscription, env.Body.Type)
	require.Equal(t, uint32(42), env.RoomId)

	dto, err := DecodeLayerSubscription(roundTripEnvelope(t, env))
	require.NoError(t, err)
	require.Equal(t, "TR_cam", dto.TrackSID)
	require.Equal(t, []livekit.VideoQuality{livekit.VideoQuality_LOW, livekit.VideoQuality_MEDIUM}, dto.Qualities)
}

func TestLayerSubscription_EmptyQualities(t *testing.T) {
	// nothing wanted: the origin must be able to tell this apart from a wrong message
	env := EncodeLayerSubscription(1, 1, LayerSubscriptionDTO{TrackSID: "TR_cam"})
	dto, err := DecodeLayerSubscription(roundTripEnvelope(t, env))
	require.NoError(t, err)
	require.Equal(t, "TR_cam", dto.TrackSID)
	require.Empty(t, dto.Qualities)
}

func TestLayerSubscription_WrongBodyType(t *testing.T) {
	env := EncodeKeyFrameRequest(1, 1, KeyFrameRequestDTO{ChannelID: 2})
	_, err := DecodeLayerSubscription(env)
	require.ErrorIs(t, err, ErrBadEnvelope)
}
