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

package rtc

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/livekit/protocol/livekit"

	"github.com/livekit/livekit-server/pkg/rtc/types"
	"github.com/livekit/livekit-server/pkg/rtc/types/typesfakes"
	"github.com/livekit/livekit-server/pkg/sfu/mime"
)

func TestRelayLayerQualities(t *testing.T) {
	require.Empty(t, relayLayerQualities(livekit.VideoQuality_OFF))
	require.Equal(t, []livekit.VideoQuality{livekit.VideoQuality_LOW}, relayLayerQualities(livekit.VideoQuality_LOW))
	require.Equal(t, []livekit.VideoQuality{
		livekit.VideoQuality_LOW, livekit.VideoQuality_MEDIUM,
	}, relayLayerQualities(livekit.VideoQuality_MEDIUM))
	require.Equal(t, []livekit.VideoQuality{
		livekit.VideoQuality_LOW, livekit.VideoQuality_MEDIUM, livekit.VideoQuality_HIGH,
	}, relayLayerQualities(livekit.VideoQuality_HIGH))
}

func TestMaxQualityOf(t *testing.T) {
	require.Equal(t, livekit.VideoQuality_OFF, maxQualityOf(nil))
	require.Equal(t, livekit.VideoQuality_OFF, maxQualityOf([]livekit.VideoQuality{livekit.VideoQuality_OFF}))
	require.Equal(t, livekit.VideoQuality_MEDIUM, maxQualityOf([]livekit.VideoQuality{
		livekit.VideoQuality_LOW, livekit.VideoQuality_OFF, livekit.VideoQuality_MEDIUM,
	}))
	require.Equal(t, livekit.VideoQuality_HIGH, maxQualityOf([]livekit.VideoQuality{
		livekit.VideoQuality_HIGH, livekit.VideoQuality_LOW,
	}))
}

func TestRelayedMaxLayer(t *testing.T) {
	simulcast := &typesfakes.FakeMediaTrack{}
	simulcast.IsSimulcastReturns(true)
	simulcast.ToProtoReturns(&livekit.TrackInfo{
		Type:      livekit.TrackType_VIDEO,
		Simulcast: true,
		Layers: []*livekit.VideoLayer{
			{Quality: livekit.VideoQuality_LOW},
			{Quality: livekit.VideoQuality_MEDIUM},
			{Quality: livekit.VideoQuality_HIGH},
		},
	})
	require.Equal(t, int32(-1), relayedMaxLayer(simulcast, livekit.VideoQuality_OFF))
	require.Equal(t, int32(0), relayedMaxLayer(simulcast, livekit.VideoQuality_LOW))
	require.Equal(t, int32(1), relayedMaxLayer(simulcast, livekit.VideoQuality_MEDIUM))
	require.Equal(t, int32(2), relayedMaxLayer(simulcast, livekit.VideoQuality_HIGH))

	single := &typesfakes.FakeMediaTrack{}
	single.IsSimulcastReturns(false)
	require.Equal(t, int32(-1), relayedMaxLayer(single, livekit.VideoQuality_OFF))
	require.Equal(t, int32(0), relayedMaxLayer(single, livekit.VideoQuality_HIGH))
}

// A RelayIn reports the qualities its local subscribers want to the origin, including when none is wanted.
func TestParticipantRelayLayerSubscription_ReportsWantedQualities(t *testing.T) {
	type call struct {
		trackID   livekit.TrackID
		qualities []livekit.VideoQuality
	}
	var calls []call
	p := &ParticipantImpl{params: ParticipantParams{
		RelayLayerSubscription: func(trackID livekit.TrackID, qualities []livekit.VideoQuality) {
			calls = append(calls, call{trackID: trackID, qualities: qualities})
		},
	}}

	p.relayLayerSubscription("TR_sim", []types.SubscribedCodecQuality{
		{CodecMime: mime.MimeTypeVP8, Quality: livekit.VideoQuality_MEDIUM},
	})
	p.relayLayerSubscription("TR_sim", []types.SubscribedCodecQuality{
		{CodecMime: mime.MimeTypeVP8, Quality: livekit.VideoQuality_OFF},
	})

	require.Equal(t, []call{
		{trackID: "TR_sim", qualities: []livekit.VideoQuality{livekit.VideoQuality_LOW, livekit.VideoQuality_MEDIUM}},
		{trackID: "TR_sim", qualities: nil},
	}, calls)
}

// Without a callback there is nothing to report to, and nothing panics.
func TestParticipantRelayLayerSubscription_NoCallback(t *testing.T) {
	p := &ParticipantImpl{}
	require.NotPanics(t, func() {
		p.relayLayerSubscription("TR_sim", []types.SubscribedCodecQuality{
			{CodecMime: mime.MimeTypeVP8, Quality: livekit.VideoQuality_HIGH},
		})
	})
}
