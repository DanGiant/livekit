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
	"time"

	"github.com/pion/webrtc/v4"
	"github.com/stretchr/testify/require"

	"github.com/livekit/protocol/livekit"
	"github.com/livekit/protocol/logger"

	"github.com/livekit/livekit-server/pkg/rtc/relaylink"
	"github.com/livekit/livekit-server/pkg/rtc/types"
	"github.com/livekit/livekit-server/pkg/rtc/types/typesfakes"
	"github.com/livekit/livekit-server/pkg/sfu"
	"github.com/livekit/livekit-server/pkg/sfu/buffer"
	"github.com/livekit/livekit-server/pkg/sfu/mime"
)

// relayDownTrackReceiver only provides the identity a RelayDownTrack reads from its receiver.
type relayDownTrackReceiver struct {
	sfu.TrackReceiver
	id livekit.TrackID
}

func (r *relayDownTrackReceiver) TrackID() livekit.TrackID { return r.id }

func newRelayDownTrackForLayerTest(t *testing.T, id livekit.TrackID) *sfu.RelayDownTrack {
	t.Helper()
	dt, err := sfu.NewRelayDownTrack(sfu.RelayDownTrackParams{
		Codecs: []webrtc.RTPCodecParameters{{
			RTPCodecCapability: webrtc.RTPCodecCapability{MimeType: webrtc.MimeTypeVP8, ClockRate: 90000},
			PayloadType:        96,
		}},
		Source:            livekit.TrackSource_CAMERA,
		Receiver:          &relayDownTrackReceiver{id: id},
		RelayDestNodeID:   "ND_remote",
		StreamID:          "ST_cam",
		PlayoutDelayLimit: &livekit.PlayoutDelay{Enabled: false},
		Logger:            logger.GetLogger(),
		IsSimulcast:       true,
	})
	require.NoError(t, err)
	require.Equal(t, mime.MimeTypeVP8, dt.Mime())
	return dt
}

// simulcastLayerTrack returns a simulcast video track with LOW, MEDIUM and HIGH layers, relayed through dt.
func simulcastLayerTrack(dt *sfu.RelayDownTrack) *keyFrameTrack {
	video := &keyFrameTrack{FakeMediaTrack: &typesfakes.FakeMediaTrack{}}
	video.IDReturns("TR_sim")
	video.KindReturns(livekit.TrackType_VIDEO)
	video.IsSimulcastReturns(true)
	video.ToProtoReturns(&livekit.TrackInfo{
		Sid:       "TR_sim",
		Name:      "cam",
		Type:      livekit.TrackType_VIDEO,
		Simulcast: true,
		Layers: []*livekit.VideoLayer{
			{Quality: livekit.VideoQuality_LOW},
			{Quality: livekit.VideoQuality_MEDIUM},
			{Quality: livekit.VideoQuality_HIGH},
		},
	})
	video.RelayChannelsReturns([]relaylink.TrackChannelDTO{
		{ChannelID: 10, MediaConn: 1, SSRC: 1001, Quality: livekit.VideoQuality_LOW, MimeType: webrtc.MimeTypeVP8, PayloadType: 96, ClockRate: 90000},
		{ChannelID: 11, MediaConn: 1, SSRC: 1002, Quality: livekit.VideoQuality_MEDIUM, MimeType: webrtc.MimeTypeVP8, PayloadType: 96, ClockRate: 90000},
		{ChannelID: 12, MediaConn: 1, SSRC: 1003, Quality: livekit.VideoQuality_HIGH, MimeType: webrtc.MimeTypeVP8, PayloadType: 96, ClockRate: 90000},
	})
	video.AddLinkRelayReturns(&RelayedTrack{params: RelayedTrackParams{MediaTrack: video, DownTrack: dt}}, nil)
	return video
}

// The peer's wanted qualities gate the layers sent over the link, and are reported to the publisher's dynacast.
func TestRemoteRoom_LayerSubscriptionGatesRelayedLayers(t *testing.T) {
	rm, local := newRemoteRoomForRelayLinkTest(t)

	dt := newRelayDownTrackForLayerTest(t, "TR_sim")
	video := simulcastLayerTrack(dt)
	local.GetPublishedTracksReturns([]types.MediaTrack{video})

	mgr := &fakeLinkRoomManager{
		fakeRelayEnvelopeSender: &fakeRelayEnvelopeSender{},
		writer:                  &fakeMediaWriter{ready: true},
	}
	rr := NewRemoteRoom(RemoteRoomParams{
		Logger:       logger.GetLogger(),
		RoomManager:  mgr,
		Room:         rm,
		RemoteNodeID: "ND_remote",
	})
	defer rr.Close()

	rr.AddParticipant(local.ID())
	require.Eventually(t, func() bool {
		return mgr.count() == 2 && video.AddLinkRelayCallCount() == 1
	}, 3*time.Second, 10*time.Millisecond)

	// nothing is held back until the peer says what it wants
	require.Equal(t, buffer.DefaultMaxLayerSpatial, dt.MaxSpatialLayer())

	// the peer wants LOW only: layers above it stop, and the publisher is told the peer's demand
	rr.UpdateLayerSubscription("TR_sim", []livekit.VideoQuality{livekit.VideoQuality_LOW})
	require.Equal(t, int32(0), dt.MaxSpatialLayer())
	require.Equal(t, 1, local.UpdateSubscribedQualityCallCount())
	nodeID, trackID, qualities := local.UpdateSubscribedQualityArgsForCall(0)
	require.Equal(t, livekit.NodeID("ND_remote"), nodeID)
	require.Equal(t, livekit.TrackID("TR_sim"), trackID)
	require.Equal(t, []types.SubscribedCodecQuality{{CodecMime: mime.MimeTypeVP8, Quality: livekit.VideoQuality_LOW}}, qualities)

	// the peer wants LOW, MEDIUM and HIGH: the layers that start flowing again get a keyframe request
	before := len(video.layersRequested())
	rr.UpdateLayerSubscription("TR_sim", []livekit.VideoQuality{
		livekit.VideoQuality_LOW, livekit.VideoQuality_MEDIUM, livekit.VideoQuality_HIGH,
	})
	require.Equal(t, int32(2), dt.MaxSpatialLayer())
	require.Equal(t, []int32{1, 2}, video.layersRequested()[before:])
	require.Equal(t, 2, local.UpdateSubscribedQualityCallCount())

	// the peer no longer wants anything: nothing is sent, the peer's demand is dropped from the publisher
	rr.UpdateLayerSubscription("TR_sim", nil)
	require.Equal(t, int32(-1), dt.MaxSpatialLayer())
	_, _, qualities = local.UpdateSubscribedQualityArgsForCall(2)
	require.Equal(t, livekit.VideoQuality_OFF, qualities[0].Quality)

	// the relay ends: the peer's demand is dropped from the publisher's dynacast
	rr.RemoveParticipant(local.ID())
	require.Eventually(t, func() bool {
		return video.RemoveRelayCallCount() == 1 && local.UpdateSubscribedQualityCallCount() == 4
	}, 3*time.Second, 10*time.Millisecond)
	_, _, qualities = local.UpdateSubscribedQualityArgsForCall(3)
	require.Equal(t, livekit.VideoQuality_OFF, qualities[0].Quality)
}

// A demand that arrives before the track is relayed applies once it is relayed.
func TestRemoteRoom_LayerSubscriptionBeforeRelayApplies(t *testing.T) {
	rm, local := newRemoteRoomForRelayLinkTest(t)

	dt := newRelayDownTrackForLayerTest(t, "TR_sim")
	video := simulcastLayerTrack(dt)
	local.GetPublishedTracksReturns([]types.MediaTrack{video})

	mgr := &fakeLinkRoomManager{
		fakeRelayEnvelopeSender: &fakeRelayEnvelopeSender{},
		writer:                  &fakeMediaWriter{ready: true},
	}
	rr := NewRemoteRoom(RemoteRoomParams{
		Logger:       logger.GetLogger(),
		RoomManager:  mgr,
		Room:         rm,
		RemoteNodeID: "ND_remote",
	})
	defer rr.Close()

	rr.UpdateLayerSubscription("TR_sim", []livekit.VideoQuality{livekit.VideoQuality_MEDIUM})
	require.Equal(t, 0, video.AddLinkRelayCallCount())

	rr.AddParticipant(local.ID())
	require.Eventually(t, func() bool {
		return mgr.count() == 2 && video.AddLinkRelayCallCount() == 1
	}, 3*time.Second, 10*time.Millisecond)
	require.Eventually(t, func() bool {
		return dt.MaxSpatialLayer() == 1 && local.UpdateSubscribedQualityCallCount() == 1
	}, 3*time.Second, 10*time.Millisecond)
}
