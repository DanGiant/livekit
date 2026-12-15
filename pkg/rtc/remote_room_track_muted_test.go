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

	"github.com/stretchr/testify/require"

	"github.com/livekit/protocol/livekit"
	"github.com/livekit/protocol/logger"

	"github.com/livekit/livekit-server/pkg/rtc/relaylink"
	"github.com/livekit/livekit-server/pkg/rtc/relaylink/fbs"
	"github.com/livekit/livekit-server/pkg/rtc/types"
	"github.com/livekit/livekit-server/pkg/rtc/types/typesfakes"
	"github.com/livekit/livekit-server/pkg/sfu/buffer"
)

// newTrackMutedTestRemoteRoom returns a RemoteRoom relaying the local participant's video track to ND_remote.
func newTrackMutedTestRemoteRoom(
	t *testing.T,
	video *keyFrameTrack,
) (*RemoteRoom, *fakeLinkRoomManager, *Room, *typesfakes.FakeLocalParticipant) {
	t.Helper()
	rm, local := newRemoteRoomForRelayLinkTest(t)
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
	t.Cleanup(rr.Close)
	return rr, mgr, rm, local
}

// trackMutedEnvelopes returns the TrackMuted envelopes sent so far, in order.
func trackMutedEnvelopes(t *testing.T, mgr *fakeLinkRoomManager) []relaylink.TrackMutedDTO {
	t.Helper()
	mgr.lock.Lock()
	defer mgr.lock.Unlock()
	var out []relaylink.TrackMutedDTO
	for _, env := range mgr.sent {
		if env.Body.Type != fbs.EnvelopeBodyTrackMuted {
			continue
		}
		dto, err := relaylink.DecodeTrackMuted(env)
		require.NoError(t, err)
		out = append(out, dto)
	}
	return out
}

// Muting a relayed track sends one TrackMuted to the peer and stops its layers on the link. Unmuting sends
// TrackMuted again, resumes every layer and asks the publisher for a keyframe of each.
func TestRemoteRoom_TrackMutedStopsAndResumesLayers(t *testing.T) {
	dt := newRelayDownTrackForLayerTest(t, "TR_sim")
	video := simulcastLayerTrack(dt)
	rr, mgr, rm, local := newTrackMutedTestRemoteRoom(t, video)

	rr.AddParticipant(local.ID())
	require.Eventually(t, func() bool {
		return mgr.count() == 2 && video.AddLinkRelayCallCount() == 1 && dt.MaxSpatialLayer() == buffer.DefaultMaxLayerSpatial
	}, 3*time.Second, 10*time.Millisecond)
	require.Empty(t, trackMutedEnvelopes(t, mgr))

	// mute: the peer is told, and the layers stop on the link
	video.IsMutedReturns(true)
	rr.OnTrackUpdated(video)
	require.Eventually(t, func() bool { return mgr.count() == 3 }, 3*time.Second, 10*time.Millisecond)
	require.Equal(t, fbs.EnvelopeBodyTrackMuted, mgr.at(2).Body.Type)
	require.Equal(t, []relaylink.TrackMutedDTO{{
		RoomID:   relaylink.RoomID(string(rm.Name())),
		TrackSID: "TR_sim",
		Muted:    true,
	}}, trackMutedEnvelopes(t, mgr))
	require.Equal(t, int32(-1), dt.MaxSpatialLayer())
	_, _, qualities := local.UpdateSubscribedQualityArgsForCall(local.UpdateSubscribedQualityCallCount() - 1)
	require.Equal(t, livekit.VideoQuality_OFF, qualities[0].Quality)

	// the same state again is not sent twice
	rr.OnTrackUpdated(video)
	require.Never(t, func() bool { return mgr.count() > 3 }, 200*time.Millisecond, 10*time.Millisecond)

	// unmute: the peer is told, every layer resumes and each layer is asked for a keyframe
	keyFramesBefore := len(video.layersRequested())
	video.IsMutedReturns(false)
	rr.OnTrackUpdated(video)
	require.Eventually(t, func() bool { return mgr.count() == 4 }, 3*time.Second, 10*time.Millisecond)
	require.False(t, trackMutedEnvelopes(t, mgr)[1].Muted)
	require.Equal(t, buffer.DefaultMaxLayerSpatial, dt.MaxSpatialLayer())
	require.ElementsMatch(t, []int32{0, 1, 2}, video.layersRequested()[keyFramesBefore:])
	_, _, qualities = local.UpdateSubscribedQualityArgsForCall(local.UpdateSubscribedQualityCallCount() - 1)
	require.Equal(t, livekit.VideoQuality_HIGH, qualities[0].Quality)
}

// A track that is muted before it is relayed is announced in TrackPublish and its layers stay off, with no
// separate TrackMuted.
func TestRemoteRoom_TrackMutedBeforeRelayStaysOff(t *testing.T) {
	dt := newRelayDownTrackForLayerTest(t, "TR_sim")
	video := simulcastLayerTrack(dt)
	video.IsMutedReturns(true)
	rr, mgr, _, local := newTrackMutedTestRemoteRoom(t, video)

	rr.AddParticipant(local.ID())
	require.Eventually(t, func() bool {
		return mgr.count() == 2 && video.AddLinkRelayCallCount() == 1
	}, 3*time.Second, 10*time.Millisecond)
	require.Eventually(t, func() bool {
		return local.UpdateSubscribedQualityCallCount() >= 1
	}, 3*time.Second, 10*time.Millisecond)

	require.Equal(t, int32(-1), dt.MaxSpatialLayer())
	require.Empty(t, trackMutedEnvelopes(t, mgr))
	require.Empty(t, video.layersRequested())
	_, _, qualities := local.UpdateSubscribedQualityArgsForCall(0)
	require.Equal(t, livekit.VideoQuality_OFF, qualities[0].Quality)
}

// A TrackMuted that fails to send does not change the layers, and is sent again on the next reconcile.
func TestRemoteRoom_TrackMutedRetriedAfterSendFailure(t *testing.T) {
	dt := newRelayDownTrackForLayerTest(t, "TR_sim")
	video := simulcastLayerTrack(dt)
	rr, mgr, _, local := newTrackMutedTestRemoteRoom(t, video)

	rr.AddParticipant(local.ID())
	require.Eventually(t, func() bool {
		return mgr.count() == 2 && video.AddLinkRelayCallCount() == 1
	}, 3*time.Second, 10*time.Millisecond)

	mgr.lock.Lock()
	mgr.failNext = 1
	mgr.lock.Unlock()

	video.IsMutedReturns(true)
	rr.OnTrackUpdated(video)
	require.Equal(t, 2, mgr.count())
	require.Equal(t, buffer.DefaultMaxLayerSpatial, dt.MaxSpatialLayer())

	// the reconcile tick sends it again
	require.Eventually(t, func() bool { return mgr.count() == 3 }, 5*time.Second, 10*time.Millisecond)
	require.Equal(t, int32(-1), dt.MaxSpatialLayer())
	require.True(t, trackMutedEnvelopes(t, mgr)[0].Muted)
}
