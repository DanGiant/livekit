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
	"github.com/livekit/livekit-server/pkg/rtc/relaylink/fbs"
	"github.com/livekit/livekit-server/pkg/rtc/types"
	"github.com/livekit/livekit-server/pkg/rtc/types/typesfakes"
)

// fakeLinkRoomManager sends envelopes like fakeRelayEnvelopeSender, and gives out media senders on a fake link
type fakeLinkRoomManager struct {
	*fakeRelayEnvelopeSender
	writer *fakeMediaWriter
}

func (f *fakeLinkRoomManager) NewRelayTrackSender(
	_ livekit.NodeID, roomID uint32, channel relaylink.TrackChannelDTO,
) (*relaylink.FbTrackSender, error) {
	return relaylink.NewFbTrackSender(relaylink.FbTrackSenderParams{
		Writer:    f.writer,
		ChannelID: channel.ChannelID,
		MediaConn: int(channel.MediaConn),
		RoomID:    roomID,
	})
}

// An ACTIVE relay announces each audio track once with TrackPublish, then relays it. Video is not relayed yet.
func TestRemoteRoom_RelaysAudioTrackOnceAfterJoin(t *testing.T) {
	rm, local := newRemoteRoomForRelayLinkTest(t)

	audio := &typesfakes.FakeMediaTrack{}
	audio.IDReturns("TR_mic")
	audio.KindReturns(livekit.TrackType_AUDIO)
	audio.ToProtoReturns(&livekit.TrackInfo{Sid: "TR_mic", Name: "mic", Type: livekit.TrackType_AUDIO})
	audio.RelayChannelsReturns([]relaylink.TrackChannelDTO{{
		ChannelID:   9,
		SSRC:        4321,
		MimeType:    webrtc.MimeTypeOpus,
		PayloadType: 111,
		ClockRate:   48000,
		Channels:    2,
	}})
	audio.AddLinkRelayReturns(&RelayedTrack{params: RelayedTrackParams{MediaTrack: audio}}, nil)

	video := &typesfakes.FakeMediaTrack{}
	video.IDReturns("TR_cam")
	video.KindReturns(livekit.TrackType_VIDEO)

	local.GetPublishedTracksReturns([]types.MediaTrack{audio, video})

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
		return mgr.count() == 2 && audio.AddLinkRelayCallCount() == 1
	}, 3*time.Second, 10*time.Millisecond)

	// ParticipantJoin, then TrackPublish for the audio track
	require.Equal(t, fbs.EnvelopeBodyParticipantJoin, mgr.at(0).Body.Type)
	publish := mgr.at(1)
	require.Equal(t, fbs.EnvelopeBodyTrackPublish, publish.Body.Type)
	dto, err := relaylink.DecodeTrackPublish(publish)
	require.NoError(t, err)
	require.Equal(t, livekit.ParticipantID(local.ID()), dto.ParticipantSID)
	require.Equal(t, livekit.TrackID("TR_mic"), livekit.TrackID(dto.Track.Sid))
	require.Len(t, dto.Channels, 1)
	require.Equal(t, uint32(9), dto.Channels[0].ChannelID)
	require.Equal(t, uint32(4321), dto.Channels[0].SSRC)

	// video is not relayed yet
	require.Equal(t, 0, video.AddLinkRelayCallCount())

	// further reconcile ticks and publish events do not relay the track again
	rr.OnTrackPublished(local.ID())
	require.Never(t, func() bool { return audio.AddLinkRelayCallCount() > 1 }, 300*time.Millisecond, 10*time.Millisecond)
	require.Equal(t, 2, mgr.count())

	// leaving stops the relay of the track, then the ParticipantLeave goes out
	rr.RemoveParticipant(local.ID())
	require.Eventually(t, func() bool {
		return audio.RemoveRelayCallCount() == 1 && mgr.count() == 3
	}, 3*time.Second, 10*time.Millisecond)
	require.Equal(t, fbs.EnvelopeBodyParticipantLeave, mgr.at(2).Body.Type)
}
