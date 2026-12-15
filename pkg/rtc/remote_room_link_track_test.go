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
	"sync/atomic"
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

	// a video track without a receiver has no channels yet, so it is not relayed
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

// keyFrameTrack is a video track that counts keyframe requests, as a MediaTrack does on the publisher.
type keyFrameTrack struct {
	*typesfakes.FakeMediaTrack
	keyFrameRequests atomic.Int32
}

func (k *keyFrameTrack) RequestKeyFrame() {
	k.keyFrameRequests.Add(1)
}

// A single-layer video track is relayed on the video media connection. The publisher is asked for a keyframe
// once the sender is bound, and a KeyFrameRequest from the peer reaches it for the channel of that track only.
func TestRemoteRoom_RelaysVideoAndAnswersKeyFrameRequest(t *testing.T) {
	rm, local := newRemoteRoomForRelayLinkTest(t)

	video := &keyFrameTrack{FakeMediaTrack: &typesfakes.FakeMediaTrack{}}
	video.IDReturns("TR_cam")
	video.KindReturns(livekit.TrackType_VIDEO)
	video.ToProtoReturns(&livekit.TrackInfo{Sid: "TR_cam", Name: "cam", Type: livekit.TrackType_VIDEO})
	video.RelayChannelsReturns([]relaylink.TrackChannelDTO{{
		ChannelID:   5,
		MediaConn:   1,
		SSRC:        777,
		Quality:     livekit.VideoQuality_HIGH,
		MimeType:    webrtc.MimeTypeVP8,
		PayloadType: 96,
		ClockRate:   90000,
	}})
	video.AddLinkRelayReturns(&RelayedTrack{params: RelayedTrackParams{MediaTrack: video}}, nil)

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

	dto, err := relaylink.DecodeTrackPublish(mgr.at(1))
	require.NoError(t, err)
	require.Len(t, dto.Channels, 1)
	require.Equal(t, uint32(1), dto.Channels[0].MediaConn)
	require.Equal(t, livekit.VideoQuality_HIGH, dto.Channels[0].Quality)

	// the sender is bound: the publisher is asked for a keyframe the peer may have missed
	require.Eventually(t, func() bool { return video.keyFrameRequests.Load() == 1 }, 3*time.Second, 10*time.Millisecond)

	// a KeyFrameRequest for the channel reaches the publisher, an unknown channel does not
	rr.RequestKeyFrame(5)
	require.Equal(t, int32(2), video.keyFrameRequests.Load())
	rr.RequestKeyFrame(99)
	require.Equal(t, int32(2), video.keyFrameRequests.Load())

	// once the relay is gone, its channel no longer reaches the publisher
	rr.RemoveParticipant(local.ID())
	require.Eventually(t, func() bool {
		return video.RemoveRelayCallCount() == 1
	}, 3*time.Second, 10*time.Millisecond)
	rr.RequestKeyFrame(5)
	require.Equal(t, int32(2), video.keyFrameRequests.Load())
}
