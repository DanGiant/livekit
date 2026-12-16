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

package service

import (
	"testing"
	"time"

	"github.com/pion/rtp"
	"github.com/pion/webrtc/v4"
	"github.com/stretchr/testify/require"

	"github.com/livekit/protocol/livekit"

	"github.com/livekit/livekit-server/pkg/rtc/relaylink"
	"github.com/livekit/livekit-server/pkg/rtc/relaylink/fbs"
	"github.com/livekit/livekit-server/pkg/rtc/types"
)

// TestRelayLinkSameNameRoomSuite is the end-to-end checklist for same-name room cascading over TCP FlatBuffer:
// mutual visibility, mutual tracks, chat, DataStream, mute, RoomUpdate, disconnect/reconnect with epoch bump,
// and room close. Each case uses the shared A/B harness; cases are independent so one failure does not poison
// the others.
func TestRelayLinkSameNameRoomSuite(t *testing.T) {
	t.Run("see_each_other", suiteSeeEachOther)
	t.Run("mutual_tracks", suiteMutualTracks)
	t.Run("chat", suiteChat)
	t.Run("datastream", suiteDataStream)
	t.Run("mute", suiteMute)
	t.Run("room_update", suiteRoomUpdate)
	t.Run("reconnect_epoch", suiteReconnectEpoch)
	t.Run("room_close", suiteRoomClose)
}

func suiteSeeEachOther(t *testing.T) {
	a := newRelayTestNode(t, "alice")
	b := newRelayTestNode(t, "bob")
	connectRelayTestNodes(t, a, b)

	relayOnB := b.room.GetParticipantByID(a.local.ID())
	relayOnA := a.room.GetParticipantByID(b.local.ID())
	require.NotNil(t, relayOnB)
	require.NotNil(t, relayOnA)
	require.True(t, relayOnB.IsRemoteRelay())
	require.True(t, relayOnA.IsRemoteRelay())
	require.Equal(t, a.local.Identity(), relayOnB.Identity())
	require.Equal(t, b.local.Identity(), relayOnA.Identity())
	require.Equal(t, 2, a.room.GetParticipantCount())
	require.Equal(t, 2, b.room.GetParticipantCount())
	require.Len(t, a.room.GetLocalParticipants(), 1)
	require.Len(t, b.room.GetLocalParticipants(), 1)
	require.Greater(t, a.seen.count(fbs.EnvelopeBodyRoomSnapshot), 0)
	require.Greater(t, b.seen.count(fbs.EnvelopeBodyRoomSnapshot), 0)
}

// Both nodes publish an audio track. Each peer's RelayIn carries the remote track, RTP reaches the peer, and the
// local participant may resolve that track for subscription.
func suiteMutualTracks(t *testing.T) {
	a := newRelayTestNode(t, "alice")
	b := newRelayTestNode(t, "bob")
	connectRelayTestNodes(t, a, b)

	roomID := relaylink.RoomID(string(relayIntegrationRoomName))
	aliceTrack := publishAudioTrack(t, a, b, roomID, "TR_alice_mic", 4321)
	bobTrack := publishAudioTrack(t, b, a, roomID, "TR_bob_mic", 4322)

	require.Eventually(t, func() bool {
		relayOnB := b.room.GetParticipantByID(a.local.ID())
		relayOnA := a.room.GetParticipantByID(b.local.ID())
		return relayOnB != nil && len(relayOnB.GetPublishedTracks()) == 1 &&
			relayOnA != nil && len(relayOnA.GetPublishedTracks()) == 1
	}, 10*time.Second, 20*time.Millisecond)

	require.Equal(t, livekit.TrackID("TR_alice_mic"), b.room.GetParticipantByID(a.local.ID()).GetPublishedTracks()[0].ID())
	require.Equal(t, livekit.TrackID("TR_bob_mic"), a.room.GetParticipantByID(b.local.ID()).GetPublishedTracks()[0].ID())

	writeAudioPackets(t, aliceTrack.sender, 4321, 3)
	writeAudioPackets(t, bobTrack.sender, 4322, 3)

	require.Eventually(t, func() bool {
		stats := trackStatsOf(b.room.GetParticipantByID(a.local.ID()).GetPublishedTracks()[0])
		return stats != nil && stats.Packets >= 3
	}, 10*time.Second, 20*time.Millisecond)
	require.Eventually(t, func() bool {
		stats := trackStatsOf(a.room.GetParticipantByID(b.local.ID()).GetPublishedTracks()[0])
		return stats != nil && stats.Packets >= 3
	}, 10*time.Second, 20*time.Millisecond)

	// bob may subscribe to alice's relayed track; alice may subscribe to bob's
	resB := b.room.ResolveMediaTrackForSubscriber(b.local, "TR_alice_mic")
	require.NotNil(t, resB.Track)
	require.True(t, resB.HasPermission)
	require.Equal(t, a.local.Identity(), resB.PublisherIdentity)

	resA := a.room.ResolveMediaTrackForSubscriber(a.local, "TR_bob_mic")
	require.NotNil(t, resA.Track)
	require.True(t, resA.HasPermission)
	require.Equal(t, b.local.Identity(), resA.PublisherIdentity)
}

func suiteChat(t *testing.T) {
	a := newRelayTestNode(t, "alice")
	b := newRelayTestNode(t, "bob")
	connectRelayTestNodes(t, a, b)

	sendFromLocal(t, a.local, chatPacket("alice", "suite hello"))
	require.Eventually(t, func() bool { return len(deliveredTo(t, b.local)) == 1 }, 10*time.Second, 20*time.Millisecond)
	require.Equal(t, "suite hello", deliveredTo(t, b.local)[0].GetChatMessage().GetMessage())

	sendFromLocal(t, b.local, chatPacket("bob", "suite reply"))
	require.Eventually(t, func() bool { return len(deliveredTo(t, a.local)) == 1 }, 10*time.Second, 20*time.Millisecond)
	require.Equal(t, "suite reply", deliveredTo(t, a.local)[0].GetChatMessage().GetMessage())
}

func suiteDataStream(t *testing.T) {
	a := newRelayTestNode(t, "alice")
	b := newRelayTestNode(t, "bob")
	connectRelayTestNodes(t, a, b)

	for _, dp := range textStreamPackets("alice", "suite-stream", "suite stream body", "bob") {
		sendFromLocal(t, a.local, dp)
	}
	require.Eventually(t, func() bool {
		return len(deliveredTo(t, b.local)) == 3
	}, 10*time.Second, 20*time.Millisecond)
	got := deliveredTo(t, b.local)
	require.NotNil(t, got[0].GetStreamHeader())
	require.Equal(t, "suite-stream", got[0].GetStreamHeader().GetStreamId())
	require.Equal(t, []byte("suite stream body"), got[1].GetStreamChunk().GetContent())
	require.NotNil(t, got[2].GetStreamTrailer())
}

func suiteMute(t *testing.T) {
	a := newRelayTestNode(t, "alice")
	b := newRelayTestNode(t, "bob")
	connectRelayTestNodes(t, a, b)

	roomID := relaylink.RoomID(string(relayIntegrationRoomName))
	pub := publishAudioTrack(t, a, b, roomID, "TR_mute", 4400)
	_ = pub

	var relayed types.MediaTrack
	require.Eventually(t, func() bool {
		relayIn := b.room.GetParticipantByID(a.local.ID())
		if relayIn == nil || len(relayIn.GetPublishedTracks()) != 1 {
			return false
		}
		relayed = relayIn.GetPublishedTracks()[0]
		return true
	}, 10*time.Second, 20*time.Millisecond)
	require.False(t, relayed.IsMuted())

	require.NoError(t, a.rm.SendRelayEnvelope(b.node.NodeID(), relaylink.EncodeTrackMuted(0, relaylink.TrackMutedDTO{
		RoomID: roomID, TrackSID: "TR_mute", Muted: true,
	})))
	require.Eventually(t, func() bool { return relayed.IsMuted() }, 10*time.Second, 20*time.Millisecond)

	require.NoError(t, a.rm.SendRelayEnvelope(b.node.NodeID(), relaylink.EncodeTrackMuted(0, relaylink.TrackMutedDTO{
		RoomID: roomID, TrackSID: "TR_mute", Muted: false,
	})))
	require.Eventually(t, func() bool { return !relayed.IsMuted() }, 10*time.Second, 20*time.Millisecond)
}

func suiteRoomUpdate(t *testing.T) {
	a := newRelayTestNode(t, "alice")
	b := newRelayTestNode(t, "bob")
	connectRelayTestNodes(t, a, b)

	updatesBefore := b.local.SendRoomUpdateCallCount()
	require.NoError(t, a.rm.SendRelayEnvelope(b.node.NodeID(), relaylink.EncodeRoomUpdate(0, relaylink.RoomUpdateDTO{
		RoomID:          relaylink.RoomID(string(relayIntegrationRoomName)),
		RoomName:        string(relayIntegrationRoomName),
		Metadata:        "suite-meta",
		ActiveRecording: true,
		NumParticipants: 99,
	})))
	require.Eventually(t, func() bool {
		proto := b.room.ToProto()
		return proto.Metadata == "suite-meta" && proto.ActiveRecording
	}, 10*time.Second, 20*time.Millisecond)
	require.Eventually(t, func() bool {
		return b.local.SendRoomUpdateCallCount() > updatesBefore
	}, 10*time.Second, 20*time.Millisecond)
	got := b.local.SendRoomUpdateArgsForCall(b.local.SendRoomUpdateCallCount() - 1)
	require.Equal(t, "suite-meta", got.Metadata)
	require.NotEqual(t, uint32(99), got.NumParticipants)
}

func suiteReconnectEpoch(t *testing.T) {
	a := newRelayTestNode(t, "alice")
	b := newRelayTestNode(t, "bob")
	a.rm.relayLinkGrace = 50 * time.Millisecond
	b.rm.relayLinkGrace = 50 * time.Millisecond
	connectRelayTestNodes(t, a, b)

	link := a.rm.relayLinkManager.Get(b.node.NodeID())
	require.NotNil(t, link)
	require.True(t, link.IsReady())
	epochBefore := link.Epoch()

	_ = link.Close()

	require.Eventually(t, func() bool {
		return b.room.GetParticipantByID(a.local.ID()) == nil && a.room.GetParticipantByID(b.local.ID()) == nil
	}, 10*time.Second, 10*time.Millisecond)

	require.Eventually(t, func() bool {
		newLink := a.rm.relayLinkManager.Get(b.node.NodeID())
		return newLink != nil && newLink.IsReady() && newLink.Epoch() > epochBefore &&
			b.room.GetParticipantByID(a.local.ID()) != nil && a.room.GetParticipantByID(b.local.ID()) != nil
	}, 15*time.Second, 20*time.Millisecond)

	newLink := a.rm.relayLinkManager.Get(b.node.NodeID())
	require.Greater(t, newLink.Epoch(), epochBefore)
	require.Equal(t, 2, a.room.GetParticipantCount())
	require.Equal(t, 2, b.room.GetParticipantCount())
}

func suiteRoomClose(t *testing.T) {
	a := newRelayTestNode(t, "alice")
	b := newRelayTestNode(t, "bob")
	connectRelayTestNodes(t, a, b)

	a.room.Close(types.ParticipantCloseReasonRoomClosed)

	require.Eventually(t, func() bool {
		return b.room.GetParticipantByID(a.local.ID()) == nil
	}, 10*time.Second, 20*time.Millisecond)
	require.Equal(t, 1, b.room.GetParticipantCount())
	require.Nil(t, a.rm.relayLinkManager.Get(b.node.NodeID()))
}

type publishedAudio struct {
	channel relaylink.TrackChannelDTO
	sender  *relaylink.FbTrackSender
}

func publishAudioTrack(
	t *testing.T,
	origin, peer *relayTestNode,
	roomID uint32,
	trackSID string,
	ssrc uint32,
) publishedAudio {
	t.Helper()
	channel := relaylink.TrackChannelDTO{
		ChannelID:   origin.rm.NextRelayChannelID(),
		MediaConn:   0,
		SSRC:        ssrc,
		MimeType:    webrtc.MimeTypeOpus,
		PayloadType: 111,
		ClockRate:   48000,
		Channels:    2,
	}
	publish := relaylink.EncodeTrackPublish(0, relaylink.TrackPublishDTO{
		RoomID:         roomID,
		ParticipantSID: origin.local.ID(),
		Track: &livekit.TrackInfo{
			Sid:      trackSID,
			Name:     trackSID,
			Type:     livekit.TrackType_AUDIO,
			Source:   livekit.TrackSource_MICROPHONE,
			MimeType: webrtc.MimeTypeOpus,
		},
		Channels: []relaylink.TrackChannelDTO{channel},
	})
	require.NoError(t, origin.rm.SendRelayEnvelope(peer.node.NodeID(), publish))

	require.Eventually(t, func() bool {
		relayIn := peer.room.GetParticipantByID(origin.local.ID())
		return relayIn != nil && len(relayIn.GetPublishedTracks()) >= 1
	}, 10*time.Second, 20*time.Millisecond)

	sender, err := origin.rm.NewRelayTrackSender(peer.node.NodeID(), roomID, channel)
	require.NoError(t, err)
	sender.SetBound(true)
	return publishedAudio{channel: channel, sender: sender}
}

func writeAudioPackets(t *testing.T, sender *relaylink.FbTrackSender, ssrc uint32, n int) {
	t.Helper()
	for seq := uint16(1); seq <= uint16(n); seq++ {
		require.NoError(t, sender.WriteRTP(&rtp.Packet{
			Header: rtp.Header{
				Version:        2,
				PayloadType:    111,
				SequenceNumber: seq,
				Timestamp:      uint32(seq) * 960,
				SSRC:           ssrc,
			},
			Payload: []byte{1, 2, 3},
		}, nil))
	}
}
