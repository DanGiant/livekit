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

// trackStatsOf reads the RTP counters of a published track
func trackStatsOf(track types.MediaTrack) *livekit.RTPStats {
	withStats, ok := track.(interface{ GetTrackStats() *livekit.RTPStats })
	if !ok {
		return nil
	}
	return withStats.GetTrackStats()
}

// Node A announces its audio track with TrackPublish and streams RTP on the channel. Node B creates the track on
// the RelayIn of A and feeds the RTP into it. A TrackPublish for a participant that is not a RelayIn of the
// sending node is refused.
func TestRelayLinkTrackPublish_AudioReachesRelayIn(t *testing.T) {
	a := newRelayTestNode(t, "alice")
	b := newRelayTestNode(t, "bob")
	connectRelayTestNodes(t, a, b)

	roomID := relaylink.RoomID(string(relayIntegrationRoomName))
	channel := relaylink.TrackChannelDTO{
		ChannelID:   a.rm.NextRelayChannelID(),
		MediaConn:   0,
		SSRC:        4321,
		MimeType:    webrtc.MimeTypeOpus,
		PayloadType: 111,
		ClockRate:   48000,
		Channels:    2,
	}
	track := &livekit.TrackInfo{
		Sid:      "TR_mic",
		Name:     "mic",
		Type:     livekit.TrackType_AUDIO,
		Source:   livekit.TrackSource_MICROPHONE,
		MimeType: webrtc.MimeTypeOpus,
	}

	// a local participant of B is not a RelayIn of A: the publish is refused
	bogus := relaylink.EncodeTrackPublish(0, relaylink.TrackPublishDTO{
		RoomID:         roomID,
		ParticipantSID: b.local.ID(),
		Track:          track,
		Channels:       []relaylink.TrackChannelDTO{channel},
	})
	require.NoError(t, a.rm.SendRelayEnvelope(b.node.NodeID(), bogus))

	publish := relaylink.EncodeTrackPublish(0, relaylink.TrackPublishDTO{
		RoomID:         roomID,
		ParticipantSID: a.local.ID(),
		Track:          track,
		Channels:       []relaylink.TrackChannelDTO{channel},
	})
	require.NoError(t, a.rm.SendRelayEnvelope(b.node.NodeID(), publish))

	var relayIn types.LocalParticipant
	require.Eventually(t, func() bool {
		relayIn = b.room.GetParticipantByID(a.local.ID())
		return relayIn != nil && len(relayIn.GetPublishedTracks()) == 1
	}, 10*time.Second, 20*time.Millisecond)
	require.Empty(t, b.room.GetParticipantByID(b.local.ID()).GetPublishedTracks())

	relayed := relayIn.GetPublishedTracks()[0]
	require.Equal(t, livekit.TrackID("TR_mic"), relayed.ID())
	require.Equal(t, livekit.TrackType_AUDIO, relayed.Kind())

	// A's sender writes the RTP of the channel as MediaRtp on the link to B
	sender, err := a.rm.NewRelayTrackSender(b.node.NodeID(), roomID, channel)
	require.NoError(t, err)
	sender.SetBound(true)
	const numPackets = 5
	for seq := uint16(1); seq <= numPackets; seq++ {
		require.NoError(t, sender.WriteRTP(&rtp.Packet{
			Header: rtp.Header{
				Version:        2,
				PayloadType:    111,
				SequenceNumber: seq,
				Timestamp:      uint32(seq) * 960,
				SSRC:           4321,
			},
			Payload: []byte{1, 2, 3},
		}, nil))
	}

	require.Eventually(t, func() bool {
		stats := trackStatsOf(relayed)
		return stats != nil && stats.Packets >= numPackets
	}, 10*time.Second, 20*time.Millisecond)
}

// Three nodes in a full mesh (A<->B, B<->C, A<->C): each node sees 1 local participant and 2 RelayIns
// whose origins point strictly to their source nodes. When A relays an audio track to B and C, neither
// B nor C re-relays that RelayIn track back to A or to each other.
func TestRelayLinkFullMesh_ThreeNodesNoReRelayLoop(t *testing.T) {
	a := newRelayTestNode(t, "alice")
	b := newRelayTestNode(t, "bob")
	c := newRelayTestNode(t, "carol")

	connectRelayTestNodes(t, a, b)
	connectRelayTestNodes(t, b, c)
	connectRelayTestNodes(t, a, c)

	for _, n := range []*relayTestNode{a, b, c} {
		require.Equal(t, 3, n.room.GetParticipantCount())
		require.Len(t, n.room.GetLocalParticipants(), 1)
	}

	// each RelayIn must be attributed strictly to its real origin node
	require.Equal(t, a.node.NodeID(), b.rm.relayOrigin(a.local.ID()))
	require.Equal(t, c.node.NodeID(), b.rm.relayOrigin(c.local.ID()))
	require.Equal(t, a.node.NodeID(), c.rm.relayOrigin(a.local.ID()))
	require.Equal(t, b.node.NodeID(), c.rm.relayOrigin(b.local.ID()))
	require.Equal(t, b.node.NodeID(), a.rm.relayOrigin(b.local.ID()))
	require.Equal(t, c.node.NodeID(), a.rm.relayOrigin(c.local.ID()))

	roomID := relaylink.RoomID(string(relayIntegrationRoomName))
	track := &livekit.TrackInfo{
		Sid:      "TR_alice_mic",
		Name:     "mic",
		Type:     livekit.TrackType_AUDIO,
		Source:   livekit.TrackSource_MICROPHONE,
		MimeType: webrtc.MimeTypeOpus,
	}

	// A announces its audio track to both B and C and streams RTP on each link
	const numPackets = 3
	for _, peer := range []*relayTestNode{b, c} {
		ch := relaylink.TrackChannelDTO{
			ChannelID:   a.rm.NextRelayChannelID(),
			MediaConn:   0,
			SSRC:        4321,
			MimeType:    webrtc.MimeTypeOpus,
			PayloadType: 111,
			ClockRate:   48000,
			Channels:    2,
		}
		publish := relaylink.EncodeTrackPublish(0, relaylink.TrackPublishDTO{
			RoomID:         roomID,
			ParticipantSID: a.local.ID(),
			Track:          track,
			Channels:       []relaylink.TrackChannelDTO{ch},
		})
		require.NoError(t, a.rm.SendRelayEnvelope(peer.node.NodeID(), publish))

		require.Eventually(t, func() bool {
			p := peer.room.GetParticipantByID(a.local.ID())
			return p != nil && len(p.GetPublishedTracks()) == 1
		}, 10*time.Second, 20*time.Millisecond)

		sender, err := a.rm.NewRelayTrackSender(peer.node.NodeID(), roomID, ch)
		require.NoError(t, err)
		sender.SetBound(true)
		for seq := uint16(1); seq <= numPackets; seq++ {
			require.NoError(t, sender.WriteRTP(&rtp.Packet{
				Header: rtp.Header{
					Version:        2,
					PayloadType:    111,
					SequenceNumber: seq,
					Timestamp:      uint32(seq) * 960,
					SSRC:           4321,
				},
				Payload: []byte{1, 2, 3},
			}, nil))
		}
	}

	for _, peer := range []*relayTestNode{b, c} {
		relayed := peer.room.GetParticipantByID(a.local.ID()).GetPublishedTracks()[0]
		require.Eventually(t, func() bool {
			stats := trackStatsOf(relayed)
			return stats != nil && stats.Packets >= numPackets
		}, 10*time.Second, 20*time.Millisecond)
	}

	// neither B nor C may re-relay A's RelayIn track back to A or to each other
	require.Never(t, func() bool {
		return a.seen.count(fbs.EnvelopeBodyTrackPublish) > 0 ||
			a.seen.count(fbs.EnvelopeBodyMediaRtp) > 0 ||
			b.seen.count(fbs.EnvelopeBodyTrackPublish) > 1 ||
			c.seen.count(fbs.EnvelopeBodyTrackPublish) > 1
	}, 300*time.Millisecond, 20*time.Millisecond)
}

// Node A publishes a single-layer video track on a video media connection, and B's RelayIn receives its RTP.
// A keyframe request from a subscriber of B reaches A as a KeyFrameRequest for the channel of that track.
func TestRelayLinkKeyFrameRequest_VideoReachesOrigin(t *testing.T) {
	a := newRelayTestNode(t, "alice")
	b := newRelayTestNode(t, "bob")
	connectRelayTestNodes(t, a, b)

	roomID := relaylink.RoomID(string(relayIntegrationRoomName))
	channel := relaylink.TrackChannelDTO{
		ChannelID:   a.rm.NextRelayChannelID(),
		MediaConn:   1,
		SSRC:        5555,
		Quality:     livekit.VideoQuality_HIGH,
		MimeType:    webrtc.MimeTypeVP8,
		PayloadType: 96,
		ClockRate:   90000,
	}
	track := &livekit.TrackInfo{
		Sid:      "TR_cam",
		Name:     "cam",
		Type:     livekit.TrackType_VIDEO,
		Source:   livekit.TrackSource_CAMERA,
		MimeType: webrtc.MimeTypeVP8,
	}
	publish := relaylink.EncodeTrackPublish(0, relaylink.TrackPublishDTO{
		RoomID:         roomID,
		ParticipantSID: a.local.ID(),
		Track:          track,
		Channels:       []relaylink.TrackChannelDTO{channel},
	})
	require.NoError(t, a.rm.SendRelayEnvelope(b.node.NodeID(), publish))

	var relayed types.MediaTrack
	require.Eventually(t, func() bool {
		p := b.room.GetParticipantByID(a.local.ID())
		if p == nil || len(p.GetPublishedTracks()) != 1 {
			return false
		}
		relayed = p.GetPublishedTracks()[0]
		return true
	}, 10*time.Second, 20*time.Millisecond)
	require.Equal(t, livekit.TrackType_VIDEO, relayed.Kind())

	sender, err := a.rm.NewRelayTrackSender(b.node.NodeID(), roomID, channel)
	require.NoError(t, err)
	sender.SetBound(true)
	const numPackets = 3
	for seq := uint16(1); seq <= numPackets; seq++ {
		require.NoError(t, sender.WriteRTP(&rtp.Packet{
			Header: rtp.Header{
				Version:        2,
				PayloadType:    96,
				SequenceNumber: seq,
				Timestamp:      uint32(seq) * 3000,
				SSRC:           5555,
			},
			Payload: []byte{0x10, 0x00, 0x00},
		}, nil))
	}
	require.Eventually(t, func() bool {
		stats := trackStatsOf(relayed)
		return stats != nil && stats.Packets >= numPackets
	}, 10*time.Second, 20*time.Millisecond)

	// a subscriber of B needs a keyframe: B asks A for it on the channel
	keyFrameRequester, ok := relayed.(interface{ RequestKeyFrame(layer int32) })
	require.True(t, ok)
	keyFrameRequester.RequestKeyFrame(0)
	require.Eventually(t, func() bool {
		return a.seen.count(fbs.EnvelopeBodyKeyFrameRequest) >= 1
	}, 10*time.Second, 20*time.Millisecond)
}

// Node A publishes a 3-layer simulcast video track over 3 TrackChannels (LOW, MEDIUM, HIGH) and streams RTP
// on each channel. Node B attaches all 3 layers to a single RelayIn track and receives packets from every layer.
// A subsequent TrackPublish adding a late-arriving layer also attaches to the same track without duplicating it.
func TestRelayLinkSimulcast_MultipleChannelsReachRelayIn(t *testing.T) {
	a := newRelayTestNode(t, "alice")
	b := newRelayTestNode(t, "bob")
	connectRelayTestNodes(t, a, b)

	roomID := relaylink.RoomID(string(relayIntegrationRoomName))
	chLow := relaylink.TrackChannelDTO{
		ChannelID:   a.rm.NextRelayChannelID(),
		MediaConn:   1,
		SSRC:        6001,
		Quality:     livekit.VideoQuality_LOW,
		MimeType:    webrtc.MimeTypeVP8,
		PayloadType: 96,
		ClockRate:   90000,
	}
	chMed := relaylink.TrackChannelDTO{
		ChannelID:   a.rm.NextRelayChannelID(),
		MediaConn:   1,
		SSRC:        6002,
		Quality:     livekit.VideoQuality_MEDIUM,
		MimeType:    webrtc.MimeTypeVP8,
		PayloadType: 96,
		ClockRate:   90000,
	}
	chHigh := relaylink.TrackChannelDTO{
		ChannelID:   a.rm.NextRelayChannelID(),
		MediaConn:   1,
		SSRC:        6003,
		Quality:     livekit.VideoQuality_HIGH,
		MimeType:    webrtc.MimeTypeVP8,
		PayloadType: 96,
		ClockRate:   90000,
	}
	track := &livekit.TrackInfo{
		Sid:       "TR_sim_cam",
		Name:      "cam",
		Type:      livekit.TrackType_VIDEO,
		Source:    livekit.TrackSource_CAMERA,
		Simulcast: true,
		MimeType:  webrtc.MimeTypeVP8,
		Layers: []*livekit.VideoLayer{
			{Quality: livekit.VideoQuality_LOW, Ssrc: 6001},
			{Quality: livekit.VideoQuality_MEDIUM, Ssrc: 6002},
			{Quality: livekit.VideoQuality_HIGH, Ssrc: 6003},
		},
	}

	// Publish LOW and MEDIUM first
	publish1 := relaylink.EncodeTrackPublish(0, relaylink.TrackPublishDTO{
		RoomID:         roomID,
		ParticipantSID: a.local.ID(),
		Track:          track,
		Channels:       []relaylink.TrackChannelDTO{chLow, chMed},
	})
	require.NoError(t, a.rm.SendRelayEnvelope(b.node.NodeID(), publish1))

	var relayed types.MediaTrack
	require.Eventually(t, func() bool {
		p := b.room.GetParticipantByID(a.local.ID())
		if p == nil || len(p.GetPublishedTracks()) != 1 {
			return false
		}
		relayed = p.GetPublishedTracks()[0]
		return true
	}, 10*time.Second, 20*time.Millisecond)
	require.True(t, relayed.IsSimulcast())

	// Publish HIGH incrementally for the same track SID
	publish2 := relaylink.EncodeTrackPublish(0, relaylink.TrackPublishDTO{
		RoomID:         roomID,
		ParticipantSID: a.local.ID(),
		Track:          track,
		Channels:       []relaylink.TrackChannelDTO{chHigh},
	})
	require.NoError(t, a.rm.SendRelayEnvelope(b.node.NodeID(), publish2))
	require.Eventually(t, func() bool {
		_, ok := b.rm.relayRoutes.Load(relayRouteKey{origin: a.node.NodeID(), roomID: roomID, channelID: chHigh.ChannelID})
		return ok
	}, 10*time.Second, 20*time.Millisecond)
	// Still only 1 published track on the RelayIn participant
	require.Len(t, b.room.GetParticipantByID(a.local.ID()).GetPublishedTracks(), 1)

	// Stream 2 packets on each of the 3 channels
	const pktsPerLayer = 2
	for _, ch := range []relaylink.TrackChannelDTO{chLow, chMed, chHigh} {
		sender, err := a.rm.NewRelayTrackSender(b.node.NodeID(), roomID, ch)
		require.NoError(t, err)
		sender.SetBound(true)
		for seq := uint16(1); seq <= pktsPerLayer; seq++ {
			require.NoError(t, sender.WriteRTP(&rtp.Packet{
				Header: rtp.Header{
					Version:        2,
					PayloadType:    96,
					SequenceNumber: seq,
					Timestamp:      uint32(seq) * 3000,
					SSRC:           ch.SSRC,
				},
				Payload: []byte{0x10, 0x00, 0x00},
			}, nil))
		}
	}

	require.Eventually(t, func() bool {
		stats := trackStatsOf(relayed)
		return stats != nil && stats.Packets >= 3*pktsPerLayer
	}, 10*time.Second, 20*time.Millisecond)

	// KeyFrameRequest on layer 2 (HIGH) reaches A
	kf, ok := relayed.(interface{ RequestKeyFrame(layer int32) })
	require.True(t, ok)
	kf.RequestKeyFrame(2)
	require.Eventually(t, func() bool {
		return a.seen.count(fbs.EnvelopeBodyKeyFrameRequest) >= 1
	}, 10*time.Second, 20*time.Millisecond)
}

// Node B tells node A which qualities of a relayed track its subscribers want: the LayerSubscription reaches A
// for the room, with the wanted qualities intact.
func TestRelayLinkLayerSubscription_ReachesOrigin(t *testing.T) {
	a := newRelayTestNode(t, "alice")
	b := newRelayTestNode(t, "bob")
	connectRelayTestNodes(t, a, b)

	roomID := relaylink.RoomID(string(relayIntegrationRoomName))
	env := relaylink.EncodeLayerSubscription(0, roomID, relaylink.LayerSubscriptionDTO{
		TrackSID:  "TR_cam",
		Qualities: []livekit.VideoQuality{livekit.VideoQuality_LOW, livekit.VideoQuality_MEDIUM},
	})
	require.NoError(t, b.rm.SendRelayEnvelope(a.node.NodeID(), env))
	require.Eventually(t, func() bool {
		return a.seen.count(fbs.EnvelopeBodyLayerSubscription) >= 1
	}, 10*time.Second, 20*time.Millisecond)
}

// Node A sends a sender report for a relayed channel after its RTP, on the same media connection. Node B applies it
// to the RelayIn track, which reports it for the layer.
func TestRelayLinkSenderReport_AppliesOnRelayIn(t *testing.T) {
	a := newRelayTestNode(t, "alice")
	b := newRelayTestNode(t, "bob")
	connectRelayTestNodes(t, a, b)

	roomID := relaylink.RoomID(string(relayIntegrationRoomName))
	channel := relaylink.TrackChannelDTO{
		ChannelID:   a.rm.NextRelayChannelID(),
		MediaConn:   1,
		SSRC:        6666,
		Quality:     livekit.VideoQuality_HIGH,
		MimeType:    webrtc.MimeTypeVP8,
		PayloadType: 96,
		ClockRate:   90000,
	}
	track := &livekit.TrackInfo{
		Sid:      "TR_sr",
		Name:     "cam",
		Type:     livekit.TrackType_VIDEO,
		Source:   livekit.TrackSource_CAMERA,
		MimeType: webrtc.MimeTypeVP8,
	}
	publish := relaylink.EncodeTrackPublish(0, relaylink.TrackPublishDTO{
		RoomID:         roomID,
		ParticipantSID: a.local.ID(),
		Track:          track,
		Channels:       []relaylink.TrackChannelDTO{channel},
	})
	require.NoError(t, a.rm.SendRelayEnvelope(b.node.NodeID(), publish))

	var relayed types.MediaTrack
	require.Eventually(t, func() bool {
		p := b.room.GetParticipantByID(a.local.ID())
		if p == nil || len(p.GetPublishedTracks()) != 1 {
			return false
		}
		relayed = p.GetPublishedTracks()[0]
		return true
	}, 10*time.Second, 20*time.Millisecond)

	sender, err := a.rm.NewRelayTrackSender(b.node.NodeID(), roomID, channel)
	require.NoError(t, err)
	sender.SetBound(true)
	const numPackets = 3
	for seq := uint16(1); seq <= numPackets; seq++ {
		require.NoError(t, sender.WriteRTP(&rtp.Packet{
			Header: rtp.Header{
				Version:        2,
				PayloadType:    96,
				SequenceNumber: seq,
				Timestamp:      uint32(seq) * 3000,
				SSRC:           6666,
			},
			Payload: []byte{0x10, 0x00, 0x00},
		}, nil))
	}
	require.Eventually(t, func() bool {
		stats := trackStatsOf(relayed)
		return stats != nil && stats.Packets >= numPackets
	}, 10*time.Second, 20*time.Millisecond)

	// nothing is known on B until a sender report arrives
	require.Nil(t, relayed.SenderReportData(0))

	const rtpTime, ntpTime = 9000, uint64(0xE1A2B3C4D5E6F708)
	require.NoError(t, sender.WriteSenderReport(relaylink.SenderReportDTO{
		RTPTime: rtpTime,
		NTPTime: ntpTime,
		Packets: numPackets,
		Octets:  300,
	}))
	require.Eventually(t, func() bool {
		sr := relayed.SenderReportData(0)
		return sr != nil && sr.NtpTimestamp == ntpTime
	}, 10*time.Second, 20*time.Millisecond)
	require.Equal(t, uint32(rtpTime), relayed.SenderReportData(0).RtpTimestamp)
}

// Node A announces a track, then mutes and unmutes it with TrackMuted. Node B updates the RelayIn track and
// notifies its local participant. A TrackMuted from a node that is not the origin of the track is ignored.
func TestRelayLinkTrackMuted_AppliesOnRelayIn(t *testing.T) {
	a := newRelayTestNode(t, "alice")
	b := newRelayTestNode(t, "bob")
	c := newRelayTestNode(t, "carol")
	connectRelayTestNodes(t, a, b)
	connectRelayTestNodes(t, b, c)

	roomID := relaylink.RoomID(string(relayIntegrationRoomName))
	channel := relaylink.TrackChannelDTO{
		ChannelID:   a.rm.NextRelayChannelID(),
		MediaConn:   0,
		SSRC:        4321,
		MimeType:    webrtc.MimeTypeOpus,
		PayloadType: 111,
		ClockRate:   48000,
		Channels:    2,
	}
	track := &livekit.TrackInfo{
		Sid:      "TR_mic",
		Name:     "mic",
		Type:     livekit.TrackType_AUDIO,
		Source:   livekit.TrackSource_MICROPHONE,
		MimeType: webrtc.MimeTypeOpus,
	}
	publish := relaylink.EncodeTrackPublish(0, relaylink.TrackPublishDTO{
		RoomID:         roomID,
		ParticipantSID: a.local.ID(),
		Track:          track,
		Channels:       []relaylink.TrackChannelDTO{channel},
	})
	require.NoError(t, a.rm.SendRelayEnvelope(b.node.NodeID(), publish))

	var relayIn types.LocalParticipant
	var relayed types.MediaTrack
	require.Eventually(t, func() bool {
		relayIn = b.room.GetParticipantByID(a.local.ID())
		if relayIn == nil || len(relayIn.GetPublishedTracks()) != 1 {
			return false
		}
		relayed = relayIn.GetPublishedTracks()[0]
		return true
	}, 10*time.Second, 20*time.Millisecond)
	require.False(t, relayed.IsMuted())

	updatesBefore := b.local.SendParticipantUpdateCallCount()

	mute := relaylink.EncodeTrackMuted(0, relaylink.TrackMutedDTO{
		RoomID:   roomID,
		TrackSID: "TR_mic",
		Muted:    true,
	})
	require.NoError(t, a.rm.SendRelayEnvelope(b.node.NodeID(), mute))
	require.Eventually(t, func() bool { return relayed.IsMuted() }, 10*time.Second, 20*time.Millisecond)

	require.Eventually(t, func() bool {
		return b.local.SendParticipantUpdateCallCount() > updatesBefore
	}, 10*time.Second, 20*time.Millisecond)
	infos := b.local.SendParticipantUpdateArgsForCall(b.local.SendParticipantUpdateCallCount() - 1)
	require.NotEmpty(t, infos)
	found := false
	for _, info := range infos {
		if info.Sid != string(a.local.ID()) {
			continue
		}
		for _, ti := range info.Tracks {
			if ti.Sid == "TR_mic" {
				require.True(t, ti.Muted)
				found = true
			}
		}
	}
	require.True(t, found, "bob should see alice's track as muted")

	unmute := relaylink.EncodeTrackMuted(0, relaylink.TrackMutedDTO{
		RoomID:   roomID,
		TrackSID: "TR_mic",
		Muted:    false,
	})
	require.NoError(t, a.rm.SendRelayEnvelope(b.node.NodeID(), unmute))
	require.Eventually(t, func() bool { return !relayed.IsMuted() }, 10*time.Second, 20*time.Millisecond)

	// carol is not the origin of alice's track: its TrackMuted must not change bob's RelayIn
	spoofed := relaylink.EncodeTrackMuted(0, relaylink.TrackMutedDTO{
		RoomID:   roomID,
		TrackSID: "TR_mic",
		Muted:    true,
	})
	require.NoError(t, c.rm.SendRelayEnvelope(b.node.NodeID(), spoofed))
	require.Never(t, func() bool { return relayed.IsMuted() }, 500*time.Millisecond, 20*time.Millisecond)
}
