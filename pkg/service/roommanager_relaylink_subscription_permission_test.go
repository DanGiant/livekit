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

	"github.com/pion/webrtc/v4"
	"github.com/stretchr/testify/require"

	"github.com/livekit/protocol/livekit"

	"github.com/livekit/livekit-server/pkg/rtc/relaylink"
	"github.com/livekit/livekit-server/pkg/rtc/relaylink/fbs"
	"github.com/livekit/livekit-server/pkg/rtc/types"
)

// Node A announces a track, then restricts who may subscribe. Node B applies the permission on the RelayIn.
// A SubscriptionPermissionUpdate from a node that is not the origin is ignored.
func TestRelayLinkSubscriptionPermission_AppliesOnRelayIn(t *testing.T) {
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
	require.Eventually(t, func() bool {
		relayIn = b.room.GetParticipantByID(a.local.ID())
		return relayIn != nil && len(relayIn.GetPublishedTracks()) == 1
	}, 10*time.Second, 20*time.Millisecond)

	// default: everyone may subscribe
	require.True(t, relayIn.HasPermission("TR_mic", b.local.Identity()))

	restrict, err := relaylink.EncodeSubscriptionPermissionUpdate(0, relaylink.SubscriptionPermissionUpdateDTO{
		RoomID:       roomID,
		PublisherSID: a.local.ID(),
		Permission: &livekit.SubscriptionPermission{
			AllParticipants: false,
			TrackPermissions: []*livekit.TrackPermission{{
				ParticipantIdentity: string(b.local.Identity()),
				TrackSids:           []string{"TR_mic"},
			}},
		},
	})
	require.NoError(t, err)
	require.NoError(t, a.rm.SendRelayEnvelope(b.node.NodeID(), restrict))

	require.Eventually(t, func() bool {
		return b.seen.count(fbs.EnvelopeBodySubscriptionPermissionUpdate) >= 1
	}, 10*time.Second, 20*time.Millisecond)
	require.Eventually(t, func() bool {
		return relayIn.HasPermission("TR_mic", b.local.Identity()) &&
			!relayIn.HasPermission("TR_mic", "stranger")
	}, 10*time.Second, 20*time.Millisecond)

	// deny everyone
	denyAll, err := relaylink.EncodeSubscriptionPermissionUpdate(0, relaylink.SubscriptionPermissionUpdateDTO{
		RoomID:       roomID,
		PublisherSID: a.local.ID(),
		Permission: &livekit.SubscriptionPermission{
			AllParticipants:  false,
			TrackPermissions: []*livekit.TrackPermission{},
		},
	})
	require.NoError(t, err)
	require.NoError(t, a.rm.SendRelayEnvelope(b.node.NodeID(), denyAll))
	require.Eventually(t, func() bool {
		return !relayIn.HasPermission("TR_mic", b.local.Identity())
	}, 10*time.Second, 20*time.Millisecond)

	// carol is not the origin: its update must not change bob's RelayIn
	spoofed, err := relaylink.EncodeSubscriptionPermissionUpdate(0, relaylink.SubscriptionPermissionUpdateDTO{
		RoomID:       roomID,
		PublisherSID: a.local.ID(),
		Permission:   &livekit.SubscriptionPermission{AllParticipants: true},
	})
	require.NoError(t, err)
	require.NoError(t, c.rm.SendRelayEnvelope(b.node.NodeID(), spoofed))
	require.Never(t, func() bool {
		return relayIn.HasPermission("TR_mic", b.local.Identity())
	}, 500*time.Millisecond, 20*time.Millisecond)
}
