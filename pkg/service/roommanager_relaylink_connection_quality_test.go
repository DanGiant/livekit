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

	"github.com/stretchr/testify/require"

	"github.com/livekit/protocol/livekit"

	"github.com/livekit/livekit-server/pkg/rtc/relaylink"
	"github.com/livekit/livekit-server/pkg/rtc/relaylink/fbs"
	"github.com/livekit/livekit-server/pkg/rtc/types"
)

// Node A reports the connection quality of its participant. Node B sets it on the RelayIn of that participant.
// An entry from a node that is not the origin of the RelayIn is ignored, as is an entry for an unknown SID.
func TestRelayLinkConnectionQuality_AppliesOnRelayIn(t *testing.T) {
	a := newRelayTestNode(t, "alice")
	b := newRelayTestNode(t, "bob")
	c := newRelayTestNode(t, "carol")
	connectRelayTestNodes(t, a, b)
	connectRelayTestNodes(t, b, c)

	roomID := relaylink.RoomID(string(relayIntegrationRoomName))

	var relayIn types.LocalParticipant
	require.Eventually(t, func() bool {
		relayIn = b.room.GetParticipantByID(a.local.ID())
		return relayIn != nil
	}, 10*time.Second, 20*time.Millisecond)

	report := relaylink.EncodeConnectionQualityUpdate(0, relaylink.ConnectionQualityUpdateDTO{
		RoomID: roomID,
		Updates: []*livekit.ConnectionQualityInfo{
			{ParticipantSid: string(a.local.ID()), Quality: livekit.ConnectionQuality_POOR, Score: 1.0},
			{ParticipantSid: "PA_unknown", Quality: livekit.ConnectionQuality_LOST, Score: 0},
		},
	})
	require.NoError(t, a.rm.SendRelayEnvelope(b.node.NodeID(), report))

	require.Eventually(t, func() bool {
		return b.seen.count(fbs.EnvelopeBodyConnectionQualityUpdate) >= 1
	}, 10*time.Second, 20*time.Millisecond)
	require.Eventually(t, func() bool {
		cq := relayIn.GetConnectionQuality()
		return cq != nil && cq.Quality == livekit.ConnectionQuality_POOR && cq.Score == 1.0
	}, 10*time.Second, 20*time.Millisecond)

	// carol is not the origin of alice's RelayIn: her report must not change it
	spoofed := relaylink.EncodeConnectionQualityUpdate(0, relaylink.ConnectionQualityUpdateDTO{
		RoomID: roomID,
		Updates: []*livekit.ConnectionQualityInfo{
			{ParticipantSid: string(a.local.ID()), Quality: livekit.ConnectionQuality_GOOD, Score: 4.5},
		},
	})
	require.NoError(t, c.rm.SendRelayEnvelope(b.node.NodeID(), spoofed))
	require.Never(t, func() bool {
		return relayIn.GetConnectionQuality().Quality == livekit.ConnectionQuality_GOOD
	}, 500*time.Millisecond, 20*time.Millisecond)
}
