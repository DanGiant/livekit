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
	"github.com/livekit/livekit-server/pkg/rtc/types"
)

// Node A announces a ParticipantUpdate after join. Node B updates the RelayIn's name, metadata and attributes, and
// notifies its local participant. A ParticipantUpdate from a node that is not the origin of the RelayIn is ignored.
func TestRelayLinkParticipantUpdate_AppliesOnRelayIn(t *testing.T) {
	a := newRelayTestNode(t, "alice")
	b := newRelayTestNode(t, "bob")
	c := newRelayTestNode(t, "carol")
	connectRelayTestNodes(t, a, b)
	connectRelayTestNodes(t, b, c)

	var relayIn types.LocalParticipant
	require.Eventually(t, func() bool {
		relayIn = b.room.GetParticipantByID(a.local.ID())
		return relayIn != nil && relayIn.IsRemoteRelay()
	}, 10*time.Second, 20*time.Millisecond)
	require.Equal(t, a.node.NodeID(), b.rm.relayOrigin(relayIn.ID()))

	updatesBefore := b.local.SendParticipantUpdateCallCount()
	roomID := relaylink.RoomID(string(relayIntegrationRoomName))
	update, err := relaylink.EncodeParticipantUpdate(0, relaylink.ParticipantUpdateDTO{
		RoomID: roomID,
		Participant: &livekit.ParticipantInfo{
			Sid:      string(a.local.ID()),
			Identity: string(a.local.Identity()),
			Name:     "Alice Renamed",
			State:    livekit.ParticipantInfo_ACTIVE,
			Metadata: "from-a",
			Attributes: map[string]string{
				"role": "host",
			},
			Permission: &livekit.ParticipantPermission{
				CanSubscribe:   true,
				CanPublish:     true,
				CanPublishData: true,
			},
		},
	})
	require.NoError(t, err)
	require.NoError(t, a.rm.SendRelayEnvelope(b.node.NodeID(), update))

	require.Eventually(t, func() bool {
		info := relayIn.ToProto()
		return info.Name == "Alice Renamed" &&
			info.Metadata == "from-a" &&
			info.Attributes["role"] == "host"
	}, 10*time.Second, 20*time.Millisecond)

	require.Eventually(t, func() bool {
		return b.local.SendParticipantUpdateCallCount() > updatesBefore
	}, 10*time.Second, 20*time.Millisecond)
	infos := b.local.SendParticipantUpdateArgsForCall(b.local.SendParticipantUpdateCallCount() - 1)
	require.NotEmpty(t, infos)
	found := false
	for _, info := range infos {
		if info.Sid == string(a.local.ID()) {
			require.Equal(t, "Alice Renamed", info.Name)
			require.Equal(t, "from-a", info.Metadata)
			require.Equal(t, "host", info.Attributes["role"])
			found = true
		}
	}
	require.True(t, found, "bob should see alice's updated participant info")

	// removing an attribute on the origin clears it on the RelayIn
	updateClear, err := relaylink.EncodeParticipantUpdate(0, relaylink.ParticipantUpdateDTO{
		RoomID: roomID,
		Participant: &livekit.ParticipantInfo{
			Sid:        string(a.local.ID()),
			Identity:   string(a.local.Identity()),
			Name:       "Alice Renamed",
			State:      livekit.ParticipantInfo_ACTIVE,
			Metadata:   "from-a",
			Attributes: map[string]string{},
		},
	})
	require.NoError(t, err)
	require.NoError(t, a.rm.SendRelayEnvelope(b.node.NodeID(), updateClear))
	require.Eventually(t, func() bool {
		return len(relayIn.ToProto().Attributes) == 0
	}, 10*time.Second, 20*time.Millisecond)

	// carol is not the origin of alice's RelayIn: its update must not change bob's RelayIn
	spoofed, err := relaylink.EncodeParticipantUpdate(0, relaylink.ParticipantUpdateDTO{
		RoomID: roomID,
		Participant: &livekit.ParticipantInfo{
			Sid:      string(a.local.ID()),
			Identity: string(a.local.Identity()),
			Name:     "Spoofed",
			State:    livekit.ParticipantInfo_ACTIVE,
			Metadata: "from-c",
		},
	})
	require.NoError(t, err)
	require.NoError(t, c.rm.SendRelayEnvelope(b.node.NodeID(), spoofed))
	require.Never(t, func() bool {
		info := relayIn.ToProto()
		return info.Name == "Spoofed" || info.Metadata == "from-c"
	}, 500*time.Millisecond, 20*time.Millisecond)
}
