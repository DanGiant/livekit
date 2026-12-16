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

	"github.com/livekit/livekit-server/pkg/rtc/relaylink"
	"github.com/livekit/livekit-server/pkg/rtc/relaylink/fbs"
)

// Node A announces RoomUpdate for metadata and ActiveRecording. Node B updates its room and notifies its local
// participant. The same values are not bounced back to A.
func TestRelayLinkRoomUpdate_AppliesOnPeer(t *testing.T) {
	a := newRelayTestNode(t, "alice")
	b := newRelayTestNode(t, "bob")
	connectRelayTestNodes(t, a, b)

	updatesBefore := b.local.SendRoomUpdateCallCount()
	roomUpdatesBeforeOnA := a.seen.count(fbs.EnvelopeBodyRoomUpdate)

	roomID := relaylink.RoomID(string(relayIntegrationRoomName))
	env := relaylink.EncodeRoomUpdate(0, relaylink.RoomUpdateDTO{
		RoomID:          roomID,
		RoomName:        string(relayIntegrationRoomName),
		Metadata:        "shared-meta",
		ActiveRecording: true,
		NumParticipants: 99, // peer must ignore this and keep its own count
	})
	require.NoError(t, a.rm.SendRelayEnvelope(b.node.NodeID(), env))
	require.Eventually(t, func() bool {
		return b.seen.count(fbs.EnvelopeBodyRoomUpdate) >= 1
	}, 10*time.Second, 20*time.Millisecond, "B should receive RoomUpdate")

	require.Eventually(t, func() bool {
		proto := b.room.ToProto()
		return proto.Metadata == "shared-meta" && proto.ActiveRecording
	}, 10*time.Second, 20*time.Millisecond)

	require.Eventually(t, func() bool {
		return b.local.SendRoomUpdateCallCount() > updatesBefore
	}, 10*time.Second, 20*time.Millisecond)
	got := b.local.SendRoomUpdateArgsForCall(b.local.SendRoomUpdateCallCount() - 1)
	require.Equal(t, "shared-meta", got.Metadata)
	require.True(t, got.ActiveRecording)
	// local+RelayIn count on B, not the 99 from the envelope
	require.NotEqual(t, uint32(99), got.NumParticipants)
	require.Equal(t, b.room.ToProto().NumParticipants, got.NumParticipants)

	// no bounce of the same RoomUpdate back to A
	require.Never(t, func() bool {
		return a.seen.count(fbs.EnvelopeBodyRoomUpdate) > roomUpdatesBeforeOnA
	}, 500*time.Millisecond, 20*time.Millisecond)

	// a later change on A reaches B again
	env2 := relaylink.EncodeRoomUpdate(0, relaylink.RoomUpdateDTO{
		RoomID:          roomID,
		RoomName:        string(relayIntegrationRoomName),
		Metadata:        "shared-meta-2",
		ActiveRecording: false,
	})
	require.NoError(t, a.rm.SendRelayEnvelope(b.node.NodeID(), env2))
	require.Eventually(t, func() bool {
		proto := b.room.ToProto()
		return proto.Metadata == "shared-meta-2" && !proto.ActiveRecording
	}, 10*time.Second, 20*time.Millisecond)
}
