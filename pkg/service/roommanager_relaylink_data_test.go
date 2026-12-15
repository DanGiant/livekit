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

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/livekit/protocol/livekit"
	"github.com/livekit/protocol/utils/guid"

	"github.com/livekit/livekit-server/pkg/rtc/relaylink"
	"github.com/livekit/livekit-server/pkg/rtc/relaylink/fbs"
	"github.com/livekit/livekit-server/pkg/rtc/types/typesfakes"
)

// sendFromLocal fires dp from the local participant p, the way its transport delivers a decoded DataPacket.
func sendFromLocal(t *testing.T, p *typesfakes.FakeLocalParticipant, dp *livekit.DataPacket) {
	t.Helper()
	require.Equal(t, 1, p.OnDataPacketCallCount())
	p.OnDataPacketArgsForCall(0)(p, dp.Kind, dp)
}

// deliveredTo returns the DataPackets written to the local participant p, in order.
func deliveredTo(t *testing.T, p *typesfakes.FakeLocalParticipant) []*livekit.DataPacket {
	t.Helper()
	n := p.SendDataPacketCallCount()
	out := make([]*livekit.DataPacket, 0, n)
	for i := 0; i < n; i++ {
		_, data := p.SendDataPacketArgsForCall(i)
		dp := &livekit.DataPacket{}
		require.NoError(t, proto.Unmarshal(data, dp))
		out = append(out, dp)
	}
	return out
}

func chatPacket(identity livekit.ParticipantIdentity, message string) *livekit.DataPacket {
	return &livekit.DataPacket{
		Kind:                livekit.DataPacket_RELIABLE,
		ParticipantIdentity: string(identity),
		Value: &livekit.DataPacket_ChatMessage{ChatMessage: &livekit.ChatMessage{
			Id:        guid.New("MSG_"),
			Message:   message,
			Timestamp: time.Now().UnixMilli(),
		}},
	}
}

func userPacket(identity livekit.ParticipantIdentity, nonce []byte, payload string, destinations ...string) *livekit.DataPacket {
	return &livekit.DataPacket{
		Kind:                  livekit.DataPacket_RELIABLE,
		ParticipantIdentity:   string(identity),
		DestinationIdentities: destinations,
		Value: &livekit.DataPacket_User{User: &livekit.UserPacket{
			Payload:               []byte(payload),
			Nonce:                 nonce,
			DestinationIdentities: destinations,
		}},
	}
}

// A chat message of a participant on A is delivered to the participant of B, and it crosses the link once:
// A does not get its own message back, and B does not relay it on.
func TestRelayLinkDataPacket_ChatReachesPeerOnce(t *testing.T) {
	a := newRelayTestNode(t, "alice")
	b := newRelayTestNode(t, "bob")
	connectRelayTestNodes(t, a, b)

	sendFromLocal(t, a.local, chatPacket("alice", "hello bob"))

	require.Eventually(t, func() bool {
		return len(deliveredTo(t, b.local)) == 1
	}, 10*time.Second, 20*time.Millisecond)

	got := deliveredTo(t, b.local)[0]
	require.Equal(t, "alice", got.ParticipantIdentity)
	require.Equal(t, "hello bob", got.GetChatMessage().GetMessage())
	require.Equal(t, livekit.DataPacket_RELIABLE, got.Kind)

	require.Never(t, func() bool {
		return a.local.SendDataPacketCallCount() > 0 || a.seen.count(fbs.EnvelopeBodyDataPacketRelay) > 0
	}, 300*time.Millisecond, 20*time.Millisecond)
	require.Equal(t, 1, b.seen.count(fbs.EnvelopeBodyDataPacketRelay))
	require.Len(t, deliveredTo(t, b.local), 1)
}

// A packet addressed to a participant on another node reaches only that participant. A packet addressed to
// participants of this node only is not sent to any peer.
func TestRelayLinkDataPacket_TargetedIdentityReachesDestinationOnly(t *testing.T) {
	a := newRelayTestNode(t, "alice")
	b := newRelayTestNode(t, "bob")
	c := newRelayTestNode(t, "carol")
	connectRelayTestNodes(t, a, b)
	connectRelayTestNodes(t, a, c)

	// addressed to a participant of A itself: nothing crosses the link
	sendFromLocal(t, a.local, userPacket("alice", nil, "self", "alice"))
	require.Never(t, func() bool {
		return a.seen.count(fbs.EnvelopeBodyDataPacketRelay) > 0 || b.seen.count(fbs.EnvelopeBodyDataPacketRelay) > 0
	}, 300*time.Millisecond, 20*time.Millisecond)
	require.Empty(t, deliveredTo(t, b.local))
	require.Empty(t, deliveredTo(t, c.local))

	// addressed to carol: B receives the relay but has no such participant, C delivers it
	sendFromLocal(t, a.local, userPacket("alice", nil, "for carol", "carol"))
	require.Eventually(t, func() bool {
		return len(deliveredTo(t, c.local)) == 1
	}, 10*time.Second, 20*time.Millisecond)
	require.Equal(t, "for carol", string(deliveredTo(t, c.local)[0].GetUser().GetPayload()))
	require.Never(t, func() bool {
		return len(deliveredTo(t, b.local)) > 0
	}, 300*time.Millisecond, 20*time.Millisecond)
}

// A user packet with a nonce that was already delivered is dropped, on the sending node and on the receiving node.
func TestRelayLinkDataPacket_NonceDeduplicates(t *testing.T) {
	a := newRelayTestNode(t, "alice")
	b := newRelayTestNode(t, "bob")
	connectRelayTestNodes(t, a, b)

	nonce := uuid.New()
	sendFromLocal(t, a.local, userPacket("alice", nonce[:], "once"))
	require.Eventually(t, func() bool {
		return len(deliveredTo(t, b.local)) == 1
	}, 10*time.Second, 20*time.Millisecond)

	// the same packet again from A is a duplicate there, so it is neither delivered nor relayed
	sendFromLocal(t, a.local, userPacket("alice", nonce[:], "once"))
	require.Never(t, func() bool {
		return len(deliveredTo(t, b.local)) > 1
	}, 300*time.Millisecond, 20*time.Millisecond)

	// a copy that reaches B again is dropped by B's own deduper
	data, err := proto.Marshal(userPacket("alice", nonce[:], "once"))
	require.NoError(t, err)
	require.NoError(t, a.rm.SendRelayEnvelope(b.node.NodeID(), relaylink.EncodeDataPacketRelay(0, relaylink.DataPacketRelayDTO{
		RoomID:          relaylink.RoomID(string(relayIntegrationRoomName)),
		Kind:            livekit.DataPacket_RELIABLE,
		SenderIdentity:  "alice",
		Nonce:           nonce[:],
		PacketValueType: relaylink.DataPacketValueUser,
		DataPacketProto: data,
	})))
	require.Eventually(t, func() bool {
		return b.seen.count(fbs.EnvelopeBodyDataPacketRelay) == 2
	}, 10*time.Second, 20*time.Millisecond)
	require.Len(t, deliveredTo(t, b.local), 1)
}

// A relayed packet may not claim the SID of a participant of the receiving node, or of another node's RelayIn:
// the sender must be a RelayIn of the node that relayed it.
func TestRelayLinkDataPacket_RefusesSpoofedSender(t *testing.T) {
	a := newRelayTestNode(t, "alice")
	b := newRelayTestNode(t, "bob")
	connectRelayTestNodes(t, a, b)

	data, err := proto.Marshal(chatPacket("bob", "i am bob"))
	require.NoError(t, err)
	// SID of bob's own local participant, sent from A
	require.NoError(t, a.rm.SendRelayEnvelope(b.node.NodeID(), relaylink.EncodeDataPacketRelay(0, relaylink.DataPacketRelayDTO{
		RoomID:          relaylink.RoomID(string(relayIntegrationRoomName)),
		Kind:            livekit.DataPacket_RELIABLE,
		SenderIdentity:  "bob",
		SenderSID:       string(b.local.ID()),
		PacketValueType: relaylink.DataPacketValueChat,
		DataPacketProto: data,
	})))
	require.Eventually(t, func() bool {
		return b.seen.count(fbs.EnvelopeBodyDataPacketRelay) == 1
	}, 10*time.Second, 20*time.Millisecond)
	require.Never(t, func() bool {
		return len(deliveredTo(t, b.local)) > 0
	}, 300*time.Millisecond, 20*time.Millisecond)
}
