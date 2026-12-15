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

	// addressed to carol: only C's link gets the packet, B never sees it
	sendFromLocal(t, a.local, userPacket("alice", nil, "for carol", "carol"))
	require.Eventually(t, func() bool {
		return len(deliveredTo(t, c.local)) == 1
	}, 10*time.Second, 20*time.Millisecond)
	require.Equal(t, "for carol", string(deliveredTo(t, c.local)[0].GetUser().GetPayload()))
	require.Never(t, func() bool {
		return len(deliveredTo(t, b.local)) > 0 || b.seen.count(fbs.EnvelopeBodyDataPacketRelay) > 0
	}, 300*time.Millisecond, 20*time.Millisecond)
	require.Equal(t, 1, c.seen.count(fbs.EnvelopeBodyDataPacketRelay))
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

func textStreamPackets(identity livekit.ParticipantIdentity, streamID, text string, destinations ...string) []*livekit.DataPacket {
	total := uint64(len(text))
	return []*livekit.DataPacket{
		{
			Kind:                  livekit.DataPacket_RELIABLE,
			ParticipantIdentity:   string(identity),
			DestinationIdentities: destinations,
			Value: &livekit.DataPacket_StreamHeader{StreamHeader: &livekit.DataStream_Header{
				StreamId:    streamID,
				Timestamp:   time.Now().UnixMilli(),
				Topic:       "lk.chat",
				MimeType:    "text/plain",
				TotalLength: &total,
				ContentHeader: &livekit.DataStream_Header_TextHeader{
					TextHeader: &livekit.DataStream_TextHeader{OperationType: livekit.DataStream_CREATE},
				},
			}},
		},
		{
			Kind:                  livekit.DataPacket_RELIABLE,
			ParticipantIdentity:   string(identity),
			DestinationIdentities: destinations,
			Value: &livekit.DataPacket_StreamChunk{StreamChunk: &livekit.DataStream_Chunk{
				StreamId:   streamID,
				ChunkIndex: 0,
				Content:    []byte(text),
			}},
		},
		{
			Kind:                  livekit.DataPacket_RELIABLE,
			ParticipantIdentity:   string(identity),
			DestinationIdentities: destinations,
			Value: &livekit.DataPacket_StreamTrailer{StreamTrailer: &livekit.DataStream_Trailer{
				StreamId: streamID,
			}},
		},
	}
}

func rpcRequestPacket(identity, destination, requestID, method, payload string) *livekit.DataPacket {
	return &livekit.DataPacket{
		Kind:                  livekit.DataPacket_RELIABLE,
		ParticipantIdentity:   identity,
		DestinationIdentities: []string{destination},
		Value: &livekit.DataPacket_RpcRequest{RpcRequest: &livekit.RpcRequest{
			Id:                requestID,
			Method:            method,
			Payload:           payload,
			ResponseTimeoutMs: 5000,
			Version:           1,
		}},
	}
}

func rpcResponsePacket(identity, destination, requestID, payload string) *livekit.DataPacket {
	return &livekit.DataPacket{
		Kind:                  livekit.DataPacket_RELIABLE,
		ParticipantIdentity:   identity,
		DestinationIdentities: []string{destination},
		Value: &livekit.DataPacket_RpcResponse{RpcResponse: &livekit.RpcResponse{
			RequestId: requestID,
			Value:     &livekit.RpcResponse_Payload{Payload: payload},
		}},
	}
}

// A text DataStream (Header, Chunk, Trailer) of a participant on A reaches B in order over the control connection.
// A third node that is not a destination does not receive the stream.
func TestRelayLinkDataPacket_TextStreamReachesPeerInOrder(t *testing.T) {
	a := newRelayTestNode(t, "alice")
	b := newRelayTestNode(t, "bob")
	c := newRelayTestNode(t, "carol")
	connectRelayTestNodes(t, a, b)
	connectRelayTestNodes(t, a, c)

	for _, dp := range textStreamPackets("alice", "stream-1", "hello stream", "bob") {
		sendFromLocal(t, a.local, dp)
	}

	require.Eventually(t, func() bool {
		return len(deliveredTo(t, b.local)) == 3
	}, 10*time.Second, 20*time.Millisecond)

	got := deliveredTo(t, b.local)
	require.NotNil(t, got[0].GetStreamHeader())
	require.Equal(t, "stream-1", got[0].GetStreamHeader().GetStreamId())
	require.Equal(t, "text/plain", got[0].GetStreamHeader().GetMimeType())
	require.NotNil(t, got[0].GetStreamHeader().GetTextHeader())
	require.Equal(t, "hello stream", string(got[1].GetStreamChunk().GetContent()))
	require.Equal(t, "stream-1", got[2].GetStreamTrailer().GetStreamId())
	require.Equal(t, 3, b.seen.count(fbs.EnvelopeBodyDataPacketRelay))

	require.Never(t, func() bool {
		return len(deliveredTo(t, c.local)) > 0 || c.seen.count(fbs.EnvelopeBodyDataPacketRelay) > 0
	}, 300*time.Millisecond, 20*time.Millisecond)
}

// An RPC request of a participant on A reaches only the destination on B. The response from B reaches A.
// A third node is not on the path.
func TestRelayLinkDataPacket_RpcRoundTrip(t *testing.T) {
	a := newRelayTestNode(t, "alice")
	b := newRelayTestNode(t, "bob")
	c := newRelayTestNode(t, "carol")
	connectRelayTestNodes(t, a, b)
	connectRelayTestNodes(t, a, c)
	connectRelayTestNodes(t, b, c)

	sendFromLocal(t, a.local, rpcRequestPacket("alice", "bob", "rpc-1", "greet", `{"n":"alice"}`))
	require.Eventually(t, func() bool {
		return len(deliveredTo(t, b.local)) == 1
	}, 10*time.Second, 20*time.Millisecond)

	req := deliveredTo(t, b.local)[0].GetRpcRequest()
	require.NotNil(t, req)
	require.Equal(t, "rpc-1", req.GetId())
	require.Equal(t, "greet", req.GetMethod())
	require.Equal(t, `{"n":"alice"}`, req.GetPayload())
	require.Equal(t, 1, b.seen.count(fbs.EnvelopeBodyDataPacketRelay))
	require.Zero(t, c.seen.count(fbs.EnvelopeBodyDataPacketRelay))

	sendFromLocal(t, b.local, rpcResponsePacket("bob", "alice", "rpc-1", `{"ok":true}`))
	require.Eventually(t, func() bool {
		return len(deliveredTo(t, a.local)) == 1
	}, 10*time.Second, 20*time.Millisecond)

	resp := deliveredTo(t, a.local)[0].GetRpcResponse()
	require.NotNil(t, resp)
	require.Equal(t, "rpc-1", resp.GetRequestId())
	require.Equal(t, `{"ok":true}`, resp.GetPayload())
	require.Zero(t, c.seen.count(fbs.EnvelopeBodyDataPacketRelay))
}

// An RPC without a destination identity is not relayed, and an RPC for a local-only destination stays local.
func TestRelayLinkDataPacket_RpcRequiresRemoteDestination(t *testing.T) {
	a := newRelayTestNode(t, "alice")
	b := newRelayTestNode(t, "bob")
	connectRelayTestNodes(t, a, b)

	sendFromLocal(t, a.local, &livekit.DataPacket{
		Kind:                livekit.DataPacket_RELIABLE,
		ParticipantIdentity: "alice",
		Value: &livekit.DataPacket_RpcRequest{RpcRequest: &livekit.RpcRequest{
			Id:     "rpc-none",
			Method: "noop",
		}},
	})
	sendFromLocal(t, a.local, rpcRequestPacket("alice", "alice", "rpc-self", "noop", ""))
	require.Never(t, func() bool {
		return b.seen.count(fbs.EnvelopeBodyDataPacketRelay) > 0
	}, 300*time.Millisecond, 20*time.Millisecond)
}

func sipDtmfPacket(identity livekit.ParticipantIdentity, digit string) *livekit.DataPacket {
	return &livekit.DataPacket{
		Kind:                livekit.DataPacket_RELIABLE,
		ParticipantIdentity: string(identity),
		Value: &livekit.DataPacket_SipDtmf{SipDtmf: &livekit.SipDTMF{
			Code:  uint32(digit[0]),
			Digit: digit,
		}},
	}
}

func transcriptionPacket(agentIdentity, transcribedIdentity, text string) *livekit.DataPacket {
	return &livekit.DataPacket{
		Kind:                livekit.DataPacket_RELIABLE,
		ParticipantIdentity: agentIdentity,
		Value: &livekit.DataPacket_Transcription{Transcription: &livekit.Transcription{
			TranscribedParticipantIdentity: transcribedIdentity,
			TrackId:                        "TR_mic",
			Segments: []*livekit.TranscriptionSegment{{
				Id:    "seg-1",
				Text:  text,
				Final: true,
			}},
		}},
	}
}

// SipDtmf of a local participant reaches the peer, matching the local onDataMessage forward rule.
func TestRelayLinkDataPacket_SipDtmfReachesPeer(t *testing.T) {
	a := newRelayTestNode(t, "alice")
	b := newRelayTestNode(t, "bob")
	connectRelayTestNodes(t, a, b)

	sendFromLocal(t, a.local, sipDtmfPacket("alice", "5"))
	require.Eventually(t, func() bool {
		return len(deliveredTo(t, b.local)) == 1
	}, 10*time.Second, 20*time.Millisecond)

	got := deliveredTo(t, b.local)[0].GetSipDtmf()
	require.NotNil(t, got)
	require.Equal(t, "5", got.GetDigit())
	require.Equal(t, 1, b.seen.count(fbs.EnvelopeBodyDataPacketRelay))
}

// Transcription from an agent reaches the peer. The same packet from a non-agent is not relayed,
// matching participant.onDataMessage's shouldForwardData rule.
func TestRelayLinkDataPacket_TranscriptionOnlyFromAgent(t *testing.T) {
	a := newRelayTestNode(t, "alice")
	b := newRelayTestNode(t, "bob")
	connectRelayTestNodes(t, a, b)

	sendFromLocal(t, a.local, transcriptionPacket("alice", "bob", "ignored"))
	require.Never(t, func() bool {
		return b.seen.count(fbs.EnvelopeBodyDataPacketRelay) > 0
	}, 300*time.Millisecond, 20*time.Millisecond)

	a.local.IsAgentReturns(true)
	sendFromLocal(t, a.local, transcriptionPacket("alice", "bob", "hello there"))
	require.Eventually(t, func() bool {
		return len(deliveredTo(t, b.local)) == 1
	}, 10*time.Second, 20*time.Millisecond)

	got := deliveredTo(t, b.local)[0].GetTranscription()
	require.NotNil(t, got)
	require.Equal(t, "bob", got.GetTranscribedParticipantIdentity())
	require.Equal(t, "hello there", got.GetSegments()[0].GetText())
	require.True(t, got.GetSegments()[0].GetFinal())
}
