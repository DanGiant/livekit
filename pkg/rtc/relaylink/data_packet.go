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

package relaylink

import (
	"github.com/livekit/protocol/livekit"

	"github.com/livekit/livekit-server/pkg/rtc/relaylink/fbs"
)

// Values of DataPacketRelayDTO.PacketValueType, so a receiver can route without decoding the protobuf.
const (
	DataPacketValueUnknown       byte = 0
	DataPacketValueUser          byte = 1
	DataPacketValueChat          byte = 2
	DataPacketValueStreamHeader  byte = 3
	DataPacketValueStreamChunk   byte = 4
	DataPacketValueStreamTrailer byte = 5
	DataPacketValueRpcRequest    byte = 6
	DataPacketValueRpcAck        byte = 7
	DataPacketValueRpcResponse   byte = 8
	DataPacketValueSipDtmf       byte = 9
	DataPacketValueTranscription byte = 10
)

// DataPacketRelayDTO is the internal form of a DataPacketRelay FlatBuffer body. DataPacketProto is the
// proto.Marshal of the livekit.DataPacket, so every oneof payload survives the hop unchanged.
type DataPacketRelayDTO struct {
	RoomID                uint32
	Kind                  livekit.DataPacket_Kind
	SenderIdentity        string
	SenderSID             string
	DestinationIdentities []string
	DestinationSIDs       []string
	Nonce                 []byte
	PacketValueType       byte
	DataPacketProto       []byte
}

// EncodeDataPacketRelay builds a RelayEnvelope carrying DataPacketRelay for dto.RoomID.
func EncodeDataPacketRelay(seq uint64, dto DataPacketRelayDTO) *fbs.RelayEnvelopeT {
	return newEnvelope(seq, dto.RoomID, fbs.EnvelopeBodyDataPacketRelay, &fbs.DataPacketRelayT{
		RoomId:                dto.RoomID,
		Kind:                  byte(dto.Kind),
		SenderIdentity:        dto.SenderIdentity,
		SenderSid:             dto.SenderSID,
		DestinationIdentities: dto.DestinationIdentities,
		DestinationSids:       dto.DestinationSIDs,
		Nonce:                 dto.Nonce,
		PacketValueType:       dto.PacketValueType,
		DataPacketProto:       dto.DataPacketProto,
	})
}

// DecodeDataPacketRelay extracts DataPacketRelayDTO from a RelayEnvelope.
func DecodeDataPacketRelay(env *fbs.RelayEnvelopeT) (DataPacketRelayDTO, error) {
	body, err := envelopeBody[*fbs.DataPacketRelayT](env, fbs.EnvelopeBodyDataPacketRelay)
	if err != nil {
		return DataPacketRelayDTO{}, err
	}
	return DataPacketRelayDTO{
		RoomID:                body.RoomId,
		Kind:                  livekit.DataPacket_Kind(body.Kind),
		SenderIdentity:        body.SenderIdentity,
		SenderSID:             body.SenderSid,
		DestinationIdentities: body.DestinationIdentities,
		DestinationSIDs:       body.DestinationSids,
		Nonce:                 body.Nonce,
		PacketValueType:       body.PacketValueType,
		DataPacketProto:       body.DataPacketProto,
	}, nil
}

// DataPacketTypeLabel returns the prometheus type label of PacketValueType.
func DataPacketTypeLabel(v byte) string {
	switch v {
	case DataPacketValueUser:
		return "user"
	case DataPacketValueChat:
		return "chat"
	case DataPacketValueStreamHeader:
		return "stream_header"
	case DataPacketValueStreamChunk:
		return "stream_chunk"
	case DataPacketValueStreamTrailer:
		return "stream_trailer"
	case DataPacketValueRpcRequest:
		return "rpc_request"
	case DataPacketValueRpcAck:
		return "rpc_ack"
	case DataPacketValueRpcResponse:
		return "rpc_response"
	case DataPacketValueSipDtmf:
		return "sip_dtmf"
	case DataPacketValueTranscription:
		return "transcription"
	default:
		return "unknown"
	}
}
