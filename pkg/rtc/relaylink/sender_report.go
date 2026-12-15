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
	"github.com/livekit/livekit-server/pkg/rtc/relaylink/fbs"
)

// SenderReportDTO is the internal form of a SenderReport FlatBuffer body. It carries the RTCP sender report of a
// relayed layer, so the receiving node can align the timestamps of that layer with the other tracks of the
// publisher (A/V sync). RTPTime and NTPTime are the pair the publisher's RTCP sender report maps.
type SenderReportDTO struct {
	ChannelID uint32
	RTPTime   uint32
	NTPTime   uint64
	Packets   uint32
	Octets    uint32
}

// EncodeSenderReport builds a RelayEnvelope carrying SenderReport for roomID.
func EncodeSenderReport(seq uint64, roomID uint32, dto SenderReportDTO) *fbs.RelayEnvelopeT {
	return newEnvelope(seq, roomID, fbs.EnvelopeBodySenderReport, &fbs.SenderReportT{
		ChannelId: dto.ChannelID,
		RtpTime:   dto.RTPTime,
		NtpTime:   dto.NTPTime,
		Packets:   dto.Packets,
		Octets:    dto.Octets,
	})
}

// DecodeSenderReport extracts SenderReportDTO from a RelayEnvelope.
func DecodeSenderReport(env *fbs.RelayEnvelopeT) (SenderReportDTO, error) {
	body, err := envelopeBody[*fbs.SenderReportT](env, fbs.EnvelopeBodySenderReport)
	if err != nil {
		return SenderReportDTO{}, err
	}
	return SenderReportDTO{
		ChannelID: body.ChannelId,
		RTPTime:   body.RtpTime,
		NTPTime:   body.NtpTime,
		Packets:   body.Packets,
		Octets:    body.Octets,
	}, nil
}
