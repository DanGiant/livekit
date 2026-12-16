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
	"fmt"

	flatbuffers "github.com/google/flatbuffers/go"

	"github.com/livekit/livekit-server/pkg/rtc/relaylink/fbs"
	"time"

	"github.com/livekit/livekit-server/pkg/telemetry/prometheus"
)

// MediaRtpDTO is the application view of a MediaRtp envelope body.
type MediaRtpDTO struct {
	ChannelID  uint32
	SendTimeUs uint64
	Layer      byte
	Keyframe   bool
	Marker     bool
	RTPPacket  []byte
}

// EncodeMediaRtp builds a RelayEnvelope carrying MediaRtp. Seq is caller-assigned (0 is fine for media).
func EncodeMediaRtp(seq uint64, roomID uint32, dto MediaRtpDTO) *fbs.RelayEnvelopeT {
	return newEnvelope(seq, roomID, fbs.EnvelopeBodyMediaRtp, &fbs.MediaRtpT{
		ChannelId:  dto.ChannelID,
		SendTimeUs: dto.SendTimeUs,
		Layer:      dto.Layer,
		Keyframe:   dto.Keyframe,
		Marker:     dto.Marker,
		RtpPacket:  dto.RTPPacket,
	})
}

// DecodeMediaRtp extracts MediaRtpDTO from a RelayEnvelope.
func DecodeMediaRtp(env *fbs.RelayEnvelopeT) (MediaRtpDTO, error) {
	body, err := envelopeBody[*fbs.MediaRtpT](env, fbs.EnvelopeBodyMediaRtp)
	if err != nil {
		return MediaRtpDTO{}, err
	}
	return MediaRtpDTO{
		ChannelID:  body.ChannelId,
		SendTimeUs: body.SendTimeUs,
		Layer:      body.Layer,
		Keyframe:   body.Keyframe,
		Marker:     body.Marker,
		RTPPacket:  body.RtpPacket,
	}, nil
}

// encodeMediaRtpPayload packs a MediaRtp RelayEnvelope into builder and returns FinishedBytes.
// The returned slice is valid only until the next Reset of builder.
func encodeMediaRtpPayload(
	builder *flatbuffers.Builder,
	seq uint64,
	roomID uint32,
	dto MediaRtpDTO,
) ([]byte, error) {
	if builder == nil {
		return nil, ErrNilEnvelope
	}
	start := time.Now()
	builder.Reset()

	rtpOff := builder.CreateByteVector(dto.RTPPacket)

	fbs.MediaRtpStart(builder)
	fbs.MediaRtpAddChannelId(builder, dto.ChannelID)
	fbs.MediaRtpAddSendTimeUs(builder, dto.SendTimeUs)
	fbs.MediaRtpAddLayer(builder, dto.Layer)
	fbs.MediaRtpAddKeyframe(builder, dto.Keyframe)
	fbs.MediaRtpAddMarker(builder, dto.Marker)
	fbs.MediaRtpAddRtpPacket(builder, rtpOff)
	mediaOff := fbs.MediaRtpEnd(builder)

	fbs.RelayEnvelopeStart(builder)
	fbs.RelayEnvelopeAddSeq(builder, seq)
	fbs.RelayEnvelopeAddRoomId(builder, roomID)
	fbs.RelayEnvelopeAddBodyType(builder, fbs.EnvelopeBodyMediaRtp)
	fbs.RelayEnvelopeAddBody(builder, mediaOff)
	envOff := fbs.RelayEnvelopeEnd(builder)
	fbs.FinishRelayEnvelopeBuffer(builder, envOff)

	payload := builder.FinishedBytes()
	if len(payload) == 0 {
		return nil, ErrEnvelopeEmpty
	}
	if len(payload) > MaxEnvelopeSize {
		return nil, fmt.Errorf("%w: %d", ErrEnvelopeTooLarge, len(payload))
	}
	prometheus.RecordRelayFbEncode(time.Since(start))
	return payload, nil
}
