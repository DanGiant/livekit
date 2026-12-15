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

// KeyFrameRequestDTO is the internal form of a KeyFrameRequest FlatBuffer body. The receiving node sends it
// when a relayed video track needs a keyframe (PLI / FIR from its local subscribers). The origin node answers
// by requesting a keyframe from the publisher of that channel.
type KeyFrameRequestDTO struct {
	ChannelID uint32
}

// EncodeKeyFrameRequest builds a RelayEnvelope carrying KeyFrameRequest for roomID.
func EncodeKeyFrameRequest(seq uint64, roomID uint32, dto KeyFrameRequestDTO) *fbs.RelayEnvelopeT {
	return newEnvelope(seq, roomID, fbs.EnvelopeBodyKeyFrameRequest, &fbs.KeyFrameRequestT{
		ChannelId: dto.ChannelID,
	})
}

// DecodeKeyFrameRequest extracts KeyFrameRequestDTO from a RelayEnvelope.
func DecodeKeyFrameRequest(env *fbs.RelayEnvelopeT) (KeyFrameRequestDTO, error) {
	body, err := envelopeBody[*fbs.KeyFrameRequestT](env, fbs.EnvelopeBodyKeyFrameRequest)
	if err != nil {
		return KeyFrameRequestDTO{}, err
	}
	return KeyFrameRequestDTO{ChannelID: body.ChannelId}, nil
}
