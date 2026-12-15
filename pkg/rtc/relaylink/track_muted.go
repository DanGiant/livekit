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

// TrackMutedDTO is the internal form of a TrackMuted FlatBuffer body. The origin sends it when a relayed track is
// muted or unmuted. The peer applies it to the RelayIn track of that SID.
type TrackMutedDTO struct {
	RoomID   uint32
	TrackSID string
	Muted    bool
}

// EncodeTrackMuted builds a RelayEnvelope carrying TrackMuted for dto.RoomID.
func EncodeTrackMuted(seq uint64, dto TrackMutedDTO) *fbs.RelayEnvelopeT {
	return newEnvelope(seq, dto.RoomID, fbs.EnvelopeBodyTrackMuted, &fbs.TrackMutedT{
		RoomId:   dto.RoomID,
		TrackSid: dto.TrackSID,
		Muted:    dto.Muted,
	})
}

// DecodeTrackMuted extracts TrackMutedDTO from a RelayEnvelope.
func DecodeTrackMuted(env *fbs.RelayEnvelopeT) (TrackMutedDTO, error) {
	body, err := envelopeBody[*fbs.TrackMutedT](env, fbs.EnvelopeBodyTrackMuted)
	if err != nil {
		return TrackMutedDTO{}, err
	}
	return TrackMutedDTO{
		RoomID:   body.RoomId,
		TrackSID: body.TrackSid,
		Muted:    body.Muted,
	}, nil
}
