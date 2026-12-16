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

// ConnectionQualityUpdateDTO is the internal form of a ConnectionQualityUpdate FlatBuffer body. Updates carry the
// connection quality of the origin's participants that are relayed to the peer; the peer applies each one to the
// RelayIn of its ParticipantSid.
type ConnectionQualityUpdateDTO struct {
	RoomID  uint32
	Updates []*livekit.ConnectionQualityInfo
}

// EncodeConnectionQualityUpdate builds a RelayEnvelope carrying ConnectionQualityUpdate for dto.RoomID.
func EncodeConnectionQualityUpdate(seq uint64, dto ConnectionQualityUpdateDTO) *fbs.RelayEnvelopeT {
	updates := make([]*fbs.ConnectionQualityInfoFbT, 0, len(dto.Updates))
	for _, info := range dto.Updates {
		if info == nil {
			continue
		}
		updates = append(updates, &fbs.ConnectionQualityInfoFbT{
			ParticipantSid: info.ParticipantSid,
			Quality:        byte(info.Quality),
			Score:          info.Score,
		})
	}
	return newEnvelope(seq, dto.RoomID, fbs.EnvelopeBodyConnectionQualityUpdate, &fbs.ConnectionQualityUpdateT{
		RoomId:  dto.RoomID,
		Updates: updates,
	})
}

// DecodeConnectionQualityUpdate extracts ConnectionQualityUpdateDTO from a RelayEnvelope. Entries without a
// participant SID are dropped.
func DecodeConnectionQualityUpdate(env *fbs.RelayEnvelopeT) (ConnectionQualityUpdateDTO, error) {
	body, err := envelopeBody[*fbs.ConnectionQualityUpdateT](env, fbs.EnvelopeBodyConnectionQualityUpdate)
	if err != nil {
		return ConnectionQualityUpdateDTO{}, err
	}
	out := ConnectionQualityUpdateDTO{
		RoomID:  body.RoomId,
		Updates: make([]*livekit.ConnectionQualityInfo, 0, len(body.Updates)),
	}
	for _, u := range body.Updates {
		if u == nil || u.ParticipantSid == "" {
			continue
		}
		out.Updates = append(out.Updates, &livekit.ConnectionQualityInfo{
			ParticipantSid: u.ParticipantSid,
			Quality:        livekit.ConnectionQuality(u.Quality),
			Score:          u.Score,
		})
	}
	return out, nil
}
