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

// LayerSubscriptionDTO is the internal form of a LayerSubscription FlatBuffer body. The receiving node sends it
// when the qualities its local subscribers want from a relayed track change. Qualities lists every quality the
// origin should send; an empty list means nothing is wanted.
type LayerSubscriptionDTO struct {
	TrackSID  string
	Qualities []livekit.VideoQuality
}

// EncodeLayerSubscription builds a RelayEnvelope carrying LayerSubscription for roomID.
func EncodeLayerSubscription(seq uint64, roomID uint32, dto LayerSubscriptionDTO) *fbs.RelayEnvelopeT {
	qualities := make([]fbs.VideoQuality, 0, len(dto.Qualities))
	for _, q := range dto.Qualities {
		qualities = append(qualities, fbs.VideoQuality(q))
	}
	return newEnvelope(seq, roomID, fbs.EnvelopeBodyLayerSubscription, &fbs.LayerSubscriptionT{
		TrackSid:  dto.TrackSID,
		Qualities: qualities,
	})
}

// DecodeLayerSubscription extracts LayerSubscriptionDTO from a RelayEnvelope.
func DecodeLayerSubscription(env *fbs.RelayEnvelopeT) (LayerSubscriptionDTO, error) {
	body, err := envelopeBody[*fbs.LayerSubscriptionT](env, fbs.EnvelopeBodyLayerSubscription)
	if err != nil {
		return LayerSubscriptionDTO{}, err
	}
	qualities := make([]livekit.VideoQuality, 0, len(body.Qualities))
	for _, q := range body.Qualities {
		qualities = append(qualities, livekit.VideoQuality(q))
	}
	return LayerSubscriptionDTO{TrackSID: body.TrackSid, Qualities: qualities}, nil
}
