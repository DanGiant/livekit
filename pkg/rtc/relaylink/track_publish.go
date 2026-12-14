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
	"errors"

	"github.com/livekit/protocol/livekit"

	"github.com/livekit/livekit-server/pkg/rtc/relaylink/fbs"
)

var (
	ErrNoTrackInfo     = errors.New("relaylink: TrackPublish without track info")
	ErrNoTrackChannels = errors.New("relaylink: TrackPublish without channels")
)

// TrackPublishDTO is the internal form of a TrackPublish FlatBuffer body. It announces a track of a
// participant: Channels say which link channels carry its RTP and how to parse it.
type TrackPublishDTO struct {
	RoomID         uint32
	ParticipantSID livekit.ParticipantID
	Track          *livekit.TrackInfo
	Channels       []TrackChannelDTO
}

func EncodeTrackPublish(seq uint64, dto TrackPublishDTO) *fbs.RelayEnvelopeT {
	body := &fbs.TrackPublishT{
		RoomId:         dto.RoomID,
		ParticipantSid: string(dto.ParticipantSID),
		Track:          TrackInfoToFb(dto.Track),
	}
	for _, ch := range dto.Channels {
		body.Channels = append(body.Channels, TrackChannelToFb(ch))
	}
	return newEnvelope(seq, dto.RoomID, fbs.EnvelopeBodyTrackPublish, body)
}

func DecodeTrackPublish(env *fbs.RelayEnvelopeT) (TrackPublishDTO, error) {
	body, err := envelopeBody[*fbs.TrackPublishT](env, fbs.EnvelopeBodyTrackPublish)
	if err != nil {
		return TrackPublishDTO{}, err
	}
	track := TrackInfoFromFb(body.Track)
	if track == nil {
		return TrackPublishDTO{}, ErrNoTrackInfo
	}
	dto := TrackPublishDTO{
		RoomID:         body.RoomId,
		ParticipantSID: livekit.ParticipantID(body.ParticipantSid),
		Track:          track,
	}
	for _, ch := range body.Channels {
		if ch == nil {
			continue
		}
		dto.Channels = append(dto.Channels, TrackChannelFromFb(ch))
	}
	if len(dto.Channels) == 0 {
		return TrackPublishDTO{}, ErrNoTrackChannels
	}
	return dto, nil
}
