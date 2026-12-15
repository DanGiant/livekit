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
	// channels carry the live SSRC and layer dimensions; merge them into Track.Layers
	enrichTrackLayersFromChannels(dto.Track, dto.Channels)
	return dto, nil
}

// enrichTrackLayersFromChannels fills TrackInfo.Layers with SSRC/width/height/bitrate from channels.
func enrichTrackLayersFromChannels(track *livekit.TrackInfo, channels []TrackChannelDTO) {
	if track == nil || len(channels) == 0 {
		return
	}
	byQuality := make(map[livekit.VideoQuality]*livekit.VideoLayer, len(track.Layers))
	for _, layer := range track.Layers {
		if layer != nil {
			byQuality[layer.Quality] = layer
		}
	}
	for _, ch := range channels {
		layer := byQuality[ch.Quality]
		if layer == nil {
			layer = &livekit.VideoLayer{Quality: ch.Quality}
			track.Layers = append(track.Layers, layer)
			byQuality[ch.Quality] = layer
		}
		if ch.SSRC != 0 {
			layer.Ssrc = ch.SSRC
		}
		if ch.Width != 0 {
			layer.Width = ch.Width
		}
		if ch.Height != 0 {
			layer.Height = ch.Height
		}
		if ch.Bitrate != 0 {
			layer.Bitrate = ch.Bitrate
		}
	}
}
