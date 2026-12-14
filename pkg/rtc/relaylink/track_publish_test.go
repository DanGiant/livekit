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
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/livekit/protocol/livekit"

	"github.com/livekit/livekit-server/pkg/rtc/relaylink/fbs"
)

func TestTrackPublishRoundTrip(t *testing.T) {
	in := TrackPublishDTO{
		RoomID:         RoomID("room"),
		ParticipantSID: "PA_alice",
		Track: &livekit.TrackInfo{
			Sid:      "TR_mic",
			Name:     "mic",
			Type:     livekit.TrackType_AUDIO,
			Source:   livekit.TrackSource_MICROPHONE,
			MimeType: "audio/opus",
		},
		Channels: []TrackChannelDTO{opusChannelForTest()},
	}

	payload, err := EncodeEnvelope(EncodeTrackPublish(3, in))
	require.NoError(t, err)
	env, err := DecodeEnvelope(payload)
	require.NoError(t, err)
	require.Equal(t, fbs.EnvelopeBodyTrackPublish, env.Body.Type)
	require.Equal(t, in.RoomID, env.RoomId)

	out, err := DecodeTrackPublish(env)
	require.NoError(t, err)
	require.Equal(t, in.RoomID, out.RoomID)
	require.Equal(t, in.ParticipantSID, out.ParticipantSID)
	require.Equal(t, in.Track.Sid, out.Track.Sid)
	require.Equal(t, in.Track.Name, out.Track.Name)
	require.Equal(t, in.Track.Type, out.Track.Type)
	require.Equal(t, in.Track.Source, out.Track.Source)
	require.Equal(t, in.Track.MimeType, out.Track.MimeType)
	require.Equal(t, in.Channels, out.Channels)
}

func TestDecodeTrackPublishRejectsIncomplete(t *testing.T) {
	noTrack := EncodeTrackPublish(0, TrackPublishDTO{RoomID: 1, Channels: []TrackChannelDTO{opusChannelForTest()}})
	noTrack.Body.Value.(*fbs.TrackPublishT).Track = nil
	_, err := DecodeTrackPublish(noTrack)
	require.ErrorIs(t, err, ErrNoTrackInfo)

	noChannels := EncodeTrackPublish(0, TrackPublishDTO{RoomID: 1, Track: &livekit.TrackInfo{Sid: "TR_1"}})
	_, err = DecodeTrackPublish(noChannels)
	require.ErrorIs(t, err, ErrNoTrackChannels)

	_, err = DecodeTrackPublish(EncodeParticipantLeave(0, ParticipantLeaveDTO{RoomID: 1}))
	require.ErrorIs(t, err, ErrBadEnvelope)
}

func opusChannelForTest() TrackChannelDTO {
	return TrackChannelDTO{
		ChannelID:   7,
		MediaConn:   0,
		SSRC:        4321,
		MimeType:    "audio/opus",
		PayloadType: 111,
		ClockRate:   48000,
		Channels:    2,
	}
}
