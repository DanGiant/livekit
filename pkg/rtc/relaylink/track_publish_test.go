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

func TestTrackPublish_VideoLayersKeepDimensions(t *testing.T) {
	in := TrackPublishDTO{
		RoomID:         9,
		ParticipantSID: "PA_bob",
		Track: &livekit.TrackInfo{
			Sid:       "TR_cam",
			Type:      livekit.TrackType_VIDEO,
			Source:    livekit.TrackSource_CAMERA,
			Width:     1280,
			Height:    720,
			Simulcast: true,
			MimeType:  "video/VP8",
			Layers: []*livekit.VideoLayer{
				{Quality: livekit.VideoQuality_LOW, Width: 320, Height: 180, Bitrate: 160000, Ssrc: 1},
				{Quality: livekit.VideoQuality_HIGH, Width: 1280, Height: 720, Bitrate: 1700000, Ssrc: 3},
			},
		},
		Channels: []TrackChannelDTO{
			{ChannelID: 10, MediaConn: 1, SSRC: 1, Quality: livekit.VideoQuality_LOW, MimeType: "video/VP8", PayloadType: 96, ClockRate: 90000, Width: 320, Height: 180, Bitrate: 160000},
			{ChannelID: 12, MediaConn: 1, SSRC: 3, Quality: livekit.VideoQuality_HIGH, MimeType: "video/VP8", PayloadType: 96, ClockRate: 90000, Width: 1280, Height: 720, Bitrate: 1700000},
		},
	}

	out, err := DecodeTrackPublish(EncodeTrackPublish(1, in))
	require.NoError(t, err)
	require.Len(t, out.Track.Layers, 2)
	require.Equal(t, uint32(320), out.Track.Layers[0].Width)
	require.Equal(t, uint32(180), out.Track.Layers[0].Height)
	require.Equal(t, uint32(160000), out.Track.Layers[0].Bitrate)
	require.Equal(t, uint32(1), out.Track.Layers[0].Ssrc)
	require.Equal(t, uint32(1280), out.Track.Layers[1].Width)
	require.Equal(t, uint32(1700000), out.Track.Layers[1].Bitrate)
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
