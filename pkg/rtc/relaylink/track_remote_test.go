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

	flatbuffers "github.com/google/flatbuffers/go"
	"github.com/pion/webrtc/v4"
	"github.com/stretchr/testify/require"

	"github.com/livekit/protocol/livekit"

	"github.com/livekit/livekit-server/pkg/rtc/relaylink/fbs"
)

func opusChannel() TrackChannelDTO {
	return TrackChannelDTO{
		ChannelID:   1,
		MediaConn:   0,
		SSRC:        4321,
		Quality:     livekit.VideoQuality_HIGH,
		MimeType:    webrtc.MimeTypeOpus,
		PayloadType: 111,
		ClockRate:   48000,
		Channels:    2,
		Fmtp:        "minptime=10;useinbandfec=1",
		HeaderExtensions: []webrtc.RTPHeaderExtensionParameter{
			{URI: "urn:ietf:params:rtp-hdrext:ssrc-audio-level", ID: 1},
			{URI: "http://www.webrtc.org/experiments/rtp-hdrext/abs-send-time", ID: 3},
		},
	}
}

func TestTrackChannelFbRoundTrip(t *testing.T) {
	in := opusChannel()

	builder := flatbuffers.NewBuilder(0)
	builder.Finish(TrackChannelToFb(in).Pack(builder))
	out := TrackChannelFromFb(fbs.GetRootAsTrackChannel(builder.FinishedBytes(), 0).UnPack())

	require.Equal(t, in, out)
}

func TestTrackChannelFromFbNilExtensionIgnored(t *testing.T) {
	fb := TrackChannelToFb(opusChannel())
	fb.HeaderExtensions = append(fb.HeaderExtensions, nil)

	out := TrackChannelFromFb(fb)
	require.Len(t, out.HeaderExtensions, 2)
}

func TestRelayTrackRemoteFromChannel(t *testing.T) {
	ch := opusChannel()
	track := NewRelayTrackRemote(RelayTrackRemoteParams{
		TrackID:  "TR_relay",
		StreamID: "stream",
		Kind:     webrtc.RTPCodecTypeAudio,
		Channel:  ch,
	})

	require.Equal(t, "TR_relay", track.ID())
	require.Equal(t, "stream", track.StreamID())
	require.Equal(t, "stream TR_relay", track.Msid())
	require.Equal(t, "", track.RID())
	require.Equal(t, webrtc.SSRC(4321), track.SSRC())
	require.Equal(t, webrtc.RTPCodecTypeAudio, track.Kind())
	require.Nil(t, track.RTCTrack())
	require.Equal(t, uint32(1), track.ChannelID())
	require.Equal(t, uint32(0), track.MediaConn())

	codec := track.Codec()
	require.Equal(t, webrtc.PayloadType(111), codec.PayloadType)
	require.Equal(t, webrtc.MimeTypeOpus, codec.MimeType)
	require.Equal(t, uint32(48000), codec.ClockRate)
	require.Equal(t, uint16(2), codec.Channels)
	require.Equal(t, ch.Fmtp, codec.SDPFmtpLine)
	require.Equal(t, ch.HeaderExtensions, track.HeaderExtensions())
}

func TestRelayTrackRemoteCopiesHeaderExtensions(t *testing.T) {
	ch := opusChannel()
	track := NewRelayTrackRemote(RelayTrackRemoteParams{Channel: ch})

	// mutating the source slice must not change the track
	ch.HeaderExtensions[0].ID = 99
	require.Equal(t, 1, track.HeaderExtensions()[0].ID)
}
