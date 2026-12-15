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

package rtc

import (
	"testing"

	"github.com/pion/rtcp"
	"github.com/pion/rtp"
	"github.com/pion/webrtc/v4"
	"github.com/stretchr/testify/require"

	"github.com/livekit/protocol/livekit"
	"github.com/livekit/protocol/logger"

	"github.com/livekit/livekit-server/pkg/rtc/relaylink"
	"github.com/livekit/livekit-server/pkg/sfu/buffer"
	"github.com/livekit/livekit-server/pkg/sfu/mime"
	dd "github.com/livekit/livekit-server/pkg/sfu/rtpextension/dependencydescriptor"
)

func newRelayMediaTrack(t *testing.T, ti *livekit.TrackInfo) (*MediaTrack, *buffer.Factory) {
	t.Helper()
	factory := buffer.NewFactoryOfBufferFactory(500, 100).CreateBufferFactory()
	mt := NewMediaTrack(MediaTrackParams{
		ParticipantID:       "PA_remote",
		ParticipantIdentity: "remote",
		BufferFactory:       factory,
		Logger:              logger.GetLogger(),
		OnRTCP:              func([]rtcp.Packet) {},
	}, ti)
	return mt, factory
}

func opusRelayTrack(ssrc uint32) *relaylink.RelayTrackRemote {
	return relaylink.NewRelayTrackRemote(relaylink.RelayTrackRemoteParams{
		TrackID:  "TR_relay",
		StreamID: "stream",
		Kind:     webrtc.RTPCodecTypeAudio,
		Channel: relaylink.TrackChannelDTO{
			ChannelID:   1,
			SSRC:        ssrc,
			MimeType:    webrtc.MimeTypeOpus,
			PayloadType: 111,
			ClockRate:   48000,
			Channels:    2,
			HeaderExtensions: []webrtc.RTPHeaderExtensionParameter{
				{URI: "urn:ietf:params:rtp-hdrext:ssrc-audio-level", ID: 1},
			},
		},
	})
}

func redRelayTrack(ssrc uint32) *relaylink.RelayTrackRemote {
	return relaylink.NewRelayTrackRemote(relaylink.RelayTrackRemoteParams{
		TrackID:  "TR_relay_red",
		StreamID: "stream",
		Kind:     webrtc.RTPCodecTypeAudio,
		Channel: relaylink.TrackChannelDTO{
			ChannelID:   1,
			SSRC:        ssrc,
			MimeType:    mime.MimeTypeRED.String(),
			PayloadType: 63,
			ClockRate:   48000,
			Channels:    2,
			Fmtp:        "111/111",
			HeaderExtensions: []webrtc.RTPHeaderExtensionParameter{
				{URI: "urn:ietf:params:rtp-hdrext:ssrc-audio-level", ID: 1},
			},
		},
	})
}

func TestRelayHeaderExtensionsDropsDependencyDescriptor(t *testing.T) {
	exts := []webrtc.RTPHeaderExtensionParameter{
		{URI: "urn:ietf:params:rtp-hdrext:sdes:mid", ID: 1},
		{URI: dd.ExtensionURI, ID: 4},
		{URI: "http://www.webrtc.org/experiments/rtp-hdrext/abs-send-time", ID: 2},
	}
	got := relayHeaderExtensions(exts)
	require.Equal(t, []webrtc.RTPHeaderExtensionParameter{
		{URI: "urn:ietf:params:rtp-hdrext:sdes:mid", ID: 1},
		{URI: "http://www.webrtc.org/experiments/rtp-hdrext/abs-send-time", ID: 2},
	}, got)
	require.Nil(t, relayHeaderExtensions(nil))
}

// Relayed video Bind must not enable the DD parser: a packet whose DD extension fails to re-parse
// would otherwise be dropped before VP8 keyframe detection.
func TestMediaTrackAddRelayReceiverIgnoresDependencyDescriptor(t *testing.T) {
	mt, factory := newRelayMediaTrack(t, &livekit.TrackInfo{
		Sid:  "TR_relay_v",
		Name: "cam",
		Type: livekit.TrackType_VIDEO,
	})
	track := relaylink.NewRelayTrackRemote(relaylink.RelayTrackRemoteParams{
		TrackID:  "TR_relay_v",
		StreamID: "stream",
		Kind:     webrtc.RTPCodecTypeVideo,
		Channel: relaylink.TrackChannelDTO{
			ChannelID:   1,
			SSRC:        99,
			MimeType:    webrtc.MimeTypeVP8,
			PayloadType: 96,
			ClockRate:   90000,
			HeaderExtensions: []webrtc.RTPHeaderExtensionParameter{
				{URI: dd.ExtensionURI, ID: 4},
				{URI: "http://www.webrtc.org/experiments/rtp-hdrext/abs-send-time", ID: 2},
			},
		},
	})

	_, err := mt.AddRelayReceiver(track)
	require.NoError(t, err)
	wr := mt.Receiver(mime.MimeTypeVP8)
	require.NotNil(t, wr)
	for _, ext := range wr.HeaderExtensions() {
		require.NotEqual(t, dd.ExtensionURI, ext.URI)
	}

	// VP8 keyframe payload: S=1, no X bit, then P=0 (keyframe) in the first payload byte after descriptor
	pkt := rtp.Packet{
		Header: rtp.Header{
			Version:        2,
			PayloadType:    96,
			SequenceNumber: 1,
			Timestamp:      90000,
			SSRC:           99,
		},
		Payload: []byte{0x10, 0x00, 0x00, 0x9d, 0x01, 0x2a},
	}
	require.NoError(t, pkt.SetExtension(4, []byte{0xff})) // truncated DD; would fail if the parser were enabled
	raw, err := pkt.Marshal()
	require.NoError(t, err)

	buff := factory.GetBuffer(99)
	require.NotNil(t, buff)
	_, err = buff.Write(raw)
	require.NoError(t, err)
	require.Equal(t, uint32(1), buff.GetStats().Packets)
	require.Equal(t, uint32(1), buff.GetStats().KeyFrames)
}

func TestMediaTrackAddRelayReceiverBindsBuffer(t *testing.T) {
	mt, factory := newRelayMediaTrack(t, &livekit.TrackInfo{
		Sid:  "TR_relay",
		Name: "mic",
		Type: livekit.TrackType_AUDIO,
	})
	track := opusRelayTrack(4321)

	newCodec, err := mt.AddRelayReceiver(track)
	require.NoError(t, err)
	require.True(t, newCodec)

	wr := mt.Receiver(mime.MimeTypeOpus)
	require.NotNil(t, wr)
	require.Equal(t, mime.MimeTypeOpus, wr.Mime())
	require.Equal(t, relayHeaderExtensions(track.HeaderExtensions()), wr.HeaderExtensions())

	buff := factory.GetBuffer(4321)
	require.NotNil(t, buff)
	require.Equal(t, uint32(4321), buff.GetMediaSSRC())
	require.Equal(t, uint32(48000), buff.GetClockRate())

	// the bound buffer parses relayed RTP straight away (not queued as pending) and counts it
	pkt := rtp.Packet{
		Header: rtp.Header{
			Version:        2,
			PayloadType:    111,
			SequenceNumber: 7,
			Timestamp:      960,
			SSRC:           4321,
		},
		Payload: []byte{1, 2, 3},
	}
	raw, err := pkt.Marshal()
	require.NoError(t, err)
	_, err = buff.Write(raw)
	require.NoError(t, err)
	require.Equal(t, uint32(1), buff.GetStats().Packets)
}

// A sender report received over a channel reaches the buffer of that channel, and the track reports it for its
// layer, so the relayed layer is timed like the publisher's own (A/V sync).
func TestMediaTrackRelaySenderReportAppliesToBuffer(t *testing.T) {
	mt, factory := newRelayMediaTrack(t, &livekit.TrackInfo{
		Sid:  "TR_relay",
		Name: "mic",
		Type: livekit.TrackType_AUDIO,
	})
	track := opusRelayTrack(4321)
	_, err := mt.AddRelayReceiver(track)
	require.NoError(t, err)

	require.Nil(t, mt.SenderReportData(0))

	// a sender report is only kept once the stream has a packet: MediaRtp and SenderReport share a connection,
	// so the packet always comes first
	raw, err := (&rtp.Packet{
		Header:  rtp.Header{Version: 2, PayloadType: 111, SequenceNumber: 7, Timestamp: 960, SSRC: 4321},
		Payload: []byte{1, 2, 3},
	}).Marshal()
	require.NoError(t, err)
	require.NoError(t, mt.WriteRelayRTP(track.ChannelID(), raw))

	sr := &livekit.RTCPSenderReportState{
		RtpTimestamp: 96000,
		NtpTimestamp: 0xE1A2B3C4D5E6F708,
		Packets:      5,
		Octets:       500,
	}
	require.NoError(t, mt.WriteRelaySenderReport(track.ChannelID(), sr))

	buff := factory.GetBuffer(4321)
	require.NotNil(t, buff)
	got := buff.GetSenderReportData()
	require.NotNil(t, got)
	require.Equal(t, sr.RtpTimestamp, got.RtpTimestamp)
	require.Equal(t, sr.NtpTimestamp, got.NtpTimestamp)

	// the track reports the same state for its layer
	reported := mt.SenderReportData(0)
	require.NotNil(t, reported)
	require.Equal(t, sr.RtpTimestamp, reported.RtpTimestamp)
	require.Equal(t, sr.NtpTimestamp, reported.NtpTimestamp)

	// a channel this track does not have is an error
	require.Error(t, mt.WriteRelaySenderReport(track.ChannelID()+1, sr))
}

func TestMediaTrackAddRelayReceiverSameCodec(t *testing.T) {
	mt, factory := newRelayMediaTrack(t, &livekit.TrackInfo{
		Sid:  "TR_relay",
		Type: livekit.TrackType_AUDIO,
	})

	newCodec, err := mt.AddRelayReceiver(opusRelayTrack(1000))
	require.NoError(t, err)
	require.True(t, newCodec)
	first := mt.Receiver(mime.MimeTypeOpus)
	require.NotNil(t, first)

	// a second stream of the same codec would take the same layer, so it is rejected
	// and the buffer it created is released
	newCodec, err = mt.AddRelayReceiver(opusRelayTrack(2000))
	require.Error(t, err)
	require.False(t, newCodec)
	require.Same(t, first, mt.Receiver(mime.MimeTypeOpus))
	require.Nil(t, factory.GetBuffer(2000))

	// re-adding the SSRC of the live stream must not close the buffer it is still reading from
	_, err = mt.AddRelayReceiver(opusRelayTrack(1000))
	require.Error(t, err)
	require.NotNil(t, factory.GetBuffer(1000))
}
