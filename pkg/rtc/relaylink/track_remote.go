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
	"github.com/pion/webrtc/v4"

	"github.com/livekit/protocol/livekit"

	"github.com/livekit/livekit-server/pkg/rtc/relaylink/fbs"
	"github.com/livekit/livekit-server/pkg/sfu"
)

// TrackChannelDTO is the internal form of a TrackChannel FlatBuffer table. It describes one RTP stream
// of a published track: ChannelID addresses its MediaRtp frames on the link, and the codec and header
// extensions are what the receiving node needs to parse the raw RTP.
type TrackChannelDTO struct {
	ChannelID        uint32
	MediaConn        uint32
	SSRC             uint32
	Quality          livekit.VideoQuality
	MimeType         string
	PayloadType      uint8
	ClockRate        uint32
	Channels         uint16
	Fmtp             string
	HeaderExtensions []webrtc.RTPHeaderExtensionParameter
	// Width/Height/Bitrate are the VideoLayer fields of this quality; RelayIn restores them on TrackInfo.layers.
	Width   uint32
	Height  uint32
	Bitrate uint32
}

// TrackChannelToFb converts ch to its FlatBuffer table.
func TrackChannelToFb(ch TrackChannelDTO) *fbs.TrackChannelT {
	fb := &fbs.TrackChannelT{
		ChannelId:   ch.ChannelID,
		MediaConn:   ch.MediaConn,
		Ssrc:        ch.SSRC,
		Quality:     fbs.VideoQuality(ch.Quality),
		MimeType:    ch.MimeType,
		PayloadType: uint32(ch.PayloadType),
		ClockRate:   ch.ClockRate,
		Channels:    uint32(ch.Channels),
		Fmtp:        ch.Fmtp,
		Width:       ch.Width,
		Height:      ch.Height,
		Bitrate:     ch.Bitrate,
	}
	for _, ext := range ch.HeaderExtensions {
		fb.HeaderExtensions = append(fb.HeaderExtensions, &fbs.HeaderExtensionT{
			Id:  uint32(ext.ID),
			Uri: ext.URI,
		})
	}
	return fb
}

// TrackChannelFromFb converts a TrackChannel FlatBuffer table to its DTO.
func TrackChannelFromFb(fb *fbs.TrackChannelT) TrackChannelDTO {
	ch := TrackChannelDTO{
		ChannelID:   fb.ChannelId,
		MediaConn:   fb.MediaConn,
		SSRC:        fb.Ssrc,
		Quality:     livekit.VideoQuality(fb.Quality),
		MimeType:    fb.MimeType,
		PayloadType: uint8(fb.PayloadType),
		ClockRate:   fb.ClockRate,
		Channels:    uint16(fb.Channels),
		Fmtp:        fb.Fmtp,
		Width:       fb.Width,
		Height:      fb.Height,
		Bitrate:     fb.Bitrate,
	}
	for _, ext := range fb.HeaderExtensions {
		if ext == nil {
			continue
		}
		ch.HeaderExtensions = append(ch.HeaderExtensions, webrtc.RTPHeaderExtensionParameter{
			ID:  int(ext.Id),
			URI: ext.Uri,
		})
	}
	return ch
}

// RelayTrackRemoteParams describes a track that arrives over a RelayLink.
type RelayTrackRemoteParams struct {
	// TrackID is the track SID of the source node; it is kept as is on this node.
	TrackID  string
	StreamID string
	RID      string
	Kind     webrtc.RTPCodecType
	Channel  TrackChannelDTO
}

// RelayTrackRemote implements sfu.TrackRemote for a stream relayed over a RelayLink. There is no
// webrtc.TrackRemote behind it: the codec, SSRC and header extensions all come from the TrackChannel.
type RelayTrackRemote struct {
	trackID          string
	streamID         string
	rid              string
	kind             webrtc.RTPCodecType
	channel          TrackChannelDTO
	codec            webrtc.RTPCodecParameters
	headerExtensions []webrtc.RTPHeaderExtensionParameter
}

var _ sfu.TrackRemote = (*RelayTrackRemote)(nil)

// NewRelayTrackRemote builds the track for one TrackChannel of a TrackPublish.
func NewRelayTrackRemote(params RelayTrackRemoteParams) *RelayTrackRemote {
	ch := params.Channel
	return &RelayTrackRemote{
		trackID:  params.TrackID,
		streamID: params.StreamID,
		rid:      params.RID,
		kind:     params.Kind,
		channel:  ch,
		codec: webrtc.RTPCodecParameters{
			RTPCodecCapability: webrtc.RTPCodecCapability{
				MimeType:    ch.MimeType,
				ClockRate:   ch.ClockRate,
				Channels:    ch.Channels,
				SDPFmtpLine: ch.Fmtp,
			},
			PayloadType: webrtc.PayloadType(ch.PayloadType),
		},
		headerExtensions: append([]webrtc.RTPHeaderExtensionParameter(nil), ch.HeaderExtensions...),
	}
}

// ID returns the track SID.
func (t *RelayTrackRemote) ID() string { return t.trackID }

// RID returns the simulcast restriction ID of this channel, or "" for non-simulcast tracks.
func (t *RelayTrackRemote) RID() string { return t.rid }

// Msid returns "<stream> <track>", the same form pion uses for a remote track.
func (t *RelayTrackRemote) Msid() string { return t.streamID + " " + t.trackID }

// SSRC returns the SSRC of the source stream, which the relayed RTP keeps.
func (t *RelayTrackRemote) SSRC() webrtc.SSRC { return webrtc.SSRC(t.channel.SSRC) }

// StreamID returns the stream the track belongs to.
func (t *RelayTrackRemote) StreamID() string { return t.streamID }

// Kind returns audio or video.
func (t *RelayTrackRemote) Kind() webrtc.RTPCodecType { return t.kind }

// Codec returns the codec described by the TrackChannel.
func (t *RelayTrackRemote) Codec() webrtc.RTPCodecParameters { return t.codec }

// RTCTrack returns nil: a relayed track has no webrtc.TrackRemote.
func (t *RelayTrackRemote) RTCTrack() *webrtc.TrackRemote { return nil }

// ChannelID returns the link-level channel of this track.
func (t *RelayTrackRemote) ChannelID() uint32 { return t.channel.ChannelID }

// MediaConn returns the media connection index this track is carried on.
func (t *RelayTrackRemote) MediaConn() uint32 { return t.channel.MediaConn }

// HeaderExtensions returns the RTP header extensions negotiated by the source.
func (t *RelayTrackRemote) HeaderExtensions() []webrtc.RTPHeaderExtensionParameter {
	return t.headerExtensions
}
