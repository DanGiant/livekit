// Copyright 2023 LiveKit, Inc.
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
	"context"
	"errors"
	"math"
	"sync"
	"time"

	"github.com/pion/rtcp"
	"github.com/pion/transport/v3/packetio"
	"github.com/pion/webrtc/v4"
	"go.uber.org/atomic"

	"github.com/livekit/protocol/livekit"
	"github.com/livekit/protocol/logger"

	"github.com/livekit/livekit-server/pkg/config"
	"github.com/livekit/livekit-server/pkg/rtc/dynacast"
	"github.com/livekit/livekit-server/pkg/rtc/relaylink"
	"github.com/livekit/livekit-server/pkg/rtc/types"
	"github.com/livekit/livekit-server/pkg/sfu"
	"github.com/livekit/livekit-server/pkg/sfu/buffer"
	"github.com/livekit/livekit-server/pkg/sfu/connectionquality"
	"github.com/livekit/livekit-server/pkg/sfu/mime"
	dd "github.com/livekit/livekit-server/pkg/sfu/rtpextension/dependencydescriptor"
	"github.com/livekit/livekit-server/pkg/telemetry"
	util "github.com/livekit/mediatransportutil"
)

var (
	errRelayBufferUnavailable   = errors.New("relay: could not create buffer for relayed track")
	errRelayReceiverUnavailable = errors.New("relay: receiver for relayed track is not a WebRTCReceiver")
	errUnknownRelayChannel      = errors.New("relay: no receiver for TrackChannel")
)

// MediaTrack represents a WebRTC track that needs to be forwarded
// Implements MediaTrack and PublishedTrack interface
type MediaTrack struct {
	params         MediaTrackParams
	numUpTracks    atomic.Uint32
	buffer         *buffer.Buffer
	everSubscribed atomic.Bool
	// relayBuffers holds the Buffer of each TrackChannel that feeds this track over a RelayLink, by channel ID
	relayBuffers map[uint32]*buffer.Buffer
	// relaySSRCChannels maps each relayed channel's SSRC to its link-level channel ID for PLI/FIR routing
	relaySSRCChannels map[uint32]uint32

	*MediaTrackReceiver
	*MediaLossProxy

	dynacastManager *dynacast.DynacastManager

	lock sync.RWMutex

	rttFromXR atomic.Bool

	enableRegression              bool
	regressionTargetCodec         mime.MimeType
	regressionTargetCodecReceived bool
}

type MediaTrackParams struct {
	SignalCid             string
	SdpCid                string
	ParticipantID         livekit.ParticipantID
	ParticipantIdentity   livekit.ParticipantIdentity
	ParticipantVersion    uint32
	BufferFactory         *buffer.Factory
	ReceiverConfig        ReceiverConfig
	SubscriberConfig      DirectionConfig
	PLIThrottleConfig     sfu.PLIThrottleConfig
	AudioConfig           sfu.AudioConfig
	VideoConfig           config.VideoConfig
	Telemetry             telemetry.TelemetryService
	Logger                logger.Logger
	SimTracks             map[uint32]SimulcastTrackInfo
	OnRTCP                func([]rtcp.Packet)
	ForwardStats          *sfu.ForwardStats
	OnTrackEverSubscribed func(livekit.TrackID)
}

func NewMediaTrack(params MediaTrackParams, ti *livekit.TrackInfo) *MediaTrack {
	t := &MediaTrack{
		params: params,
	}

	// TODO: disable codec regression until simulcast-codec clients knows that
	if ti.BackupCodecPolicy == livekit.BackupCodecPolicy_REGRESSION && len(ti.Codecs) > 1 {
		t.enableRegression = true
		t.regressionTargetCodec = mime.NormalizeMimeType(ti.Codecs[1].MimeType)
		t.params.Logger.Debugw("track enabled codec regression", "regressionCodec", t.regressionTargetCodec)
	}

	t.MediaTrackReceiver = NewMediaTrackReceiver(MediaTrackReceiverParams{
		MediaTrack:            t,
		IsRelayed:             false,
		ParticipantID:         params.ParticipantID,
		ParticipantIdentity:   params.ParticipantIdentity,
		ParticipantVersion:    params.ParticipantVersion,
		ReceiverConfig:        params.ReceiverConfig,
		SubscriberConfig:      params.SubscriberConfig,
		AudioConfig:           params.AudioConfig,
		Telemetry:             params.Telemetry,
		Logger:                params.Logger,
		RegressionTargetCodec: t.regressionTargetCodec,
	}, ti)

	if ti.Type == livekit.TrackType_AUDIO {
		t.MediaLossProxy = NewMediaLossProxy(MediaLossProxyParams{
			Logger: params.Logger,
		})
		t.MediaLossProxy.OnMediaLossUpdate(func(fractionalLoss uint8) {
			if t.buffer != nil {
				t.buffer.SetLastFractionLostReport(fractionalLoss)
			}
		})
		t.MediaTrackReceiver.OnMediaLossFeedback(t.MediaLossProxy.HandleMaxLossFeedback)
	}

	if ti.Type == livekit.TrackType_VIDEO {
		t.dynacastManager = dynacast.NewDynacastManager(dynacast.DynacastManagerParams{
			DynacastPauseDelay: params.VideoConfig.DynacastPauseDelay,
			Logger:             params.Logger,
		})
		t.MediaTrackReceiver.OnSetupReceiver(func(mime mime.MimeType) {
			t.dynacastManager.AddCodec(mime)
		})
		t.MediaTrackReceiver.OnSubscriberMaxQualityChange(
			func(subscriberID livekit.ParticipantID, mimeType mime.MimeType, layer int32) {
				t.dynacastManager.NotifySubscriberMaxQuality(
					subscriberID,
					mimeType,
					buffer.SpatialLayerToVideoQuality(layer, t.MediaTrackReceiver.TrackInfo()),
				)
			},
		)
		t.MediaTrackReceiver.OnCodecRegression(func(old, new webrtc.RTPCodecParameters) {
			t.dynacastManager.HandleCodecRegression(mime.NormalizeMimeType(old.MimeType), mime.NormalizeMimeType(new.MimeType))
		})
	}

	return t
}

func (t *MediaTrack) OnSubscribedMaxQualityChange(
	f func(
		trackID livekit.TrackID,
		trackInfo *livekit.TrackInfo,
		subscribedQualities []*livekit.SubscribedCodec,
		maxSubscribedQualities []types.SubscribedCodecQuality,
	) error,
) {
	if t.dynacastManager == nil {
		return
	}

	handler := func(subscribedQualities []*livekit.SubscribedCodec, maxSubscribedQualities []types.SubscribedCodecQuality) {
		if f != nil && !t.IsMuted() {
			_ = f(t.ID(), t.ToProto(), subscribedQualities, maxSubscribedQualities)
		}

		for _, q := range maxSubscribedQualities {
			receiver := t.Receiver(q.CodecMime)
			if receiver != nil {
				receiver.SetMaxExpectedSpatialLayer(buffer.VideoQualityToSpatialLayer(q.Quality, t.MediaTrackReceiver.TrackInfo()))
			}
		}
	}

	t.dynacastManager.OnSubscribedMaxQualityChange(handler)
}

func (t *MediaTrack) NotifySubscriberNodeMaxQuality(nodeID livekit.NodeID, qualities []types.SubscribedCodecQuality) {
	if t.dynacastManager != nil {
		t.dynacastManager.NotifySubscriberNodeMaxQuality(nodeID, qualities)
	}
}

func (t *MediaTrack) SignalCid() string {
	return t.params.SignalCid
}

func (t *MediaTrack) HasSdpCid(cid string) bool {
	if t.params.SdpCid == cid {
		return true
	}

	ti := t.MediaTrackReceiver.TrackInfoClone()
	for _, c := range ti.Codecs {
		if c.Cid == cid {
			return true
		}
	}
	return false
}

func (t *MediaTrack) ToProto() *livekit.TrackInfo {
	return t.MediaTrackReceiver.TrackInfoClone()
}

func (t *MediaTrack) UpdateCodecCid(codecs []*livekit.SimulcastCodec) {
	t.MediaTrackReceiver.UpdateCodecCid(codecs)
}

// AddReceiver adds a new RTP receiver to the track, returns true when receiver represents a new codec
func (t *MediaTrack) AddReceiver(receiver *webrtc.RTPReceiver, track sfu.TrackRemote, mid string) bool {
	var newCodec bool
	ssrc := uint32(track.SSRC())
	buff, rtcpReader := t.params.BufferFactory.GetBufferPair(ssrc)
	if buff == nil || rtcpReader == nil {
		t.params.Logger.Errorw("could not retrieve buffer pair", nil)
		return newCodec
	}

	var lastRR uint32
	rtcpReader.OnPacket(func(bytes []byte) {
		pkts, err := rtcp.Unmarshal(bytes)
		if err != nil {
			t.params.Logger.Errorw("could not unmarshal RTCP", err)
			return
		}

		for _, pkt := range pkts {
			switch pkt := pkt.(type) {
			case *rtcp.SourceDescription:
			case *rtcp.SenderReport:
				if pkt.SSRC == uint32(track.SSRC()) {
					buff.SetSenderReportData(pkt.RTPTime, pkt.NTPTime, pkt.PacketCount, pkt.OctetCount)
				}
			case *rtcp.ExtendedReport:
			rttFromXR:
				for _, report := range pkt.Reports {
					if rr, ok := report.(*rtcp.DLRRReportBlock); ok {
						for _, dlrrReport := range rr.Reports {
							if dlrrReport.LastRR <= lastRR {
								continue
							}
							nowNTP := util.ToNtpTime(time.Now())
							nowNTP32 := uint32(nowNTP >> 16)
							ntpDiff := nowNTP32 - dlrrReport.LastRR - dlrrReport.DLRR
							rtt := uint32(math.Ceil(float64(ntpDiff) * 1000.0 / 65536.0))
							buff.SetRTT(rtt)
							t.rttFromXR.Store(true)
							lastRR = dlrrReport.LastRR
							break rttFromXR
						}
					}
				}
			}
		}
	})

	ti := t.MediaTrackReceiver.TrackInfoClone()
	t.lock.Lock()
	var regressCodec bool
	mimeType := mime.NormalizeMimeType(track.Codec().MimeType)
	layer := buffer.RidToSpatialLayer(track.RID(), ti)
	t.params.Logger.Debugw(
		"AddReceiver",
		"rid", track.RID(),
		"layer", layer,
		"ssrc", track.SSRC(),
		"codec", track.Codec(),
	)
	wr := t.MediaTrackReceiver.Receiver(mimeType)
	if wr == nil {
		priority := -1
		for idx, c := range ti.Codecs {
			if mime.IsMimeTypeStringEqual(track.Codec().MimeType, c.MimeType) {
				priority = idx
				break
			}
		}
		if priority < 0 {
			switch len(ti.Codecs) {
			case 0:
				// audio track
				priority = 0
			case 1:
				// older clients or non simulcast-codec, mime type only set later
				if ti.Codecs[0].MimeType == "" {
					priority = 0
				}
			}
		}
		if priority < 0 {
			t.params.Logger.Warnw("could not find codec for webrtc receiver", nil, "webrtcCodec", mimeType, "track", logger.Proto(ti))
			t.lock.Unlock()
			return false
		}

		newWR := sfu.NewWebRTCReceiver(
			receiver,
			track,
			ti,
			LoggerWithCodecMime(t.params.Logger, mimeType),
			t.params.OnRTCP,
			t.params.VideoConfig.StreamTrackerManager,
			sfu.WithPliThrottleConfig(t.params.PLIThrottleConfig),
			sfu.WithAudioConfig(t.params.AudioConfig),
			sfu.WithLoadBalanceThreshold(20),
			sfu.WithStreamTrackers(),
			sfu.WithForwardStats(t.params.ForwardStats),
		)
		newWR.OnCloseHandler(func() {
			t.MediaTrackReceiver.SetClosing()
			t.MediaTrackReceiver.ClearReceiver(mimeType, false)
			if t.MediaTrackReceiver.TryClose() {
				if t.dynacastManager != nil {
					t.dynacastManager.Close()
				}
			}
		})
		// SIMULCAST-CODEC-TODO: these need to be receiver/mime aware, setting it up only for primary now
		if priority == 0 {
			newWR.OnStatsUpdate(func(_ *sfu.WebRTCReceiver, stat *livekit.AnalyticsStat) {
				key := telemetry.StatsKeyForTrack(livekit.StreamType_UPSTREAM, t.PublisherID(), t.ID(), ti.Source, ti.Type)
				t.params.Telemetry.TrackStats(key, stat)
			})

			newWR.OnMaxLayerChange(t.onMaxLayerChange)
		}
		if t.PrimaryReceiver() == nil {
			// primary codec published, set potential codecs
			potentialCodecs := make([]webrtc.RTPCodecParameters, 0, len(ti.Codecs))
			parameters := receiver.GetParameters()
			for _, c := range ti.Codecs {
				for _, nc := range parameters.Codecs {
					if mime.IsMimeTypeStringEqual(nc.MimeType, c.MimeType) {
						potentialCodecs = append(potentialCodecs, nc)
						break
					}
				}
			}

			if len(potentialCodecs) > 0 {
				t.params.Logger.Debugw("primary codec published, set potential codecs", "potential", potentialCodecs)
				t.MediaTrackReceiver.SetPotentialCodecs(potentialCodecs, parameters.HeaderExtensions)
			}
		}

		t.buffer = buff

		t.MediaTrackReceiver.SetupReceiver(newWR, priority, mid)

		for ssrc, info := range t.params.SimTracks {
			if info.Mid == mid {
				t.MediaTrackReceiver.SetLayerSsrc(mimeType, info.Rid, ssrc)
			}
		}
		wr = newWR
		newCodec = true

		newWR.AddOnCodecStateChange(func(codec webrtc.RTPCodecParameters, state sfu.ReceiverCodecState) {
			t.MediaTrackReceiver.HandleReceiverCodecChange(newWR, codec, state)
		})
	}

	if newCodec && t.enableRegression {
		if mimeType == t.regressionTargetCodec {
			t.params.Logger.Infow("regression target codec received", "codec", mimeType)
			t.regressionTargetCodecReceived = true
			regressCodec = true
		} else if t.regressionTargetCodecReceived {
			regressCodec = true
		}
	}
	t.lock.Unlock()

	if err := wr.(*sfu.WebRTCReceiver).AddUpTrack(track, buff); err != nil {
		t.params.Logger.Warnw(
			"adding up track failed", err,
			"rid", track.RID(),
			"layer", layer,
			"ssrc", track.SSRC(),
			"newCodec", newCodec,
		)
		buff.Close()
		return false
	}

	// LK-TODO: can remove this completely when VideoLayers protocol becomes the default as it has info from client or if we decide to use TrackInfo.Simulcast
	if t.numUpTracks.Inc() > 1 || track.RID() != "" {
		// cannot only rely on numUpTracks since we fire metadata events immediately after the first layer
		t.SetSimulcast(true)
	}

	var bitrates int
	if len(ti.Layers) > int(layer) {
		bitrates = int(ti.Layers[layer].GetBitrate())
	}

	t.MediaTrackReceiver.SetLayerSsrc(mimeType, track.RID(), uint32(track.SSRC()))

	if regressCodec {
		for _, c := range ti.Codecs {
			if mime.NormalizeMimeType(c.MimeType) == t.regressionTargetCodec {
				continue
			}

			t.params.Logger.Debugw("suspending codec for codec regression", "codec", c.MimeType)
			if r := t.MediaTrackReceiver.Receiver(mime.NormalizeMimeType(c.MimeType)); r != nil {
				if rtcreceiver, ok := r.(*sfu.WebRTCReceiver); ok {
					rtcreceiver.SetCodecState(sfu.ReceiverCodecStateSuspended)
				}
			}
		}
	}

	buff.Bind(receiver.GetParameters(), track.Codec().RTPCodecCapability, bitrates)

	// if subscriber request fps before fps calculated, update them after fps updated.
	buff.OnFpsChanged(func() {
		t.MediaTrackSubscriptions.UpdateVideoLayers()
	})

	buff.OnFinalRtpStats(func(stats *livekit.RTPStats) {
		t.params.Telemetry.TrackPublishRTPStats(
			context.Background(),
			t.params.ParticipantID,
			t.ID(),
			mimeType,
			int(layer),
			stats,
		)
	})
	return newCodec
}

// relayHeaderExtensions drops Dependency Descriptor from the extensions advertised on a TrackChannel.
// Relayed simulcast is already split per SSRC; enabling the DD parser on RelayIn drops whole RTP packets
// (including VP8 keyframes) when DD fails to re-parse after the TCP hop.
func relayHeaderExtensions(exts []webrtc.RTPHeaderExtensionParameter) []webrtc.RTPHeaderExtensionParameter {
	if len(exts) == 0 {
		return nil
	}
	out := make([]webrtc.RTPHeaderExtensionParameter, 0, len(exts))
	for _, ext := range exts {
		if ext.URI == dd.ExtensionURI {
			continue
		}
		out = append(out, ext)
	}
	return out
}

// AddRelayReceiver attaches a stream that arrives over a RelayLink. There is no webrtc.RTPReceiver: the
// WebRTCReceiver is created with a nil RTPReceiver and takes its header extensions from the TrackChannel,
// and the Buffer is bound from the TrackChannel's codec, so relayed RTP is parsed like PeerConnection RTP.
// It returns true when the receiver for this codec is new.
func (t *MediaTrack) AddRelayReceiver(track *relaylink.RelayTrackRemote) (bool, error) {
	if t.params.BufferFactory == nil {
		return false, errRelayBufferUnavailable
	}
	ssrc := uint32(track.SSRC())
	existing := t.params.BufferFactory.GetBuffer(ssrc) != nil
	buff, ok := t.params.BufferFactory.GetOrNew(packetio.RTPBufferPacket, ssrc).(*buffer.Buffer)
	if !ok || buff == nil {
		return false, errRelayBufferUnavailable
	}

	var newCodec bool
	mimeType := mime.NormalizeMimeType(track.Codec().MimeType)
	ti := t.MediaTrackReceiver.TrackInfoClone()
	headerExts := relayHeaderExtensions(track.HeaderExtensions())

	t.lock.Lock()
	wr := t.MediaTrackReceiver.Receiver(mimeType)
	if wr == nil {
		newWR := sfu.NewWebRTCReceiver(
			nil,
			track,
			ti,
			LoggerWithCodecMime(t.params.Logger, mimeType),
			t.params.OnRTCP,
			t.params.VideoConfig.StreamTrackerManager,
			sfu.WithPliThrottleConfig(t.params.PLIThrottleConfig),
			sfu.WithAudioConfig(t.params.AudioConfig),
			sfu.WithLoadBalanceThreshold(20),
			sfu.WithStreamTrackers(),
			sfu.WithForwardStats(t.params.ForwardStats),
			sfu.WithHeaderExtensions(headerExts),
		)
		newWR.OnCloseHandler(func() {
			t.MediaTrackReceiver.SetClosing()
			t.MediaTrackReceiver.ClearReceiver(mimeType, false)
			if t.MediaTrackReceiver.TryClose() {
				if t.dynacastManager != nil {
					t.dynacastManager.Close()
				}
			}
		})
		newWR.OnMaxLayerChange(t.onMaxLayerChange)

		t.buffer = buff
		t.MediaTrackReceiver.SetupReceiver(newWR, 0, "")
		wr = newWR
		newCodec = true
	}
	t.lock.Unlock()

	receiver, ok := wr.(*sfu.WebRTCReceiver)
	if !ok {
		if !existing {
			buff.Close()
		}
		return newCodec, errRelayReceiverUnavailable
	}
	if err := receiver.AddUpTrack(track, buff); err != nil {
		// a buffer that already existed belongs to a live stream, only close one this call created
		if !existing {
			buff.Close()
		}
		return newCodec, err
	}

	if track.RID() != "" {
		t.SetSimulcast(true)
	}
	t.MediaTrackReceiver.SetLayerSsrc(mimeType, track.RID(), ssrc)

	// bitrates is 0: per-layer bitrates come with simulcast channels
	buff.Bind(
		webrtc.RTPParameters{
			Codecs:           []webrtc.RTPCodecParameters{track.Codec()},
			HeaderExtensions: headerExts,
		},
		track.Codec().RTPCodecCapability,
		0,
	)

	t.lock.Lock()
	if t.relayBuffers == nil {
		t.relayBuffers = make(map[uint32]*buffer.Buffer)
	}
	t.relayBuffers[track.ChannelID()] = buff
	if t.relaySSRCChannels == nil {
		t.relaySSRCChannels = make(map[uint32]uint32)
	}
	t.relaySSRCChannels[ssrc] = track.ChannelID()
	t.lock.Unlock()
	return newCodec, nil
}

// RelayChannelForSSRC returns the RelayLink channel ID associated with a relayed stream's SSRC.
func (t *MediaTrack) RelayChannelForSSRC(ssrc uint32) (uint32, bool) {
	t.lock.RLock()
	chID, ok := t.relaySSRCChannels[ssrc]
	t.lock.RUnlock()
	return chID, ok
}

// WriteRelayRTP feeds one RTP packet received as MediaRtp on channelID into the Buffer of that channel.
// raw is the marshalled RTP packet. The Buffer copies it, so raw may be reused after the call.
func (t *MediaTrack) WriteRelayRTP(channelID uint32, raw []byte) error {
	t.lock.RLock()
	buff := t.relayBuffers[channelID]
	t.lock.RUnlock()
	if buff == nil {
		return errUnknownRelayChannel
	}

	_, err := buff.Write(raw)
	return err
}

// WriteRelaySenderReport applies a sender report received over channelID to the Buffer of that channel, so the
// relayed layer is timed like the publisher's own tracks (A/V sync).
func (t *MediaTrack) WriteRelaySenderReport(channelID uint32, sr *livekit.RTCPSenderReportState) error {
	if sr == nil {
		return nil
	}
	t.lock.RLock()
	buff := t.relayBuffers[channelID]
	t.lock.RUnlock()
	if buff == nil {
		return errUnknownRelayChannel
	}

	buff.SetSenderReportData(sr.RtpTimestamp, sr.NtpTimestamp, sr.Packets, uint32(sr.Octets))
	return nil
}

// SenderReportData returns the latest RTCP sender report of spatial layer of the track's primary receiver.
// It is nil until the publisher has sent one, so there is nothing to relay yet.
func (t *MediaTrack) SenderReportData(layer int32) *livekit.RTCPSenderReportState {
	receiver, ok := primaryRelayReceiver(t.Receivers()).(*sfu.WebRTCReceiver)
	if !ok || receiver == nil {
		return nil
	}
	return receiver.GetSenderReportData(layer)
}

// relayOpusPayloadType is the Opus PT LiveKit negotiates with Chrome / native clients.
// RedPrimaryReceiver emits the unwrapped primary with this PT; the peer must advertise the same.
const relayOpusPayloadType = 111

// Media TCP connection indexes on a RelayLink: index 0 carries audio, indexes 1.. carry video.
const (
	relayAudioMediaConn = 0
	relayVideoMediaConn = 1
)

// RelayChannels describes the TrackChannels that carry this track to a RelayLink peer, for TrackPublish.
// The channel carries the primary codec of the track: for RED, that is the Opus stream inside it
// (source node unwraps RED; the peer may re-encode Opus→RED for local subscribers that support it).
// alloc returns a new channel ID. It returns nil until the track has a receiver.
func (t *MediaTrack) RelayChannels(alloc func() uint32) []relaylink.TrackChannelDTO {
	t.lock.RLock()
	buff := t.buffer
	t.lock.RUnlock()

	receiver := primaryRelayReceiver(t.MediaTrackReceiver.Receivers())
	if buff == nil || receiver == nil {
		return nil
	}

	mimeType, payloadType, clockRate, channels, fmtp := relayChannelCodec(receiver.Codec())
	// do not advertise DD on the link: the peer must not enable the DD parser on RelayIn buffers
	headerExts := relayHeaderExtensions(receiver.HeaderExtensions())

	if t.Kind() == livekit.TrackType_VIDEO && t.IsSimulcast() {
		wr, ok := receiver.(*sfu.WebRTCReceiver)
		if !ok {
			return nil
		}
		ssrcs := wr.LayerSSRCs()
		if len(ssrcs) == 0 {
			return nil
		}
		ti := t.MediaTrackReceiver.TrackInfo()
		dtos := make([]relaylink.TrackChannelDTO, 0, len(ssrcs))
		for layer := int32(0); layer <= buffer.DefaultMaxLayerSpatial; layer++ {
			ssrc, exists := ssrcs[layer]
			if !exists {
				continue
			}
			quality := buffer.SpatialLayerToVideoQuality(layer, ti)
			width, height, bitrate := videoLayerDimensions(ti, quality)
			dtos = append(dtos, relaylink.TrackChannelDTO{
				ChannelID:        alloc(),
				MediaConn:        relayVideoMediaConn,
				SSRC:             ssrc,
				Quality:          quality,
				MimeType:         mimeType,
				PayloadType:      payloadType,
				ClockRate:        clockRate,
				Channels:         channels,
				Fmtp:             fmtp,
				HeaderExtensions: headerExts,
				Width:            width,
				Height:           height,
				Bitrate:          bitrate,
			})
		}
		return dtos
	}

	ch := relaylink.TrackChannelDTO{
		ChannelID:        alloc(),
		MediaConn:        relayAudioMediaConn,
		SSRC:             buff.GetMediaSSRC(),
		MimeType:         mimeType,
		PayloadType:      payloadType,
		ClockRate:        clockRate,
		Channels:         channels,
		Fmtp:             fmtp,
		HeaderExtensions: headerExts,
	}
	if t.Kind() == livekit.TrackType_VIDEO {
		// a single-layer video track is one channel on a video media connection, at HIGH quality
		ch.MediaConn = relayVideoMediaConn
		ch.Quality = livekit.VideoQuality_HIGH
		ti := t.MediaTrackReceiver.TrackInfo()
		ch.Width, ch.Height, ch.Bitrate = videoLayerDimensions(ti, ch.Quality)
		if ch.Width == 0 {
			ch.Width = ti.GetWidth()
			ch.Height = ti.GetHeight()
		}
	}
	return []relaylink.TrackChannelDTO{ch}
}

// videoLayerDimensions returns width/height/bitrate of the VideoLayer matching quality on ti.
func videoLayerDimensions(ti *livekit.TrackInfo, quality livekit.VideoQuality) (width, height, bitrate uint32) {
	if ti == nil {
		return 0, 0, 0
	}
	for _, layer := range ti.Layers {
		if layer != nil && layer.Quality == quality {
			return layer.Width, layer.Height, layer.Bitrate
		}
	}
	return 0, 0, 0
}

// RequestKeyFrame asks the publisher for a keyframe of a video track's spatial layer, for a RelayLink peer
// that needs one. The request is throttled like any PLI, and it is a no-op for other kinds of track.
func (t *MediaTrack) RequestKeyFrame(layer int32) {
	if t.Kind() != livekit.TrackType_VIDEO {
		return
	}
	if receiver := t.MediaTrackReceiver.PrimaryReceiver(); receiver != nil {
		receiver.SendPLI(layer, false)
	}
}

// relayChannelCodec returns the codec fields advertised on a TrackChannel. RED is mapped to Opus
// because AddLinkRelay attaches to GetPrimaryReceiverForRed and forwards unwrapped Opus RTP.
func relayChannelCodec(codec webrtc.RTPCodecParameters) (mimeType string, payloadType uint8, clockRate uint32, channels uint16, fmtp string) {
	if mime.NormalizeMimeType(codec.MimeType) == mime.MimeTypeRED {
		return OpusCodecCapability.MimeType,
			relayOpusPayloadType,
			OpusCodecCapability.ClockRate,
			OpusCodecCapability.Channels,
			OpusCodecCapability.SDPFmtpLine
	}
	return codec.MimeType, uint8(codec.PayloadType), codec.ClockRate, codec.Channels, codec.SDPFmtpLine
}

// primaryRelayReceiver returns the receiver that carries the primary codec, unwrapping any DummyReceiver
// placeholder and skipping RED when a non-RED receiver exists. If the only receiver is RED, it is returned
// and RelayChannels maps it to Opus.
func primaryRelayReceiver(receivers []sfu.TrackReceiver) sfu.TrackReceiver {
	var fallback sfu.TrackReceiver
	for _, r := range receivers {
		if dr, ok := r.(*DummyReceiver); ok {
			r = dr.Receiver()
		}
		if r == nil {
			continue
		}
		if r.Mime() != mime.MimeTypeRED {
			return r
		}
		if fallback == nil {
			fallback = r
		}
	}
	return fallback
}

func (t *MediaTrack) GetConnectionScoreAndQuality() (float32, livekit.ConnectionQuality) {
	receiver := t.PrimaryReceiver()
	if rtcReceiver, ok := receiver.(*sfu.WebRTCReceiver); ok {
		return rtcReceiver.GetConnectionScoreAndQuality()
	}

	return connectionquality.MaxMOS, livekit.ConnectionQuality_EXCELLENT
}

func (t *MediaTrack) SetRTT(rtt uint32) {
	if !t.rttFromXR.Load() {
		t.MediaTrackReceiver.SetRTT(rtt)
	}
}

func (t *MediaTrack) HasPendingCodec() bool {
	return t.MediaTrackReceiver.PrimaryReceiver() == nil
}

func (t *MediaTrack) onMaxLayerChange(maxLayer int32) {
	t.MediaTrackReceiver.NotifyMaxLayerChange(maxLayer)
}

func (t *MediaTrack) Restart() {
	t.MediaTrackReceiver.Restart()

	if t.dynacastManager != nil {
		t.dynacastManager.Restart()
	}
}

func (t *MediaTrack) Close(isExpectedToResume bool) {
	t.MediaTrackReceiver.SetClosing()
	if t.dynacastManager != nil {
		t.dynacastManager.Close()
	}
	t.MediaTrackReceiver.ClearAllReceivers(isExpectedToResume)
	t.MediaTrackReceiver.Close(isExpectedToResume)
	t.closeRelayBuffers()
}

// closeRelayBuffers closes the Buffers that carry RelayLink channels. A relayed track has no webrtc.TrackRemote,
// so nothing else ends its forwardRTP loop: closing the Buffer ends that loop, which stops the connection stats
// and stream trackers, and the Buffer removes itself from the factory.
func (t *MediaTrack) closeRelayBuffers() {
	t.lock.Lock()
	buffers := t.relayBuffers
	t.relayBuffers = nil
	t.relaySSRCChannels = nil
	t.lock.Unlock()

	for _, buff := range buffers {
		_ = buff.Close()
	}
}

func (t *MediaTrack) SetMuted(muted bool) {
	// update quality based on subscription if unmuting.
	// This will queue up the current state, but subscriber
	// driven changes could update it.
	if !muted && t.dynacastManager != nil {
		t.dynacastManager.ForceUpdate()
	}

	t.MediaTrackReceiver.SetMuted(muted)
}

// OnTrackSubscribed is called when the track is subscribed by a non-hidden subscriber
// this allows the publisher to know when they should start sending data
func (t *MediaTrack) OnTrackSubscribed() {
	if !t.everSubscribed.Swap(true) && t.params.OnTrackEverSubscribed != nil {
		go t.params.OnTrackEverSubscribed(t.ID())
	}
}
