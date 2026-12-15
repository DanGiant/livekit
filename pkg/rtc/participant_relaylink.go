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
	"errors"

	"github.com/pion/rtcp"
	"github.com/pion/webrtc/v4"

	"github.com/livekit/protocol/livekit"

	"github.com/livekit/livekit-server/pkg/rtc/relaylink"
	"github.com/livekit/livekit-server/pkg/rtc/types"
	"github.com/livekit/livekit-server/pkg/sfu"
	"github.com/livekit/livekit-server/pkg/sfu/buffer"
)

var (
	ErrNoPeerConnection         = errors.New("participant: RelayLink transport has no PeerConnection")
	ErrRelayTrackNotRelayIn     = errors.New("participant: AddRelayTrack on a participant that is not a RelayIn")
	ErrRelayTrackWithoutChannel = errors.New("participant: AddRelayTrack without a TrackChannel")
)

// AddRelayTrack publishes a track that a peer node announced with TrackPublish. It only applies to a RelayIn
// participant. Each channel is fed by WriteRelayRTP, so the track has no signal request and no PeerConnection.
// Subscribers of the room are subscribed to it like any other published track.
// When a simulcast track already exists, additional TrackPublish messages attach new layer channels to it.
func (p *ParticipantImpl) AddRelayTrack(ti *livekit.TrackInfo, channels []relaylink.TrackChannelDTO) (types.MediaTrack, error) {
	if !p.IsRemoteRelay() {
		return nil, ErrRelayTrackNotRelayIn
	}
	if ti == nil || len(channels) == 0 {
		return nil, ErrRelayTrackWithoutChannel
	}

	kind := webrtc.RTPCodecTypeAudio
	if ti.Type == livekit.TrackType_VIDEO {
		kind = webrtc.RTPCodecTypeVideo
	}

	trackID := livekit.TrackID(ti.Sid)
	if existing, ok := p.UpTrackManager.GetPublishedTrack(trackID).(*MediaTrack); ok && existing != nil {
		for _, ch := range channels {
			track := relaylink.NewRelayTrackRemote(relaylink.RelayTrackRemoteParams{
				TrackID:  ti.Sid,
				StreamID: string(p.ID()),
				RID:      relayTrackRID(ti, ch, len(channels)),
				Kind:     kind,
				Channel:  ch,
			})
			if _, err := existing.AddRelayReceiver(track); err != nil && !errors.Is(err, sfu.ErrDuplicateLayer) {
				p.pubLogger.Warnw("add relay layer receiver failed", err, "trackID", ti.Sid, "channelID", ch.ChannelID)
				return nil, err
			}
		}
		return existing, nil
	}

	var mt *MediaTrack
	mt = p.newMediaTrack("", "", ti, p.relayRTCP(func(ssrc uint32) (uint32, bool) {
		return mt.RelayChannelForSSRC(ssrc)
	}))
	// receivers first: a track is published only once it can receive media
	for _, ch := range channels {
		track := relaylink.NewRelayTrackRemote(relaylink.RelayTrackRemoteParams{
			TrackID:  ti.Sid,
			StreamID: string(p.ID()),
			RID:      relayTrackRID(ti, ch, len(channels)),
			Kind:     kind,
			Channel:  ch,
		})
		if _, err := mt.AddRelayReceiver(track); err != nil {
			p.pubLogger.Warnw("add relay receiver failed", err, "trackID", ti.Sid, "channelID", ch.ChannelID)
			mt.Close(false)
			return nil, err
		}
	}

	if p.supervisor != nil {
		p.supervisor.SetPublishedTrack(trackID, mt)
	}
	p.UpTrackManager.AddPublishedTrack(mt)
	mt.AddOnClose(func(_ bool) {
		if p.supervisor != nil {
			p.supervisor.ClearPublishedTrack(trackID, mt)
		}
		p.dirty.Store(true)
		if onTrackUnpublished := p.getOnTrackUnpublished(); onTrackUnpublished != nil {
			onTrackUnpublished(p, mt)
		}
	})

	p.dirty.Store(true)
	if onTrackPublished := p.getOnTrackPublished(); onTrackPublished != nil {
		onTrackPublished(p, mt)
	}
	return mt, nil
}

func relayTrackRID(ti *livekit.TrackInfo, ch relaylink.TrackChannelDTO, numChannels int) string {
	if ti.Type != livekit.TrackType_VIDEO || (!ti.Simulcast && numChannels <= 1) {
		return ""
	}
	return buffer.VideoQualityToRid(ch.Quality, ti)
}

// relayRTCP returns the RTCP handler of a relayed track. There is no PeerConnection to send RTCP to, so the
// only feedback that matters is a keyframe request (PLI or FIR) from a local subscriber, which is forwarded to
// the origin node for the TrackChannel whose SSRC it names. Other RTCP is dropped.
func (p *ParticipantImpl) relayRTCP(channelForSSRC func(ssrc uint32) (uint32, bool)) func([]rtcp.Packet) {
	return func(pkts []rtcp.Packet) {
		if p.params.RelayKeyFrameRequest == nil || channelForSSRC == nil {
			return
		}
		for _, pkt := range pkts {
			for _, ssrc := range keyFrameRequestSSRCs(pkt) {
				if chID, ok := channelForSSRC(ssrc); ok {
					p.params.RelayKeyFrameRequest(chID)
				}
			}
		}
	}
}

// relayLayerSubscription tells the origin which qualities of a relayed track local subscribers want.
func (p *ParticipantImpl) relayLayerSubscription(trackID livekit.TrackID, maxQualities []types.SubscribedCodecQuality) {
	if p.params.RelayLayerSubscription == nil {
		return
	}
	qualities := make([]livekit.VideoQuality, 0, len(maxQualities))
	for _, q := range maxQualities {
		qualities = append(qualities, q.Quality)
	}
	p.params.RelayLayerSubscription(trackID, relayLayerQualities(maxQualityOf(qualities)))
}

// relayLayerQualities lists the qualities at or below maxQuality. A subscriber that falls back to a lower
// quality needs those layers as well, so they are all wanted. OFF lists nothing.
func relayLayerQualities(maxQuality livekit.VideoQuality) []livekit.VideoQuality {
	if maxQuality == livekit.VideoQuality_OFF {
		return nil
	}
	qualities := make([]livekit.VideoQuality, 0, 3)
	for _, q := range []livekit.VideoQuality{livekit.VideoQuality_LOW, livekit.VideoQuality_MEDIUM, livekit.VideoQuality_HIGH} {
		if q <= maxQuality {
			qualities = append(qualities, q)
		}
	}
	return qualities
}

// keyFrameRequestSSRCs returns the media SSRCs a PLI or FIR asks a keyframe for.
func keyFrameRequestSSRCs(pkt rtcp.Packet) []uint32 {
	switch pkt := pkt.(type) {
	case *rtcp.PictureLossIndication:
		return []uint32{pkt.MediaSSRC}
	case *rtcp.FullIntraRequest:
		ssrcs := make([]uint32, 0, len(pkt.FIR))
		for _, e := range pkt.FIR {
			ssrcs = append(ssrcs, e.SSRC)
		}
		return ssrcs
	default:
		return nil
	}
}

// IsRelayLinkTransport reports whether this participant uses TCP FlatBuffer cascading
// instead of a WebRTC PeerConnection / TransportManager.
func (p *ParticipantImpl) IsRelayLinkTransport() bool {
	return p.params.TransportMode == types.TransportModeRelayLink
}

// TransportMode returns the configured media/state transport for this participant.
func (p *ParticipantImpl) TransportMode() types.TransportMode {
	return p.params.TransportMode
}

// ActivateRelayLink moves a RelayLink participant JOINING/JOINED → ACTIVE without PC.
// No-op for WebRTC participants.
func (p *ParticipantImpl) ActivateRelayLink() {
	if !p.IsRelayLinkTransport() {
		return
	}
	if p.IsClosed() || p.IsDisconnected() {
		return
	}
	if p.State() == livekit.ParticipantInfo_JOINING {
		p.updateState(livekit.ParticipantInfo_JOINED)
	}
	if p.State() != livekit.ParticipantInfo_ACTIVE {
		p.updateState(livekit.ParticipantInfo_ACTIVE)
	}
	p.setIsPublisher(p.CanPublish())
}

// --- LocalParticipant methods that would otherwise promote from a nil TransportManager ---

func (p *ParticipantImpl) SubscriberAsPrimary() bool {
	if p.TransportManager == nil {
		return false
	}
	return p.TransportManager.SubscriberAsPrimary()
}

func (p *ParticipantImpl) GetICEConnectionInfo() []*types.ICEConnectionInfo {
	if p.TransportManager == nil {
		return nil
	}
	return p.TransportManager.GetICEConnectionInfo()
}

func (p *ParticipantImpl) SetSignalSourceValid(valid bool) {
	if p.TransportManager == nil {
		return
	}
	p.TransportManager.SetSignalSourceValid(valid)
}

func (p *ParticipantImpl) UpdateLastSeenSignal() {
	if p.TransportManager == nil {
		return
	}
	p.TransportManager.UpdateLastSeenSignal()
}

func (p *ParticipantImpl) AddICECandidate(candidate webrtc.ICECandidateInit, target livekit.SignalTarget) {
	if p.TransportManager == nil {
		return
	}
	p.TransportManager.AddICECandidate(candidate, target)
}

func (p *ParticipantImpl) AddTrackLocal(trackLocal webrtc.TrackLocal, params types.AddTrackParams) (*webrtc.RTPSender, *webrtc.RTPTransceiver, error) {
	if p.TransportManager == nil {
		return nil, nil, ErrNoPeerConnection
	}
	return p.TransportManager.AddTrackLocal(trackLocal, params)
}

func (p *ParticipantImpl) AddTransceiverFromTrackLocal(trackLocal webrtc.TrackLocal, params types.AddTrackParams) (*webrtc.RTPSender, *webrtc.RTPTransceiver, error) {
	if p.TransportManager == nil {
		return nil, nil, ErrNoPeerConnection
	}
	return p.TransportManager.AddTransceiverFromTrackLocal(trackLocal, params)
}

func (p *ParticipantImpl) RemoveTrackLocal(sender *webrtc.RTPSender) error {
	if p.TransportManager == nil {
		return ErrNoPeerConnection
	}
	return p.TransportManager.RemoveTrackLocal(sender)
}

func (p *ParticipantImpl) WriteSubscriberRTCP(pkts []rtcp.Packet) error {
	if p.TransportManager == nil {
		return nil
	}
	return p.TransportManager.WriteSubscriberRTCP(pkts)
}

func (p *ParticipantImpl) SetICEConfig(iceConfig *livekit.ICEConfig) {
	if p.TransportManager == nil {
		return
	}
	p.TransportManager.SetICEConfig(iceConfig)
}

func (p *ParticipantImpl) GetICEConfig() *livekit.ICEConfig {
	if p.TransportManager == nil {
		return nil
	}
	return p.TransportManager.GetICEConfig()
}
