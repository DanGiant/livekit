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

	"github.com/livekit/livekit-server/pkg/rtc/types"
)

var ErrNoPeerConnection = errors.New("participant: RelayLink transport has no PeerConnection")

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

