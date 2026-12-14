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

package types

// TransportMode selects how a LocalParticipant moves media/state.
type TransportMode int

const (
	// TransportModeWebRTC is the default client path (PeerConnection + TransportManager).
	TransportModeWebRTC TransportMode = iota
	// TransportModeRelayLink is a cascading RelayIn participant: no PeerConnection;
	// media/state arrive over the node-to-node FlatBuffer TCP link.
	TransportModeRelayLink
)

func (m TransportMode) String() string {
	switch m {
	case TransportModeRelayLink:
		return "RELAY_LINK"
	default:
		return "WEBRTC"
	}
}
