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
	"time"

	"github.com/pion/webrtc/v4"
	"github.com/stretchr/testify/require"

	"github.com/livekit/protocol/auth"
	"github.com/livekit/protocol/livekit"
	"github.com/livekit/protocol/logger"
	"github.com/livekit/protocol/utils"
	"github.com/livekit/protocol/utils/guid"

	"github.com/livekit/livekit-server/pkg/routing"
	"github.com/livekit/livekit-server/pkg/rtc/types"
	"github.com/livekit/livekit-server/pkg/telemetry/telemetryfakes"
)

func TestRelayLinkParticipant_NoTransportManager(t *testing.T) {
	p := newRelayLinkParticipantForTest(t, "relay-alice")
	require.True(t, p.IsRemoteRelay())
	require.True(t, p.IsRelayLinkTransport())
	require.Equal(t, types.TransportModeRelayLink, p.TransportMode())
	require.Nil(t, p.TransportManager)
	require.False(t, p.CanRelay())
	require.False(t, p.SubscriberAsPrimary())
	require.Nil(t, p.GetICEConnectionInfo())
	require.NotNil(t, p.GetPacer())

	require.Equal(t, livekit.ParticipantInfo_JOINING, p.State())
	require.False(t, p.HasConnected())
	require.False(t, p.Verify())

	p.ActivateRelayLink()
	require.Equal(t, livekit.ParticipantInfo_ACTIVE, p.State())
	require.True(t, p.HasConnected())
	require.True(t, p.Verify())
	require.True(t, p.IsReady())

	// Signal / PC APIs are no-ops or errors — must not panic.
	p.SetSignalSourceValid(true)
	p.UpdateLastSeenSignal()
	p.Negotiate(true)
	p.ICERestart(nil)
	sd := webrtc.SessionDescription{Type: webrtc.SDPTypeAnswer, SDP: "v=0"}
	p.HandleAnswer(sd)
	_, err := p.GetAnswer()
	require.ErrorIs(t, err, ErrNoPeerConnection)
	require.ErrorIs(t, p.HandleOffer(webrtc.SessionDescription{Type: webrtc.SDPTypeOffer, SDP: "v=0"}), ErrNoPeerConnection)
	require.NoError(t, p.SendDataPacket(livekit.DataPacket_RELIABLE, []byte("x")))

	require.NoError(t, p.Close(false, types.ParticipantCloseReasonRoomClosed, false))
}

func TestRelayLinkParticipant_SkipsAddTrackRelayToAllNodes(t *testing.T) {
	p := newRelayLinkParticipantForTest(t, "relay-bob")
	p.ActivateRelayLink()

	// onTrackPublished path guards with IsRemoteRelay; CanRelay is also false.
	require.False(t, p.CanRelay())
	require.True(t, p.IsRemoteRelay())
}

func TestRelayLinkParticipant_NullSinkJoinResponse(t *testing.T) {
	p := newRelayLinkParticipantForTest(t, "relay-carol")
	require.NoError(t, p.SendJoinResponse(&livekit.JoinResponse{
		Room: &livekit.Room{Name: "r"},
	}))
	require.Equal(t, livekit.ParticipantInfo_JOINED, p.State())
	p.ActivateRelayLink()
	require.Equal(t, livekit.ParticipantInfo_ACTIVE, p.State())
}

func newRelayLinkParticipantForTest(t *testing.T, identity livekit.ParticipantIdentity) *ParticipantImpl {
	t.Helper()
	grants := &auth.ClaimGrants{
		Identity: string(identity),
		Video: &auth.VideoGrant{
			RoomJoin: true,
			Room:     "test",
		},
	}
	grants.Video.SetCanPublish(true)
	grants.Video.SetCanSubscribe(false)
	grants.Video.SetCanPublishData(true)

	sid := livekit.ParticipantID(guid.New(utils.ParticipantPrefix))
	sink := routing.NewNullMessageSink(livekit.ConnectionID("CO_relay_test"))

	p, err := NewParticipant(ParticipantParams{
		SID:              sid,
		Identity:         identity,
		Name:             livekit.ParticipantName(identity),
		Config:           &WebRTCConfig{},
		Sink:             sink,
		ProtocolVersion:  6,
		SessionStartTime: time.Now(),
		Grants:           grants,
		ClientConf:       &livekit.ClientConfiguration{},
		Logger:           logger.GetLogger(),
		Telemetry:        &telemetryfakes.FakeTelemetryService{},
		VersionGenerator: utils.NewDefaultTimedVersionGenerator(),
		TransportMode:    types.TransportModeRelayLink,
		IsRemoteRelay:    true,
	})
	require.NoError(t, err)
	require.NotNil(t, p)
	return p
}
