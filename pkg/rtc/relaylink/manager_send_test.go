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
	"context"
	"net"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/livekit/protocol/livekit"

	"github.com/livekit/livekit-server/pkg/config"
	"github.com/livekit/livekit-server/pkg/rtc/relaylink/fbs"
)

func TestRoomID_StableAndNonZero(t *testing.T) {
	require.NotZero(t, RoomID("room"))
	require.Equal(t, RoomID("room"), RoomID("room"))
	require.NotEqual(t, RoomID("room"), RoomID("room-2"))
}

// Send writes an envelope on the ready link; the peer receives it through OnEnvelope.
func TestManager_SendRoomEnvelope(t *testing.T) {
	smallID := livekit.NodeID("ND_aaa")
	largeID := livekit.NodeID("ND_zzz")
	keys := testKeys()

	ln, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	listenAddr := ln.Addr().String()
	require.NoError(t, ln.Close())

	received := make(chan *fbs.RelayEnvelopeT, 4)
	acceptor, err := NewManager(ManagerParams{
		LocalNodeID: largeID,
		Config: config.RelayTCPConfig{
			Listen:           listenAddr,
			VideoConnections: 2,
		},
		Keys: keys,
		OnEnvelope: func(_ *Link, env *fbs.RelayEnvelopeT) {
			received <- env
		},
	})
	require.NoError(t, err)
	require.NoError(t, acceptor.Start())
	defer acceptor.Stop()

	dialer, err := NewManager(ManagerParams{
		LocalNodeID: smallID,
		Config: config.RelayTCPConfig{
			VideoConnections: 2,
		},
		Keys: keys,
	})
	require.NoError(t, err)
	defer dialer.Stop()

	env := EncodeParticipantLeave(0, ParticipantLeaveDTO{
		RoomID:         RoomID("room"),
		ParticipantSID: "PA_test",
		Reason:         livekit.DisconnectReason_CLIENT_INITIATED,
	})

	// no link yet
	require.ErrorIs(t, dialer.Send(largeID, env), ErrNoReadyLink)

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	_, err = dialer.Dial(ctx, largeID, listenAddr)
	require.NoError(t, err)

	require.NoError(t, dialer.Send(largeID, env))
	select {
	case got := <-received:
		require.Equal(t, fbs.EnvelopeBodyParticipantLeave, got.Body.Type)
		require.Equal(t, RoomID("room"), got.RoomId)
		require.Equal(t, uint64(1), got.Seq)
	case <-time.After(3 * time.Second):
		require.FailNow(t, "envelope not received by peer")
	}

	require.ErrorIs(t, dialer.Send(largeID, nil), ErrNilEnvelope)
}
