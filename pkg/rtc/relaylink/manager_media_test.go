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

// MediaRtp written on a media connection must reach the peer's OnEnvelope, the same as control envelopes.
func TestManager_MediaRtpDeliveredOverMediaConn(t *testing.T) {
	smallID := livekit.NodeID("ND_aaa")
	largeID := livekit.NodeID("ND_zzz")
	keys := testKeys()

	ln, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	listenAddr := ln.Addr().String()
	require.NoError(t, ln.Close())

	received := make(chan *fbs.RelayEnvelopeT, 8)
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

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	_, err = dialer.Dial(ctx, largeID, listenAddr)
	require.NoError(t, err)

	link := dialer.Get(largeID)
	require.NotNil(t, link)

	rtpPacket := []byte{0x80, 111, 0, 7, 0, 0, 3, 0xc0, 0, 0, 0x10, 0x23, 1, 2, 3}
	env := EncodeMediaRtp(0, RoomID("room"), MediaRtpDTO{ChannelID: 9, RTPPacket: rtpPacket})
	require.NoError(t, link.WriteMedia(0, env))

	select {
	case got := <-received:
		require.Equal(t, fbs.EnvelopeBodyMediaRtp, got.Body.Type)
		dto, err := DecodeMediaRtp(got)
		require.NoError(t, err)
		require.Equal(t, uint32(9), dto.ChannelID)
		require.Equal(t, rtpPacket, dto.RTPPacket)
	case <-time.After(3 * time.Second):
		require.FailNow(t, "MediaRtp not received on media connection")
	}
}

func TestManager_NextChannelIDUniqueAndNonZero(t *testing.T) {
	m, err := NewManager(ManagerParams{LocalNodeID: "ND_a", Keys: testKeys()})
	require.NoError(t, err)
	defer m.Stop()

	seen := make(map[uint32]bool)
	for i := 0; i < 100; i++ {
		id := m.NextChannelID()
		require.NotZero(t, id)
		require.False(t, seen[id])
		seen[id] = true
	}
}
