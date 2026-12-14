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

package service

import (
	"context"
	"net"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/livekit/protocol/livekit"
	"github.com/livekit/protocol/utils"
	"github.com/livekit/protocol/utils/guid"
	"github.com/livekit/protocol/webhook"
	"github.com/livekit/psrpc"

	"github.com/livekit/livekit-server/pkg/clientconfiguration"
	"github.com/livekit/livekit-server/pkg/config"
	"github.com/livekit/livekit-server/pkg/routing"
	"github.com/livekit/livekit-server/pkg/rtc"
	"github.com/livekit/livekit-server/pkg/rtc/relaylink"
	"github.com/livekit/livekit-server/pkg/rtc/relaylink/fbs"
	"github.com/livekit/livekit-server/pkg/rtc/types"
	"github.com/livekit/livekit-server/pkg/rtc/types/typesfakes"
	"github.com/livekit/livekit-server/pkg/sfu"
	"github.com/livekit/livekit-server/pkg/sfu/audio"
	"github.com/livekit/livekit-server/pkg/telemetry"
	"github.com/livekit/livekit-server/pkg/telemetry/prometheus"
	"github.com/livekit/livekit-server/pkg/telemetry/telemetryfakes"
)

const relayIntegrationRoomName = livekit.RoomName("shared")

// envelopeRecorder counts the envelope bodies a node received over its RelayLink.
type envelopeRecorder struct {
	lock  sync.Mutex
	types map[fbs.EnvelopeBody]int
}

func (e *envelopeRecorder) record(env *fbs.RelayEnvelopeT) {
	e.lock.Lock()
	defer e.lock.Unlock()
	e.types[env.Body.Type]++
}

func (e *envelopeRecorder) count(t fbs.EnvelopeBody) int {
	e.lock.Lock()
	defer e.lock.Unlock()
	return e.types[t]
}

// relayTestNode is one server in the A/B integration: a RoomManager with its own RelayLink manager and a room.
type relayTestNode struct {
	rm    *RoomManager
	room  *rtc.Room
	local *typesfakes.FakeLocalParticipant
	node  routing.LocalNode
	addr  string
	seen  *envelopeRecorder
}

func newRelayTestNode(t *testing.T, identity livekit.ParticipantIdentity) *relayTestNode {
	t.Helper()
	require.NoError(t, prometheus.Init("test", livekit.NodeType_SERVER))

	conf, err := config.NewConfig("", true, nil, nil)
	require.NoError(t, err)
	// the default RTC TCP port would collide between the two servers in one process
	conf.RTC.TCPPort = 0

	node, err := routing.NewLocalNodeFromNodeProto(&livekit.Node{
		Id:     string(guid.New(utils.NodePrefix)),
		Ip:     "127.0.0.1",
		Region: "test",
	})
	require.NoError(t, err)

	tel := telemetry.NewTelemetryService(webhook.NewDefaultNotifier("", "", nil), &telemetryfakes.FakeAnalyticsService{})
	rm, err := NewLocalRoomManager(
		conf,
		NewLocalStore(),
		node,
		nil,
		nil,
		tel,
		clientconfiguration.NewStaticClientConfigurationManager(nil),
		nil,
		nil,
		nil,
		utils.NewDefaultTimedVersionGenerator(),
		nil,
		psrpc.NewLocalMessageBus(),
		nil,
	)
	require.NoError(t, err)

	room := rtc.NewRoom(
		&livekit.Room{Name: string(relayIntegrationRoomName)},
		nil,
		rtc.WebRTCConfig{},
		config.RoomConfig{EmptyTimeout: 5 * 60, DepartureTimeout: 1},
		&sfu.AudioConfig{AudioLevelConfig: audio.AudioLevelConfig{UpdateInterval: 1000, SmoothIntervals: 1}},
		&livekit.ServerInfo{Edition: livekit.ServerInfo_Standard, NodeId: string(node.NodeID())},
		tel,
		nil, nil, nil,
	)
	t.Cleanup(func() { room.Close(types.ParticipantCloseReasonNone) })
	require.True(t, room.Hold())
	room.Release()

	rm.lock.Lock()
	rm.rooms[relayIntegrationRoomName] = room
	rm.lock.Unlock()

	// the local participant is a fake: it only needs identity, state and a ParticipantInfo for snapshots
	local := rtc.NewMockParticipant(identity, types.CurrentProtocol, false, true)
	local.ToProtoReturns(&livekit.ParticipantInfo{
		Sid:      string(local.ID()),
		Identity: string(identity),
		State:    livekit.ParticipantInfo_ACTIVE,
	})
	require.NoError(t, room.Join(local, nil, &rtc.ParticipantOptions{AutoSubscribe: true}, nil))

	ln, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	addr := ln.Addr().String()
	require.NoError(t, ln.Close())

	seen := &envelopeRecorder{types: make(map[fbs.EnvelopeBody]int)}
	linkManager, err := relaylink.NewManager(relaylink.ManagerParams{
		LocalNodeID: node.NodeID(),
		Config: config.RelayTCPConfig{
			Listen:           addr,
			VideoConnections: 2,
		},
		Keys: map[string]string{"APItest": "secret-test-value-123456"},
		OnEnvelope: func(link *relaylink.Link, env *fbs.RelayEnvelopeT) {
			seen.record(env)
			rm.onRelayEnvelope(link, env)
		},
		OnReady: rm.onRelayLinkReady,
	})
	require.NoError(t, err)
	require.NoError(t, linkManager.Start())
	t.Cleanup(linkManager.Stop)
	rm.relayLinkManager = linkManager

	return &relayTestNode{rm: rm, room: room, local: local, node: node, addr: addr, seen: seen}
}

// Two servers, one participant each: both sides see the other's participant as a RelayIn,
// and the other local participant stays out of the local list.
func TestRelayLinkRoomSnapshot_TwoNodesSeeEachOther(t *testing.T) {
	a := newRelayTestNode(t, "alice")
	b := newRelayTestNode(t, "bob")

	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	a.rm.AddRemoteNodeToRoom(ctx, relayIntegrationRoomName, b.node.NodeID(), b.addr)
	b.rm.AddRemoteNodeToRoom(ctx, relayIntegrationRoomName, a.node.NodeID(), a.addr)

	// the RoomSnapshot is exchanged in both directions once the link is up
	require.Eventually(t, func() bool {
		return a.seen.count(fbs.EnvelopeBodyRoomSnapshot) > 0 && b.seen.count(fbs.EnvelopeBodyRoomSnapshot) > 0
	}, 10*time.Second, 20*time.Millisecond)

	require.Eventually(t, func() bool {
		relayOnB := b.room.GetParticipantByID(a.local.ID())
		relayOnA := a.room.GetParticipantByID(b.local.ID())
		return relayOnB != nil && relayOnB.IsRemoteRelay() && relayOnA != nil && relayOnA.IsRemoteRelay()
	}, 10*time.Second, 20*time.Millisecond)

	// each side: 2 participants in total, but only its own real participant is local
	require.Equal(t, 2, a.room.GetParticipantCount())
	require.Equal(t, 2, b.room.GetParticipantCount())
	require.Len(t, a.room.GetLocalParticipants(), 1)
	require.Len(t, b.room.GetLocalParticipants(), 1)

	relayOnB := b.room.GetParticipantByID(a.local.ID())
	require.Equal(t, a.local.Identity(), relayOnB.Identity())
	require.Equal(t, livekit.ParticipantInfo_ACTIVE, relayOnB.State())
	require.Empty(t, relayOnB.GetPublishedTracks())

	// a repeated snapshot is an idempotent upsert: nothing is replaced or duplicated
	snapshot, err := relaylink.EncodeRoomSnapshot(0, relaylink.RoomSnapshotDTO{
		RoomName:     string(relayIntegrationRoomName),
		RoomID:       relaylink.RoomID(string(relayIntegrationRoomName)),
		Participants: []*livekit.ParticipantInfo{a.local.ToProto()},
	})
	require.NoError(t, err)
	b.rm.onRelayEnvelope(nil, snapshot)

	require.Equal(t, 2, b.room.GetParticipantCount())
	require.Same(t, relayOnB, b.room.GetParticipantByID(a.local.ID()))
}
