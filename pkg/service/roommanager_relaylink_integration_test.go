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
	"github.com/livekit/livekit-server/pkg/rpc"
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
	local.StateReturns(livekit.ParticipantInfo_ACTIVE)
	local.IsReadyReturns(true)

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
		OnReady:  rm.onRelayLinkReady,
		OnClosed: rm.onRelayLinkClosed,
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

// connectRelayTestNodes shares the test room between a and b and waits until each side holds the other's participant.
func connectRelayTestNodes(t *testing.T, a, b *relayTestNode) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	a.rm.AddRemoteNodeToRoom(ctx, relayIntegrationRoomName, b.node.NodeID(), b.addr)
	b.rm.AddRemoteNodeToRoom(ctx, relayIntegrationRoomName, a.node.NodeID(), a.addr)

	require.Eventually(t, func() bool {
		return b.room.GetParticipantByID(a.local.ID()) != nil && a.room.GetParticipantByID(b.local.ID()) != nil
	}, 10*time.Second, 20*time.Millisecond)
}

// Closing a room sends a ParticipantLeave for its participants and releases the link to the peer,
// since no room is shared with it anymore.
func TestRelayLinkRoomClose_LeavesPeerAndReleasesLink(t *testing.T) {
	a := newRelayTestNode(t, "alice")
	b := newRelayTestNode(t, "bob")
	connectRelayTestNodes(t, a, b)

	a.room.Close(types.ParticipantCloseReasonRoomClosed)

	require.Eventually(t, func() bool {
		return b.room.GetParticipantByID(a.local.ID()) == nil
	}, 10*time.Second, 20*time.Millisecond)
	require.Equal(t, 1, b.room.GetParticipantCount())
	require.Nil(t, a.rm.relayLinkManager.Get(b.node.NodeID()))
}

// RoomOffline from a node removes only the RelayIns that node originated, and the remote room to it.
// The RelayIn from another node stays, and the link to that node stays up.
func TestRelayLinkRoomOffline_DropsOnlyOriginRelayIns(t *testing.T) {
	a := newRelayTestNode(t, "alice")
	b := newRelayTestNode(t, "bob")
	c := newRelayTestNode(t, "carol")
	connectRelayTestNodes(t, a, b)
	connectRelayTestNodes(t, c, b)

	// b reaches the RoomOffline handler the same way the NATS request does
	svc := &CloudRelayService{
		nodeID:         b.node.NodeID(),
		sessionHandler: &defaultRelaySessionHandler{roomManager: b.rm},
	}
	resp, err := svc.RoomOffline(context.Background(), &rpc.RoomOfflineRequest{
		RoomName: string(relayIntegrationRoomName),
		NodeId:   string(a.node.NodeID()),
	})
	require.NoError(t, err)
	require.Equal(t, string(b.node.NodeID()), resp.NodeId)

	require.Nil(t, b.room.GetParticipantByID(a.local.ID()))
	require.NotNil(t, b.room.GetParticipantByID(c.local.ID()))
	_, err = b.room.GetRemoteRoom(a.node.NodeID())
	require.Error(t, err)
	_, err = b.room.GetRemoteRoom(c.node.NodeID())
	require.NoError(t, err)

	require.Nil(t, b.rm.relayLinkManager.Get(a.node.NodeID()))
	link := b.rm.relayLinkManager.Get(c.node.NodeID())
	require.NotNil(t, link)
	require.True(t, link.IsReady())
}

// A lost link keeps the peer's RelayIns for the grace period only. Once the link is back,
// the RoomSnapshot restores them.
func TestRelayLinkLoss_DropsRelayInsAfterGraceAndRestoresOnReconnect(t *testing.T) {
	a := newRelayTestNode(t, "alice")
	b := newRelayTestNode(t, "bob")
	a.rm.relayLinkGrace = 50 * time.Millisecond
	b.rm.relayLinkGrace = 50 * time.Millisecond
	connectRelayTestNodes(t, a, b)

	// the link drops without RoomOffline or ParticipantLeave; the dialer reconnects with a bumped epoch
	link := a.rm.relayLinkManager.Get(b.node.NodeID())
	require.NotNil(t, link)
	_ = link.Close()

	// both sides drop the peer's RelayIn once the grace period expires
	require.Eventually(t, func() bool {
		return b.room.GetParticipantByID(a.local.ID()) == nil && a.room.GetParticipantByID(b.local.ID()) == nil
	}, 10*time.Second, 10*time.Millisecond)

	// the reconnect exchanges snapshots again, and both RelayIns come back
	require.Eventually(t, func() bool {
		return b.room.GetParticipantByID(a.local.ID()) != nil && a.room.GetParticipantByID(b.local.ID()) != nil
	}, 15*time.Second, 20*time.Millisecond)
	require.Equal(t, 2, a.room.GetParticipantCount())
	require.Equal(t, 2, b.room.GetParticipantCount())
}

// HasParticipants only counts local participants, so a node with only RelayIn participants left
// can shut down gracefully on SIGINT/SIGTERM without waiting forever.
func TestRelayLinkHasParticipants_IgnoresRelayIn(t *testing.T) {
	a := newRelayTestNode(t, "alice")
	b := newRelayTestNode(t, "bob")
	connectRelayTestNodes(t, a, b)

	require.True(t, b.rm.HasParticipants())

	b.room.RemoveParticipant(b.local.Identity(), b.local.ID(), types.ParticipantCloseReasonClientRequestLeave)
	require.Equal(t, 1, b.room.GetParticipantCount())
	require.NotNil(t, b.room.GetParticipantByID(a.local.ID()))
	require.False(t, b.rm.HasParticipants())
}

// ensureRelayLinkAsync keeps redialing after a refused connection until the peer listens.
func TestEnsureRelayLinkAsync_RetriesUntilReady(t *testing.T) {
	a := newRelayTestNode(t, "alice")
	b := newRelayTestNode(t, "bob")

	var dialer, acceptor *relayTestNode
	if relaylink.ShouldDial(a.node.NodeID(), b.node.NodeID()) {
		dialer, acceptor = a, b
	} else {
		dialer, acceptor = b, a
	}

	// close the acceptor listen port so the first dials fail with connection refused
	acceptor.rm.relayLinkManager.Stop()
	closedLn, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	closedAddr := closedLn.Addr().String()
	require.NoError(t, closedLn.Close())

	ctx := context.Background()
	dialer.rm.AddRemoteNodeToRoom(ctx, relayIntegrationRoomName, acceptor.node.NodeID(), closedAddr)

	require.Eventually(t, func() bool {
		dialer.rm.relayEnsureMu.Lock()
		defer dialer.rm.relayEnsureMu.Unlock()
		_, busy := dialer.rm.relayEnsureInFlight[acceptor.node.NodeID()]
		return busy
	}, 2*time.Second, 10*time.Millisecond)

	// peer comes up on a new address; a concurrent ensure picks up the addr while the loop retries
	readyLn, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	readyAddr := readyLn.Addr().String()
	require.NoError(t, readyLn.Close())

	readyMgr, err := relaylink.NewManager(relaylink.ManagerParams{
		LocalNodeID: acceptor.node.NodeID(),
		Config: config.RelayTCPConfig{
			Listen:           readyAddr,
			VideoConnections: 2,
		},
		Keys:     map[string]string{"APItest": "secret-test-value-123456"},
		OnReady:  acceptor.rm.onRelayLinkReady,
		OnClosed: acceptor.rm.onRelayLinkClosed,
		OnEnvelope: func(link *relaylink.Link, env *fbs.RelayEnvelopeT) {
			acceptor.seen.record(env)
			acceptor.rm.onRelayEnvelope(link, env)
		},
	})
	require.NoError(t, err)
	require.NoError(t, readyMgr.Start())
	t.Cleanup(readyMgr.Stop)
	acceptor.rm.relayLinkManager = readyMgr
	acceptor.addr = readyAddr

	acceptor.rm.AddRemoteNodeToRoom(ctx, relayIntegrationRoomName, dialer.node.NodeID(), dialer.addr)
	dialer.rm.ensureRelayLinkAsync(acceptor.node.NodeID(), readyAddr, relayIntegrationRoomName)

	require.Eventually(t, func() bool {
		link := dialer.rm.relayLinkManager.Get(acceptor.node.NodeID())
		return link != nil && link.IsReady()
	}, 20*time.Second, 50*time.Millisecond)
}

// NodeOffline from a shutting-down node drops its RemoteRoom, RelayIns, and RelayLink on peers,
// while leaving other remote nodes untouched.
func TestRelayLinkNodeOffline_DropsRemoteNodeAcrossRooms(t *testing.T) {
	a := newRelayTestNode(t, "alice")
	b := newRelayTestNode(t, "bob")
	c := newRelayTestNode(t, "carol")
	connectRelayTestNodes(t, a, b)
	connectRelayTestNodes(t, c, b)

	svc := &CloudRelayService{
		nodeID:         b.node.NodeID(),
		sessionHandler: &defaultRelaySessionHandler{roomManager: b.rm},
	}
	resp, err := svc.NodeOffline(context.Background(), &rpc.NodeOfflineRequest{
		NodeId: string(a.node.NodeID()),
	})
	require.NoError(t, err)
	require.Equal(t, string(b.node.NodeID()), resp.NodeId)

	require.Nil(t, b.room.GetParticipantByID(a.local.ID()))
	require.NotNil(t, b.room.GetParticipantByID(c.local.ID()))
	_, err = b.room.GetRemoteRoom(a.node.NodeID())
	require.Error(t, err)
	_, err = b.room.GetRemoteRoom(c.node.NodeID())
	require.NoError(t, err)

	require.Nil(t, b.rm.relayLinkManager.Get(a.node.NodeID()))
	link := b.rm.relayLinkManager.Get(c.node.NodeID())
	require.NotNil(t, link)
	require.True(t, link.IsReady())
}
