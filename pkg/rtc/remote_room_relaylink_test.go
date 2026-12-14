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
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"go.uber.org/atomic"

	"github.com/livekit/protocol/livekit"
	"github.com/livekit/protocol/logger"

	"github.com/livekit/livekit-server/pkg/rtc/relaylink"
	"github.com/livekit/livekit-server/pkg/rtc/relaylink/fbs"
	"github.com/livekit/livekit-server/pkg/rtc/types"
	"github.com/livekit/livekit-server/pkg/rtc/types/typesfakes"
)

// fakeRelayEnvelopeSender records envelopes sent over the RelayLink and can fail the first N sends.
type fakeRelayEnvelopeSender struct {
	lock       sync.Mutex
	sent       []*fbs.RelayEnvelopeT
	failNext   int
	channelSeq atomic.Uint32
}

func (f *fakeRelayEnvelopeSender) SendRelayEnvelope(_ livekit.NodeID, env *fbs.RelayEnvelopeT) error {
	f.lock.Lock()
	defer f.lock.Unlock()
	if f.failNext > 0 {
		f.failNext--
		return errors.New("link not ready")
	}
	f.sent = append(f.sent, env)
	return nil
}

// NewRelayTrackSender fails: tests that do not publish tracks never reach it
func (f *fakeRelayEnvelopeSender) NewRelayTrackSender(
	livekit.NodeID, uint32, relaylink.TrackChannelDTO,
) (*relaylink.FbTrackSender, error) {
	return nil, errors.New("link not ready")
}

func (f *fakeRelayEnvelopeSender) NextRelayChannelID() uint32 {
	return uint32(f.channelSeq.Inc())
}

func (f *fakeRelayEnvelopeSender) count() int {
	f.lock.Lock()
	defer f.lock.Unlock()
	return len(f.sent)
}

func (f *fakeRelayEnvelopeSender) at(i int) *fbs.RelayEnvelopeT {
	f.lock.Lock()
	defer f.lock.Unlock()
	return f.sent[i]
}

func newRemoteRoomForRelayLinkTest(t *testing.T) (*Room, *typesfakes.FakeLocalParticipant) {
	rm := newRoomWithParticipants(t, testRoomOpts{num: 1})
	t.Cleanup(func() { rm.Close(types.ParticipantCloseReasonNone) })

	local := rm.GetParticipants()[0].(*typesfakes.FakeLocalParticipant)
	local.ToProtoReturns(&livekit.ParticipantInfo{
		Sid:      string(local.ID()),
		Identity: string(local.Identity()),
	})
	return rm, local
}

// Adding a local participant emits ParticipantJoin over the link; removing it emits ParticipantLeave.
func TestRemoteRoom_EmitsJoinAndLeaveOverRelayLink(t *testing.T) {
	rm, local := newRemoteRoomForRelayLinkTest(t)
	sender := &fakeRelayEnvelopeSender{}

	rr := NewRemoteRoom(RemoteRoomParams{
		Logger:       logger.GetLogger(),
		RoomManager:  sender,
		Room:         rm,
		RemoteNodeID: "ND_remote",
	})
	defer rr.Close()

	rr.AddParticipant(local.ID())
	require.Eventually(t, func() bool { return sender.count() == 1 }, 3*time.Second, 10*time.Millisecond)

	join := sender.at(0)
	require.Equal(t, fbs.EnvelopeBodyParticipantJoin, join.Body.Type)
	require.Equal(t, relaylink.RoomID(string(rm.Name())), join.RoomId)
	dto, err := relaylink.DecodeParticipantJoin(join)
	require.NoError(t, err)
	require.Equal(t, string(local.ID()), dto.Participant.Sid)
	require.Equal(t, string(local.Identity()), dto.Participant.Identity)

	rr.RemoveParticipant(local.ID())
	require.Eventually(t, func() bool { return sender.count() == 2 }, 3*time.Second, 10*time.Millisecond)

	leave := sender.at(1)
	require.Equal(t, fbs.EnvelopeBodyParticipantLeave, leave.Body.Type)
	require.Equal(t, relaylink.RoomID(string(rm.Name())), leave.RoomId)
	leaveDTO, err := relaylink.DecodeParticipantLeave(leave)
	require.NoError(t, err)
	require.Equal(t, local.ID(), leaveDTO.ParticipantSID)
}

// Closing the remote room tells the peer that the relayed participant is gone, exactly once.
func TestRemoteRoom_CloseSendsLeaveForRelayedParticipants(t *testing.T) {
	rm, local := newRemoteRoomForRelayLinkTest(t)
	sender := &fakeRelayEnvelopeSender{}

	rr := NewRemoteRoom(RemoteRoomParams{
		Logger:       logger.GetLogger(),
		RoomManager:  sender,
		Room:         rm,
		RemoteNodeID: "ND_remote",
	})

	rr.AddParticipant(local.ID())
	require.Eventually(t, func() bool {
		rr.lock.RLock()
		relaying := rr.participantRelayings[local.ID()]
		rr.lock.RUnlock()
		return relaying != nil && relaying.getState() == RelayingStatus_ACTIVE
	}, 3*time.Second, 10*time.Millisecond)
	require.Equal(t, 1, sender.count())

	rr.Close()
	require.Equal(t, 2, sender.count())
	leave := sender.at(1)
	require.Equal(t, fbs.EnvelopeBodyParticipantLeave, leave.Body.Type)
	leaveDTO, err := relaylink.DecodeParticipantLeave(leave)
	require.NoError(t, err)
	require.Equal(t, local.ID(), leaveDTO.ParticipantSID)

	// a second close is a no-op
	rr.Close()
	require.Equal(t, 2, sender.count())
}

// While the link is not ready, the join stays pending and is retried by the reconcile loop.
func TestRemoteRoom_RetriesJoinUntilLinkReady(t *testing.T) {
	rm, local := newRemoteRoomForRelayLinkTest(t)
	sender := &fakeRelayEnvelopeSender{failNext: 2}

	rr := NewRemoteRoom(RemoteRoomParams{
		Logger:       logger.GetLogger(),
		RoomManager:  sender,
		Room:         rm,
		RemoteNodeID: "ND_remote",
	})
	defer rr.Close()

	rr.AddParticipant(local.ID())
	require.Eventually(t, func() bool { return sender.count() == 1 }, 6*time.Second, 20*time.Millisecond)
	require.Equal(t, fbs.EnvelopeBodyParticipantJoin, sender.at(0).Body.Type)
}

// The snapshot lists the room's relayable participants only: recorders stay local.
func TestRemoteRoom_SendRoomSnapshotCarriesRelayableParticipants(t *testing.T) {
	rm, local := newRemoteRoomForRelayLinkTest(t)

	recorder := NewMockParticipant("recorder", types.CurrentProtocol, false, false)
	recorder.IsRecorderReturns(true)
	recorder.ToProtoReturns(&livekit.ParticipantInfo{Sid: string(recorder.ID()), Identity: "recorder"})
	require.NoError(t, rm.Join(recorder, nil, &ParticipantOptions{AutoSubscribe: false}, nil))

	sender := &fakeRelayEnvelopeSender{}
	rr := NewRemoteRoom(RemoteRoomParams{
		Logger:       logger.GetLogger(),
		RoomManager:  sender,
		Room:         rm,
		RemoteNodeID: "ND_remote",
	})
	defer rr.Close()

	require.NoError(t, rr.SendRoomSnapshot())
	require.Equal(t, 1, sender.count())

	snapshot := sender.at(0)
	require.Equal(t, fbs.EnvelopeBodyRoomSnapshot, snapshot.Body.Type)
	require.Equal(t, relaylink.RoomID(string(rm.Name())), snapshot.RoomId)

	dto, err := relaylink.DecodeRoomSnapshot(snapshot)
	require.NoError(t, err)
	require.Equal(t, string(rm.Name()), dto.RoomName)
	require.Len(t, dto.Participants, 1)
	require.Equal(t, string(local.Identity()), dto.Participants[0].Identity)
}
