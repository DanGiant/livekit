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

	"github.com/stretchr/testify/require"

	"github.com/livekit/protocol/livekit"
	"github.com/livekit/protocol/logger"

	"github.com/livekit/livekit-server/pkg/rtc/relaylink"
	"github.com/livekit/livekit-server/pkg/rtc/relaylink/fbs"
)

func connectionQualityEnvelopes(t *testing.T, sender *fakeRelayEnvelopeSender) []relaylink.ConnectionQualityUpdateDTO {
	t.Helper()
	sender.lock.Lock()
	defer sender.lock.Unlock()
	var out []relaylink.ConnectionQualityUpdateDTO
	for _, env := range sender.sent {
		if env.Body.Type != fbs.EnvelopeBodyConnectionQualityUpdate {
			continue
		}
		dto, err := relaylink.DecodeConnectionQualityUpdate(env)
		require.NoError(t, err)
		out = append(out, dto)
	}
	return out
}

// countEnvelopes counts the envelopes of one body type. Waits use it rather than the total, since a RoomUpdate can be
// sent for a remote room at any time.
func countEnvelopes(sender *fakeRelayEnvelopeSender, bodyType fbs.EnvelopeBody) int {
	sender.lock.Lock()
	defer sender.lock.Unlock()
	n := 0
	for _, env := range sender.sent {
		if env.Body.Type == bodyType {
			n++
		}
	}
	return n
}

func cqInfo(sid livekit.ParticipantID, quality livekit.ConnectionQuality) *livekit.ConnectionQualityInfo {
	return &livekit.ConnectionQualityInfo{
		ParticipantSid: string(sid),
		Quality:        quality,
		Score:          3.5,
	}
}

// Only participants that are actively relayed are announced. An unchanged quality is not announced again, and a
// change of quality is.
func TestRemoteRoom_ConnectionQualityOnlyRelayedParticipants(t *testing.T) {
	rm, local := newRemoteRoomForRelayLinkTest(t)
	sender := &fakeRelayEnvelopeSender{}

	rr := NewRemoteRoom(RemoteRoomParams{
		Logger:       logger.GetLogger(),
		RoomManager:  sender,
		Room:         rm,
		RemoteNodeID: "ND_remote",
	})
	defer rr.Close()

	const stranger = livekit.ParticipantID("PA_stranger")

	// not relayed yet: nothing is announced
	rr.SendConnectionQualityUpdate([]*livekit.ConnectionQualityInfo{
		cqInfo(local.ID(), livekit.ConnectionQuality_GOOD),
	})
	require.Empty(t, connectionQualityEnvelopes(t, sender))

	rr.AddParticipant(local.ID())
	require.Eventually(t, func() bool { return countEnvelopes(sender, fbs.EnvelopeBodyParticipantJoin) == 1 }, 3*time.Second, 10*time.Millisecond)

	// the local participant is relayed; the stranger is not
	rr.SendConnectionQualityUpdate([]*livekit.ConnectionQualityInfo{
		cqInfo(local.ID(), livekit.ConnectionQuality_GOOD),
		cqInfo(stranger, livekit.ConnectionQuality_POOR),
	})
	updates := connectionQualityEnvelopes(t, sender)
	require.Len(t, updates, 1)
	require.Equal(t, relaylink.RoomID(string(rm.Name())), updates[0].RoomID)
	require.Len(t, updates[0].Updates, 1)
	require.Equal(t, local.ID(), livekit.ParticipantID(updates[0].Updates[0].ParticipantSid))
	require.Equal(t, livekit.ConnectionQuality_GOOD, updates[0].Updates[0].Quality)

	// same quality again: not announced again
	rr.SendConnectionQualityUpdate([]*livekit.ConnectionQualityInfo{
		cqInfo(local.ID(), livekit.ConnectionQuality_GOOD),
	})
	require.Len(t, connectionQualityEnvelopes(t, sender), 1)

	// quality changed: announced
	rr.SendConnectionQualityUpdate([]*livekit.ConnectionQualityInfo{
		cqInfo(local.ID(), livekit.ConnectionQuality_POOR),
	})
	updates = connectionQualityEnvelopes(t, sender)
	require.Len(t, updates, 2)
	require.Equal(t, livekit.ConnectionQuality_POOR, updates[1].Updates[0].Quality)
}

// A failed send is not recorded, so the next tick announces the same quality again.
func TestRemoteRoom_ConnectionQualityRetriedAfterSendFailure(t *testing.T) {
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
	require.Eventually(t, func() bool { return countEnvelopes(sender, fbs.EnvelopeBodyParticipantJoin) == 1 }, 3*time.Second, 10*time.Millisecond)

	sender.lock.Lock()
	sender.failNext = 1
	sender.lock.Unlock()

	info := []*livekit.ConnectionQualityInfo{cqInfo(local.ID(), livekit.ConnectionQuality_GOOD)}
	rr.SendConnectionQualityUpdate(info)
	require.Empty(t, connectionQualityEnvelopes(t, sender))

	rr.SendConnectionQualityUpdate(info)
	require.Len(t, connectionQualityEnvelopes(t, sender), 1)
}

// After the relay of a participant ends, the peer drops its RelayIn. When the participant is relayed again, its
// current quality is announced again, even if it did not change.
func TestRemoteRoom_ConnectionQualityAnnouncedAgainAfterRelayRestarts(t *testing.T) {
	rm, local := newRemoteRoomForRelayLinkTest(t)
	sender := &fakeRelayEnvelopeSender{}

	rr := NewRemoteRoom(RemoteRoomParams{
		Logger:       logger.GetLogger(),
		RoomManager:  sender,
		Room:         rm,
		RemoteNodeID: "ND_remote",
	})
	defer rr.Close()

	info := []*livekit.ConnectionQualityInfo{cqInfo(local.ID(), livekit.ConnectionQuality_GOOD)}

	rr.AddParticipant(local.ID())
	require.Eventually(t, func() bool { return countEnvelopes(sender, fbs.EnvelopeBodyParticipantJoin) == 1 }, 3*time.Second, 10*time.Millisecond)
	rr.SendConnectionQualityUpdate(info)
	require.Len(t, connectionQualityEnvelopes(t, sender), 1)

	// relay ends: ParticipantLeave is sent
	rr.RemoveParticipant(local.ID())
	require.Eventually(t, func() bool { return countEnvelopes(sender, fbs.EnvelopeBodyParticipantLeave) == 1 }, 3*time.Second, 10*time.Millisecond)

	// relay starts again: the same quality must be announced once more
	rr.AddParticipant(local.ID())
	require.Eventually(t, func() bool {
		rr.SendConnectionQualityUpdate(info)
		return len(connectionQualityEnvelopes(t, sender)) == 2
	}, 3*time.Second, 10*time.Millisecond)
}

// Room.relayConnectionQualities reaches every remote room that relays a local participant.
func TestRoom_ConnectionQualityRelaysToRemoteRooms(t *testing.T) {
	rm, local := newRemoteRoomForRelayLinkTest(t)
	sender := &fakeRelayEnvelopeSender{}

	rr := NewRemoteRoom(RemoteRoomParams{
		Logger:       logger.GetLogger(),
		RoomManager:  sender,
		Room:         rm,
		RemoteNodeID: "ND_remote",
	})
	defer rr.Close()
	rm.AddRemoteRoom(rr)

	rr.AddParticipant(local.ID())
	require.Eventually(t, func() bool { return countEnvelopes(sender, fbs.EnvelopeBodyParticipantJoin) == 1 }, 3*time.Second, 10*time.Millisecond)

	rm.relayConnectionQualities(nil)
	require.Empty(t, connectionQualityEnvelopes(t, sender))

	rm.relayConnectionQualities([]*livekit.ConnectionQualityInfo{
		cqInfo(local.ID(), livekit.ConnectionQuality_EXCELLENT),
	})
	updates := connectionQualityEnvelopes(t, sender)
	require.Len(t, updates, 1)
	require.Equal(t, livekit.ConnectionQuality_EXCELLENT, updates[0].Updates[0].Quality)
}
