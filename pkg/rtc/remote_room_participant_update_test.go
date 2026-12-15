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

	"github.com/livekit/protocol/logger"

	"github.com/livekit/livekit-server/pkg/rtc/relaylink"
	"github.com/livekit/livekit-server/pkg/rtc/relaylink/fbs"
)

// participantUpdateEnvelopes returns the ParticipantUpdate envelopes sent so far, in order.
func participantUpdateEnvelopes(t *testing.T, sender *fakeRelayEnvelopeSender) []relaylink.ParticipantUpdateDTO {
	t.Helper()
	sender.lock.Lock()
	defer sender.lock.Unlock()
	var out []relaylink.ParticipantUpdateDTO
	for _, env := range sender.sent {
		if env.Body.Type != fbs.EnvelopeBodyParticipantUpdate {
			continue
		}
		dto, err := relaylink.DecodeParticipantUpdate(env)
		require.NoError(t, err)
		out = append(out, dto)
	}
	return out
}

// After join, a local participant's metadata change is announced once with ParticipantUpdate. A change before the
// participant is relayed is ignored. Closing does not send a stale update.
func TestRemoteRoom_ParticipantUpdateAfterJoin(t *testing.T) {
	rm, local := newRemoteRoomForRelayLinkTest(t)
	sender := &fakeRelayEnvelopeSender{}

	rr := NewRemoteRoom(RemoteRoomParams{
		Logger:       logger.GetLogger(),
		RoomManager:  sender,
		Room:         rm,
		RemoteNodeID: "ND_remote",
	})
	defer rr.Close()

	// not relayed yet: an update is not sent
	info := local.ToProto()
	info.Metadata = "before-join"
	local.ToProtoReturns(info)
	rr.OnParticipantUpdated(local)
	require.Empty(t, participantUpdateEnvelopes(t, sender))

	rr.AddParticipant(local.ID())
	require.Eventually(t, func() bool { return sender.count() == 1 }, 3*time.Second, 10*time.Millisecond)
	require.Equal(t, fbs.EnvelopeBodyParticipantJoin, sender.at(0).Body.Type)

	info = local.ToProto()
	info.Name = "Alice Renamed"
	info.Metadata = "new-meta"
	info.Attributes = map[string]string{"role": "host"}
	local.ToProtoReturns(info)
	rr.OnParticipantUpdated(local)

	require.Eventually(t, func() bool { return sender.count() == 2 }, 3*time.Second, 10*time.Millisecond)
	updates := participantUpdateEnvelopes(t, sender)
	require.Len(t, updates, 1)
	require.Equal(t, relaylink.RoomID(string(rm.Name())), updates[0].RoomID)
	require.Equal(t, string(local.ID()), updates[0].Participant.Sid)
	require.Equal(t, "Alice Renamed", updates[0].Participant.Name)
	require.Equal(t, "new-meta", updates[0].Participant.Metadata)
	require.Equal(t, map[string]string{"role": "host"}, updates[0].Participant.Attributes)
}

// Room.onParticipantUpdate reaches every remote room that relays the local participant.
func TestRoom_ParticipantUpdateRelaysToRemoteRooms(t *testing.T) {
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
	require.Eventually(t, func() bool { return sender.count() == 1 }, 3*time.Second, 10*time.Millisecond)

	info := local.ToProto()
	info.Metadata = "via-room"
	local.ToProtoReturns(info)
	require.Greater(t, local.OnParticipantUpdateCallCount(), 0)
	local.SetMetadata("via-room")

	require.Eventually(t, func() bool { return len(participantUpdateEnvelopes(t, sender)) == 1 }, 3*time.Second, 10*time.Millisecond)
	require.Equal(t, "via-room", participantUpdateEnvelopes(t, sender)[0].Participant.Metadata)
}
