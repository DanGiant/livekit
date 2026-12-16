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

func subscriptionPermissionEnvelopes(t *testing.T, sender *fakeRelayEnvelopeSender) []relaylink.SubscriptionPermissionUpdateDTO {
	t.Helper()
	sender.lock.Lock()
	defer sender.lock.Unlock()
	var out []relaylink.SubscriptionPermissionUpdateDTO
	for _, env := range sender.sent {
		if env.Body.Type != fbs.EnvelopeBodySubscriptionPermissionUpdate {
			continue
		}
		dto, err := relaylink.DecodeSubscriptionPermissionUpdate(env)
		require.NoError(t, err)
		out = append(out, dto)
	}
	return out
}

// After join, a local publisher's SubscriptionPermission is announced once to the peer. Before the participant is
// relayed, the update is ignored.
func TestRemoteRoom_SubscriptionPermissionAfterJoin(t *testing.T) {
	rm, local := newRemoteRoomForRelayLinkTest(t)
	sender := &fakeRelayEnvelopeSender{}

	rr := NewRemoteRoom(RemoteRoomParams{
		Logger:       logger.GetLogger(),
		RoomManager:  sender,
		Room:         rm,
		RemoteNodeID: "ND_remote",
	})
	defer rr.Close()

	perm := &livekit.SubscriptionPermission{
		TrackPermissions: []*livekit.TrackPermission{{
			ParticipantIdentity: "bob",
			AllTracks:           true,
		}},
	}
	rr.OnSubscriptionPermission(local, perm)
	require.Empty(t, subscriptionPermissionEnvelopes(t, sender))

	rr.AddParticipant(local.ID())
	require.Eventually(t, func() bool { return sender.count() == 1 }, 3*time.Second, 10*time.Millisecond)

	rr.OnSubscriptionPermission(local, perm)
	require.Eventually(t, func() bool { return sender.count() == 2 }, 3*time.Second, 10*time.Millisecond)

	updates := subscriptionPermissionEnvelopes(t, sender)
	require.Len(t, updates, 1)
	require.Equal(t, local.ID(), updates[0].PublisherSID)
	require.Equal(t, relaylink.RoomID(string(rm.Name())), updates[0].RoomID)
	require.Len(t, updates[0].Permission.TrackPermissions, 1)
	require.Equal(t, "bob", updates[0].Permission.TrackPermissions[0].ParticipantIdentity)
	require.True(t, updates[0].Permission.TrackPermissions[0].AllTracks)
}

// Room.UpdateSubscriptionPermission reaches every remote room that relays the local publisher.
func TestRoom_SubscriptionPermissionRelaysToRemoteRooms(t *testing.T) {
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

	perm := &livekit.SubscriptionPermission{AllParticipants: true}
	require.NoError(t, rm.UpdateSubscriptionPermission(local, perm))

	require.Eventually(t, func() bool {
		return len(subscriptionPermissionEnvelopes(t, sender)) == 1
	}, 3*time.Second, 10*time.Millisecond)
	require.True(t, subscriptionPermissionEnvelopes(t, sender)[0].Permission.AllParticipants)

	require.Equal(t, 1, local.UpdateSubscriptionPermissionCallCount())
	got, _, _ := local.UpdateSubscriptionPermissionArgsForCall(0)
	require.True(t, got.AllParticipants)
}
