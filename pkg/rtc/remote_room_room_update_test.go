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

// roomUpdateEnvelopes returns the RoomUpdate envelopes sent so far, in order.
func roomUpdateEnvelopes(t *testing.T, sender *fakeRelayEnvelopeSender) []relaylink.RoomUpdateDTO {
	t.Helper()
	sender.lock.Lock()
	defer sender.lock.Unlock()
	var out []relaylink.RoomUpdateDTO
	for _, env := range sender.sent {
		if env.Body.Type != fbs.EnvelopeBodyRoomUpdate {
			continue
		}
		dto, err := relaylink.DecodeRoomUpdate(env)
		require.NoError(t, err)
		out = append(out, dto)
	}
	return out
}

// SetMetadata on a room shared with a remote node announces RoomUpdate once. An identical follow-up is not resent.
func TestRoom_SetMetadataRelaysRoomUpdate(t *testing.T) {
	rm, _ := newRemoteRoomForRelayLinkTest(t)
	sender := &fakeRelayEnvelopeSender{}

	rr := NewRemoteRoom(RemoteRoomParams{
		Logger:       logger.GetLogger(),
		RoomManager:  sender,
		Room:         rm,
		RemoteNodeID: "ND_remote",
	})
	defer rr.Close()
	rm.AddRemoteRoom(rr)

	<-rm.SetMetadata("hello-meta")
	require.Eventually(t, func() bool {
		return len(roomUpdateEnvelopes(t, sender)) == 1
	}, 3*time.Second, 10*time.Millisecond)

	dto := roomUpdateEnvelopes(t, sender)[0]
	require.Equal(t, relaylink.RoomID(string(rm.Name())), dto.RoomID)
	require.Equal(t, string(rm.Name()), dto.RoomName)
	require.Equal(t, "hello-meta", dto.Metadata)
	require.False(t, dto.ActiveRecording)

	// the same values again are not announced a second time
	before := sender.count()
	<-rm.SetMetadata("hello-meta")
	require.Never(t, func() bool { return sender.count() > before }, 200*time.Millisecond, 10*time.Millisecond)

	<-rm.SetMetadata("next-meta")
	require.Eventually(t, func() bool {
		return len(roomUpdateEnvelopes(t, sender)) == 2
	}, 3*time.Second, 10*time.Millisecond)
	require.Equal(t, "next-meta", roomUpdateEnvelopes(t, sender)[1].Metadata)
}

// A RoomUpdate applied from a peer updates local metadata and notifies local clients, without bouncing the same
// values back to the peer.
func TestRoom_ApplyRelayedRoomUpdateNotifiesLocalsWithoutBounce(t *testing.T) {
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

	updatesBefore := local.SendRoomUpdateCallCount()
	rm.ApplyRelayedRoomUpdate("from-peer", true)

	require.Equal(t, "from-peer", rm.ToProto().Metadata)
	require.True(t, rm.ToProto().ActiveRecording)
	require.Eventually(t, func() bool {
		return local.SendRoomUpdateCallCount() > updatesBefore
	}, 3*time.Second, 10*time.Millisecond)
	got := local.SendRoomUpdateArgsForCall(local.SendRoomUpdateCallCount() - 1)
	require.Equal(t, "from-peer", got.Metadata)
	require.True(t, got.ActiveRecording)

	require.Empty(t, roomUpdateEnvelopes(t, sender))
}
