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

	"github.com/livekit/livekit-server/pkg/rtc/types"
	"github.com/livekit/livekit-server/pkg/rtc/types/typesfakes"
)

// A RelayIn participant joined from a remote ParticipantJoin must be visible to local clients
// through ParticipantUpdate, but must not count as a local participant and must carry no tracks.
func TestRoomJoinRelayLinkParticipantVisibleToLocal(t *testing.T) {
	rm := newRoomWithParticipants(t, testRoomOpts{num: 1})
	defer rm.Close(types.ParticipantCloseReasonNone)

	local := rm.GetParticipants()[0].(*typesfakes.FakeLocalParticipant)
	before := local.SendParticipantUpdateCallCount()

	relay := newRelayLinkParticipantForTest(t, "relay-remote")
	require.NoError(t, rm.Join(relay, nil, &ParticipantOptions{AutoSubscribe: false}, nil))
	relay.ActivateRelayLink()

	require.Equal(t, livekit.ParticipantInfo_ACTIVE, relay.State())
	require.Eventually(t, func() bool {
		return local.SendParticipantUpdateCallCount() > before
	}, time.Second, 10*time.Millisecond)

	require.Equal(t, 2, rm.GetParticipantCount())
	require.Len(t, rm.GetLocalParticipants(), 1)
	require.NotNil(t, rm.GetParticipant("relay-remote"))
	require.Empty(t, relay.GetPublishedTracks())
	require.Nil(t, relay.TransportManager)
}
