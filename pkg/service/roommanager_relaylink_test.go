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
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/livekit/protocol/livekit"
)

func TestRelayLinkGrantsFromParticipantInfo(t *testing.T) {
	info := &livekit.ParticipantInfo{
		Sid:        "PA_remote",
		Identity:   "alice",
		Name:       "Alice",
		Metadata:   "meta",
		Attributes: map[string]string{"k": "v"},
		Kind:       livekit.ParticipantInfo_AGENT,
		Permission: &livekit.ParticipantPermission{
			CanPublish:     true,
			CanPublishData: true,
			CanSubscribe:   false,
			Hidden:         true,
		},
	}

	grants := relayLinkGrants(info, "room")
	require.Equal(t, "alice", grants.Identity)
	require.Equal(t, "Alice", grants.Name)
	require.Equal(t, "meta", grants.Metadata)
	require.Equal(t, map[string]string{"k": "v"}, grants.Attributes)
	require.Equal(t, livekit.ParticipantInfo_AGENT, grants.GetParticipantKind())
	require.Equal(t, "room", grants.Video.Room)
	require.True(t, grants.Video.RoomJoin)
	require.True(t, grants.Video.GetCanPublish())
	require.True(t, grants.Video.GetCanPublishData())
	require.False(t, grants.Video.GetCanSubscribe())
	require.True(t, grants.Video.Hidden)
}

func TestRelayLinkGrantsWithoutPermission(t *testing.T) {
	grants := relayLinkGrants(&livekit.ParticipantInfo{Identity: "bob"}, "room")
	require.Equal(t, "bob", grants.Identity)
	require.Equal(t, livekit.ParticipantInfo_STANDARD, grants.GetParticipantKind())
	require.NotNil(t, grants.Video)
}
