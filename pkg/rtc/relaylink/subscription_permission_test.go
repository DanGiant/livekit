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
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/livekit/protocol/livekit"

	"github.com/livekit/livekit-server/pkg/rtc/relaylink/fbs"
)

func TestSubscriptionPermissionUpdate_RoundTrip(t *testing.T) {
	in := SubscriptionPermissionUpdateDTO{
		RoomID:       7,
		PublisherSID: "PA_pub",
		Permission: &livekit.SubscriptionPermission{
			AllParticipants: false,
			TrackPermissions: []*livekit.TrackPermission{{
				ParticipantIdentity: "bob",
				TrackSids:           []string{"TR_cam"},
			}},
		},
	}
	env, err := EncodeSubscriptionPermissionUpdate(3, in)
	require.NoError(t, err)
	require.Equal(t, fbs.EnvelopeBodySubscriptionPermissionUpdate, env.Body.Type)
	require.Equal(t, uint32(7), env.RoomId)

	out, err := DecodeSubscriptionPermissionUpdate(roundTripEnvelope(t, env))
	require.NoError(t, err)
	require.Equal(t, in.RoomID, out.RoomID)
	require.Equal(t, in.PublisherSID, out.PublisherSID)
	require.False(t, out.Permission.AllParticipants)
	require.Len(t, out.Permission.TrackPermissions, 1)
	require.Equal(t, "bob", out.Permission.TrackPermissions[0].ParticipantIdentity)
	require.Equal(t, []string{"TR_cam"}, out.Permission.TrackPermissions[0].TrackSids)
}

func TestSubscriptionPermissionUpdate_EmptyPermissionDeniesAll(t *testing.T) {
	env, err := EncodeSubscriptionPermissionUpdate(1, SubscriptionPermissionUpdateDTO{
		RoomID:       1,
		PublisherSID: "PA_x",
		Permission:   &livekit.SubscriptionPermission{},
	})
	require.NoError(t, err)
	out, err := DecodeSubscriptionPermissionUpdate(roundTripEnvelope(t, env))
	require.NoError(t, err)
	require.NotNil(t, out.Permission)
	require.False(t, out.Permission.AllParticipants)
	require.Empty(t, out.Permission.TrackPermissions)
}

func TestSubscriptionPermissionUpdate_WrongBodyType(t *testing.T) {
	_, err := DecodeSubscriptionPermissionUpdate(EncodeParticipantLeave(0, ParticipantLeaveDTO{RoomID: 1, ParticipantSID: "PA_x"}))
	require.ErrorIs(t, err, ErrBadEnvelope)
}
