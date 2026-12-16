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
	"fmt"

	"github.com/livekit/protocol/livekit"
	"google.golang.org/protobuf/proto"

	"github.com/livekit/livekit-server/pkg/rtc/relaylink/fbs"
)

// SubscriptionPermissionUpdateDTO is the internal form of a SubscriptionPermissionUpdate FlatBuffer body.
// Permission is the publisher's livekit.SubscriptionPermission; the peer applies it on the RelayIn of PublisherSID.
type SubscriptionPermissionUpdateDTO struct {
	RoomID       uint32
	PublisherSID livekit.ParticipantID
	Permission   *livekit.SubscriptionPermission
}

// EncodeSubscriptionPermissionUpdate builds a RelayEnvelope carrying SubscriptionPermissionUpdate for dto.RoomID.
func EncodeSubscriptionPermissionUpdate(seq uint64, dto SubscriptionPermissionUpdateDTO) (*fbs.RelayEnvelopeT, error) {
	var permProto []byte
	if dto.Permission != nil {
		b, err := proto.Marshal(dto.Permission)
		if err != nil {
			return nil, fmt.Errorf("marshal SubscriptionPermission: %w", err)
		}
		permProto = b
	}
	return newEnvelope(seq, dto.RoomID, fbs.EnvelopeBodySubscriptionPermissionUpdate, &fbs.SubscriptionPermissionUpdateT{
		RoomId:          dto.RoomID,
		PublisherSid:    string(dto.PublisherSID),
		PermissionProto: permProto,
	}), nil
}

// DecodeSubscriptionPermissionUpdate extracts SubscriptionPermissionUpdateDTO from a RelayEnvelope.
func DecodeSubscriptionPermissionUpdate(env *fbs.RelayEnvelopeT) (SubscriptionPermissionUpdateDTO, error) {
	body, err := envelopeBody[*fbs.SubscriptionPermissionUpdateT](env, fbs.EnvelopeBodySubscriptionPermissionUpdate)
	if err != nil {
		return SubscriptionPermissionUpdateDTO{}, err
	}
	// An empty SubscriptionPermission marshals to zero bytes; still treat it as a real (restrictive) update,
	// not a missing permission. Callers that mean "no update" omit the envelope entirely.
	perm := &livekit.SubscriptionPermission{}
	if len(body.PermissionProto) > 0 {
		if err := proto.Unmarshal(body.PermissionProto, perm); err != nil {
			return SubscriptionPermissionUpdateDTO{}, fmt.Errorf("unmarshal SubscriptionPermission: %w", err)
		}
	}
	return SubscriptionPermissionUpdateDTO{
		RoomID:       body.RoomId,
		PublisherSID: livekit.ParticipantID(body.PublisherSid),
		Permission:   perm,
	}, nil
}
