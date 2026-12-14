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
	"errors"
	"time"

	"github.com/livekit/protocol/auth"
	"github.com/livekit/protocol/livekit"
	"github.com/livekit/protocol/logger"
	"github.com/livekit/protocol/utils/guid"

	"github.com/livekit/livekit-server/pkg/routing"
	"github.com/livekit/livekit-server/pkg/rtc"
	"github.com/livekit/livekit-server/pkg/rtc/relaylink"
	"github.com/livekit/livekit-server/pkg/rtc/types"
)

var ErrRelayLinkLocalIdentity = errors.New("relaylink: a local participant already uses this identity")

// StartRelayLinkParticipant creates the RelayIn participant for a remote ParticipantJoin
// received over a RelayLink. The participant has no PeerConnection and no tracks; local
// clients see it through ParticipantUpdate.
func (r *RoomManager) StartRelayLinkParticipant(ctx context.Context, roomName livekit.RoomName, join relaylink.ParticipantJoinDTO) error {
	room, err := r.GetRoomByName(ctx, roomName)
	if err != nil {
		return err
	}
	defer room.Release()

	return r.joinRelayLinkParticipant(room, join.Participant)
}

func (r *RoomManager) joinRelayLinkParticipant(room *rtc.Room, info *livekit.ParticipantInfo) error {
	if info == nil {
		return relaylink.ErrNilParticipant
	}

	identity := livekit.ParticipantIdentity(info.Identity)
	sid := livekit.ParticipantID(info.Sid)
	if existing := room.GetParticipant(identity); existing != nil {
		if !existing.IsRemoteRelay() {
			return ErrRelayLinkLocalIdentity
		}
		if existing.ID() == sid {
			// same participant re-announced, nothing to do
			return nil
		}
		// remote participant was re-created on the origin node, replace the stale RelayIn
		room.RemoveParticipant(identity, existing.ID(), types.ParticipantCloseReasonDuplicateIdentity)
	}

	pLogger := rtc.LoggerWithParticipant(
		rtc.LoggerWithRoom(logger.GetLogger(), room.Name(), room.ID()),
		identity,
		sid,
		true,
	)

	rtcConf := *r.rtcConfig
	participant, err := rtc.NewParticipant(rtc.ParticipantParams{
		Identity:                identity,
		Name:                    livekit.ParticipantName(info.Name),
		SID:                     sid,
		Config:                  &rtcConf,
		Sink:                    routing.NewNullMessageSink(livekit.ConnectionID(guid.New("CO_"))),
		AudioConfig:             r.config.Audio,
		VideoConfig:             r.config.Video,
		LimitConfig:             r.config.Limit,
		ProtocolVersion:         types.CurrentProtocol,
		SessionStartTime:        time.Now(),
		Telemetry:               r.telemetry,
		Trailer:                 room.Trailer(),
		PLIThrottleConfig:       r.config.RTC.PLIThrottle,
		CongestionControlConfig: r.config.RTC.CongestionControl,
		PublishEnabledCodecs:    room.ToProto().EnabledCodecs,
		SubscribeEnabledCodecs:  room.ToProto().EnabledCodecs,
		Grants:                  relayLinkGrants(info, room.Name()),
		Logger:                  pLogger,
		ClientConf:              &livekit.ClientConfiguration{},
		VersionGenerator:        r.versionGenerator,
		TrackResolver:           room.ResolveMediaTrackForSubscriber,
		SubscriptionLimitAudio:  r.config.Limit.SubscriptionLimitAudio,
		SubscriptionLimitVideo:  r.config.Limit.SubscriptionLimitVideo,
		ForwardStats:            r.forwardStats,
		MetricConfig:            r.config.Metric,
		IsRemoteRelay:           true,
		TransportMode:           types.TransportModeRelayLink,
	})
	if err != nil {
		return err
	}

	// relayed participants never subscribe to others
	opts := rtc.ParticipantOptions{AutoSubscribe: false}
	if err := room.Join(participant, nil, &opts, nil); err != nil {
		pLogger.Errorw("could not join room", err)
		_ = participant.Close(true, types.ParticipantCloseReasonJoinFailed, false)
		return err
	}

	participant.ActivateRelayLink()
	return nil
}

// relayLinkGrants rebuilds the grants a RelayIn participant needs from the origin node's ParticipantInfo.
// The origin's permission, kind, metadata and attributes are carried over so ToProto matches the source.
func relayLinkGrants(info *livekit.ParticipantInfo, roomName livekit.RoomName) *auth.ClaimGrants {
	grants := &auth.ClaimGrants{
		Identity:   info.Identity,
		Name:       info.Name,
		Metadata:   info.Metadata,
		Attributes: info.Attributes,
		Video: &auth.VideoGrant{
			RoomJoin: true,
			Room:     string(roomName),
		},
	}
	grants.SetParticipantKind(info.Kind)
	grants.Video.UpdateFromPermission(info.Permission)
	return grants
}
