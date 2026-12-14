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
	"github.com/livekit/livekit-server/pkg/rtc/relaylink/fbs"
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

// SendRelayEnvelope implements rtc.RemoteRoomManager. It fails while the RelayLink to remoteNode is not ready.
func (r *RoomManager) SendRelayEnvelope(remoteNode livekit.NodeID, env *fbs.RelayEnvelopeT) error {
	if r.relayLinkManager == nil {
		return relaylink.ErrNoReadyLink
	}
	return r.relayLinkManager.Send(remoteNode, env)
}

// onRelayEnvelope handles room-scoped application envelopes received over a RelayLink.
func (r *RoomManager) onRelayEnvelope(_ *relaylink.Link, env *fbs.RelayEnvelopeT) {
	if r == nil {
		return
	}
	ctx := context.Background()
	switch env.Body.Type {
	case fbs.EnvelopeBodyParticipantJoin:
		dto, err := relaylink.DecodeParticipantJoin(env)
		if err != nil {
			logger.Warnw("relay: bad ParticipantJoin", err)
			return
		}
		roomName, ok := r.roomNameForRelayID(env.RoomId)
		if !ok {
			logger.Debugw("relay: ParticipantJoin for unknown room", "roomID", env.RoomId)
			return
		}
		if err := r.StartRelayLinkParticipant(ctx, roomName, dto); err != nil {
			logger.Warnw("relay: start RelayIn participant failed", err, "room", roomName)
		}

	case fbs.EnvelopeBodyParticipantLeave:
		dto, err := relaylink.DecodeParticipantLeave(env)
		if err != nil {
			logger.Warnw("relay: bad ParticipantLeave", err)
			return
		}
		roomName, ok := r.roomNameForRelayID(env.RoomId)
		if !ok {
			logger.Debugw("relay: ParticipantLeave for unknown room", "roomID", env.RoomId)
			return
		}
		if err := r.endRelayLinkParticipant(ctx, roomName, dto); err != nil {
			logger.Warnw("relay: end RelayIn participant failed", err, "room", roomName)
		}

	case fbs.EnvelopeBodyRoomSnapshot:
		dto, err := relaylink.DecodeRoomSnapshot(env)
		if err != nil {
			logger.Warnw("relay: bad RoomSnapshot", err)
			return
		}
		if err := r.applyRoomSnapshot(ctx, dto); err != nil {
			logger.Warnw("relay: apply RoomSnapshot failed", err, "room", dto.RoomName)
		}

	default:
		// other room-state bodies are handled by later phases
	}
}

// onRelayLinkReady runs after the LinkHello handshake, so both sides exchange snapshots of shared rooms.
func (r *RoomManager) onRelayLinkReady(link *relaylink.Link) {
	if r == nil || link == nil {
		return
	}
	go r.sendRoomSnapshots(link.RemoteNodeID)
}

// sendRoomSnapshots sends a RoomSnapshot to remoteNode for every local room shared with it.
func (r *RoomManager) sendRoomSnapshots(remoteNode livekit.NodeID) {
	r.lock.RLock()
	rooms := make([]*rtc.Room, 0, len(r.rooms))
	for _, room := range r.rooms {
		rooms = append(rooms, room)
	}
	r.lock.RUnlock()

	for _, room := range rooms {
		remoteRoom, err := room.GetRemoteRoom(remoteNode)
		if err != nil {
			continue
		}
		if err := remoteRoom.SendRoomSnapshot(); err != nil {
			// link not ready: the link-ready hook sends the snapshot once it is up
			logger.Debugw("relay: send RoomSnapshot failed", "err", err, "room", room.Name(), "remoteNode", remoteNode)
		}
	}
}

// applyRoomSnapshot upserts the peer's participants of a shared room. Already-present participants are
// left as they are, so a repeated snapshot changes nothing.
func (r *RoomManager) applyRoomSnapshot(ctx context.Context, dto relaylink.RoomSnapshotDTO) error {
	room, err := r.GetRoomByName(ctx, livekit.RoomName(dto.RoomName))
	if err != nil {
		return err
	}
	defer room.Release()

	var errs []error
	for _, info := range dto.Participants {
		if err := r.joinRelayLinkParticipant(room, info); err != nil {
			errs = append(errs, err)
		}
	}
	return errors.Join(errs...)
}

// endRelayLinkParticipant removes the RelayIn participant announced by the peer's ParticipantLeave.
// It never removes a local participant.
func (r *RoomManager) endRelayLinkParticipant(ctx context.Context, roomName livekit.RoomName, dto relaylink.ParticipantLeaveDTO) error {
	room, err := r.GetRoomByName(ctx, roomName)
	if err != nil {
		return err
	}
	defer room.Release()

	p := room.GetParticipantByID(dto.ParticipantSID)
	if p == nil {
		return nil
	}
	if !p.IsRemoteRelay() {
		return ErrRelayLinkLocalIdentity
	}
	room.RemoveParticipant(p.Identity(), p.ID(), types.ParticipantCloseReasonNone)
	return nil
}

// roomNameForRelayID finds the local room whose link-level ID matches id.
func (r *RoomManager) roomNameForRelayID(id uint32) (livekit.RoomName, bool) {
	r.lock.RLock()
	defer r.lock.RUnlock()
	for name := range r.rooms {
		if relaylink.RoomID(string(name)) == id {
			return name, true
		}
	}
	return "", false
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
