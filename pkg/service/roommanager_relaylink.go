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

	"google.golang.org/protobuf/proto"

	"github.com/livekit/protocol/auth"
	"github.com/livekit/protocol/livekit"
	"github.com/livekit/protocol/logger"
	"github.com/livekit/protocol/utils/guid"

	"github.com/livekit/livekit-server/pkg/routing"
	"github.com/livekit/livekit-server/pkg/rtc"
	"github.com/livekit/livekit-server/pkg/rtc/relaylink"
	"github.com/livekit/livekit-server/pkg/rtc/relaylink/fbs"
	"github.com/livekit/livekit-server/pkg/rtc/types"
	"github.com/livekit/livekit-server/pkg/telemetry/prometheus"
)

var (
	ErrRelayLinkLocalIdentity  = errors.New("relaylink: a local participant already uses this identity")
	ErrRelayLinkWrongOrigin    = errors.New("relaylink: participant was announced by another node")
	ErrRelayTrackUnknownRoom   = errors.New("relaylink: TrackPublish for an unknown room")
	ErrRelayTrackNoParticipant = errors.New("relaylink: TrackPublish for a participant that is not a RelayIn of the origin node")
)

// relayRouteKey identifies a TrackChannel: channel IDs are allocated per node, so the origin node is part of the key
type relayRouteKey struct {
	origin    livekit.NodeID
	roomID    uint32
	channelID uint32
}

// defaultRelayLinkGracePeriod is how long RelayIns of a node survive a lost RelayLink before they are dropped.
// The peer re-sends its RoomSnapshot when the link comes back, so a short outage does not lose participants.
const defaultRelayLinkGracePeriod = 10 * time.Second

func (r *RoomManager) relayGracePeriod() time.Duration {
	if r.relayLinkGrace > 0 {
		return r.relayLinkGrace
	}
	return defaultRelayLinkGracePeriod
}

// StartRelayLinkParticipant creates the RelayIn participant for a remote ParticipantJoin
// received over a RelayLink from origin. The participant has no PeerConnection and no tracks;
// local clients see it through ParticipantUpdate.
func (r *RoomManager) StartRelayLinkParticipant(ctx context.Context, roomName livekit.RoomName, origin livekit.NodeID, join relaylink.ParticipantJoinDTO) error {
	room, err := r.GetRoomByName(ctx, roomName)
	if err != nil {
		return err
	}
	defer room.Release()

	return r.joinRelayLinkParticipant(room, origin, join.Participant)
}

func (r *RoomManager) joinRelayLinkParticipant(room *rtc.Room, origin livekit.NodeID, info *livekit.ParticipantInfo) error {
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
	// the RelayIn's tracks are buffered in the room's factory, as for local participants
	rtcConf.SetBufferFactory(room.GetBufferFactory())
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
		RelayOriginNodeID:       origin,
		RelayKeyFrameRequest:    r.relayKeyFrameRequester(origin, relaylink.RoomID(string(room.Name())), pLogger),
		RelayLayerSubscription:  r.relayLayerSubscriber(origin, relaylink.RoomID(string(room.Name())), pLogger),
	})
	if err != nil {
		return err
	}

	// record the origin before Join, so the entry exists from the first moment the participant is visible
	r.setRelayOrigin(sid, origin)
	participant.OnClose(func(p types.LocalParticipant) {
		r.clearRelayOrigin(p.ID())
	})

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

// relayKeyFrameRequester returns the callback a RelayIn uses to ask origin for a keyframe of a channel.
func (r *RoomManager) relayKeyFrameRequester(origin livekit.NodeID, roomID uint32, pLogger logger.Logger) func(channelID uint32) {
	return func(channelID uint32) {
		env := relaylink.EncodeKeyFrameRequest(0, roomID, relaylink.KeyFrameRequestDTO{ChannelID: channelID})
		if err := r.SendRelayEnvelope(origin, env); err != nil {
			pLogger.Debugw("send KeyFrameRequest failed", "err", err, "channelID", channelID, "remoteNodeID", origin)
		}
	}
}

// relayLayerSubscriber returns the callback a RelayIn uses to tell origin which qualities of a track are wanted.
func (r *RoomManager) relayLayerSubscriber(origin livekit.NodeID, roomID uint32, pLogger logger.Logger) func(livekit.TrackID, []livekit.VideoQuality) {
	return func(trackID livekit.TrackID, qualities []livekit.VideoQuality) {
		env := relaylink.EncodeLayerSubscription(0, roomID, relaylink.LayerSubscriptionDTO{
			TrackSID:  string(trackID),
			Qualities: qualities,
		})
		if err := r.SendRelayEnvelope(origin, env); err != nil {
			pLogger.Debugw("send LayerSubscription failed", "err", err, "trackID", trackID, "remoteNodeID", origin)
		}
	}
}

// SendRelayEnvelope implements rtc.RemoteRoomManager. It fails while the RelayLink to remoteNode is not ready.
func (r *RoomManager) SendRelayEnvelope(remoteNode livekit.NodeID, env *fbs.RelayEnvelopeT) error {
	if r.relayLinkManager == nil {
		return relaylink.ErrNoReadyLink
	}
	return r.relayLinkManager.Send(remoteNode, env)
}

// NewRelayTrackSender implements rtc.RemoteRoomManager. The sender writes MediaRtp on the media connection of channel.
func (r *RoomManager) NewRelayTrackSender(remoteNode livekit.NodeID, roomID uint32, channel relaylink.TrackChannelDTO) (*relaylink.FbTrackSender, error) {
	if r.relayLinkManager == nil {
		return nil, relaylink.ErrNoReadyLink
	}
	link := r.relayLinkManager.Get(remoteNode)
	if link == nil || !link.IsReady() {
		return nil, relaylink.ErrNoReadyLink
	}
	return relaylink.NewFbTrackSender(relaylink.FbTrackSenderParams{
		Writer:    link,
		ChannelID: channel.ChannelID,
		MediaConn: int(channel.MediaConn),
		Layer:     byte(channel.Quality),
		RoomID:    roomID,
	})
}

// NextRelayChannelID implements rtc.RemoteRoomManager
func (r *RoomManager) NextRelayChannelID() uint32 {
	if r.relayLinkManager == nil {
		return 0
	}
	return r.relayLinkManager.NextChannelID()
}

// onRelayEnvelope handles room-scoped application envelopes received over a RelayLink.
func (r *RoomManager) onRelayEnvelope(link *relaylink.Link, env *fbs.RelayEnvelopeT) {
	if r == nil {
		return
	}
	ctx := context.Background()
	origin := relayLinkNode(link)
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
		if err := r.StartRelayLinkParticipant(ctx, roomName, origin, dto); err != nil {
			logger.Warnw("relay: start RelayIn participant failed", err, "room", roomName)
		}

	case fbs.EnvelopeBodyParticipantUpdate:
		dto, err := relaylink.DecodeParticipantUpdate(env)
		if err != nil {
			logger.Warnw("relay: bad ParticipantUpdate", err)
			return
		}
		roomName, ok := r.roomNameForRelayID(env.RoomId)
		if !ok {
			logger.Debugw("relay: ParticipantUpdate for unknown room", "roomID", env.RoomId)
			return
		}
		r.applyParticipantUpdate(ctx, roomName, origin, dto)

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
		if err := r.endRelayLinkParticipant(ctx, roomName, origin, dto); err != nil {
			logger.Warnw("relay: end RelayIn participant failed", err, "room", roomName)
		}

	case fbs.EnvelopeBodySubscriptionPermissionUpdate:
		dto, err := relaylink.DecodeSubscriptionPermissionUpdate(env)
		if err != nil {
			logger.Debugw("relay: bad SubscriptionPermissionUpdate", "err", err)
			return
		}
		roomName, ok := r.roomNameForRelayID(env.RoomId)
		if !ok {
			logger.Debugw("relay: SubscriptionPermissionUpdate for unknown room", "roomID", env.RoomId)
			return
		}
		r.applySubscriptionPermissionUpdate(ctx, roomName, origin, dto)

	case fbs.EnvelopeBodyConnectionQualityUpdate:
		dto, err := relaylink.DecodeConnectionQualityUpdate(env)
		if err != nil {
			logger.Debugw("relay: bad ConnectionQualityUpdate", "err", err)
			return
		}
		roomName, ok := r.roomNameForRelayID(env.RoomId)
		if !ok {
			logger.Debugw("relay: ConnectionQualityUpdate for unknown room", "roomID", env.RoomId)
			return
		}
		r.applyConnectionQualityUpdate(ctx, roomName, origin, dto)

	case fbs.EnvelopeBodyRoomUpdate:
		dto, err := relaylink.DecodeRoomUpdate(env)
		if err != nil {
			logger.Debugw("relay: bad RoomUpdate", "err", err)
			return
		}
		roomName, ok := r.roomNameForRelayID(env.RoomId)
		if !ok {
			logger.Debugw("relay: RoomUpdate for unknown room", "roomID", env.RoomId)
			return
		}
		r.applyRoomUpdate(ctx, roomName, dto)

	case fbs.EnvelopeBodyRoomSnapshot:
		dto, err := relaylink.DecodeRoomSnapshot(env)
		if err != nil {
			logger.Warnw("relay: bad RoomSnapshot", err)
			return
		}
		if err := r.applyRoomSnapshot(ctx, origin, dto); err != nil {
			logger.Warnw("relay: apply RoomSnapshot failed", err, "room", dto.RoomName)
		}

	case fbs.EnvelopeBodyTrackPublish:
		dto, err := relaylink.DecodeTrackPublish(env)
		if err != nil {
			logger.Warnw("relay: bad TrackPublish", err)
			return
		}
		if err := r.applyTrackPublish(ctx, origin, env.RoomId, dto); err != nil {
			logger.Warnw("relay: apply TrackPublish failed", err, "participantID", dto.ParticipantSID)
		}

	case fbs.EnvelopeBodyKeyFrameRequest:
		dto, err := relaylink.DecodeKeyFrameRequest(env)
		if err != nil {
			logger.Debugw("relay: bad KeyFrameRequest", "err", err)
			return
		}
		roomName, ok := r.roomNameForRelayID(env.RoomId)
		if !ok {
			logger.Debugw("relay: KeyFrameRequest for unknown room", "roomID", env.RoomId)
			return
		}
		r.requestRelayKeyFrame(ctx, roomName, origin, dto.ChannelID)

	case fbs.EnvelopeBodyLayerSubscription:
		dto, err := relaylink.DecodeLayerSubscription(env)
		if err != nil {
			logger.Debugw("relay: bad LayerSubscription", "err", err)
			return
		}
		roomName, ok := r.roomNameForRelayID(env.RoomId)
		if !ok {
			logger.Debugw("relay: LayerSubscription for unknown room", "roomID", env.RoomId)
			return
		}
		r.applyLayerSubscription(ctx, roomName, origin, dto)

	case fbs.EnvelopeBodyMediaRtp:
		dto, err := relaylink.DecodeMediaRtp(env)
		if err != nil {
			logger.Debugw("relay: bad MediaRtp", "err", err)
			return
		}
		r.routeMediaRtp(origin, env.RoomId, dto)

	case fbs.EnvelopeBodySenderReport:
		dto, err := relaylink.DecodeSenderReport(env)
		if err != nil {
			logger.Debugw("relay: bad SenderReport", "err", err)
			return
		}
		r.routeSenderReport(origin, env.RoomId, dto)

	case fbs.EnvelopeBodyTrackMuted:
		dto, err := relaylink.DecodeTrackMuted(env)
		if err != nil {
			logger.Debugw("relay: bad TrackMuted", "err", err)
			return
		}
		roomName, ok := r.roomNameForRelayID(env.RoomId)
		if !ok {
			logger.Debugw("relay: TrackMuted for unknown room", "roomID", env.RoomId)
			return
		}
		r.applyTrackMuted(ctx, roomName, origin, dto)

	case fbs.EnvelopeBodyDataPacketRelay:
		dto, err := relaylink.DecodeDataPacketRelay(env)
		if err != nil {
			logger.Debugw("relay: bad DataPacketRelay", "err", err)
			return
		}
		roomName, ok := r.roomNameForRelayID(env.RoomId)
		if !ok {
			logger.Debugw("relay: DataPacketRelay for unknown room", "roomID", env.RoomId)
			return
		}
		r.applyDataPacketRelay(ctx, roomName, origin, dto)

	default:
		// other room-state bodies are handled by later phases
	}
}

// applyTrackPublish publishes a track of a RelayIn participant and routes its channels to it. The track is
// created by the RelayIn participant itself, so the TrackPublish must come from the node that announced it.
func (r *RoomManager) applyTrackPublish(ctx context.Context, origin livekit.NodeID, roomID uint32, dto relaylink.TrackPublishDTO) error {
	roomName, ok := r.roomNameForRelayID(roomID)
	if !ok {
		return ErrRelayTrackUnknownRoom
	}
	room, err := r.GetRoomByName(ctx, roomName)
	if err != nil {
		return err
	}
	defer room.Release()

	p := room.GetParticipantByID(dto.ParticipantSID)
	if p == nil || !p.IsRemoteRelay() || r.relayOrigin(p.ID()) != origin {
		return ErrRelayTrackNoParticipant
	}

	mt, err := p.AddRelayTrack(dto.Track, dto.Channels)
	if err != nil {
		return err
	}

	keys := make([]relayRouteKey, 0, len(dto.Channels))
	for _, ch := range dto.Channels {
		key := relayRouteKey{origin: origin, roomID: roomID, channelID: ch.ChannelID}
		r.relayRoutes.Store(key, mt)
		keys = append(keys, key)
	}
	mt.AddOnClose(func(_ bool) {
		for _, key := range keys {
			r.relayRoutes.CompareAndDelete(key, mt)
		}
	})
	return nil
}

// requestRelayKeyFrame answers a KeyFrameRequest from origin: the publisher of channelID is asked for a keyframe.
func (r *RoomManager) requestRelayKeyFrame(ctx context.Context, roomName livekit.RoomName, origin livekit.NodeID, channelID uint32) {
	room, err := r.GetRoomByName(ctx, roomName)
	if err != nil {
		return
	}
	defer room.Release()

	remoteRoom, err := room.GetRemoteRoom(origin)
	if err != nil {
		return
	}
	remoteRoom.RequestKeyFrame(channelID)
}

// applyLayerSubscription records which qualities of a track the peer wants, so the origin sends only those layers.
func (r *RoomManager) applyLayerSubscription(ctx context.Context, roomName livekit.RoomName, origin livekit.NodeID, dto relaylink.LayerSubscriptionDTO) {
	room, err := r.GetRoomByName(ctx, roomName)
	if err != nil {
		return
	}
	defer room.Release()

	remoteRoom, err := room.GetRemoteRoom(origin)
	if err != nil {
		return
	}
	remoteRoom.UpdateLayerSubscription(livekit.TrackID(dto.TrackSID), dto.Qualities)
}

// applySubscriptionPermissionUpdate applies a publisher's SubscriptionPermission that origin announced to the RelayIn
// of that publisher. Local subscribers of the RelayIn's tracks are re-evaluated; the change is not relayed on again.
func (r *RoomManager) applySubscriptionPermissionUpdate(
	ctx context.Context,
	roomName livekit.RoomName,
	origin livekit.NodeID,
	dto relaylink.SubscriptionPermissionUpdateDTO,
) {
	room, err := r.GetRoomByName(ctx, roomName)
	if err != nil {
		return
	}
	defer room.Release()

	p := room.GetParticipantByID(dto.PublisherSID)
	if p == nil || !p.IsRemoteRelay() || r.relayOrigin(p.ID()) != origin {
		return
	}
	if err := room.UpdateSubscriptionPermission(p, dto.Permission); err != nil {
		logger.Debugw("relay: apply SubscriptionPermissionUpdate failed", "err", err,
			"publisher", dto.PublisherSID, "remoteNodeID", origin)
	}
}

// applyConnectionQualityUpdate sets the quality origin reported for each of its relayed participants on the matching
// RelayIn. Entries for a SID that is not a RelayIn of origin are ignored. The room's connection quality worker
// broadcasts the new quality to local subscribers; the change is not relayed on again.
func (r *RoomManager) applyConnectionQualityUpdate(
	ctx context.Context,
	roomName livekit.RoomName,
	origin livekit.NodeID,
	dto relaylink.ConnectionQualityUpdateDTO,
) {
	if len(dto.Updates) == 0 {
		return
	}
	room, err := r.GetRoomByName(ctx, roomName)
	if err != nil {
		return
	}
	defer room.Release()

	for _, info := range dto.Updates {
		p := room.GetParticipantByID(livekit.ParticipantID(info.ParticipantSid))
		if p == nil || !p.IsRemoteRelay() || r.relayOrigin(p.ID()) != origin {
			continue
		}
		room.ApplyRelayedConnectionQuality(p, info.Quality, info.Score)
	}
}

// applyRoomUpdate applies metadata and ActiveRecording that a peer announced. Local clients are notified; the change
// is not relayed back. NumParticipants from the peer is ignored: the local room keeps its own local+RelayIn count.
func (r *RoomManager) applyRoomUpdate(ctx context.Context, roomName livekit.RoomName, dto relaylink.RoomUpdateDTO) {
	room, err := r.GetRoomByName(ctx, roomName)
	if err != nil {
		return
	}
	defer room.Release()
	room.ApplyRelayedRoomUpdate(dto.Metadata, dto.ActiveRecording)
}

// applyParticipantUpdate applies a name/metadata/attributes/permission change of a participant that origin announced
// to the RelayIn of that SID. Only the RelayIn that origin announced is changed. The RelayIn's own update reaches the
// local clients; it is not relayed on again.
func (r *RoomManager) applyParticipantUpdate(ctx context.Context, roomName livekit.RoomName, origin livekit.NodeID, dto relaylink.ParticipantUpdateDTO) {
	if dto.Participant == nil {
		return
	}
	room, err := r.GetRoomByName(ctx, roomName)
	if err != nil {
		return
	}
	defer room.Release()

	sid := livekit.ParticipantID(dto.Participant.Sid)
	p := room.GetParticipantByID(sid)
	if p == nil || !p.IsRemoteRelay() || r.relayOrigin(p.ID()) != origin {
		return
	}
	applyRelayParticipantInfo(p, dto.Participant)
}

// applyRelayParticipantInfo copies name, metadata, attributes and permission from info onto a RelayIn participant.
// Attributes are replaced in full so keys removed on the origin disappear on the peer.
func applyRelayParticipantInfo(p types.LocalParticipant, info *livekit.ParticipantInfo) {
	p.SetName(info.Name)
	p.SetMetadata(info.Metadata)

	attrs := make(map[string]string, len(info.Attributes))
	for k, v := range info.Attributes {
		attrs[k] = v
	}
	if grants := p.ClaimGrants(); grants != nil {
		for k := range grants.Attributes {
			if _, ok := info.Attributes[k]; !ok {
				attrs[k] = ""
			}
		}
	}
	if len(attrs) > 0 {
		p.SetAttributes(attrs)
	}
	if info.Permission != nil {
		p.SetPermission(info.Permission)
	}
}

// applyTrackMuted applies a mute change of a track that origin published to the RelayIn track of that SID. Only the
// RelayIn that origin announced is changed. The RelayIn's own track update reaches the local clients and subscribers.
func (r *RoomManager) applyTrackMuted(ctx context.Context, roomName livekit.RoomName, origin livekit.NodeID, dto relaylink.TrackMutedDTO) {
	room, err := r.GetRoomByName(ctx, roomName)
	if err != nil {
		return
	}
	defer room.Release()

	for _, p := range room.GetParticipants() {
		if !p.IsRemoteRelay() || r.relayOrigin(p.ID()) != origin {
			continue
		}
		for _, track := range p.GetPublishedTracks() {
			if string(track.ID()) == dto.TrackSID {
				p.SetTrackMuted(track.ID(), dto.Muted, false)
				return
			}
		}
	}
}

// applyDataPacketRelay delivers a chat or user DataPacket that origin relayed from its own participants to the
// local participants of the room. It is not relayed on again. A sender SID that is a local participant, or a
// RelayIn of another node, is refused, so origin cannot send as someone else.
func (r *RoomManager) applyDataPacketRelay(ctx context.Context, roomName livekit.RoomName, origin livekit.NodeID, dto relaylink.DataPacketRelayDTO) {
	room, err := r.GetRoomByName(ctx, roomName)
	if err != nil {
		return
	}
	defer room.Release()

	if dto.SenderSID != "" {
		if p := room.GetParticipantByID(livekit.ParticipantID(dto.SenderSID)); p != nil {
			if !p.IsRemoteRelay() || r.relayOrigin(p.ID()) != origin {
				logger.Debugw("relay: DataPacket sender is not a RelayIn of origin", "sender", dto.SenderSID, "remoteNodeID", origin)
				return
			}
		}
	}

	dp := &livekit.DataPacket{}
	if err := proto.Unmarshal(dto.DataPacketProto, dp); err != nil {
		logger.Debugw("relay: bad DataPacket payload", "err", err, "remoteNodeID", origin)
		return
	}
	room.DeliverRelayedDataPacket(dto.Kind, dp)
	prometheus.RecordRelayDataPacket(relaylink.DataPacketTypeLabel(dto.PacketValueType), prometheus.RelayDataDirectionIn)
}

// routeSenderReport applies a sender report to the RelayIn buffer of its channel. A channel that is not published
// (yet, or any more) is ignored.
func (r *RoomManager) routeSenderReport(origin livekit.NodeID, roomID uint32, dto relaylink.SenderReportDTO) {
	v, ok := r.relayRoutes.Load(relayRouteKey{origin: origin, roomID: roomID, channelID: dto.ChannelID})
	if !ok {
		return
	}
	sr := &livekit.RTCPSenderReportState{
		RtpTimestamp: dto.RTPTime,
		NtpTimestamp: dto.NTPTime,
		Packets:      dto.Packets,
		Octets:       uint64(dto.Octets),
	}
	if err := v.(types.MediaTrack).WriteRelaySenderReport(dto.ChannelID, sr); err != nil {
		logger.Debugw("relay: apply SenderReport failed", "err", err, "channelID", dto.ChannelID)
	}
}

// routeMediaRtp feeds an RTP packet to the RelayIn track of its channel. A packet of a channel that is not
// published (yet, or any more) is dropped.
func (r *RoomManager) routeMediaRtp(origin livekit.NodeID, roomID uint32, dto relaylink.MediaRtpDTO) {
	v, ok := r.relayRoutes.Load(relayRouteKey{origin: origin, roomID: roomID, channelID: dto.ChannelID})
	if !ok {
		return
	}
	if err := v.(types.MediaTrack).WriteRelayRTP(dto.ChannelID, dto.RTPPacket); err != nil {
		logger.Debugw("relay: write MediaRtp failed", "err", err, "channelID", dto.ChannelID)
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
func (r *RoomManager) applyRoomSnapshot(ctx context.Context, origin livekit.NodeID, dto relaylink.RoomSnapshotDTO) error {
	room, err := r.GetRoomByName(ctx, livekit.RoomName(dto.RoomName))
	if err != nil {
		return err
	}
	defer room.Release()

	var errs []error
	for _, info := range dto.Participants {
		if err := r.joinRelayLinkParticipant(room, origin, info); err != nil {
			errs = append(errs, err)
		}
	}
	return errors.Join(errs...)
}

// endRelayLinkParticipant removes the RelayIn participant announced by the peer's ParticipantLeave.
// It never removes a local participant, nor one that another node originated.
func (r *RoomManager) endRelayLinkParticipant(ctx context.Context, roomName livekit.RoomName, origin livekit.NodeID, dto relaylink.ParticipantLeaveDTO) error {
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
	if from := r.relayOrigin(p.ID()); from != origin {
		return ErrRelayLinkWrongOrigin
	}
	room.RemoveParticipant(p.Identity(), p.ID(), types.ParticipantCloseReasonNone)
	return nil
}

// RemoveRemoteNodeFromRoom handles a RoomOffline from fromNode, which no longer has roomName.
// This node stops relaying to fromNode for the room and drops the RelayIns that fromNode originated.
// Closing the remote room releases the RelayLink to fromNode if no other room is shared with it.
func (r *RoomManager) RemoveRemoteNodeFromRoom(ctx context.Context, roomName livekit.RoomName, fromNode livekit.NodeID) {
	room, err := r.GetRoomByName(ctx, roomName)
	if err != nil {
		return
	}
	defer room.Release()

	// Close also removes the remote room from the room, so it must not be removed a second time here
	if remoteRoom, err := room.GetRemoteRoom(fromNode); err == nil {
		remoteRoom.Close()
	}
	r.dropRelayInsFromNode(room, fromNode)
}

// RemoveRemoteNode handles a NodeOffline from fromNode, which is shutting down.
// Every local room stops relaying to fromNode and drops the RelayIns that fromNode originated,
// and the RelayLink to fromNode is closed immediately.
func (r *RoomManager) RemoveRemoteNode(_ context.Context, fromNode livekit.NodeID) {
	if fromNode == "" || (r.currentNode != nil && fromNode == r.currentNode.NodeID()) {
		return
	}
	for _, room := range r.roomsSnapshot() {
		if remoteRoom, err := room.GetRemoteRoom(fromNode); err == nil {
			remoteRoom.Close()
		}
		r.dropRelayInsFromNode(room, fromNode)
	}
	if r.relayLinkManager != nil {
		r.relayLinkManager.Remove(fromNode)
	}
}

// dropRelayInsFromNode removes the RelayIns in room that fromNode originated.
func (r *RoomManager) dropRelayInsFromNode(room *rtc.Room, fromNode livekit.NodeID) {
	for _, p := range room.GetParticipants() {
		if !p.IsRemoteRelay() || r.relayOrigin(p.ID()) != fromNode {
			continue
		}
		room.RemoveParticipant(p.Identity(), p.ID(), types.ParticipantCloseReasonRoomClosed)
	}
}

// releaseRelayLinkIfUnshared closes the RelayLink to node once no local room is shared with node.
func (r *RoomManager) releaseRelayLinkIfUnshared(node livekit.NodeID) {
	if r.relayLinkManager == nil {
		return
	}
	for _, room := range r.roomsSnapshot() {
		if _, err := room.GetRemoteRoom(node); err == nil {
			return
		}
	}
	r.relayLinkManager.Remove(node)
}

// onRelayLinkClosed handles a closed RelayLink. A node that no room is shared with anymore needs no link.
// Otherwise the grace period starts: if no link to the node is ready when it expires, the RelayIns the
// node originated are dropped. Its snapshot restores them on reconnect.
func (r *RoomManager) onRelayLinkClosed(link *relaylink.Link, _ error) {
	if r == nil || link == nil {
		return
	}
	node := link.RemoteNodeID
	r.releaseRelayLinkIfUnshared(node)

	time.AfterFunc(r.relayGracePeriod(), func() {
		if r.relayLinkManager != nil {
			if current := r.relayLinkManager.Get(node); current != nil && current.IsReady() {
				return
			}
		}
		for _, room := range r.roomsSnapshot() {
			r.dropRelayInsFromNode(room, node)
		}
	})
}

// announceRoomOffline tells the peers that this node no longer has roomName. It waits for the responses,
// so it must run asynchronously.
func (r *RoomManager) announceRoomOffline(roomName livekit.RoomName) {
	if r.relaySignalClient == nil || *r.relaySignalClient == nil {
		return
	}
	signalClient := *r.relaySignalClient
	if _, err := signalClient.RoomOffline(context.Background(), roomName); err != nil {
		logger.Debugw("relay service RoomOffline", "error", err, "RoomName", roomName)
	}
}

// roomsSnapshot returns the local rooms without holding the manager lock.
func (r *RoomManager) roomsSnapshot() []*rtc.Room {
	r.lock.RLock()
	defer r.lock.RUnlock()
	rooms := make([]*rtc.Room, 0, len(r.rooms))
	for _, room := range r.rooms {
		rooms = append(rooms, room)
	}
	return rooms
}

func (r *RoomManager) setRelayOrigin(sid livekit.ParticipantID, origin livekit.NodeID) {
	r.relayOriginsLock.Lock()
	defer r.relayOriginsLock.Unlock()
	if r.relayOrigins == nil {
		r.relayOrigins = make(map[livekit.ParticipantID]livekit.NodeID)
	}
	r.relayOrigins[sid] = origin
}

func (r *RoomManager) clearRelayOrigin(sid livekit.ParticipantID) {
	r.relayOriginsLock.Lock()
	defer r.relayOriginsLock.Unlock()
	delete(r.relayOrigins, sid)
}

// relayOrigin returns the node that announced the RelayIn sid, or "" if it is unknown.
func (r *RoomManager) relayOrigin(sid livekit.ParticipantID) livekit.NodeID {
	r.relayOriginsLock.Lock()
	defer r.relayOriginsLock.Unlock()
	return r.relayOrigins[sid]
}

// relayLinkNode returns the remote node of link, or "" for a nil link.
func relayLinkNode(link *relaylink.Link) livekit.NodeID {
	if link == nil {
		return ""
	}
	return link.RemoteNodeID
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
