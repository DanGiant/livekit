package rtc

import (
	"github.com/livekit/livekit-server/pkg/rtc/relay"
	"github.com/livekit/livekit-server/pkg/rtc/relaylink"
	"github.com/livekit/livekit-server/pkg/rtc/relaylink/fbs"
	"github.com/livekit/livekit-server/pkg/rtc/types"
	"github.com/livekit/livekit-server/pkg/sfu"
	"github.com/livekit/livekit-server/pkg/sfu/buffer"
	"github.com/livekit/protocol/livekit"
	"github.com/livekit/protocol/logger"
	"go.uber.org/atomic"
	"sync"
	"time"
)

var (
	remoteRoomReconcileInterval = 1 * time.Second
)

// --------------------------------------------------------------------------------------

type RemoteRoomManager interface {
	// SendRelayEnvelope delivers a room-scoped FlatBuffer envelope to remoteNode over its RelayLink.
	// It fails while the link is not ready, and the reconcile loop retries.
	SendRelayEnvelope(remoteNode livekit.NodeID, env *fbs.RelayEnvelopeT) error
	// NewRelayTrackSender returns an unbound sender that writes the RTP of channel to remoteNode as MediaRtp.
	// It fails while the RelayLink to remoteNode is not ready.
	NewRelayTrackSender(remoteNode livekit.NodeID, roomID uint32, channel relaylink.TrackChannelDTO) (*relaylink.FbTrackSender, error)
	// NextRelayChannelID allocates a TrackChannel ID for this node
	NextRelayChannelID() uint32
}

// --------------------------------------------------------------------------------------

type RemoteRoomParams struct {
	Logger       logger.Logger
	RoomManager  RemoteRoomManager
	Room         types.Room
	RemoteNodeID livekit.NodeID
	// RelayAddr is the peer's TCP FlatBuffer relay advertise address (host:port).
	RelayAddr string
}

// channelRelayTarget pairs a relayed track with the spatial layer carried by a TrackChannel, and with the sender
// that writes the channel's media, which also carries the channel's sender reports.
type channelRelayTarget struct {
	relayedTrack types.RelayedTrack
	layer        int32
	sender       *relaylink.FbTrackSender
}

type RemoteRoom struct {
	params               RemoteRoomParams
	logger               logger.Logger
	lock                 sync.RWMutex
	roomManager          RemoteRoomManager
	room                 types.Room
	remoteNodeID         livekit.NodeID
	relayAddr            string
	participantRelayings map[livekit.ParticipantID]*participantRelaying
	reconcileCh          chan livekit.ParticipantID
	closeCh              chan struct{}
	doneCh               chan struct{}

	// channelTracks maps the TrackChannel of each relayed track to its relay and layer, for KeyFrameRequest from the peer
	channelTracks map[uint32]channelRelayTarget

	// layerDemand records the highest quality the peer last asked for of each track. It is not used to gate
	// which layers are sent (the link always forwards every published spatial layer for now).
	layerDemand map[livekit.TrackID]livekit.VideoQuality
	// srMu serializes sendSenderReports
	srMu sync.Mutex
	// mutedSent is the mute state of each relayed track as last announced to the peer with TrackMuted
	mutedSent map[livekit.TrackID]bool
	// lastRoomUpdate is the metadata and ActiveRecording last announced with RoomUpdate, when set
	lastRoomUpdateSet  bool
	lastRoomUpdateMeta string
	lastRoomUpdateRec  bool
	// cqSent is the connection quality of each relayed participant as last announced with ConnectionQualityUpdate
	cqSent map[livekit.ParticipantID]livekit.ConnectionQuality

	onParticipantStateChange func(p types.LocalParticipant, state livekit.ParticipantInfo_State)
	onClose                  []func()
}

func NewRemoteRoom(params RemoteRoomParams) *RemoteRoom {
	m := &RemoteRoom{
		params:               params,
		logger:               params.Logger,
		roomManager:          params.RoomManager,
		room:                 params.Room,
		remoteNodeID:         params.RemoteNodeID,
		relayAddr:            params.RelayAddr,
		participantRelayings: make(map[livekit.ParticipantID]*participantRelaying),
		channelTracks:        make(map[uint32]channelRelayTarget),
		layerDemand:          make(map[livekit.TrackID]livekit.VideoQuality),
		mutedSent:            make(map[livekit.TrackID]bool),
		cqSent:               make(map[livekit.ParticipantID]livekit.ConnectionQuality),
		reconcileCh:          make(chan livekit.ParticipantID, 50),
		closeCh:              make(chan struct{}),
		doneCh:               make(chan struct{}),
		onClose:              make([]func(), 0),
	}

	go m.reconcileWorker()
	return m
}

func (m *RemoteRoom) GetRemoteNodeID() livekit.NodeID {
	return m.remoteNodeID
}

func (m *RemoteRoom) GetRelayAddr() string {
	m.lock.RLock()
	defer m.lock.RUnlock()
	return m.relayAddr
}

func (m *RemoteRoom) SetRelayAddr(addr string) {
	m.lock.Lock()
	defer m.lock.Unlock()
	if addr != "" {
		m.relayAddr = addr
	}
}

func (m *RemoteRoom) OnParticipantStateChange(callback func(p types.LocalParticipant, state livekit.ParticipantInfo_State)) {
	m.lock.Lock()
	m.onParticipantStateChange = callback
	m.lock.Unlock()
}

func (m *RemoteRoom) GetOnParticipantStateChange() func(p types.LocalParticipant, state livekit.ParticipantInfo_State) {
	m.lock.RLock()
	defer m.lock.RUnlock()
	return m.onParticipantStateChange
}

func (m *RemoteRoom) AddParticipant(participantID livekit.ParticipantID) {
	relaying, desireChanged := m.setDesired(participantID, true)
	if relaying == nil {
		rLogger := m.params.Logger.WithValues(
			"ParticipantID", participantID,
		)
		relaying = newParticipantRelaying(participantID, m.remoteNodeID, rLogger)

		m.lock.Lock()
		m.participantRelayings[participantID] = relaying
		m.lock.Unlock()

		relaying, desireChanged = m.setDesired(participantID, true)
	}
	if desireChanged {
		relaying.logger.Debugw("begin a participant relay to remote node",
			"remoteNodeID", m.remoteNodeID, "RoomName", m.room.Name())
	}

	// always reconcile, since SubscribeToTrack could be called when the track is ready
	m.queueReconcile(participantID)
}

// OnTrackPublished is called when a local participant publishes a track. An ACTIVE relay of that participant
// relays the track too; the reconcile loop does it.
func (m *RemoteRoom) OnTrackPublished(participantID livekit.ParticipantID) {
	m.queueReconcile(participantID)
}

func (m *RemoteRoom) RemoveParticipant(participantID livekit.ParticipantID) {
	relaying, desireChanged := m.setDesired(participantID, false)
	if relaying == nil || !desireChanged {
		return
	}

	relaying.logger.Debugw("end a participant relay to remote node",
		"remoteNodeID", m.remoteNodeID, "RoomName", m.room.Name())
	m.queueReconcile(participantID)
}

// trigger an immediate reconciliation, when participant is empty, will reconcile all
func (m *RemoteRoom) queueReconcile(participantID livekit.ParticipantID) {
	select {
	case m.reconcileCh <- participantID:
	default:
		// queue is full, will reconcile based on timer
	}
}

func (m *RemoteRoom) reconcileWorker() {
	reconcileTicker := time.NewTicker(remoteRoomReconcileInterval)
	defer reconcileTicker.Stop()
	defer close(m.doneCh)

	for {
		select {
		case <-m.closeCh:
			return
		case <-reconcileTicker.C:
			m.sendSenderReports()
			m.reconcileParticipantRelayings()
		case pid := <-m.reconcileCh:
			m.lock.Lock()
			r := m.participantRelayings[pid]
			m.lock.Unlock()
			if r != nil {
				m.reconcileParticipantRelaying(r)
			} else {
				m.reconcileParticipantRelayings()
			}
		}
	}
}

func (m *RemoteRoom) isClosed() bool {
	select {
	case <-m.closeCh:
		return true
	default:
		return false
	}
}

func (m *RemoteRoom) AddOnClose(f func()) {
	if f == nil {
		return
	}

	m.lock.Lock()
	m.onClose = append(m.onClose, f)
	m.lock.Unlock()
}

func (m *RemoteRoom) Close() {
	m.lock.Lock()
	if m.isClosed() {
		m.lock.Unlock()
		return
	}

	// stop reconcileWorker routine
	close(m.closeCh)
	m.lock.Unlock()

	// wait for reconcileWorker routine stop
	<-m.doneCh

	// the peer must learn that relayed participants are gone before this remote room is dropped
	m.leaveRelayedParticipants()

	m.lock.Lock()
	onclose := m.onClose
	m.onClose = make([]func(), 0)
	m.lock.Unlock()

	for _, f := range onclose {
		f()
	}

	// close all relay participants
	//relayParticipants := m.GetRelayParticipants()
	//downTracksToClose := make([]*sfu.DownTrack, 0, len(relayParticipants))
	//for _, rp := range relayParticipants {
	//	m.setDesired(rp.ID(), false)
	//	dt := st.DownTrack()
	//	// nil check exists primarily for tests
	//	if dt != nil {
	//		downTracksToClose = append(downTracksToClose, st.DownTrack())
	//	}
	//}
	//
	//if isExpectedToResume {
	//	for _, dt := range downTracksToClose {
	//		dt.CloseWithFlush(false)
	//	}
	//} else {
	//	// flush blocks, so execute in parallel
	//	for _, dt := range downTracksToClose {
	//		go dt.CloseWithFlush(true)
	//	}
	//}
}

func (m *RemoteRoom) setDesired(participantID livekit.ParticipantID, desired bool) (*participantRelaying, bool) {
	m.lock.RLock()
	defer m.lock.RUnlock()

	relaying, ok := m.participantRelayings[participantID]
	if !ok {
		return nil, false
	}

	return relaying, relaying.setDesired(desired)
}

func (m *RemoteRoom) canReconcile() bool {
	if m.isClosed() {
		return false
	}
	return true
}

func (m *RemoteRoom) reconcileParticipantRelayings() {
	var needsToReconcile []*participantRelaying
	m.lock.RLock()
	for _, relaying := range m.participantRelayings {
		if relaying.needsBeginRelay() || relaying.needsEndRelay() || relaying.needsCleanup() || relaying.needsTrackSync() {
			needsToReconcile = append(needsToReconcile, relaying)
		}
	}
	m.lock.RUnlock()

	for _, r := range needsToReconcile {
		m.reconcileParticipantRelaying(r)
	}
}

func (m *RemoteRoom) reconcileParticipantRelaying(r *participantRelaying) {
	if !m.canReconcile() {
		return
	}

	if r.needsBeginRelay() {
		r.lock.Lock()
		r.state = RelayingStatus_STARTING
		pid := r.participantID
		r.lock.Unlock()

		// find the participant first
		participants := m.room.GetLocalParticipants()
		for _, p := range participants {
			if p.ID() == pid {
				r.participant = p
				break
			}
		}
		if r.participant == nil {
			m.logger.Errorw("participant not found", relay.ErrParticipantIsNotInRoom,
				"RoomName", m.room.Name(), "participantID", r.participantID)
			r.setDesired(false)
			return
		}

		env, err := m.participantJoinEnvelope(r.participant)
		if err == nil {
			err = m.roomManager.SendRelayEnvelope(m.remoteNodeID, env)
		}
		if err != nil {
			// link not ready yet or encode failed: fall back to IDLE, the reconcile loop retries
			m.logger.Debugw("send participant join failed, will retry", "err", err,
				"ParticipantID", r.participantID, "remoteNodeID", m.remoteNodeID, "RoomName", m.room.Name())

			r.lock.Lock()
			r.state = RelayingStatus_IDLE
			r.lock.Unlock()
			return
		}

		r.lock.Lock()
		r.relayed = true
		r.state = RelayingStatus_ACTIVE
		r.lock.Unlock()

		// the peer has the participant now, its tracks follow the ParticipantJoin on the control connection
		m.syncTrackRelays(r)
		return
	}

	if r.needsEndRelay() {
		r.lock.Lock()
		r.state = RelayingStatus_ENDING
		r.lock.Unlock()

		m.closeTrackRelays(r)
		go func() {
			m.sendParticipantLeave(r.participantID)

			r.lock.Lock()
			r.participant = nil
			r.relayed = false
			r.state = RelayingStatus_IDLE
			r.lock.Unlock()
		}()
		return
	}

	if r.needsTrackSync() {
		m.syncTrackRelays(r)
	}

	m.lock.Lock()
	if r.needsCleanup() {
		r.logger.Infow("cleanup removing participant relaying", "ParticipantID", r.participantID,
			"remoteNodeID", m.remoteNodeID, "RoomName", m.room.Name())
		delete(m.participantRelayings, r.participantID)
	}
	m.lock.Unlock()
}

// sendParticipantLeave tells the peer that a relayed participant is gone. Best effort: a lost leave leaves a
// stale RelayIn on the peer until the link-close grace cleanup removes it.
func (m *RemoteRoom) sendParticipantLeave(participantID livekit.ParticipantID) {
	env := relaylink.EncodeParticipantLeave(0, relaylink.ParticipantLeaveDTO{
		RoomID:         relaylink.RoomID(string(m.room.Name())),
		ParticipantSID: participantID,
		Reason:         livekit.DisconnectReason_UNKNOWN_REASON,
	})
	if err := m.roomManager.SendRelayEnvelope(m.remoteNodeID, env); err != nil {
		m.logger.Warnw("send participant leave failed", err,
			"ParticipantID", participantID, "remoteNodeID", m.remoteNodeID, "RoomName", m.room.Name())
	}
}

// leaveRelayedParticipants sends a ParticipantLeave for every participant of this room that is desired or relayed.
// Desired but not yet relayed is included: the peer may already know the participant from a RoomSnapshot while
// the ParticipantJoin is still pending. A Leave for an unknown participant is a no-op on the peer.
// It runs on close, after the reconcile worker has stopped, so no other path will send these leaves.
func (m *RemoteRoom) leaveRelayedParticipants() {
	m.lock.RLock()
	relayings := make([]*participantRelaying, 0, len(m.participantRelayings))
	for _, r := range m.participantRelayings {
		relayings = append(relayings, r)
	}
	m.lock.RUnlock()

	for _, r := range relayings {
		if !r.beginEnd() {
			continue
		}
		m.closeTrackRelays(r)
		m.sendParticipantLeave(r.participantID)
		r.finishEnd()
	}
}

// syncTrackRelays relays every published track of an ACTIVE participant that is not relayed yet.
// It is idempotent, and it runs again on each reconcile tick, so a track waiting for its receiver or for the
// link to become ready is picked up later.
func (m *RemoteRoom) syncTrackRelays(r *participantRelaying) {
	r.lock.RLock()
	participant := r.participant
	active := r.state == RelayingStatus_ACTIVE && r.desired
	r.lock.RUnlock()
	if !active || participant == nil {
		return
	}

	for _, track := range participant.GetPublishedTracks() {
		m.relayTrack(r, participant, track)
		m.syncTrackMuted(track)
	}
}

// relayTrack announces a track to the peer with TrackPublish, then starts writing its RTP as MediaRtp.
// Audio, single-layer video, and simulcast video (one TrackChannel and FbTrackSender per spatial layer)
// are relayed. For simulcast tracks already relayed, any newly-arrived layers are attached incrementally.
func (m *RemoteRoom) relayTrack(r *participantRelaying, participant types.LocalParticipant, track types.MediaTrack) {
	isSimulcast := track.Kind() == livekit.TrackType_VIDEO && track.IsSimulcast()

	r.lock.RLock()
	existing := r.tracks[track.ID()]
	var relayedQualities map[livekit.VideoQuality]uint32
	if existing != nil && isSimulcast {
		if qs := r.relayedQualities[track.ID()]; qs != nil {
			relayedQualities = make(map[livekit.VideoQuality]uint32, len(qs))
			for q, id := range qs {
				relayedQualities[q] = id
			}
		}
	}
	r.lock.RUnlock()

	if existing != nil && !isSimulcast {
		return
	}

	roomID := relaylink.RoomID(string(m.room.Name()))
	allChannels := track.RelayChannels(m.roomManager.NextRelayChannelID)
	if len(allChannels) == 0 {
		// no receiver yet, the next reconcile tick retries
		return
	}

	var channels []relaylink.TrackChannelDTO
	if existing != nil {
		for _, ch := range allChannels {
			if _, ok := relayedQualities[ch.Quality]; !ok {
				channels = append(channels, ch)
			}
		}
		if len(channels) == 0 {
			return
		}
	} else {
		channels = allChannels
	}

	ti := track.ToProto()
	type channelSender struct {
		channel relaylink.TrackChannelDTO
		layer   int32
		sender  *relaylink.FbTrackSender
	}
	created := make([]channelSender, 0, len(channels))
	closeCreated := func() {
		for _, cs := range created {
			cs.sender.Close()
		}
	}

	for _, ch := range channels {
		layer := spatialLayerForChannel(isSimulcast, ti, ch)
		sender, err := m.roomManager.NewRelayTrackSender(m.remoteNodeID, roomID, ch)
		if err != nil {
			closeCreated()
			r.logger.Debugw("relay track sender not ready, will retry", "err", err, "trackID", track.ID(),
				"remoteNodeID", m.remoteNodeID)
			return
		}
		created = append(created, channelSender{channel: ch, layer: layer, sender: sender})
	}

	// the peer learns the track/channels before their media: TrackPublish goes out first, senders are bound after it
	env := relaylink.EncodeTrackPublish(0, relaylink.TrackPublishDTO{
		RoomID:         roomID,
		ParticipantSID: participant.ID(),
		Track:          ti,
		Channels:       channels,
	})
	if err := m.roomManager.SendRelayEnvelope(m.remoteNodeID, env); err != nil {
		closeCreated()
		r.logger.Debugw("send track publish failed, will retry", "err", err, "trackID", track.ID(),
			"remoteNodeID", m.remoteNodeID)
		return
	}

	relayedTrack := existing
	if relayedTrack == nil {
		senderSliceLen := 1
		if isSimulcast {
			senderSliceLen = int(buffer.DefaultMaxLayerSpatial) + 1
		}
		senders := make([]sfu.LocalTrackSender, senderSliceLen)
		for _, cs := range created {
			if cs.layer >= 0 && int(cs.layer) < len(senders) {
				senders[cs.layer] = cs.sender
			}
		}
		var err error
		relayedTrack, err = track.AddLinkRelay(m.remoteNodeID, senders, r.logger)
		if err != nil {
			closeCreated()
			r.logger.Warnw("add link relay failed", err, "trackID", track.ID(), "remoteNodeID", m.remoteNodeID)
			return
		}
		// always forward every spatial layer on the link; tell the publisher this peer wants HIGH
		// so dynacast keeps encoding them (peer LayerSubscription is not used to gate yet)
		m.applyLayerDemand(relayedTrack, participant, layerQualityFor(track.IsMuted()))
		m.lock.Lock()
		m.mutedSent[track.ID()] = track.IsMuted()
		m.lock.Unlock()
	} else if dt := relayedTrack.DownTrack(); dt != nil {
		for _, cs := range created {
			dt.SetLocalTrackSender(cs.layer, cs.sender)
		}
	}

	for _, cs := range created {
		cs.sender.SetBound(true)
	}

	m.lock.Lock()
	for _, cs := range created {
		m.channelTracks[cs.channel.ChannelID] = channelRelayTarget{
			relayedTrack: relayedTrack,
			layer:        cs.layer,
			sender:       cs.sender,
		}
	}
	m.lock.Unlock()

	r.lock.Lock()
	r.tracks[track.ID()] = relayedTrack
	if isSimulcast {
		if r.relayedQualities[track.ID()] == nil {
			r.relayedQualities[track.ID()] = make(map[livekit.VideoQuality]uint32)
		}
		for _, cs := range created {
			r.relayedQualities[track.ID()][cs.channel.Quality] = cs.channel.ChannelID
		}
	}
	r.lock.Unlock()

	r.logger.Debugw("track relayed over relay link", "trackID", track.ID(), "remoteNodeID", m.remoteNodeID,
		"channels", len(created), "firstChannelID", created[0].channel.ChannelID)

	// the peer may have missed the keyframe sent before the sender was bound: ask the publisher for one now.
	// A muted track sends nothing, so its keyframes are requested when it is unmuted.
	if track.Kind() == livekit.TrackType_VIDEO && !track.IsMuted() {
		for _, cs := range created {
			requestKeyFrame(track, cs.layer)
		}
	}
	// push the current sender reports immediately so the peer can switch simulcast layers without waiting
	// for the next reconcile tick
	m.sendSenderReports()
}

func spatialLayerForChannel(isSimulcast bool, ti *livekit.TrackInfo, ch relaylink.TrackChannelDTO) int32 {
	if !isSimulcast {
		return 0
	}
	layer := buffer.VideoQualityToSpatialLayer(ch.Quality, ti)
	if layer == buffer.InvalidLayerSpatial {
		return 0
	}
	return layer
}

// RequestKeyFrame handles a KeyFrameRequest from the peer: it asks the publisher of channelID for a keyframe.
// An unknown channel is ignored, the track may already be gone.
func (m *RemoteRoom) RequestKeyFrame(channelID uint32) {
	m.lock.RLock()
	target, ok := m.channelTracks[channelID]
	m.lock.RUnlock()
	if !ok || target.relayedTrack == nil {
		return
	}
	requestKeyFrame(target.relayedTrack.MediaTrack(), target.layer)
}

// UpdateLayerSubscription handles a LayerSubscription from the peer. The peer's wanted qualities are recorded,
// but the link currently always forwards every published spatial layer (no dynamic layer gating). The publisher
// is still told this peer wants HIGH so dynacast keeps encoding all qualities for the remote node.
func (m *RemoteRoom) UpdateLayerSubscription(trackID livekit.TrackID, qualities []livekit.VideoQuality) {
	maxQuality := maxQualityOf(qualities)

	m.lock.Lock()
	m.layerDemand[trackID] = maxQuality
	m.lock.Unlock()

	relayed, participant := m.relayedTrackOf(trackID)
	if relayed == nil {
		return
	}
	// ignore peer maxQuality for gating; always keep every layer on the link, unless the track is muted
	m.applyLayerDemand(relayed, participant, layerQualityFor(relayed.MediaTrack().IsMuted()))
}

// OnTrackUpdated is called when a local track changes. A mute change is announced to the peer, and the layers of the
// track stop or resume on the link.
func (m *RemoteRoom) OnTrackUpdated(track types.MediaTrack) {
	if track == nil {
		return
	}
	m.syncTrackMuted(track)
}

// OnSubscriptionPermission announces a local publisher's SubscriptionPermission to the peer when that publisher is
// actively relayed. The peer applies it on the RelayIn so its local subscribers are gated the same way.
func (m *RemoteRoom) OnSubscriptionPermission(p types.LocalParticipant, permission *livekit.SubscriptionPermission) {
	if p == nil || p.IsRemoteRelay() || permission == nil {
		return
	}

	m.lock.RLock()
	r := m.participantRelayings[p.ID()]
	m.lock.RUnlock()
	if r == nil {
		return
	}
	r.lock.RLock()
	active := r.state == RelayingStatus_ACTIVE && r.desired && r.relayed
	r.lock.RUnlock()
	if !active {
		return
	}

	env, err := relaylink.EncodeSubscriptionPermissionUpdate(0, relaylink.SubscriptionPermissionUpdateDTO{
		RoomID:       relaylink.RoomID(string(m.room.Name())),
		PublisherSID: p.ID(),
		Permission:   permission,
	})
	if err != nil {
		m.logger.Debugw("encode subscription permission failed", "err", err, "participantID", p.ID(),
			"remoteNodeID", m.remoteNodeID)
		return
	}
	if err := m.roomManager.SendRelayEnvelope(m.remoteNodeID, env); err != nil {
		m.logger.Debugw("send subscription permission failed", "err", err, "participantID", p.ID(),
			"remoteNodeID", m.remoteNodeID)
	}
}

// OnParticipantUpdated announces a local participant's name, metadata, attributes or permission change to the peer
// with ParticipantUpdate, when that participant is actively relayed. A send that fails is not retried until the next
// change; join already established the peer's RelayIn.
func (m *RemoteRoom) OnParticipantUpdated(p types.LocalParticipant) {
	if p == nil || p.IsRemoteRelay() {
		return
	}

	m.lock.RLock()
	r := m.participantRelayings[p.ID()]
	m.lock.RUnlock()
	if r == nil {
		return
	}
	r.lock.RLock()
	active := r.state == RelayingStatus_ACTIVE && r.desired && r.relayed
	r.lock.RUnlock()
	if !active {
		return
	}

	env, err := relaylink.EncodeParticipantUpdate(0, relaylink.ParticipantUpdateDTO{
		RoomID:      relaylink.RoomID(string(m.room.Name())),
		Participant: p.ToProto(),
	})
	if err != nil {
		m.logger.Debugw("encode participant update failed", "err", err, "participantID", p.ID(),
			"remoteNodeID", m.remoteNodeID)
		return
	}
	if err := m.roomManager.SendRelayEnvelope(m.remoteNodeID, env); err != nil {
		m.logger.Debugw("send participant update failed", "err", err, "participantID", p.ID(),
			"remoteNodeID", m.remoteNodeID)
	}
}

// syncTrackMuted announces the mute state of a relayed track to the peer with TrackMuted, when it differs from the
// state last announced. A muted track stops its layers on the link; unmuting resumes them with a keyframe request.
// A send that fails is retried on the next reconcile tick.
func (m *RemoteRoom) syncTrackMuted(track types.MediaTrack) {
	relayed, participant := m.relayedTrackOf(track.ID())
	if relayed == nil {
		return
	}

	muted := track.IsMuted()
	m.lock.RLock()
	prev, announced := m.mutedSent[track.ID()]
	m.lock.RUnlock()
	if announced && prev == muted {
		return
	}

	env := relaylink.EncodeTrackMuted(0, relaylink.TrackMutedDTO{
		RoomID:   relaylink.RoomID(string(m.room.Name())),
		TrackSID: string(track.ID()),
		Muted:    muted,
	})
	if err := m.roomManager.SendRelayEnvelope(m.remoteNodeID, env); err != nil {
		m.logger.Debugw("send track muted failed, will retry", "err", err, "trackID", track.ID(),
			"remoteNodeID", m.remoteNodeID)
		return
	}

	m.lock.Lock()
	m.mutedSent[track.ID()] = muted
	m.lock.Unlock()
	m.applyLayerDemand(relayed, participant, layerQualityFor(muted))
}

// layerQualityFor is the quality the link asks the publisher to keep: none while the track is muted.
func layerQualityFor(muted bool) livekit.VideoQuality {
	if muted {
		return livekit.VideoQuality_OFF
	}
	return livekit.VideoQuality_HIGH
}

// maxQualityOf returns the highest quality in qualities, OFF when there is none.
func maxQualityOf(qualities []livekit.VideoQuality) livekit.VideoQuality {
	maxQuality := livekit.VideoQuality_OFF
	for _, q := range qualities {
		if q == livekit.VideoQuality_OFF {
			continue
		}
		if maxQuality == livekit.VideoQuality_OFF || q > maxQuality {
			maxQuality = q
		}
	}
	return maxQuality
}

// relayedTrackOf returns the track relayed to the peer for trackID, and the participant that publishes it.
func (m *RemoteRoom) relayedTrackOf(trackID livekit.TrackID) (types.RelayedTrack, types.LocalParticipant) {
	m.lock.RLock()
	relayings := make([]*participantRelaying, 0, len(m.participantRelayings))
	for _, r := range m.participantRelayings {
		relayings = append(relayings, r)
	}
	m.lock.RUnlock()

	for _, r := range relayings {
		r.lock.RLock()
		relayed := r.tracks[trackID]
		participant := r.participant
		r.lock.RUnlock()
		if relayed != nil {
			return relayed, participant
		}
	}
	return nil, nil
}

// applyLayerDemand keeps every published spatial layer of relayed on the link and reports maxQuality to the
// publisher's dynacast. Callers currently pass HIGH so the encoder keeps all qualities; peer LayerSubscription
// is not used to drop layers yet.
func (m *RemoteRoom) applyLayerDemand(
	relayed types.RelayedTrack,
	participant types.LocalParticipant,
	maxQuality livekit.VideoQuality,
) {
	dt := relayed.DownTrack()
	track := relayed.MediaTrack()
	if dt == nil || track == nil {
		return
	}

	prev := dt.MaxSpatialLayer()
	next := relayedMaxLayer(track, maxQuality)
	dt.SetMaxSpatialLayer(next)

	// a layer that was not sent has no decodable state at the peer, so ask the publisher for a keyframe of it
	if track.Kind() == livekit.TrackType_VIDEO {
		for layer := prev + 1; layer <= next; layer++ {
			requestKeyFrame(track, layer)
		}
	}

	if participant != nil {
		err := participant.UpdateSubscribedQuality(m.remoteNodeID, track.ID(), []types.SubscribedCodecQuality{{
			CodecMime: dt.Mime(),
			Quality:   maxQuality,
		}})
		if err != nil {
			m.logger.Debugw("update peer subscribed quality failed", "err", err,
				"trackID", track.ID(), "maxQuality", maxQuality)
		}
	}
}

// relayedMaxLayer returns the highest spatial layer of track that serves maxQuality, -1 when nothing is wanted.
func relayedMaxLayer(track types.MediaTrack, maxQuality livekit.VideoQuality) int32 {
	if maxQuality == livekit.VideoQuality_OFF {
		return -1
	}
	if !track.IsSimulcast() {
		return 0
	}
	layer := buffer.VideoQualityToSpatialLayer(maxQuality, track.ToProto())
	if layer == buffer.InvalidLayerSpatial {
		// the layer of this quality is unknown: do not hold back anything
		return buffer.DefaultMaxLayerSpatial
	}
	return layer
}

// sendSenderReports sends the RTCP sender report of each relayed layer to the peer whenever the publisher has sent a
// new one, so the peer can time the layer like the publisher's own tracks. A layer the peer does not receive
// (gated by layer demand) gets none, and a failed send is retried on the next tick.
func (m *RemoteRoom) sendSenderReports() {
	m.srMu.Lock()
	defer m.srMu.Unlock()

	m.lock.RLock()
	targets := make(map[uint32]channelRelayTarget, len(m.channelTracks))
	for channelID, target := range m.channelTracks {
		targets[channelID] = target
	}
	m.lock.RUnlock()

	for _, target := range targets {
		if target.relayedTrack == nil || target.sender == nil {
			continue
		}
		dt := target.relayedTrack.DownTrack()
		track := target.relayedTrack.MediaTrack()
		if dt == nil || track == nil || dt.MaxSpatialLayer() < target.layer {
			continue
		}

		sr := track.SenderReportData(target.layer)
		if sr == nil {
			continue
		}
		// Always send on each reconcile tick (~1s). Deduping by NTP left RelayIn without a
		// SenderReport when the peer's buffer was not yet initialized, which blocks simulcast
		// layer switches ("unavailable layer ref") and causes continuous layer-lock PLIs.
		_ = target.sender.WriteSenderReport(relaylink.SenderReportDTO{
			RTPTime: sr.RtpTimestamp,
			NTPTime: sr.NtpTimestamp,
			Packets: sr.Packets,
			Octets:  uint32(sr.Octets),
		})
	}
}

// keyFrameRequester is implemented by the local tracks that can ask their publisher for a keyframe.
type keyFrameRequester interface {
	RequestKeyFrame(layer int32)
}

func requestKeyFrame(track types.MediaTrack, layer int32) {
	if kf, ok := track.(keyFrameRequester); ok {
		kf.RequestKeyFrame(layer)
	}
}

// closeTrackRelays stops the RTP of every track relayed for r. The peer drops the tracks with the ParticipantLeave.
func (m *RemoteRoom) closeTrackRelays(r *participantRelaying) {
	r.lock.Lock()
	tracks := r.tracks
	participant := r.participant
	r.tracks = make(map[livekit.TrackID]types.RelayedTrack)
	r.relayedQualities = make(map[livekit.TrackID]map[livekit.VideoQuality]uint32)
	r.lock.Unlock()

	m.lock.Lock()
	for channelID, target := range m.channelTracks {
		for _, closing := range tracks {
			if target.relayedTrack == closing {
				delete(m.channelTracks, channelID)
			}
		}
	}
	for trackID := range tracks {
		delete(m.layerDemand, trackID)
		delete(m.mutedSent, trackID)
	}
	// the peer drops the RelayIn with the ParticipantLeave, so a later relay of this participant must announce again
	delete(m.cqSent, r.participantID)
	m.lock.Unlock()

	for trackID, relayedTrack := range tracks {
		dt := relayedTrack.DownTrack()
		relayedTrack.MediaTrack().RemoveRelay(m.remoteNodeID, false)

		// the peer no longer wants the track: its demand must not keep the publisher sending a quality
		if dt != nil && participant != nil {
			_ = participant.UpdateSubscribedQuality(m.remoteNodeID, trackID, []types.SubscribedCodecQuality{{
				CodecMime: dt.Mime(),
				Quality:   livekit.VideoQuality_OFF,
			}})
		}
	}
}

// SendConnectionQualityUpdate announces the connection quality of the relayed participants among infos to the peer,
// so the peer can broadcast it for the RelayIn of each participant. infos come from the room's connection quality
// worker, which runs every connectionquality.UpdateInterval, so this is low frequency. A send happens only when a
// relayed participant newly became relayed or its quality changed since the last announcement. A failed send is
// retried on the next tick.
func (m *RemoteRoom) SendConnectionQualityUpdate(infos []*livekit.ConnectionQualityInfo) {
	relayed := make([]*livekit.ConnectionQualityInfo, 0, len(infos))
	for _, info := range infos {
		if info == nil {
			continue
		}
		if m.isRelayingActive(livekit.ParticipantID(info.ParticipantSid)) {
			relayed = append(relayed, info)
		}
	}
	if len(relayed) == 0 {
		return
	}

	m.lock.RLock()
	changed := false
	for _, info := range relayed {
		if prev, ok := m.cqSent[livekit.ParticipantID(info.ParticipantSid)]; !ok || prev != info.Quality {
			changed = true
			break
		}
	}
	m.lock.RUnlock()
	if !changed {
		return
	}

	env := relaylink.EncodeConnectionQualityUpdate(0, relaylink.ConnectionQualityUpdateDTO{
		RoomID:  relaylink.RoomID(string(m.room.Name())),
		Updates: relayed,
	})
	if err := m.roomManager.SendRelayEnvelope(m.remoteNodeID, env); err != nil {
		m.logger.Debugw("send connection quality update failed", "err", err, "remoteNodeID", m.remoteNodeID)
		return
	}

	m.lock.Lock()
	for _, info := range relayed {
		m.cqSent[livekit.ParticipantID(info.ParticipantSid)] = info.Quality
	}
	m.lock.Unlock()
}

// isRelayingActive reports whether participantID is ACTIVE on the peer: desired, relayed, and not ending.
func (m *RemoteRoom) isRelayingActive(participantID livekit.ParticipantID) bool {
	m.lock.RLock()
	r := m.participantRelayings[participantID]
	m.lock.RUnlock()
	if r == nil {
		return false
	}
	r.lock.RLock()
	defer r.lock.RUnlock()
	return r.state == RelayingStatus_ACTIVE && r.desired && r.relayed
}

// participantJoinEnvelope builds the FlatBuffer ParticipantJoin that announces a local participant to the peer.
func (m *RemoteRoom) participantJoinEnvelope(p types.LocalParticipant) (*fbs.RelayEnvelopeT, error) {
	return relaylink.EncodeParticipantJoin(0, relaylink.ParticipantJoinDTO{
		RoomID:      relaylink.RoomID(string(m.room.Name())),
		Participant: p.ToProto(),
	})
}

// SendDataPacket relays a chat or user DataPacket of a local participant to the peer, which delivers it to its own
// participants. It fails while the RelayLink is not ready.
func (m *RemoteRoom) SendDataPacket(dto relaylink.DataPacketRelayDTO) error {
	return m.roomManager.SendRelayEnvelope(m.remoteNodeID, relaylink.EncodeDataPacketRelay(0, dto))
}

// noteRoomUpdate records metadata and ActiveRecording as already announced, so SendRoomUpdate skips them.
// Used when a peer applied a RoomUpdate, so the change is not bounced back.
func (m *RemoteRoom) noteRoomUpdate(metadata string, activeRecording bool) {
	m.lock.Lock()
	m.lastRoomUpdateSet = true
	m.lastRoomUpdateMeta = metadata
	m.lastRoomUpdateRec = activeRecording
	m.lock.Unlock()
}

// SendRoomUpdate announces the local room's metadata and ActiveRecording to the peer with RoomUpdate.
// Identical values to the last announcement are skipped so a peer bounce cannot loop.
func (m *RemoteRoom) SendRoomUpdate(roomInfo *livekit.Room) {
	if roomInfo == nil {
		return
	}
	m.lock.Lock()
	if m.lastRoomUpdateSet && m.lastRoomUpdateMeta == roomInfo.Metadata && m.lastRoomUpdateRec == roomInfo.ActiveRecording {
		m.lock.Unlock()
		return
	}
	m.lock.Unlock()

	env := relaylink.EncodeRoomUpdate(0, relaylink.RoomUpdateDTO{
		RoomID:           relaylink.RoomID(string(m.room.Name())),
		RoomName:         string(m.room.Name()),
		Metadata:         roomInfo.Metadata,
		ActiveRecording:  roomInfo.ActiveRecording,
		NumParticipants:  uint32(roomInfo.NumParticipants),
		EmptyTimeout:     roomInfo.EmptyTimeout,
		DepartureTimeout: roomInfo.DepartureTimeout,
	})
	if err := m.roomManager.SendRelayEnvelope(m.remoteNodeID, env); err != nil {
		m.logger.Debugw("send room update failed", "err", err, "remoteNodeID", m.remoteNodeID)
		return
	}
	m.noteRoomUpdate(roomInfo.Metadata, roomInfo.ActiveRecording)
}

// SendRoomSnapshot sends the room's relayable local participants to the peer as a RoomSnapshot.
// The peer upserts them idempotently, so it is safe to send again when a link is (re)established.
func (m *RemoteRoom) SendRoomSnapshot() error {
	var participants []*livekit.ParticipantInfo
	for _, p := range m.room.GetLocalParticipants() {
		if ShouldRelayParticipant(p) {
			participants = append(participants, p.ToProto())
		}
	}

	env, err := relaylink.EncodeRoomSnapshot(0, relaylink.RoomSnapshotDTO{
		RoomName:     string(m.room.Name()),
		RoomID:       relaylink.RoomID(string(m.room.Name())),
		Participants: participants,
	})
	if err != nil {
		return err
	}
	return m.roomManager.SendRelayEnvelope(m.remoteNodeID, env)
}

// ShouldRelayParticipant reports whether a local participant is announced to remote nodes.
// RelayIn, recorder, and dependent (agent/egress) participants stay local.
func ShouldRelayParticipant(p types.LocalParticipant) bool {
	if p.IsRemoteRelay() || p.IsRecorder() || p.IsDependent() {
		return false
	}
	return p.State() == livekit.ParticipantInfo_JOINED || p.State() == livekit.ParticipantInfo_ACTIVE
}

// --------------------------------------------------------------------------------------

type RelayingStatus int32

const (
	RelayingStatus_IDLE     RelayingStatus = 0
	RelayingStatus_STARTING RelayingStatus = 1
	RelayingStatus_ACTIVE   RelayingStatus = 2
	RelayingStatus_ENDING   RelayingStatus = 3
)

type participantRelaying struct {
	participantID livekit.ParticipantID
	destNodeID    livekit.NodeID
	logger        logger.Logger

	lock            sync.RWMutex
	desired         bool
	changedNotifier types.ChangeNotifier
	removedNotifier types.ChangeNotifier
	numAttempts     atomic.Int32

	participant types.LocalParticipant
	// relayed is true once ParticipantJoin was accepted by the link and no ParticipantLeave was sent yet
	relayed bool
	state   RelayingStatus
	// tracks are the tracks of participant relayed over the link, by track ID
	tracks map[livekit.TrackID]types.RelayedTrack
	// relayedQualities tracks which simulcast qualities of a track have already been announced, by track ID
	relayedQualities map[livekit.TrackID]map[livekit.VideoQuality]uint32

	relayStartedAt atomic.Pointer[time.Time]
	relayAt        atomic.Pointer[time.Time]
}

func newParticipantRelaying(participantID livekit.ParticipantID, destNodeID livekit.NodeID, l logger.Logger) *participantRelaying {
	s := &participantRelaying{
		participantID:    participantID,
		destNodeID:       destNodeID,
		logger:           l,
		tracks:           make(map[livekit.TrackID]types.RelayedTrack),
		relayedQualities: make(map[livekit.TrackID]map[livekit.VideoQuality]uint32),
	}
	t := time.Now()
	s.relayAt.Store(&t)
	return s
}

func (r *participantRelaying) setDesired(desired bool) bool {
	r.lock.Lock()
	defer r.lock.Unlock()

	if desired {
		// as long as user explicitly set it to desired
		// we'll reset the timer so it has sufficient time to reconcile
		t := time.Now()
		r.relayStartedAt.Store(&t)
		r.relayAt.Store(&t)
	}

	if r.desired == desired {
		return false
	}
	r.desired = desired

	// when no longer desired, we no longer care about change notifications
	if desired {
		// reset attempts
		r.numAttempts.Store(0)
	} else {
		r.setChangedNotifierLocked(nil)
		r.setRemovedNotifierLocked(nil)
	}
	return true
}

func (r *participantRelaying) isDesired() bool {
	r.lock.RLock()
	defer r.lock.RUnlock()
	return r.desired
}

// beginEnd moves a desired or relayed participant to ENDING. It returns false if there is nothing to end,
// or if another path is already ending it.
func (r *participantRelaying) beginEnd() bool {
	r.lock.Lock()
	defer r.lock.Unlock()
	if (!r.relayed && !r.desired) || r.state == RelayingStatus_ENDING {
		return false
	}
	r.state = RelayingStatus_ENDING
	return true
}

// finishEnd resets a participant after its ParticipantLeave was sent.
func (r *participantRelaying) finishEnd() {
	r.lock.Lock()
	defer r.lock.Unlock()
	r.participant = nil
	r.relayed = false
	r.state = RelayingStatus_IDLE
}

func (r *participantRelaying) setState(newState RelayingStatus) {
	r.lock.Lock()
	defer r.lock.Unlock()
	r.state = newState
}

func (r *participantRelaying) getState() RelayingStatus {
	r.lock.RLock()
	defer r.lock.RUnlock()
	return r.state
}

func (r *participantRelaying) setChangedNotifier(notifier types.ChangeNotifier) bool {
	r.lock.Lock()
	defer r.lock.Unlock()
	return r.setChangedNotifierLocked(notifier)
}

func (r *participantRelaying) setChangedNotifierLocked(notifier types.ChangeNotifier) bool {
	if r.changedNotifier == notifier {
		return false
	}

	existing := r.changedNotifier
	r.changedNotifier = notifier

	if existing != nil {
		go existing.RemoveObserver(string(r.participantID))
	}
	return true
}

func (r *participantRelaying) setRemovedNotifier(notifier types.ChangeNotifier) bool {
	r.lock.Lock()
	defer r.lock.Unlock()
	return r.setRemovedNotifierLocked(notifier)
}

func (r *participantRelaying) setRemovedNotifierLocked(notifier types.ChangeNotifier) bool {
	if r.removedNotifier == notifier {
		return false
	}

	existing := r.removedNotifier
	r.removedNotifier = notifier

	if existing != nil {
		go existing.RemoveObserver(string(r.participantID))
	}
	return true
}

func (r *participantRelaying) needsBeginRelay() bool {
	r.lock.RLock()
	defer r.lock.RUnlock()
	return r.desired && !r.relayed && r.state == RelayingStatus_IDLE
}

func (r *participantRelaying) needsEndRelay() bool {
	r.lock.RLock()
	defer r.lock.RUnlock()
	return !r.desired && r.relayed && r.state == RelayingStatus_ACTIVE
}

// needsTrackSync reports whether an ACTIVE participant may have published tracks to relay
func (r *participantRelaying) needsTrackSync() bool {
	r.lock.RLock()
	defer r.lock.RUnlock()
	return r.desired && r.state == RelayingStatus_ACTIVE
}

func (r *participantRelaying) needsCleanup() bool {
	r.lock.RLock()
	defer r.lock.RUnlock()
	return !r.desired && !r.relayed // && r.state == RelayingStatus_IDLE
}
