package rtc

import (
	"errors"
	"github.com/livekit/livekit-server/pkg/telemetry/prometheus"
	"sync"

	"github.com/livekit/livekit-server/pkg/sfu/mime"
	sutils "github.com/livekit/livekit-server/pkg/utils"
	"github.com/livekit/protocol/livekit"
	"github.com/livekit/protocol/logger"
	"github.com/pion/webrtc/v4"

	"github.com/livekit/livekit-server/pkg/rtc/types"
	"github.com/livekit/livekit-server/pkg/sfu"
	"github.com/livekit/livekit-server/pkg/telemetry"
)

var (
	errAlreadyRelayed = errors.New("already relayed")
)

// MediaTrackRelays manages subscriptions of a media track
type MediaTrackRelays struct {
	params MediaTrackRelaysParams

	relayedTracksMu sync.RWMutex
	relayedTracks   map[livekit.NodeID]types.RelayedTrack

	onRelayDownTrackCreated      func(downTrack *sfu.RelayDownTrack)
	onSubscriberMaxQualityChange func(subscriberID livekit.ParticipantID, mime mime.MimeType, layer int32)
}

type MediaTrackRelaysParams struct {
	MediaTrack types.MediaTrack
	IsRelayed  bool

	ReceiverConfig   ReceiverConfig
	SubscriberConfig DirectionConfig

	Telemetry telemetry.TelemetryService

	Logger logger.Logger
}

func NewMediaTrackRelays(params MediaTrackRelaysParams) *MediaTrackRelays {
	return &MediaTrackRelays{
		params:        params,
		relayedTracks: make(map[livekit.NodeID]types.RelayedTrack),
	}
}

func (t *MediaTrackRelays) OnRelayDownTrackCreated(f func(downTrack *sfu.RelayDownTrack)) {
	t.onRelayDownTrackCreated = f
}

//func (t *MediaTrackRelays) OnSubscriberMaxQualityChange(f func(subscriberID livekit.ParticipantID, mime mime.MimeType, layer int32)) {
//	t.onSubscriberMaxQualityChange = f
//}

//func (t *MediaTrackRelays) SetMuted(muted bool) {
//	// update mute of all subscribed tracks
//	for _, st := range t.getAllRelayedTracks() {
//		st.SetPublisherMuted(muted)
//	}
//}

func (t *MediaTrackRelays) IsRelayDestNode(destNodeID livekit.NodeID) bool {
	t.relayedTracksMu.RLock()
	defer t.relayedTracksMu.RUnlock()

	_, ok := t.relayedTracks[destNodeID]
	return ok
}

// AddLinkRelay relays the track to destNodeID over a RelayLink. The RelayDownTrack writes RTP to senders
// (indexed by spatial layer for simulcast), which send it to the peer as MediaRtp. Senders are not bound yet;
// the caller binds them once TrackPublish is sent.
func (t *MediaTrackRelays) AddLinkRelay(
	destNodeID livekit.NodeID,
	senders []sfu.LocalTrackSender,
	rLogger logger.Logger,
	wr *WrappedReceiver,
) (types.RelayedTrack, error) {
	track := t.params.MediaTrack
	trackID := track.ID()

	t.relayedTracksMu.Lock()
	if _, ok := t.relayedTracks[destNodeID]; ok {
		t.relayedTracksMu.Unlock()
		return nil, errAlreadyRelayed
	}
	t.relayedTracksMu.Unlock()

	receiver := primaryRelayReceiver(track.Receivers())
	if receiver == nil {
		return nil, ErrNoReceiver
	}
	relayCodec := receiver.Codec().RTPCodecCapability
	if mime.NormalizeMimeType(relayCodec.MimeType) == mime.MimeTypeRED {
		relayCodec.MimeType = mime.MimeTypeOpus.String()
	}

	relayDownTrack, err := sfu.NewRelayDownTrack(sfu.RelayDownTrackParams{
		Codecs:            wr.Codecs(),
		Source:            track.Source(),
		Receiver:          wr,
		RelayDestNodeID:   destNodeID,
		StreamID:          wr.StreamID(),
		PlayoutDelayLimit: &livekit.PlayoutDelay{Enabled: false},
		Logger:            LoggerWithTrack(rLogger.WithComponent(sutils.ComponentRelay), trackID, false),
		IsSimulcast:       track.IsSimulcast(),
		LocalTrackSenders: senders,
	})
	if err != nil {
		rLogger.Errorw("add link relay: create relay downtrack failed", err,
			"destNodeID", destNodeID, "Track", trackID)
		prometheus.ServiceOperationCounter.WithLabelValues("relay_track", "failure", "").Add(1)
		return nil, err
	}

	if t.onRelayDownTrackCreated != nil {
		t.onRelayDownTrackCreated(relayDownTrack)
	}

	relayedTrack := NewRelayedTrack(RelayedTrackParams{
		PublisherID:       track.PublisherID(),
		PublisherIdentity: track.PublisherIdentity(),
		PublisherVersion:  track.PublisherVersion(),
		DestNodeID:        destNodeID,
		Logger:            rLogger,
		MediaTrack:        track,
		DownTrack:         relayDownTrack,
		IsSimulcast:       track.IsSimulcast(),
	})

	// force RED to Opus when relay, the peer receives the primary codec in MediaRtp
	if !wr.DetermineReceiver(relayCodec) {
		rLogger.Errorw(
			"could not add down track", webrtc.ErrNoCodecsAvailable,
			"publisher", relayedTrack.PublisherIdentity(),
			"publisherID", relayedTrack.PublisherID(),
			"trackID", trackID,
		)
	}

	if err = wr.AddRelayDownTrack(relayDownTrack); err != nil && !errors.Is(err, sfu.ErrReceiverClosed) {
		rLogger.Errorw(
			"could not add down track", err,
			"publisher", relayedTrack.PublisherIdentity(),
			"publisherID", relayedTrack.PublisherID(),
			"trackID", trackID,
		)
	}

	relayDownTrack.OnCloseHandler(func(isExpectedToResume bool) {
		t.relayDownTrackClosed(destNodeID, relayedTrack, isExpectedToResume)
	})

	t.relayedTracksMu.Lock()
	t.relayedTracks[destNodeID] = relayedTrack
	t.relayedTracksMu.Unlock()

	prometheus.ServiceOperationCounter.WithLabelValues("relay_track", "success", "").Add(1)
	return relayedTrack, nil
}

// RemoveSubscriber removes participant from subscription
// stop all forwarders to the client
func (t *MediaTrackRelays) RemoveRelay(destNodeID livekit.NodeID, isExpectedToResume bool) error {
	relayedTrack := t.getRelayedTrack(destNodeID)
	if relayedTrack == nil {
		return errNotFound
	}

	t.params.Logger.Debugw("removing relay for node", "destNodeID", destNodeID, "isExpectedToResume", isExpectedToResume)
	t.closeRelayedTrack(relayedTrack, isExpectedToResume)
	return nil
}

func (t *MediaTrackRelays) closeRelayedTrack(relayedTrack types.RelayedTrack, isExpectedToResume bool) {
	dt := relayedTrack.DownTrack()
	if dt == nil {
		return
	}

	if isExpectedToResume {
		dt.CloseWithFlush(false)
	} else {
		// flushing blocks, avoid blocking when publisher removes all its subscribers
		go dt.CloseWithFlush(true)
	}
}

func (t *MediaTrackRelays) GetAllDestNodes() []livekit.NodeID {
	t.relayedTracksMu.RLock()
	defer t.relayedTracksMu.RUnlock()

	relays := make([]livekit.NodeID, 0, len(t.relayedTracks))
	for id := range t.relayedTracks {
		relays = append(relays, id)
	}
	return relays
}

func (t *MediaTrackRelays) GetAllDestNodesForMime(mime mime.MimeType) []livekit.NodeID {
	t.relayedTracksMu.RLock()
	defer t.relayedTracksMu.RUnlock()

	relays := make([]livekit.NodeID, 0, len(t.relayedTracks))
	for id, relayedTrack := range t.relayedTracks {
		if relayedTrack.DownTrack().Mime() != mime {
			continue
		}

		relays = append(relays, id)
	}
	return relays
}

func (t *MediaTrackRelays) GetNumRelays() int {
	t.relayedTracksMu.RLock()
	defer t.relayedTracksMu.RUnlock()

	return len(t.relayedTracks)
}

//func (t *MediaTrackRelays) UpdateVideoLayers() {
//	for _, st := range t.getAllSubscribedTracks() {
//		st.UpdateVideoLayer()
//	}
//}

func (t *MediaTrackRelays) getRelayedTrack(destNodeID livekit.NodeID) types.RelayedTrack {
	t.relayedTracksMu.RLock()
	defer t.relayedTracksMu.RUnlock()

	return t.relayedTracks[destNodeID]
}

func (t *MediaTrackRelays) getAllRelayedTracks() []types.RelayedTrack {
	t.relayedTracksMu.RLock()
	defer t.relayedTracksMu.RUnlock()

	return t.getAllRelayedTracksLocked()
}

func (t *MediaTrackRelays) getAllRelayedTracksLocked() []types.RelayedTrack {
	relayedTracks := make([]types.RelayedTrack, 0, len(t.relayedTracks))
	for _, relayedTrack := range t.relayedTracks {
		relayedTracks = append(relayedTracks, relayedTrack)
	}
	return relayedTracks
}

//func (t *MediaTrackRelays) DebugInfo() []map[string]interface{} {
//	relayedTrackInfo := make([]map[string]interface{}, 0)
//	for _, val := range t.getAllRelayedTracks() {
//		if st, ok := val.(*RelayedTrack); ok {
//			relayedTrackInfo = append(relayedTrackInfo, st.DownTrack().DebugInfo())
//		}
//	}
//
//	return relayedTrackInfo
//}

func (t *MediaTrackRelays) relayDownTrackClosed(
	destNodeID livekit.NodeID,
	relayedTrack types.RelayedTrack,
	isExpectedToResume bool,
) {
	// Cache transceiver for potential re-use on resume.
	// To ensure subscription manager does not re-subscribe before caching,
	// delete the subscribed track only after caching.
	//if isExpectedToResume {
	//	dt := subTrack.DownTrack()
	//	tr := dt.GetTransceiver()
	//	if tr != nil {
	//		sub.CacheDownTrack(subTrack.ID(), tr, dt.GetState())
	//	}
	//}

	go func() {
		t.relayedTracksMu.Lock()
		delete(t.relayedTracks, destNodeID)
		t.relayedTracksMu.Unlock()
		relayedTrack.Close(isExpectedToResume)
	}()
}
