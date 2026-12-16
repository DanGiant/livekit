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
	"errors"
	"fmt"
	"net"
	"sync"
	"time"

	"github.com/livekit/livekit-server/pkg/rtc/relaylink/fbs"
	"github.com/livekit/livekit-server/pkg/telemetry/prometheus"
	"github.com/livekit/protocol/livekit"
	"go.uber.org/atomic"
)

var (
	ErrLinkClosed           = errors.New("relaylink: link closed")
	ErrLinkIncomplete       = errors.New("relaylink: link missing connections")
	ErrControlExists        = errors.New("relaylink: control connection already set")
	ErrMediaIndexExists     = errors.New("relaylink: media connection already set")
	ErrMediaIndexOutOfRange = errors.New("relaylink: media connection index out of range")
	ErrNilConnection        = errors.New("relaylink: nil connection")
	ErrNotReady             = errors.New("relaylink: link not ready")
)

// audioMediaIndex is the media connection that carries audio. Audio is never dropped under backpressure.
const audioMediaIndex = 0

// LinkState is the session lifecycle of a node-to-node Link.
type LinkState int32

const (
	LinkStateConnecting LinkState = iota
	LinkStateHandshaking
	LinkStateReady
	LinkStateClosed
)

// MediaConnCount returns 1 audio + videoConnections media TCP sockets.
func MediaConnCount(videoConnections int) int {
	if videoConnections < 1 {
		videoConnections = 2
	}
	return 1 + videoConnections
}

// Link is the set of TCP connections between this node and one remote SFU.
// One control connection + MediaConnCount media connections (audio at index 0).
// Each connection has its own send queue, so a slow connection does not hold up the others.
type Link struct {
	RemoteNodeID livekit.NodeID
	RemoteAddr   string

	mu      sync.RWMutex
	control net.Conn
	media   []net.Conn

	// controlQ and mediaQ are the outbound queues of the connections above
	controlQ *sendQueue
	mediaQ   []*sendQueue
	// bp decides when a queue drops video or disconnects
	bp backpressure
	// cause is why the link was closed, when it was closed
	cause error

	// dropped counts video frames refused by a queue under backpressure
	dropped atomic.Uint64

	state    atomic.Int32
	epoch    atomic.Uint64
	lastRecv atomic.Int64 // unix nano of last control frame received
	outbound bool

	closed  atomic.Bool
	readyCh chan struct{}
	doneCh  chan struct{}

	sessionOnce sync.Once
}

func newLink(
	remoteNodeID livekit.NodeID,
	remoteAddr string,
	mediaCount int,
	epoch uint64,
	outbound bool,
	bp backpressure,
) *Link {
	l := &Link{
		RemoteNodeID: remoteNodeID,
		RemoteAddr:   remoteAddr,
		media:        make([]net.Conn, mediaCount),
		controlQ:     newSendQueue(),
		mediaQ:       make([]*sendQueue, mediaCount),
		bp:           bp,
		outbound:     outbound,
		readyCh:      make(chan struct{}),
		doneCh:       make(chan struct{}),
	}
	for i := range l.mediaQ {
		l.mediaQ[i] = newSendQueue()
	}
	l.epoch.Store(epoch)
	l.state.Store(int32(LinkStateConnecting))
	prometheus.RecordRelayLinkStateChange("", prometheus.RelayLinkStateConnecting)
	l.touchRecv()
	return l
}

func (l *Link) Control() net.Conn {
	l.mu.RLock()
	defer l.mu.RUnlock()
	return l.control
}

func (l *Link) Media(index int) net.Conn {
	l.mu.RLock()
	defer l.mu.RUnlock()
	if index < 0 || index >= len(l.media) {
		return nil
	}
	return l.media[index]
}

func (l *Link) MediaCount() int {
	l.mu.RLock()
	defer l.mu.RUnlock()
	return len(l.media)
}

// DroppedFrames returns the number of video frames refused under backpressure since the link was created.
func (l *Link) DroppedFrames() uint64 {
	return l.dropped.Load()
}

func (l *Link) IsComplete() bool {
	l.mu.RLock()
	defer l.mu.RUnlock()
	return l.isCompleteLocked()
}

func (l *Link) isCompleteLocked() bool {
	if l.control == nil {
		return false
	}
	for _, c := range l.media {
		if c == nil {
			return false
		}
	}
	return true
}

func (l *Link) State() LinkState {
	return LinkState(l.state.Load())
}

func (l *Link) IsReady() bool {
	return l.State() == LinkStateReady && !l.IsClosed()
}

func (l *Link) Epoch() uint64 {
	return l.epoch.Load()
}

func (l *Link) IsClosed() bool {
	return l.closed.Load()
}

func (l *Link) Ready() <-chan struct{} {
	return l.readyCh
}

func (l *Link) Done() <-chan struct{} {
	return l.doneCh
}

// closeCause returns why the link was closed, or ErrLinkClosed when no specific cause was recorded.
func (l *Link) closeCause() error {
	l.mu.RLock()
	defer l.mu.RUnlock()
	if l.cause != nil {
		return l.cause
	}
	return ErrLinkClosed
}

func (l *Link) touchRecv() {
	l.lastRecv.Store(time.Now().UnixNano())
}

func (l *Link) lastRecvTime() time.Time {
	return time.Unix(0, l.lastRecv.Load())
}

func (l *Link) setControl(c net.Conn) error {
	if c == nil {
		return ErrNilConnection
	}
	if l.closed.Load() {
		_ = c.Close()
		return ErrLinkClosed
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.control != nil {
		return ErrControlExists
	}
	l.control = c
	l.controlQ.start(c, l.onWriteError, l.queueStatsReporter("control"))
	return nil
}

func (l *Link) setMedia(index int, c net.Conn) error {
	if c == nil {
		return ErrNilConnection
	}
	if l.closed.Load() {
		_ = c.Close()
		return ErrLinkClosed
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	if index < 0 || index >= len(l.media) {
		return ErrMediaIndexOutOfRange
	}
	if l.media[index] != nil {
		return ErrMediaIndexExists
	}
	l.media[index] = c
	l.mediaQ[index].start(c, l.onWriteError, l.queueStatsReporter(prometheus.RelayMediaConnLabel(index)))
	return nil
}

func (l *Link) markHandshaking() {
	if l.state.CompareAndSwap(int32(LinkStateConnecting), int32(LinkStateHandshaking)) {
		prometheus.RecordRelayLinkStateChange(prometheus.RelayLinkStateConnecting, prometheus.RelayLinkStateHandshaking)
	}
}

func (l *Link) markReady() {
	if l.closed.Load() {
		return
	}
	prev := LinkState(l.state.Swap(int32(LinkStateReady)))
	if prev != LinkStateReady {
		prometheus.RecordRelayLinkStateChange(relayLinkStateLabel(prev), prometheus.RelayLinkStateReady)
	}
	l.touchRecv()
	select {
	case <-l.readyCh:
	default:
		close(l.readyCh)
	}
}

// WriteControl serializes a FlatBuffer envelope and queues it on the control connection. Control traffic is never
// dropped: when its queue exceeds the disconnect limits the link is closed instead.
func (l *Link) WriteControl(env *fbs.RelayEnvelopeT) error {
	payload, err := EncodeEnvelope(env)
	if err != nil {
		return err
	}
	return l.writeControlPayload(payload)
}

func (l *Link) writeControlPayload(payload []byte) error {
	if l.closed.Load() {
		return ErrLinkClosed
	}
	l.mu.RLock()
	hasConn := l.control != nil
	l.mu.RUnlock()
	if !hasConn {
		return ErrLinkIncomplete
	}
	return l.enqueue(l.controlQueue(), payload, false, "control")
}

// WriteMedia serializes and queues a FlatBuffer envelope on media connection index. It is never dropped.
func (l *Link) WriteMedia(index int, env *fbs.RelayEnvelopeT) error {
	payload, err := EncodeEnvelope(env)
	if err != nil {
		return err
	}
	return l.WriteMediaPayload(index, payload)
}

// WriteMediaPayload queues a length-prefixed FlatBuffer payload on media connection index. It is never dropped.
// payload is copied, so it may be reused once the call returns.
func (l *Link) WriteMediaPayload(index int, payload []byte) error {
	return l.writeMedia(index, payload, false)
}

// WriteMediaRTP queues a MediaRtp payload on media connection index. A non-keyframe video payload is refused with
// ErrMediaBackpressure when the connection is congested; the caller then holds back until the next keyframe.
// Audio (index 0) and keyframes are never refused for backpressure. payload is copied.
func (l *Link) WriteMediaRTP(index int, payload []byte, keyframe bool) error {
	droppable := index != audioMediaIndex && !keyframe
	return l.writeMedia(index, payload, droppable)
}

func (l *Link) writeMedia(index int, payload []byte, droppable bool) error {
	if l.closed.Load() {
		return ErrLinkClosed
	}
	q, err := l.mediaQueue(index)
	if err != nil {
		return err
	}
	return l.enqueue(q, payload, droppable, prometheus.RelayMediaConnLabel(index))
}

func (l *Link) mediaQueue(index int) (*sendQueue, error) {
	l.mu.RLock()
	defer l.mu.RUnlock()
	if index < 0 || index >= len(l.media) {
		return nil, ErrMediaIndexOutOfRange
	}
	if l.media[index] == nil {
		return nil, ErrLinkIncomplete
	}
	return l.mediaQ[index], nil
}

func (l *Link) controlQueue() *sendQueue {
	l.mu.RLock()
	defer l.mu.RUnlock()
	return l.controlQ
}

// enqueue queues payload on q and applies the backpressure policy. A disconnect limit closes the link.
func (l *Link) enqueue(q *sendQueue, payload []byte, droppable bool, conn string) error {
	err := q.enqueue(payload, l.bp, droppable)
	prometheus.RecordRelaySendQueue(l.RemoteNodeID, conn, q.Delay(), q.Bytes())
	switch {
	case errors.Is(err, errBackpressureDisconnect):
		_ = l.closeWithCause(fmt.Errorf("%w: send queue over disconnect limit", ErrLinkClosed))
		return ErrLinkClosed
	case errors.Is(err, ErrMediaBackpressure):
		l.dropped.Inc()
		prometheus.RecordRelayDroppedFrames(1)
	}
	return err
}

// onWriteError closes the link after a write on one of its connections failed. The session reader then sees Done.
func (l *Link) onWriteError(err error) {
	_ = l.closeWithCause(fmt.Errorf("relaylink: write failed: %w", err))
}

func (l *Link) Close() error {
	return l.closeWithCause(ErrLinkClosed)
}

// closeAfterFlush closes the link once its queued control frames are written, or once deadline passes. Frames that
// are still queued at the deadline are discarded. Use it when the peer should still receive what was sent before.
func (l *Link) closeAfterFlush(deadline time.Time) error {
	for !l.IsClosed() && l.controlQ.Len() > 0 && time.Now().Before(deadline) {
		time.Sleep(time.Millisecond)
	}
	return l.Close()
}

// closeWithCause closes the link once, recording cause as the reason. Only the first call takes effect.
func (l *Link) closeWithCause(cause error) error {
	if !l.closed.CompareAndSwap(false, true) {
		return nil
	}
	prev := LinkState(l.state.Swap(int32(LinkStateClosed)))
	if prev != LinkStateClosed {
		prometheus.RecordRelayLinkStateChange(relayLinkStateLabel(prev), "")
	}

	select {
	case <-l.doneCh:
	default:
		close(l.doneCh)
	}
	// Unblock waiters that only watch readyCh.
	select {
	case <-l.readyCh:
	default:
		close(l.readyCh)
	}

	l.mu.Lock()
	defer l.mu.Unlock()

	l.cause = cause

	var firstErr error
	closeOne := func(c net.Conn) {
		if c == nil {
			return
		}
		if err := c.Close(); err != nil && firstErr == nil {
			firstErr = err
		}
	}
	l.controlQ.close()
	closeOne(l.control)
	l.control = nil
	conns := make([]string, 0, 1+len(l.media))
	conns = append(conns, "control")
	for i, c := range l.media {
		l.mediaQ[i].close()
		closeOne(c)
		l.media[i] = nil
		conns = append(conns, prometheus.RelayMediaConnLabel(i))
	}
	prometheus.ClearRelaySendQueue(l.RemoteNodeID, conns...)
	return firstErr
}

func (l *Link) queueStatsReporter(conn string) func(time.Duration, int64) {
	return func(delay time.Duration, bytes int64) {
		prometheus.RecordRelaySendQueue(l.RemoteNodeID, conn, delay, bytes)
	}
}

func relayLinkStateLabel(state LinkState) string {
	switch state {
	case LinkStateConnecting:
		return prometheus.RelayLinkStateConnecting
	case LinkStateHandshaking:
		return prometheus.RelayLinkStateHandshaking
	case LinkStateReady:
		return prometheus.RelayLinkStateReady
	default:
		return ""
	}
}
