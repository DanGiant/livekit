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
	"net"
	"sync"
	"time"

	"github.com/livekit/livekit-server/pkg/rtc/relaylink/fbs"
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
type Link struct {
	RemoteNodeID livekit.NodeID
	RemoteAddr   string

	mu             sync.RWMutex
	control        net.Conn
	media          []net.Conn
	controlWriteMu sync.Mutex
	mediaWriteMu   []sync.Mutex

	state    atomic.Int32
	epoch    atomic.Uint64
	lastRecv atomic.Int64 // unix nano of last control frame received
	outbound bool

	closed  atomic.Bool
	readyCh chan struct{}
	doneCh  chan struct{}

	sessionOnce sync.Once
}

func newLink(remoteNodeID livekit.NodeID, remoteAddr string, mediaCount int, epoch uint64, outbound bool) *Link {
	l := &Link{
		RemoteNodeID: remoteNodeID,
		RemoteAddr:   remoteAddr,
		media:        make([]net.Conn, mediaCount),
		mediaWriteMu: make([]sync.Mutex, mediaCount),
		outbound:     outbound,
		readyCh:      make(chan struct{}),
		doneCh:       make(chan struct{}),
	}
	l.epoch.Store(epoch)
	l.state.Store(int32(LinkStateConnecting))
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
	return nil
}

func (l *Link) markHandshaking() {
	l.state.CompareAndSwap(int32(LinkStateConnecting), int32(LinkStateHandshaking))
}

func (l *Link) markReady() {
	if l.closed.Load() {
		return
	}
	l.state.Store(int32(LinkStateReady))
	l.touchRecv()
	select {
	case <-l.readyCh:
	default:
		close(l.readyCh)
	}
}

// WriteControl serializes and writes a FlatBuffer envelope on the control connection.
func (l *Link) WriteControl(env *fbs.RelayEnvelopeT) error {
	if l.closed.Load() {
		return ErrLinkClosed
	}
	l.mu.RLock()
	conn := l.control
	l.mu.RUnlock()
	if conn == nil {
		return ErrLinkIncomplete
	}

	l.controlWriteMu.Lock()
	defer l.controlWriteMu.Unlock()
	return WriteEnvelope(conn, env)
}

// WriteMedia serializes and writes a FlatBuffer envelope on media connection index.
// Concurrent writers for the same index are serialized; different indexes do not share a lock.
func (l *Link) WriteMedia(index int, env *fbs.RelayEnvelopeT) error {
	payload, err := EncodeEnvelope(env)
	if err != nil {
		return err
	}
	return l.WriteMediaPayload(index, payload)
}

// WriteMediaPayload writes a length-prefixed FlatBuffer payload on media connection index.
// payload must remain valid for the duration of the call.
func (l *Link) WriteMediaPayload(index int, payload []byte) error {
	if l.closed.Load() {
		return ErrLinkClosed
	}
	l.mu.RLock()
	if index < 0 || index >= len(l.media) {
		l.mu.RUnlock()
		return ErrMediaIndexOutOfRange
	}
	conn := l.media[index]
	writeMu := &l.mediaWriteMu[index]
	l.mu.RUnlock()
	if conn == nil {
		return ErrLinkIncomplete
	}

	writeMu.Lock()
	defer writeMu.Unlock()
	return WriteEnvelopePayload(conn, payload)
}

func (l *Link) Close() error {
	if !l.closed.CompareAndSwap(false, true) {
		return nil
	}
	l.state.Store(int32(LinkStateClosed))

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

	var firstErr error
	closeOne := func(c net.Conn) {
		if c == nil {
			return
		}
		if err := c.Close(); err != nil && firstErr == nil {
			firstErr = err
		}
	}
	closeOne(l.control)
	l.control = nil
	for i, c := range l.media {
		closeOne(c)
		l.media[i] = nil
	}
	return firstErr
}
