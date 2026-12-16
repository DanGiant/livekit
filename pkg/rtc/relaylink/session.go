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
	"io"
	"time"

	"github.com/livekit/livekit-server/pkg/rtc/relaylink/fbs"
	"github.com/livekit/livekit-server/pkg/telemetry/prometheus"
	"github.com/livekit/protocol/livekit"
)

var (
	ErrHandshakeTimeout   = errors.New("relaylink: handshake timeout")
	ErrHandshakeFailed    = errors.New("relaylink: handshake failed")
	ErrHeartbeatTimeout   = errors.New("relaylink: heartbeat timeout")
	ErrProtocolMismatch   = errors.New("relaylink: protocol version mismatch")
	ErrUnexpectedEnvelope = errors.New("relaylink: unexpected envelope during handshake")
)

func (m *Manager) startSession(link *Link) {
	link.sessionOnce.Do(func() {
		m.wg.Add(1)
		go func() {
			defer m.wg.Done()
			m.runSession(link)
		}()
	})
}

func (m *Manager) runSession(link *Link) {
	var err error
	if link.outbound {
		err = m.outboundHandshake(link)
	} else {
		err = m.inboundHandshake(link)
	}
	if err != nil {
		m.log.Infow("relay link handshake failed",
			"remoteNode", link.RemoteNodeID,
			"outbound", link.outbound,
			"error", err,
		)
		_ = link.Close()
		m.onLinkClosed(link, err)
		return
	}

	m.log.Infow("relay link ready",
		"remoteNode", link.RemoteNodeID,
		"epoch", link.Epoch(),
		"outbound", link.outbound,
	)
	if m.onReady != nil {
		m.onReady(link)
	}

	err = m.runControlLoop(link)
	_ = link.Close()
	m.onLinkClosed(link, err)
}

func (m *Manager) outboundHandshake(link *Link) error {
	link.markHandshaking()

	token, err := IssueRelayAuthToken(m.apiKey, m.apiSecret, m.localNodeID)
	if err != nil {
		return err
	}

	mediaIDs := make([]uint32, link.MediaCount())
	for i := range mediaIDs {
		mediaIDs[i] = uint32(i)
	}

	hello := &fbs.RelayEnvelopeT{
		Seq:    1,
		RoomId: 0,
		Body: &fbs.EnvelopeBodyT{
			Type: fbs.EnvelopeBodyLinkHello,
			Value: &fbs.LinkHelloT{
				NodeId:       string(m.localNodeID),
				Version:      ProtocolVersion,
				AuthToken:    token,
				Epoch:        link.Epoch(),
				MediaConnIds: mediaIDs,
			},
		},
	}

	ctrl := link.Control()
	if ctrl == nil {
		return ErrLinkIncomplete
	}
	_ = ctrl.SetDeadline(time.Now().Add(m.handshakeTimeout))
	defer func() { _ = ctrl.SetDeadline(time.Time{}) }()

	if err := link.WriteControl(hello); err != nil {
		return fmt.Errorf("send LinkHello: %w", err)
	}

	ackEnv, err := ReadEnvelope(ctrl)
	if err != nil {
		if ne, ok := err.(interface{ Timeout() bool }); ok && ne.Timeout() {
			return ErrHandshakeTimeout
		}
		return fmt.Errorf("read LinkHelloAck: %w", err)
	}
	link.touchRecv()

	if ackEnv.Body == nil || ackEnv.Body.Type != fbs.EnvelopeBodyLinkHelloAck {
		return ErrUnexpectedEnvelope
	}
	ack, ok := ackEnv.Body.Value.(*fbs.LinkHelloAckT)
	if !ok || ack == nil {
		return ErrUnexpectedEnvelope
	}
	if livekit.NodeID(ack.NodeId) != link.RemoteNodeID {
		return fmt.Errorf("%w: ack node %q", ErrHandshakeFailed, ack.NodeId)
	}
	if ack.Epoch != link.Epoch() {
		// Peer echoes epoch; accept peer epoch if it bumped.
		link.epoch.Store(ack.Epoch)
	}

	link.markReady()
	return nil
}

func (m *Manager) inboundHandshake(link *Link) error {
	link.markHandshaking()

	ctrl := link.Control()
	if ctrl == nil {
		return ErrLinkIncomplete
	}
	_ = ctrl.SetDeadline(time.Now().Add(m.handshakeTimeout))
	defer func() { _ = ctrl.SetDeadline(time.Time{}) }()

	helloEnv, err := ReadEnvelope(ctrl)
	if err != nil {
		if ne, ok := err.(interface{ Timeout() bool }); ok && ne.Timeout() {
			return ErrHandshakeTimeout
		}
		return fmt.Errorf("read LinkHello: %w", err)
	}
	link.touchRecv()

	if helloEnv.Body == nil || helloEnv.Body.Type != fbs.EnvelopeBodyLinkHello {
		return ErrUnexpectedEnvelope
	}
	hello, ok := helloEnv.Body.Value.(*fbs.LinkHelloT)
	if !ok || hello == nil {
		return ErrUnexpectedEnvelope
	}
	if livekit.NodeID(hello.NodeId) != link.RemoteNodeID {
		return fmt.Errorf("%w: hello node %q", ErrHandshakeFailed, hello.NodeId)
	}
	if hello.Version != 0 && hello.Version != ProtocolVersion {
		return fmt.Errorf("%w: %d", ErrProtocolMismatch, hello.Version)
	}
	if err := VerifyRelayAuthToken(hello.AuthToken, m.keys, link.RemoteNodeID); err != nil {
		return err
	}
	if hello.Epoch != 0 {
		link.epoch.Store(hello.Epoch)
	}

	ack := &fbs.RelayEnvelopeT{
		Seq:    helloEnv.Seq,
		RoomId: 0,
		Body: &fbs.EnvelopeBodyT{
			Type: fbs.EnvelopeBodyLinkHelloAck,
			Value: &fbs.LinkHelloAckT{
				NodeId: string(m.localNodeID),
				Epoch:  link.Epoch(),
			},
		},
	}
	if err := link.WriteControl(ack); err != nil {
		return fmt.Errorf("send LinkHelloAck: %w", err)
	}

	link.markReady()
	return nil
}

func (m *Manager) runControlLoop(link *Link) error {
	ctrl := link.Control()
	if ctrl == nil {
		return ErrLinkIncomplete
	}

	errCh := make(chan error, 1)
	go func() {
		errCh <- m.readControlLoop(link)
	}()
	// media connections carry MediaRtp (and any other application envelope), read on their own goroutines.
	// They end when the link closes its sockets.
	for i := 0; i < link.MediaCount(); i++ {
		go m.readMediaLoop(link, i)
	}

	ticker := time.NewTicker(m.heartbeatInterval)
	defer ticker.Stop()

	var seq uint64 = 2
	for {
		select {
		case <-link.Done():
			return link.closeCause()
		case err := <-errCh:
			return err
		case <-ticker.C:
			if time.Since(link.lastRecvTime()) > m.heartbeatTimeout {
				return ErrHeartbeatTimeout
			}
			seq++
			env := &fbs.RelayEnvelopeT{
				Seq:    seq,
				RoomId: 0,
				Body: &fbs.EnvelopeBodyT{
					Type: fbs.EnvelopeBodyHeartbeat,
					Value: &fbs.HeartbeatT{
						SentAtUs: uint64(time.Now().UnixMicro()),
					},
				},
			}
			if err := link.WriteControl(env); err != nil {
				return err
			}
		}
	}
}

// readMediaLoop delivers the envelopes of one media connection. Liveness is judged on the control connection,
// so a read error here only ends this reader.
func (m *Manager) readMediaLoop(link *Link, index int) {
	conn := link.Media(index)
	if conn == nil {
		return
	}
	for {
		env, err := ReadEnvelope(conn)
		if err != nil {
			return
		}
		if env.Body == nil {
			continue
		}
		if m.onEnvelope != nil {
			m.onEnvelope(link, env)
		}
	}
}

func (m *Manager) readControlLoop(link *Link) error {
	ctrl := link.Control()
	for {
		if link.IsClosed() {
			return link.closeCause()
		}
		_ = ctrl.SetReadDeadline(time.Now().Add(m.heartbeatTimeout))
		env, err := ReadEnvelope(ctrl)
		if err != nil {
			if link.IsClosed() {
				return ErrLinkClosed
			}
			if errors.Is(err, io.EOF) {
				return err
			}
			if ne, ok := err.(interface{ Timeout() bool }); ok && ne.Timeout() {
				return ErrHeartbeatTimeout
			}
			return err
		}
		link.touchRecv()
		if env.Body == nil {
			continue
		}
		switch env.Body.Type {
		case fbs.EnvelopeBodyHeartbeat:
			// SentAtUs is the peer's send wall clock. With roughly synced clocks this is one-way delay.
			if hb, ok := env.Body.Value.(*fbs.HeartbeatT); ok && hb.SentAtUs > 0 {
				delayUs := int64(time.Now().UnixMicro()) - int64(hb.SentAtUs)
				if delayUs >= 0 && time.Duration(delayUs)*time.Microsecond <= m.heartbeatTimeout {
					prometheus.RecordRelayLinkRTT(time.Duration(delayUs) * time.Microsecond)
				}
			}
		default:
			// Application envelopes are handled in later phases.
			if m.onEnvelope != nil {
				m.onEnvelope(link, env)
			}
		}
	}
}
