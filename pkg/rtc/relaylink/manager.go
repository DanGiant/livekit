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
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"net"
	"sync"
	"time"

	"github.com/livekit/livekit-server/pkg/config"
	"github.com/livekit/livekit-server/pkg/rtc/relaylink/fbs"
	"github.com/livekit/livekit-server/pkg/telemetry/prometheus"
	"github.com/livekit/protocol/livekit"
	"github.com/livekit/protocol/logger"
	"go.uber.org/atomic"
)

var (
	ErrManagerClosed   = errors.New("relaylink: manager closed")
	ErrShouldNotDial   = errors.New("relaylink: local node should not dial (lexicographically larger nodeID)")
	ErrListenDisabled  = errors.New("relaylink: tcp.listen is empty")
	ErrDialAddrEmpty   = errors.New("relaylink: dial address is empty")
	ErrLinkNotComplete = errors.New("relaylink: dialed link incomplete")
	ErrNoReadyLink     = errors.New("relaylink: no ready link to remote node")
)

const (
	defaultDialTimeout       = 10 * time.Second
	defaultHandshakeTimeout  = 10 * time.Second
	defaultHeartbeatInterval = 2 * time.Second
	defaultHeartbeatTimeout  = 6 * time.Second
	defaultReconnectMin      = 500 * time.Millisecond
	defaultReconnectMax      = 30 * time.Second
)

// Manager owns the nodeID → *Link table, TLS listener, outbound dials,
// LinkHello handshake, heartbeat, and dialer-side reconnect with epoch.
type Manager struct {
	localNodeID livekit.NodeID
	conf        config.RelayTCPConfig
	mediaCount  int
	log         logger.Logger
	channelSeq  atomic.Uint64

	serverTLS *tls.Config
	clientTLS *tls.Config

	apiKey    string
	apiSecret string
	keys      map[string]string

	handshakeTimeout  time.Duration
	heartbeatInterval time.Duration
	heartbeatTimeout  time.Duration
	reconnectMin      time.Duration
	reconnectMax      time.Duration
	dialTimeout       time.Duration
	// bp is the send queue policy of every link of this node
	bp backpressure

	onReady    func(*Link)
	onClosed   func(*Link, error)
	onEnvelope func(*Link, *fbs.RelayEnvelopeT)

	mu      sync.Mutex
	links   map[livekit.NodeID]*Link
	dialing map[livekit.NodeID]struct{}
	targets map[livekit.NodeID]string // last known dial address for reconnect

	ln     net.Listener
	closed atomic.Bool
	seq    atomic.Uint64
	wg     sync.WaitGroup
}

type ManagerParams struct {
	LocalNodeID livekit.NodeID
	Config      config.RelayTCPConfig
	Logger      logger.Logger

	// Keys are API key→secret pairs used to sign/verify LinkHello JWTs.
	// Empty disables JWT auth (local/dev).
	Keys map[string]string

	HandshakeTimeout  time.Duration
	HeartbeatInterval time.Duration
	HeartbeatTimeout  time.Duration
	ReconnectMin      time.Duration
	ReconnectMax      time.Duration

	OnReady    func(*Link)
	OnClosed   func(*Link, error)
	OnEnvelope func(*Link, *fbs.RelayEnvelopeT)
}

func NewManager(params ManagerParams) (*Manager, error) {
	log := params.Logger
	if log == nil {
		log = logger.GetLogger()
	}

	serverTLS, err := BuildServerTLSConfig(params.Config.TLS)
	if err != nil {
		return nil, err
	}
	clientTLS, err := BuildClientTLSConfig(params.Config.TLS)
	if err != nil {
		return nil, err
	}

	apiKey, apiSecret := firstKeyPair(params.Keys)

	handshakeTimeout := params.HandshakeTimeout
	if handshakeTimeout == 0 {
		handshakeTimeout = defaultHandshakeTimeout
	}
	heartbeatInterval := params.HeartbeatInterval
	if heartbeatInterval == 0 {
		heartbeatInterval = defaultHeartbeatInterval
	}
	heartbeatTimeout := params.HeartbeatTimeout
	if heartbeatTimeout == 0 {
		heartbeatTimeout = defaultHeartbeatTimeout
	}
	reconnectMin := params.ReconnectMin
	if reconnectMin == 0 {
		reconnectMin = defaultReconnectMin
	}
	reconnectMax := params.ReconnectMax
	if reconnectMax == 0 {
		reconnectMax = defaultReconnectMax
	}

	return &Manager{
		localNodeID:       params.LocalNodeID,
		conf:              params.Config,
		mediaCount:        MediaConnCount(params.Config.VideoConnections),
		log:               log.WithValues("localNode", params.LocalNodeID),
		serverTLS:         serverTLS,
		clientTLS:         clientTLS,
		apiKey:            apiKey,
		apiSecret:         apiSecret,
		keys:              params.Keys,
		handshakeTimeout:  handshakeTimeout,
		heartbeatInterval: heartbeatInterval,
		heartbeatTimeout:  heartbeatTimeout,
		reconnectMin:      reconnectMin,
		reconnectMax:      reconnectMax,
		dialTimeout:       defaultDialTimeout,
		bp:                backpressureFromConfig(params.Config.Backpressure),
		onReady:           params.OnReady,
		onClosed:          params.OnClosed,
		onEnvelope:        params.OnEnvelope,
		links:             make(map[livekit.NodeID]*Link),
		dialing:           make(map[livekit.NodeID]struct{}),
		targets:           make(map[livekit.NodeID]string),
	}, nil
}

// ShouldDial reports whether localNodeID should initiate dials to remoteNodeID.
func ShouldDial(localNodeID, remoteNodeID livekit.NodeID) bool {
	return string(localNodeID) < string(remoteNodeID)
}

func (m *Manager) MediaCount() int {
	return m.mediaCount
}

// NextChannelID allocates a TrackChannel ID for this node. A channel ID identifies a relayed RTP stream on
// the receiving node together with the sending node, so IDs are never reused. 0 is never returned.
func (m *Manager) NextChannelID() uint32 {
	return uint32(m.channelSeq.Inc())
}

// Start begins accepting TCP(/TLS) connections on conf.Listen.
func (m *Manager) Start() error {
	if m.closed.Load() {
		return ErrManagerClosed
	}
	if m.conf.Listen == "" {
		return ErrListenDisabled
	}

	ln, err := net.Listen("tcp", m.conf.Listen)
	if err != nil {
		return fmt.Errorf("relaylink: listen %s: %w", m.conf.Listen, err)
	}
	if m.serverTLS != nil {
		ln = tls.NewListener(ln, m.serverTLS)
	}

	m.mu.Lock()
	if m.ln != nil {
		m.mu.Unlock()
		_ = ln.Close()
		return errors.New("relaylink: already started")
	}
	m.ln = ln
	m.mu.Unlock()

	m.log.Infow("relay TCP listener started",
		"listen", m.conf.Listen,
		"advertise", m.conf.Advertise,
		"tls", m.serverTLS != nil,
		"mediaConnections", m.mediaCount,
		"auth", len(m.keys) > 0,
	)

	m.wg.Add(1)
	go m.acceptLoop(ln)
	return nil
}

// Stop closes the listener and all Links.
func (m *Manager) Stop() {
	if !m.closed.CompareAndSwap(false, true) {
		return
	}

	m.mu.Lock()
	ln := m.ln
	m.ln = nil
	links := make([]*Link, 0, len(m.links))
	for id, link := range m.links {
		links = append(links, link)
		delete(m.links, id)
	}
	m.mu.Unlock()

	if ln != nil {
		_ = ln.Close()
	}
	deadline := time.Now().Add(closeFlushTimeout)
	for _, link := range links {
		_ = link.closeAfterFlush(deadline)
	}
	m.wg.Wait()
}

// Send writes an application envelope on the ready control link to remoteNodeID.
// The sequence number is assigned here, so callers do not need to track it.
func (m *Manager) Send(remoteNodeID livekit.NodeID, env *fbs.RelayEnvelopeT) error {
	if env == nil {
		return ErrNilEnvelope
	}
	link := m.Get(remoteNodeID)
	if link == nil || !link.IsReady() {
		return ErrNoReadyLink
	}
	env.Seq = m.seq.Inc()
	return link.WriteControl(env)
}

// Get returns an existing Link for remoteNodeID, or nil.
func (m *Manager) Get(remoteNodeID livekit.NodeID) *Link {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.links[remoteNodeID]
}

// GetOrDial returns an existing ready Link, or dials a new one when this node should dial.
func (m *Manager) GetOrDial(ctx context.Context, remoteNodeID livekit.NodeID, addr string) (*Link, error) {
	if link := m.Get(remoteNodeID); link != nil && link.IsReady() {
		return link, nil
	}
	return m.Dial(ctx, remoteNodeID, addr)
}

// EnsureLink returns a ready Link to remoteNodeID when possible.
// The lexicographically smaller nodeID dials addr; the larger side only waits for inbound.
// If a ready Link already exists it is reused. RoomSnapshot is not sent here (later phase).
func (m *Manager) EnsureLink(ctx context.Context, remoteNodeID livekit.NodeID, addr string) (*Link, error) {
	if m.closed.Load() {
		return nil, ErrManagerClosed
	}
	if remoteNodeID == "" || remoteNodeID == m.localNodeID {
		return nil, errors.New("relaylink: invalid remote node id")
	}

	if link := m.Get(remoteNodeID); link != nil && link.IsReady() {
		return link, nil
	}

	if !ShouldDial(m.localNodeID, remoteNodeID) {
		// Peer (smaller nodeID) is responsible for dialing us.
		if addr != "" {
			m.mu.Lock()
			m.targets[remoteNodeID] = addr
			m.mu.Unlock()
		}
		link := m.Get(remoteNodeID)
		if link != nil && link.IsReady() {
			return link, nil
		}
		return link, nil
	}

	if addr == "" {
		return nil, ErrDialAddrEmpty
	}
	return m.GetOrDial(ctx, remoteNodeID, addr)
}

// Dial opens 1 control + mediaCount media connections, then completes LinkHello.
// Only the lexicographically smaller nodeID may dial.
func (m *Manager) Dial(ctx context.Context, remoteNodeID livekit.NodeID, addr string) (*Link, error) {
	return m.dialWithEpoch(ctx, remoteNodeID, addr, 1)
}

func (m *Manager) dialWithEpoch(ctx context.Context, remoteNodeID livekit.NodeID, addr string, epoch uint64) (*Link, error) {
	if m.closed.Load() {
		return nil, ErrManagerClosed
	}
	if addr == "" {
		return nil, ErrDialAddrEmpty
	}
	if remoteNodeID == m.localNodeID {
		return nil, errors.New("relaylink: cannot dial self")
	}
	if !ShouldDial(m.localNodeID, remoteNodeID) {
		return nil, ErrShouldNotDial
	}

	m.mu.Lock()
	if link := m.links[remoteNodeID]; link != nil && link.IsReady() {
		m.mu.Unlock()
		return link, nil
	}
	if _, busy := m.dialing[remoteNodeID]; busy {
		m.mu.Unlock()
		return nil, errors.New("relaylink: dial already in progress")
	}
	m.dialing[remoteNodeID] = struct{}{}
	m.targets[remoteNodeID] = addr
	m.mu.Unlock()

	defer func() {
		m.mu.Lock()
		delete(m.dialing, remoteNodeID)
		m.mu.Unlock()
	}()

	link := newLink(remoteNodeID, addr, m.mediaCount, epoch, true, m.bp)

	control, err := m.dialOne(ctx, addr, ConnHeader{
		Kind:   ConnKindControl,
		NodeID: m.localNodeID,
	})
	if err != nil {
		_ = link.Close()
		return nil, fmt.Errorf("relaylink: dial control: %w", err)
	}
	if err := link.setControl(control); err != nil {
		_ = control.Close()
		_ = link.Close()
		return nil, err
	}

	for i := 0; i < m.mediaCount; i++ {
		mc, err := m.dialOne(ctx, addr, ConnHeader{
			Kind:       ConnKindMedia,
			MediaIndex: uint8(i),
			NodeID:     m.localNodeID,
		})
		if err != nil {
			_ = link.Close()
			return nil, fmt.Errorf("relaylink: dial media[%d]: %w", i, err)
		}
		if err := link.setMedia(i, mc); err != nil {
			_ = mc.Close()
			_ = link.Close()
			return nil, err
		}
	}

	if !link.IsComplete() {
		_ = link.Close()
		return nil, ErrLinkNotComplete
	}

	m.mu.Lock()
	if existing := m.links[remoteNodeID]; existing != nil && existing.IsReady() {
		m.mu.Unlock()
		_ = link.Close()
		return existing, nil
	}
	if existing := m.links[remoteNodeID]; existing != nil && !existing.IsClosed() {
		_ = existing.Close()
	}
	m.links[remoteNodeID] = link
	m.mu.Unlock()

	m.log.Infow("relay link dialed, starting handshake",
		"remoteNode", remoteNodeID,
		"addr", addr,
		"epoch", epoch,
		"mediaConnections", m.mediaCount,
	)

	m.startSession(link)

	select {
	case <-ctx.Done():
		_ = link.Close()
		return nil, ctx.Err()
	case <-link.Done():
		if link.IsReady() {
			// Closed after ready by concurrent Stop; still return success if raced.
			return link, nil
		}
		return nil, ErrHandshakeFailed
	case <-link.Ready():
		if !link.IsReady() {
			return nil, ErrHandshakeFailed
		}
		return link, nil
	}
}

func (m *Manager) dialOne(ctx context.Context, addr string, header ConnHeader) (net.Conn, error) {
	timeout := m.dialTimeout
	if deadline, ok := ctx.Deadline(); ok {
		if d := time.Until(deadline); d > 0 && d < timeout {
			timeout = d
		}
	}
	dialer := &net.Dialer{Timeout: timeout}
	var conn net.Conn
	var err error

	if m.clientTLS != nil {
		tlsConf := m.clientTLS.Clone()
		if tlsConf.ServerName == "" {
			host, _, splitErr := net.SplitHostPort(addr)
			if splitErr == nil {
				tlsConf.ServerName = host
			}
		}
		conn, err = tls.DialWithDialer(dialer, "tcp", addr, tlsConf)
	} else {
		conn, err = dialer.DialContext(ctx, "tcp", addr)
	}
	if err != nil {
		return nil, err
	}

	setTCPNoDelay(conn)
	if err := WriteConnHeader(conn, header); err != nil {
		_ = conn.Close()
		return nil, err
	}
	return conn, nil
}

func (m *Manager) acceptLoop(ln net.Listener) {
	defer m.wg.Done()
	for {
		conn, err := ln.Accept()
		if err != nil {
			if m.closed.Load() {
				return
			}
			m.log.Warnw("relay accept failed", err)
			continue
		}
		m.wg.Add(1)
		go func(c net.Conn) {
			defer m.wg.Done()
			if err := m.handleAccepted(c); err != nil {
				m.log.Debugw("relay accepted connection rejected", "error", err)
				_ = c.Close()
			}
		}(conn)
	}
}

func (m *Manager) handleAccepted(conn net.Conn) error {
	if m.closed.Load() {
		return ErrManagerClosed
	}
	setTCPNoDelay(conn)

	_ = conn.SetReadDeadline(time.Now().Add(m.dialTimeout))
	header, err := ReadConnHeader(conn)
	_ = conn.SetReadDeadline(time.Time{})
	if err != nil {
		return err
	}
	if header.NodeID == "" || header.NodeID == m.localNodeID {
		return errors.New("relaylink: invalid remote node id on accept")
	}

	m.mu.Lock()
	link := m.links[header.NodeID]
	switch {
	case link == nil || link.IsClosed():
		link = newLink(header.NodeID, conn.RemoteAddr().String(), m.mediaCount, 1, false, m.bp)
		m.links[header.NodeID] = link
	case link.IsReady() && header.Kind == ConnKindControl:
		// Peer reconnect: replace the ready link.
		old := link
		link = newLink(header.NodeID, conn.RemoteAddr().String(), m.mediaCount, old.Epoch()+1, false, m.bp)
		m.links[header.NodeID] = link
		m.mu.Unlock()
		_ = old.Close()
		m.mu.Lock()
	case !link.IsComplete():
		// Attach to in-progress link.
	default:
		m.mu.Unlock()
		return errors.New("relaylink: unexpected connection for ready link")
	}
	m.mu.Unlock()

	switch header.Kind {
	case ConnKindControl:
		if err := link.setControl(conn); err != nil {
			return err
		}
	case ConnKindMedia:
		if err := link.setMedia(int(header.MediaIndex), conn); err != nil {
			return err
		}
	default:
		return ErrBadConnKind
	}

	if link.IsComplete() {
		m.log.Infow("relay link accepted complete, starting handshake",
			"remoteNode", header.NodeID,
			"mediaConnections", m.mediaCount,
		)
		m.startSession(link)
	}
	return nil
}

func (m *Manager) onLinkClosed(link *Link, cause error) {
	m.mu.Lock()
	// Only the link currently registered for the node may trigger a reconnect.
	// Links replaced by a newer epoch are no longer registered and must not be redialed.
	current := m.links[link.RemoteNodeID] == link
	if current {
		delete(m.links, link.RemoteNodeID)
		if link.RemoteAddr != "" {
			m.targets[link.RemoteNodeID] = link.RemoteAddr
		}
	}
	m.mu.Unlock()

	if m.onClosed != nil {
		m.onClosed(link, cause)
	}

	// read the target after the callback: the owner may have released the node with Remove meanwhile
	m.mu.Lock()
	addr, tracked := m.targets[link.RemoteNodeID]
	m.mu.Unlock()

	if m.closed.Load() || !link.outbound || !current || !tracked || addr == "" {
		return
	}
	// Dialer reconnects with bumped epoch.
	m.scheduleReconnect(link.RemoteNodeID, addr, link.Epoch()+1)
}

func (m *Manager) scheduleReconnect(remoteNodeID livekit.NodeID, addr string, epoch uint64) {
	prometheus.RecordRelayReconnect()
	m.wg.Add(1)
	go func() {
		defer m.wg.Done()
		backoff := m.reconnectMin
		nextEpoch := epoch
		for !m.closed.Load() {
			m.log.Infow("relay link reconnect scheduled",
				"remoteNode", remoteNodeID,
				"addr", addr,
				"epoch", nextEpoch,
				"backoff", backoff,
			)
			timer := time.NewTimer(backoff)
			<-timer.C
			if m.closed.Load() {
				return
			}

			ctx, cancel := context.WithTimeout(context.Background(), m.dialTimeout+m.handshakeTimeout)
			link, err := m.dialWithEpoch(ctx, remoteNodeID, addr, nextEpoch)
			cancel()
			if err == nil && link != nil && link.IsReady() {
				m.log.Infow("relay link reconnected",
					"remoteNode", remoteNodeID,
					"epoch", link.Epoch(),
				)
				return
			}
			m.log.Infow("relay link reconnect failed",
				"remoteNode", remoteNodeID,
				"epoch", nextEpoch,
				"error", err,
			)
			nextEpoch++
			backoff *= 2
			if backoff > m.reconnectMax {
				backoff = m.reconnectMax
			}
		}
	}()
}

// Remove closes and drops the Link for remoteNodeID, if any.
func (m *Manager) Remove(remoteNodeID livekit.NodeID) {
	m.mu.Lock()
	link := m.links[remoteNodeID]
	delete(m.links, remoteNodeID)
	delete(m.targets, remoteNodeID)
	m.mu.Unlock()
	if link != nil {
		_ = link.closeAfterFlush(time.Now().Add(closeFlushTimeout))
	}
}

func setTCPNoDelay(conn net.Conn) {
	switch c := conn.(type) {
	case *net.TCPConn:
		_ = c.SetNoDelay(true)
	case *tls.Conn:
		if tc, ok := c.NetConn().(*net.TCPConn); ok {
			_ = tc.SetNoDelay(true)
		}
	}
}
