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
)

const dialTimeout = 10 * time.Second

// Manager owns the nodeID → *Link table, TLS listener, and outbound dials.
// Lexicographically smaller nodeID dials; the peer only accepts.
type Manager struct {
	localNodeID livekit.NodeID
	conf        config.RelayTCPConfig
	mediaCount  int
	log         logger.Logger

	serverTLS *tls.Config
	clientTLS *tls.Config

	mu     sync.Mutex
	links  map[livekit.NodeID]*Link
	dialing map[livekit.NodeID]struct{}

	ln     net.Listener
	closed atomic.Bool
	wg     sync.WaitGroup
}

type ManagerParams struct {
	LocalNodeID livekit.NodeID
	Config      config.RelayTCPConfig
	Logger      logger.Logger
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

	return &Manager{
		localNodeID: params.LocalNodeID,
		conf:        params.Config,
		mediaCount:  MediaConnCount(params.Config.VideoConnections),
		log:         log.WithValues("localNode", params.LocalNodeID),
		serverTLS:   serverTLS,
		clientTLS:   clientTLS,
		links:       make(map[livekit.NodeID]*Link),
		dialing:     make(map[livekit.NodeID]struct{}),
	}, nil
}

// ShouldDial reports whether localNodeID should initiate dials to remoteNodeID.
func ShouldDial(localNodeID, remoteNodeID livekit.NodeID) bool {
	return string(localNodeID) < string(remoteNodeID)
}

func (m *Manager) MediaCount() int {
	return m.mediaCount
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
	for _, link := range links {
		_ = link.Close()
	}
	m.wg.Wait()
}

// Get returns an existing Link for remoteNodeID, or nil.
func (m *Manager) Get(remoteNodeID livekit.NodeID) *Link {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.links[remoteNodeID]
}

// GetOrDial returns an existing complete Link, or dials a new one when this node should dial.
func (m *Manager) GetOrDial(ctx context.Context, remoteNodeID livekit.NodeID, addr string) (*Link, error) {
	if link := m.Get(remoteNodeID); link != nil && link.IsComplete() && !link.IsClosed() {
		return link, nil
	}
	return m.Dial(ctx, remoteNodeID, addr)
}

// Dial opens 1 control + mediaCount media connections to addr.
// Only the lexicographically smaller nodeID may dial.
func (m *Manager) Dial(ctx context.Context, remoteNodeID livekit.NodeID, addr string) (*Link, error) {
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
	if link := m.links[remoteNodeID]; link != nil && link.IsComplete() && !link.IsClosed() {
		m.mu.Unlock()
		return link, nil
	}
	if _, busy := m.dialing[remoteNodeID]; busy {
		m.mu.Unlock()
		return nil, errors.New("relaylink: dial already in progress")
	}
	m.dialing[remoteNodeID] = struct{}{}
	m.mu.Unlock()

	defer func() {
		m.mu.Lock()
		delete(m.dialing, remoteNodeID)
		m.mu.Unlock()
	}()

	link := newLink(remoteNodeID, addr, m.mediaCount)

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
	if existing := m.links[remoteNodeID]; existing != nil && !existing.IsClosed() {
		m.mu.Unlock()
		_ = link.Close()
		return existing, nil
	}
	m.links[remoteNodeID] = link
	m.mu.Unlock()

	m.log.Infow("relay link dialed",
		"remoteNode", remoteNodeID,
		"addr", addr,
		"mediaConnections", m.mediaCount,
	)
	return link, nil
}

func (m *Manager) dialOne(ctx context.Context, addr string, header ConnHeader) (net.Conn, error) {
	dialer := &net.Dialer{Timeout: dialTimeout}
	var conn net.Conn
	var err error

	if deadline, ok := ctx.Deadline(); ok {
		dialer.Deadline = deadline
	}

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

	_ = conn.SetReadDeadline(time.Now().Add(dialTimeout))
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
	if link == nil || link.IsClosed() {
		link = newLink(header.NodeID, conn.RemoteAddr().String(), m.mediaCount)
		m.links[header.NodeID] = link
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
		m.log.Infow("relay link accepted complete",
			"remoteNode", header.NodeID,
			"mediaConnections", m.mediaCount,
		)
	}
	return nil
}

// Remove closes and drops the Link for remoteNodeID, if any.
func (m *Manager) Remove(remoteNodeID livekit.NodeID) {
	m.mu.Lock()
	link := m.links[remoteNodeID]
	delete(m.links, remoteNodeID)
	m.mu.Unlock()
	if link != nil {
		_ = link.Close()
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
