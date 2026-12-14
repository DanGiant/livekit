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
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"io"
	"math/big"
	"net"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/livekit/livekit-server/pkg/config"
	"github.com/livekit/livekit-server/pkg/rtc/relaylink/fbs"
	"github.com/livekit/protocol/livekit"
)

func TestShouldDial(t *testing.T) {
	require.True(t, ShouldDial("ND_a", "ND_b"))
	require.False(t, ShouldDial("ND_b", "ND_a"))
	require.False(t, ShouldDial("ND_a", "ND_a"))
}

func TestMediaConnCount(t *testing.T) {
	require.Equal(t, 3, MediaConnCount(2))
	require.Equal(t, 4, MediaConnCount(3))
	require.Equal(t, 3, MediaConnCount(0))
}

func testKeys() map[string]string {
	return map[string]string{"APItest": "secret-test-value-123456"}
}

func TestManager_DialAcceptHandshake(t *testing.T) {
	smallID := livekit.NodeID("ND_aaa")
	largeID := livekit.NodeID("ND_zzz")
	keys := testKeys()

	ln, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	listenAddr := ln.Addr().String()
	require.NoError(t, ln.Close())

	acceptor, err := NewManager(ManagerParams{
		LocalNodeID: largeID,
		Config: config.RelayTCPConfig{
			Listen:           listenAddr,
			VideoConnections: 2,
		},
		Keys: keys,
	})
	require.NoError(t, err)
	require.NoError(t, acceptor.Start())
	defer acceptor.Stop()

	dialer, err := NewManager(ManagerParams{
		LocalNodeID: smallID,
		Config: config.RelayTCPConfig{
			VideoConnections: 2,
		},
		Keys: keys,
	})
	require.NoError(t, err)
	defer dialer.Stop()

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	link, err := dialer.Dial(ctx, largeID, listenAddr)
	require.NoError(t, err)
	require.True(t, link.IsReady())
	require.Equal(t, uint64(1), link.Epoch())
	require.Equal(t, 3, link.MediaCount())

	require.Eventually(t, func() bool {
		peer := acceptor.Get(smallID)
		return peer != nil && peer.IsReady()
	}, 2*time.Second, 20*time.Millisecond)

	peer := acceptor.Get(smallID)
	require.Equal(t, smallID, peer.RemoteNodeID)
	require.Equal(t, uint64(1), peer.Epoch())

	link2, err := dialer.Dial(ctx, largeID, listenAddr)
	require.NoError(t, err)
	require.Same(t, link, link2)
}

func TestManager_DialReusesReadyLink(t *testing.T) {
	smallID := livekit.NodeID("ND_111")
	largeID := livekit.NodeID("ND_999")
	keys := testKeys()

	ln, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	listenAddr := ln.Addr().String()
	require.NoError(t, ln.Close())

	acceptor, err := NewManager(ManagerParams{
		LocalNodeID: largeID,
		Config: config.RelayTCPConfig{
			Listen:           listenAddr,
			VideoConnections: 1,
		},
		Keys: keys,
	})
	require.NoError(t, err)
	require.NoError(t, acceptor.Start())
	defer acceptor.Stop()

	dialer, err := NewManager(ManagerParams{
		LocalNodeID: smallID,
		Config: config.RelayTCPConfig{
			VideoConnections: 1,
		},
		Keys: keys,
	})
	require.NoError(t, err)
	defer dialer.Stop()

	ctx := context.Background()
	link1, err := dialer.GetOrDial(ctx, largeID, listenAddr)
	require.NoError(t, err)
	require.True(t, link1.IsReady())

	link2, err := dialer.GetOrDial(ctx, largeID, listenAddr)
	require.NoError(t, err)
	require.Same(t, link1, link2)
}

func TestManager_LargerNodeCannotDial(t *testing.T) {
	mgr, err := NewManager(ManagerParams{
		LocalNodeID: "ND_zzz",
		Config:      config.RelayTCPConfig{VideoConnections: 1},
	})
	require.NoError(t, err)
	_, err = mgr.Dial(context.Background(), "ND_aaa", "127.0.0.1:1")
	require.ErrorIs(t, err, ErrShouldNotDial)
}

func TestManager_EnsureLink_DialAndReuse(t *testing.T) {
	smallID := livekit.NodeID("ND_ens_a")
	largeID := livekit.NodeID("ND_ens_z")
	keys := testKeys()

	ln, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	listenAddr := ln.Addr().String()
	require.NoError(t, ln.Close())

	acceptor, err := NewManager(ManagerParams{
		LocalNodeID: largeID,
		Config: config.RelayTCPConfig{
			Listen:           listenAddr,
			VideoConnections: 1,
		},
		Keys: keys,
	})
	require.NoError(t, err)
	require.NoError(t, acceptor.Start())
	defer acceptor.Stop()

	dialer, err := NewManager(ManagerParams{
		LocalNodeID: smallID,
		Config:      config.RelayTCPConfig{VideoConnections: 1},
		Keys:        keys,
	})
	require.NoError(t, err)
	defer dialer.Stop()

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	// Larger node waits for inbound; returns nil until peer dials.
	pending, err := acceptor.EnsureLink(ctx, smallID, "127.0.0.1:1")
	require.NoError(t, err)
	require.Nil(t, pending)

	link, err := dialer.EnsureLink(ctx, largeID, listenAddr)
	require.NoError(t, err)
	require.True(t, link.IsReady())

	link2, err := dialer.EnsureLink(ctx, largeID, listenAddr)
	require.NoError(t, err)
	require.Same(t, link, link2)

	require.Eventually(t, func() bool {
		peer := acceptor.Get(smallID)
		return peer != nil && peer.IsReady()
	}, 2*time.Second, 20*time.Millisecond)

	ready, err := acceptor.EnsureLink(ctx, smallID, listenAddr)
	require.NoError(t, err)
	require.True(t, ready.IsReady())
}

func TestManager_RejectsBadAuthToken(t *testing.T) {
	smallID := livekit.NodeID("ND_auth_a")
	largeID := livekit.NodeID("ND_auth_z")

	ln, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	listenAddr := ln.Addr().String()
	require.NoError(t, ln.Close())

	acceptor, err := NewManager(ManagerParams{
		LocalNodeID: largeID,
		Config: config.RelayTCPConfig{
			Listen:           listenAddr,
			VideoConnections: 1,
		},
		Keys: map[string]string{"APItest": "acceptor-secret"},
	})
	require.NoError(t, err)
	require.NoError(t, acceptor.Start())
	defer acceptor.Stop()

	dialer, err := NewManager(ManagerParams{
		LocalNodeID: smallID,
		Config: config.RelayTCPConfig{
			VideoConnections: 1,
		},
		Keys: map[string]string{"APItest": "dialer-secret"},
	})
	require.NoError(t, err)
	defer dialer.Stop()

	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	_, err = dialer.Dial(ctx, largeID, listenAddr)
	require.Error(t, err)
}

func TestManager_DialAcceptTLS(t *testing.T) {
	dir := t.TempDir()
	certFile := filepath.Join(dir, "cert.pem")
	keyFile := filepath.Join(dir, "key.pem")
	writeTestCert(t, certFile, keyFile)

	smallID := livekit.NodeID("ND_tls_a")
	largeID := livekit.NodeID("ND_tls_z")
	keys := testKeys()

	ln, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	listenAddr := ln.Addr().String()
	require.NoError(t, ln.Close())

	tlsConf := config.RelayTCPTLSConfig{
		CertFile: certFile,
		KeyFile:  keyFile,
		CAFile:   certFile,
	}

	acceptor, err := NewManager(ManagerParams{
		LocalNodeID: largeID,
		Config: config.RelayTCPConfig{
			Listen:           listenAddr,
			VideoConnections: 1,
			TLS:              tlsConf,
		},
		Keys: keys,
	})
	require.NoError(t, err)
	require.NoError(t, acceptor.Start())
	defer acceptor.Stop()

	dialer, err := NewManager(ManagerParams{
		LocalNodeID: smallID,
		Config: config.RelayTCPConfig{
			VideoConnections: 1,
			TLS:              tlsConf,
		},
		Keys: keys,
	})
	require.NoError(t, err)
	defer dialer.Stop()

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	link, err := dialer.Dial(ctx, largeID, listenAddr)
	require.NoError(t, err)
	require.True(t, link.IsReady())
	_, ok := link.Control().(*tls.Conn)
	require.True(t, ok)

	require.Eventually(t, func() bool {
		peer := acceptor.Get(smallID)
		return peer != nil && peer.IsReady()
	}, 2*time.Second, 20*time.Millisecond)
}

func TestFakePeer_HandshakeAndHeartbeatTimeout(t *testing.T) {
	smallID := livekit.NodeID("ND_fake_a")
	largeID := livekit.NodeID("ND_fake_z")
	keys := testKeys()
	mediaCount := MediaConnCount(1)

	ln, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	defer ln.Close()
	listenAddr := ln.Addr().String()

	var accepted []net.Conn
	var acceptMu sync.Mutex
	go func() {
		for {
			c, err := ln.Accept()
			if err != nil {
				return
			}
			acceptMu.Lock()
			accepted = append(accepted, c)
			n := len(accepted)
			acceptMu.Unlock()
			go handleFakePeerConn(t, c, largeID, keys, n == 1)
		}
	}()

	dialer, err := NewManager(ManagerParams{
		LocalNodeID: smallID,
		Config: config.RelayTCPConfig{
			VideoConnections: 1,
		},
		Keys:              keys,
		HeartbeatInterval: 50 * time.Millisecond,
		HeartbeatTimeout:  200 * time.Millisecond,
		HandshakeTimeout:  2 * time.Second,
	})
	require.NoError(t, err)
	defer dialer.Stop()

	closedCh := make(chan error, 1)
	dialer.onClosed = func(link *Link, cause error) {
		select {
		case closedCh <- cause:
		default:
		}
	}

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	link, err := dialer.Dial(ctx, largeID, listenAddr)
	require.NoError(t, err)
	require.True(t, link.IsReady())

	// Fake peer stops sending after LinkHelloAck → dialer should hit heartbeat timeout.
	select {
	case cause := <-closedCh:
		require.ErrorIs(t, cause, ErrHeartbeatTimeout)
	case <-time.After(3 * time.Second):
		t.Fatal("expected heartbeat timeout")
	}

	_ = mediaCount
	acceptMu.Lock()
	for _, c := range accepted {
		_ = c.Close()
	}
	acceptMu.Unlock()
}

func handleFakePeerConn(t *testing.T, c net.Conn, localNode livekit.NodeID, keys map[string]string, isControl bool) {
	t.Helper()
	header, err := ReadConnHeader(c)
	if err != nil {
		_ = c.Close()
		return
	}
	if header.Kind == ConnKindControl || isControl && header.Kind == ConnKindControl {
		// control path
	}
	if header.Kind != ConnKindControl {
		// keep media sockets open but idle
		io.Copy(io.Discard, c)
		return
	}

	env, err := ReadEnvelope(c)
	if err != nil {
		_ = c.Close()
		return
	}
	require.Equal(t, fbs.EnvelopeBodyLinkHello, env.Body.Type)
	hello := env.Body.Value.(*fbs.LinkHelloT)
	require.NoError(t, VerifyRelayAuthToken(hello.AuthToken, keys, livekit.NodeID(hello.NodeId)))

	ack := &fbs.RelayEnvelopeT{
		Seq: env.Seq,
		Body: &fbs.EnvelopeBodyT{
			Type: fbs.EnvelopeBodyLinkHelloAck,
			Value: &fbs.LinkHelloAckT{
				NodeId: string(localNode),
				Epoch:  hello.Epoch,
			},
		},
	}
	require.NoError(t, WriteEnvelope(c, ack))
	// Intentionally do not send Heartbeats; leave connection open so dialer times out.
	time.Sleep(2 * time.Second)
	_ = c.Close()
}

func TestManager_ReconnectWithEpochBump(t *testing.T) {
	smallID := livekit.NodeID("ND_rc_a")
	largeID := livekit.NodeID("ND_rc_z")
	keys := testKeys()

	ln, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	listenAddr := ln.Addr().String()
	require.NoError(t, ln.Close())

	acceptor, err := NewManager(ManagerParams{
		LocalNodeID: largeID,
		Config: config.RelayTCPConfig{
			Listen:           listenAddr,
			VideoConnections: 1,
		},
		Keys:              keys,
		HeartbeatInterval: 50 * time.Millisecond,
		HeartbeatTimeout:  time.Second,
		ReconnectMin:      50 * time.Millisecond,
		ReconnectMax:      200 * time.Millisecond,
	})
	require.NoError(t, err)
	require.NoError(t, acceptor.Start())
	defer acceptor.Stop()

	var reReady sync.WaitGroup
	reReady.Add(1)
	firstEpoch := uint64(0)
	sawBump := false

	dialer, err := NewManager(ManagerParams{
		LocalNodeID: smallID,
		Config: config.RelayTCPConfig{
			VideoConnections: 1,
		},
		Keys:              keys,
		HeartbeatInterval: 50 * time.Millisecond,
		HeartbeatTimeout:  time.Second,
		ReconnectMin:      50 * time.Millisecond,
		ReconnectMax:      200 * time.Millisecond,
		OnReady: func(link *Link) {
			if firstEpoch == 0 {
				firstEpoch = link.Epoch()
				return
			}
			if link.Epoch() > firstEpoch {
				sawBump = true
				reReady.Done()
			}
		},
	})
	require.NoError(t, err)
	defer dialer.Stop()

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	link, err := dialer.Dial(ctx, largeID, listenAddr)
	require.NoError(t, err)
	require.Equal(t, uint64(1), link.Epoch())

	// Force disconnect; dialer should reconnect with a higher epoch.
	_ = link.Close()

	done := make(chan struct{})
	go func() {
		reReady.Wait()
		close(done)
	}()

	select {
	case <-done:
		require.True(t, sawBump)
	case <-time.After(5 * time.Second):
		t.Fatal("expected reconnect with epoch bump")
	}
}

// Remove releases the link for good: the dialer must not redial it when the link closes.
func TestManager_RemoveStopsReconnect(t *testing.T) {
	smallID := livekit.NodeID("ND_rm_a")
	largeID := livekit.NodeID("ND_rm_z")
	keys := testKeys()

	ln, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	listenAddr := ln.Addr().String()
	require.NoError(t, ln.Close())

	acceptor, err := NewManager(ManagerParams{
		LocalNodeID: largeID,
		Config: config.RelayTCPConfig{
			Listen:           listenAddr,
			VideoConnections: 1,
		},
		Keys: keys,
	})
	require.NoError(t, err)
	require.NoError(t, acceptor.Start())
	defer acceptor.Stop()

	var removed atomic.Bool
	var readyAfterRemove atomic.Int32
	dialer, err := NewManager(ManagerParams{
		LocalNodeID: smallID,
		Config: config.RelayTCPConfig{
			VideoConnections: 1,
		},
		Keys:              keys,
		HeartbeatInterval: 50 * time.Millisecond,
		HeartbeatTimeout:  time.Second,
		ReconnectMin:      20 * time.Millisecond,
		ReconnectMax:      50 * time.Millisecond,
		OnReady: func(_ *Link) {
			if removed.Load() {
				readyAfterRemove.Add(1)
			}
		},
	})
	require.NoError(t, err)
	defer dialer.Stop()

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	_, err = dialer.Dial(ctx, largeID, listenAddr)
	require.NoError(t, err)

	removed.Store(true)
	dialer.Remove(largeID)

	// long enough for several reconnect attempts with the backoff above
	time.Sleep(500 * time.Millisecond)
	require.Nil(t, dialer.Get(largeID))
	require.Zero(t, readyAfterRemove.Load())
}

func TestConnHeader_RoundTrip(t *testing.T) {
	c1, c2 := net.Pipe()
	defer c1.Close()
	defer c2.Close()

	go func() {
		_ = WriteConnHeader(c1, ConnHeader{
			Kind:       ConnKindMedia,
			MediaIndex: 2,
			NodeID:     "ND_pipe",
		})
	}()

	h, err := ReadConnHeader(c2)
	require.NoError(t, err)
	require.Equal(t, ConnKindMedia, h.Kind)
	require.Equal(t, uint8(2), h.MediaIndex)
	require.Equal(t, livekit.NodeID("ND_pipe"), h.NodeID)
}

func TestIssueVerifyRelayAuthToken(t *testing.T) {
	keys := testKeys()
	token, err := IssueRelayAuthToken("APItest", keys["APItest"], "ND_x")
	require.NoError(t, err)
	require.NotEmpty(t, token)
	require.NoError(t, VerifyRelayAuthToken(token, keys, "ND_x"))
	require.Error(t, VerifyRelayAuthToken(token, keys, "ND_y"))
	require.Error(t, VerifyRelayAuthToken("", keys, "ND_x"))
	require.NoError(t, VerifyRelayAuthToken("", nil, "ND_x"))
}

func writeTestCert(t *testing.T, certFile, keyFile string) {
	t.Helper()

	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	require.NoError(t, err)

	tmpl := &x509.Certificate{
		SerialNumber: big.NewInt(1),
		Subject:      pkix.Name{CommonName: "relaylink-test"},
		NotBefore:    time.Now().Add(-time.Hour),
		NotAfter:     time.Now().Add(24 * time.Hour),
		KeyUsage:     x509.KeyUsageDigitalSignature | x509.KeyUsageKeyEncipherment,
		ExtKeyUsage:  []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth, x509.ExtKeyUsageClientAuth},
		IPAddresses:  []net.IP{net.ParseIP("127.0.0.1")},
		DNSNames:     []string{"localhost"},
	}

	der, err := x509.CreateCertificate(rand.Reader, tmpl, tmpl, &key.PublicKey, key)
	require.NoError(t, err)

	certOut, err := os.Create(certFile)
	require.NoError(t, err)
	require.NoError(t, pem.Encode(certOut, &pem.Block{Type: "CERTIFICATE", Bytes: der}))
	require.NoError(t, certOut.Close())

	keyBytes, err := x509.MarshalECPrivateKey(key)
	require.NoError(t, err)
	keyOut, err := os.Create(keyFile)
	require.NoError(t, err)
	require.NoError(t, pem.Encode(keyOut, &pem.Block{Type: "EC PRIVATE KEY", Bytes: keyBytes}))
	require.NoError(t, keyOut.Close())
}
