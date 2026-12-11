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
	"math/big"
	"net"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/livekit/livekit-server/pkg/config"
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

func TestManager_DialAcceptPlainTCP(t *testing.T) {
	smallID := livekit.NodeID("ND_aaa")
	largeID := livekit.NodeID("ND_zzz")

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
	})
	require.NoError(t, err)
	require.NoError(t, acceptor.Start())
	defer acceptor.Stop()

	dialer, err := NewManager(ManagerParams{
		LocalNodeID: smallID,
		Config: config.RelayTCPConfig{
			VideoConnections: 2,
		},
	})
	require.NoError(t, err)
	defer dialer.Stop()

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	link, err := dialer.Dial(ctx, largeID, listenAddr)
	require.NoError(t, err)
	require.True(t, link.IsComplete())
	require.NotNil(t, link.Control())
	require.Equal(t, 3, link.MediaCount())
	for i := 0; i < link.MediaCount(); i++ {
		require.NotNil(t, link.Media(i), "media[%d]", i)
	}

	require.Eventually(t, func() bool {
		peer := acceptor.Get(smallID)
		return peer != nil && peer.IsComplete()
	}, 2*time.Second, 20*time.Millisecond)

	peer := acceptor.Get(smallID)
	require.NotNil(t, peer)
	require.Equal(t, smallID, peer.RemoteNodeID)
	require.Equal(t, 3, peer.MediaCount())

	link2, err := dialer.Dial(ctx, largeID, listenAddr)
	require.NoError(t, err)
	require.Same(t, link, link2)
}

func TestManager_DialReusesCompleteLink(t *testing.T) {
	smallID := livekit.NodeID("ND_111")
	largeID := livekit.NodeID("ND_999")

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
	})
	require.NoError(t, err)
	require.NoError(t, acceptor.Start())
	defer acceptor.Stop()

	dialer, err := NewManager(ManagerParams{
		LocalNodeID: smallID,
		Config: config.RelayTCPConfig{
			VideoConnections: 1,
		},
	})
	require.NoError(t, err)
	defer dialer.Stop()

	ctx := context.Background()
	link1, err := dialer.GetOrDial(ctx, largeID, listenAddr)
	require.NoError(t, err)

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

func TestManager_DialAcceptTLS(t *testing.T) {
	dir := t.TempDir()
	certFile := filepath.Join(dir, "cert.pem")
	keyFile := filepath.Join(dir, "key.pem")
	writeTestCert(t, certFile, keyFile)

	smallID := livekit.NodeID("ND_tls_a")
	largeID := livekit.NodeID("ND_tls_z")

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
	})
	require.NoError(t, err)
	defer dialer.Stop()

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	link, err := dialer.Dial(ctx, largeID, listenAddr)
	require.NoError(t, err)
	require.True(t, link.IsComplete())
	_, ok := link.Control().(*tls.Conn)
	require.True(t, ok)

	require.Eventually(t, func() bool {
		peer := acceptor.Get(smallID)
		return peer != nil && peer.IsComplete()
	}, 2*time.Second, 20*time.Millisecond)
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
