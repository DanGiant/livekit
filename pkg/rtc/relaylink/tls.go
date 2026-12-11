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
	"crypto/tls"
	"crypto/x509"
	"fmt"
	"os"

	"github.com/livekit/livekit-server/pkg/config"
)

// BuildServerTLSConfig returns a TLS 1.3 server config when TLS files are configured.
// Returns nil, nil when TLS is not configured (plain TCP allowed for local/dev).
func BuildServerTLSConfig(cfg config.RelayTCPTLSConfig) (*tls.Config, error) {
	if !cfg.IsConfigured() {
		return nil, nil
	}

	cert, err := tls.LoadX509KeyPair(cfg.CertFile, cfg.KeyFile)
	if err != nil {
		return nil, fmt.Errorf("relaylink: load TLS cert: %w", err)
	}

	tlsConf := &tls.Config{
		MinVersion:   tls.VersionTLS13,
		Certificates: []tls.Certificate{cert},
	}
	return tlsConf, nil
}

// BuildClientTLSConfig returns a TLS 1.3 client config when TLS files are configured.
// Returns nil, nil when TLS is not configured.
func BuildClientTLSConfig(cfg config.RelayTCPTLSConfig) (*tls.Config, error) {
	if !cfg.IsConfigured() {
		return nil, nil
	}

	tlsConf := &tls.Config{
		MinVersion: tls.VersionTLS13,
	}

	if cfg.CAFile != "" {
		pemBytes, err := os.ReadFile(cfg.CAFile)
		if err != nil {
			return nil, fmt.Errorf("relaylink: read CA file: %w", err)
		}
		pool := x509.NewCertPool()
		if !pool.AppendCertsFromPEM(pemBytes) {
			return nil, fmt.Errorf("relaylink: failed to parse CA file %q", cfg.CAFile)
		}
		tlsConf.RootCAs = pool
	}

	// Optional client certificate for mTLS.
	if cfg.CertFile != "" && cfg.KeyFile != "" {
		cert, err := tls.LoadX509KeyPair(cfg.CertFile, cfg.KeyFile)
		if err != nil {
			return nil, fmt.Errorf("relaylink: load client TLS cert: %w", err)
		}
		tlsConf.Certificates = []tls.Certificate{cert}
	}

	return tlsConf, nil
}
