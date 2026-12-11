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
	"encoding/binary"
	"errors"
	"fmt"
	"io"

	"github.com/livekit/protocol/livekit"
)

// Connection demux preamble (not an application FlatBuffer frame).
// Allows the acceptor to attach each TCP socket to the correct Link
// before LinkHello (step 7) runs on the control connection.
const (
	connMagic     uint32 = 0x4C4B524C // "LKRL"
	maxNodeIDLen         = 256
	connHeaderMin        = 8 // magic + kind + mediaIndex + nodeIDLen
)

// ConnKind identifies the role of a TCP connection within a Link.
type ConnKind uint8

const (
	ConnKindControl ConnKind = 0
	ConnKindMedia   ConnKind = 1
)

var (
	ErrBadConnMagic   = errors.New("relaylink: bad connection magic")
	ErrBadConnKind    = errors.New("relaylink: bad connection kind")
	ErrBadNodeIDLen   = errors.New("relaylink: invalid node id length")
	ErrEmptyNodeID    = errors.New("relaylink: empty node id")
)

// ConnHeader is written immediately after the TCP/TLS handshake on every link socket.
type ConnHeader struct {
	Kind       ConnKind
	MediaIndex uint8 // meaningful when Kind == ConnKindMedia (0=audio, 1..=video)
	NodeID     livekit.NodeID
}

func WriteConnHeader(w io.Writer, h ConnHeader) error {
	if h.NodeID == "" {
		return ErrEmptyNodeID
	}
	if len(h.NodeID) > maxNodeIDLen {
		return ErrBadNodeIDLen
	}
	switch h.Kind {
	case ConnKindControl, ConnKindMedia:
	default:
		return ErrBadConnKind
	}

	var hdr [connHeaderMin]byte
	binary.LittleEndian.PutUint32(hdr[0:4], connMagic)
	hdr[4] = byte(h.Kind)
	hdr[5] = h.MediaIndex
	binary.LittleEndian.PutUint16(hdr[6:8], uint16(len(h.NodeID)))
	if _, err := w.Write(hdr[:]); err != nil {
		return err
	}
	_, err := w.Write([]byte(h.NodeID))
	return err
}

func ReadConnHeader(r io.Reader) (ConnHeader, error) {
	var hdr [connHeaderMin]byte
	if _, err := io.ReadFull(r, hdr[:]); err != nil {
		return ConnHeader{}, err
	}

	magic := binary.LittleEndian.Uint32(hdr[0:4])
	if magic != connMagic {
		return ConnHeader{}, fmt.Errorf("%w: 0x%08x", ErrBadConnMagic, magic)
	}

	kind := ConnKind(hdr[4])
	switch kind {
	case ConnKindControl, ConnKindMedia:
	default:
		return ConnHeader{}, fmt.Errorf("%w: %d", ErrBadConnKind, kind)
	}

	nodeIDLen := binary.LittleEndian.Uint16(hdr[6:8])
	if nodeIDLen == 0 || nodeIDLen > maxNodeIDLen {
		return ConnHeader{}, fmt.Errorf("%w: %d", ErrBadNodeIDLen, nodeIDLen)
	}

	nodeIDBuf := make([]byte, nodeIDLen)
	if _, err := io.ReadFull(r, nodeIDBuf); err != nil {
		return ConnHeader{}, err
	}

	return ConnHeader{
		Kind:       kind,
		MediaIndex: hdr[5],
		NodeID:     livekit.NodeID(nodeIDBuf),
	}, nil
}
