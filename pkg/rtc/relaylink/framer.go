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
	"sync"
	"time"

	flatbuffers "github.com/google/flatbuffers/go"

	"github.com/livekit/livekit-server/pkg/rtc/relaylink/fbs"
	"github.com/livekit/livekit-server/pkg/telemetry/prometheus"
)

// MaxEnvelopeSize is the maximum FlatBuffer payload size (excluding the 4-byte length prefix).
const MaxEnvelopeSize = 64 * 1024

var (
	ErrEnvelopeTooLarge = errors.New("relaylink: envelope exceeds 64 KiB limit")
	ErrEnvelopeEmpty    = errors.New("relaylink: empty envelope payload")
	ErrNilEnvelope      = errors.New("relaylink: nil envelope")
)

// builderPool reuses FlatBuffer builders for the media path and general EncodeEnvelope calls.
var builderPool = sync.Pool{
	New: func() any {
		return flatbuffers.NewBuilder(1024)
	},
}

func acquireBuilder() *flatbuffers.Builder {
	b := builderPool.Get().(*flatbuffers.Builder)
	b.Reset()
	return b
}

func releaseBuilder(b *flatbuffers.Builder) {
	if b == nil {
		return
	}
	b.Reset()
	builderPool.Put(b)
}

// WriteEnvelope serializes env as a FlatBuffer and writes a little-endian uint32
// length-prefixed frame to w. The length does not include the 4-byte header.
func WriteEnvelope(w io.Writer, env *fbs.RelayEnvelopeT) error {
	payload, err := EncodeEnvelope(env)
	if err != nil {
		return err
	}
	return WriteEnvelopePayload(w, payload)
}

// ReadEnvelope reads one length-prefixed FlatBuffer frame from r and returns the unpacked envelope.
func ReadEnvelope(r io.Reader) (*fbs.RelayEnvelopeT, error) {
	var hdr [4]byte
	if _, err := io.ReadFull(r, hdr[:]); err != nil {
		return nil, err
	}

	n := binary.LittleEndian.Uint32(hdr[:])
	if n == 0 {
		return nil, ErrEnvelopeEmpty
	}
	if n > MaxEnvelopeSize {
		return nil, fmt.Errorf("%w: %d", ErrEnvelopeTooLarge, n)
	}

	buf := make([]byte, n)
	if _, err := io.ReadFull(r, buf); err != nil {
		return nil, err
	}
	return DecodeEnvelope(buf)
}

// EncodeEnvelope packs env into a FlatBuffer payload (no length prefix).
func EncodeEnvelope(env *fbs.RelayEnvelopeT) ([]byte, error) {
	if env == nil {
		return nil, ErrNilEnvelope
	}

	start := time.Now()
	builder := acquireBuilder()
	defer releaseBuilder(builder)

	offset := env.Pack(builder)
	fbs.FinishRelayEnvelopeBuffer(builder, offset)
	payload := builder.FinishedBytes()
	prometheus.RecordRelayFbEncode(time.Since(start))
	if len(payload) == 0 {
		return nil, ErrEnvelopeEmpty
	}
	if len(payload) > MaxEnvelopeSize {
		return nil, fmt.Errorf("%w: %d", ErrEnvelopeTooLarge, len(payload))
	}

	out := make([]byte, len(payload))
	copy(out, payload)
	return out, nil
}

// WriteEnvelopePayload writes a little-endian uint32 length-prefixed FlatBuffer payload to w.
func WriteEnvelopePayload(w io.Writer, payload []byte) error {
	if len(payload) == 0 {
		return ErrEnvelopeEmpty
	}
	if len(payload) > MaxEnvelopeSize {
		return fmt.Errorf("%w: %d", ErrEnvelopeTooLarge, len(payload))
	}
	var hdr [4]byte
	binary.LittleEndian.PutUint32(hdr[:], uint32(len(payload)))
	if _, err := w.Write(hdr[:]); err != nil {
		return err
	}
	_, err := w.Write(payload)
	return err
}

// DecodeEnvelope unpacks a FlatBuffer payload (no length prefix) into RelayEnvelopeT.
func DecodeEnvelope(payload []byte) (*fbs.RelayEnvelopeT, error) {
	if len(payload) == 0 {
		return nil, ErrEnvelopeEmpty
	}
	if len(payload) > MaxEnvelopeSize {
		return nil, fmt.Errorf("%w: %d", ErrEnvelopeTooLarge, len(payload))
	}
	start := time.Now()
	env := fbs.GetRootAsRelayEnvelope(payload, 0).UnPack()
	prometheus.RecordRelayFbDecode(time.Since(start))
	return env, nil
}
