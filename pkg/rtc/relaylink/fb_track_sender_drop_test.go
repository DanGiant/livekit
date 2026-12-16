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
	"sync"
	"testing"

	"github.com/pion/rtp"
	"github.com/stretchr/testify/require"

	"github.com/livekit/livekit-server/pkg/rtc/relaylink/fbs"
	"github.com/livekit/livekit-server/pkg/sfu"
)

// congestionWriter stands in for a Link whose video connections can be congested. Like Link, it refuses only
// non-keyframe video frames, and only while congested. It records the keyframe flag of every frame it accepts.
type congestionWriter struct {
	mu        sync.Mutex
	congested bool
	accepted  []bool
}

func (w *congestionWriter) IsReady() bool { return true }

func (w *congestionWriter) WriteMedia(_ int, _ *fbs.RelayEnvelopeT) error { return nil }

func (w *congestionWriter) WriteMediaPayload(_ int, _ []byte) error { return nil }

func (w *congestionWriter) WriteMediaRTP(index int, _ []byte, keyframe bool) error {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.congested && index != audioMediaIndex && !keyframe {
		return ErrMediaBackpressure
	}
	w.accepted = append(w.accepted, keyframe)
	return nil
}

func (w *congestionWriter) setCongested(congested bool) {
	w.mu.Lock()
	defer w.mu.Unlock()
	w.congested = congested
}

func (w *congestionWriter) snapshot() []bool {
	w.mu.Lock()
	defer w.mu.Unlock()
	out := make([]bool, len(w.accepted))
	copy(out, w.accepted)
	return out
}

func newCongestionSender(t *testing.T, w *congestionWriter, mediaConn int) *FbTrackSender {
	t.Helper()
	s, err := NewFbTrackSender(FbTrackSenderParams{
		Writer:    w,
		ChannelID: 3,
		MediaConn: mediaConn,
		RoomID:    7,
	})
	require.NoError(t, err)
	s.SetBound(true)
	return s
}

func testPacket(seq uint16) *rtp.Packet {
	return &rtp.Packet{
		Header:  rtp.Header{PayloadType: 96, SequenceNumber: seq, SSRC: 1},
		Payload: []byte{1, 2, 3},
	}
}

// After a video packet is dropped, nothing but a keyframe is sent until a keyframe goes through, even when the
// congestion is gone. The peer never decodes across the gap.
func TestFbTrackSender_DropsVideoUntilKeyFrame(t *testing.T) {
	w := &congestionWriter{}
	s := newCongestionSender(t, w, 1)

	require.NoError(t, s.WriteRTP(testPacket(1), &sfu.SampleWriteOptions{KeyFrame: true}))

	w.setCongested(true)
	require.ErrorIs(t, s.WriteRTP(testPacket(2), &sfu.SampleWriteOptions{}), sfu.ErrPacketDroppedAwaitingKeyFrame)

	w.setCongested(false)
	require.ErrorIs(t, s.WriteRTP(testPacket(3), &sfu.SampleWriteOptions{}), sfu.ErrPacketDroppedAwaitingKeyFrame)
	require.Equal(t, []bool{true}, w.snapshot())

	require.NoError(t, s.WriteRTP(testPacket(4), &sfu.SampleWriteOptions{KeyFrame: true}))
	require.NoError(t, s.WriteRTP(testPacket(5), &sfu.SampleWriteOptions{}))
	require.Equal(t, []bool{true, true, false}, w.snapshot())
}

// A keyframe is sent even while congested: it is what the peer needs to resume.
func TestFbTrackSender_KeyFrameSentWhileCongested(t *testing.T) {
	w := &congestionWriter{}
	s := newCongestionSender(t, w, 2)

	w.setCongested(true)
	require.ErrorIs(t, s.WriteRTP(testPacket(1), &sfu.SampleWriteOptions{}), sfu.ErrPacketDroppedAwaitingKeyFrame)
	require.NoError(t, s.WriteRTP(testPacket(2), &sfu.SampleWriteOptions{KeyFrame: true}))
	require.Equal(t, []bool{true}, w.snapshot())

	// the keyframe ended the gap: the next delta frame is sent again, while still congested
	require.ErrorIs(t, s.WriteRTP(testPacket(3), &sfu.SampleWriteOptions{}), sfu.ErrPacketDroppedAwaitingKeyFrame)
}

// Audio is never dropped: a congested writer never refuses audio, and the sender keeps sending.
func TestFbTrackSender_AudioNeverDropped(t *testing.T) {
	w := &congestionWriter{}
	s := newCongestionSender(t, w, audioMediaIndex)

	w.setCongested(true)
	for i := uint16(1); i <= 3; i++ {
		require.NoError(t, s.WriteRTP(testPacket(i), &sfu.SampleWriteOptions{}))
	}
	require.Equal(t, []bool{false, false, false}, w.snapshot())
}
