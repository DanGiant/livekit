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
	"io"
	"net"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/livekit/livekit-server/pkg/config"
	"github.com/livekit/livekit-server/pkg/rtc/relaylink/fbs"
)

// permissiveBP is a policy that never drops or disconnects, for tests that only need ordering.
var permissiveBP = backpressure{hardDelay: time.Hour, disconnectDelay: time.Hour, maxBytes: 1 << 30}

func newTestLink(bp backpressure) *Link {
	return newLink("ND_remote", "127.0.0.1:1", MediaConnCount(2), 1, true, bp)
}

// testRTPPayload returns a valid MediaRtp payload. Keyframe is set on the envelope.
func testRTPPayload(t *testing.T, seq uint64, keyframe bool) []byte {
	t.Helper()
	env := EncodeMediaRtp(seq, RoomID("room"), MediaRtpDTO{
		ChannelID: 9,
		Keyframe:  keyframe,
		RTPPacket: []byte{0x80, 111, 0, 7, 0, 0, 3, 0xc0, 0, 0, 0x10, 0x23, 1, 2, 3},
	})
	payload, err := EncodeEnvelope(env)
	require.NoError(t, err)
	return payload
}

// readMediaKeyframeFlags reads n MediaRtp envelopes from conn and returns their keyframe flags.
func readMediaKeyframeFlags(t *testing.T, conn net.Conn, n int) []bool {
	t.Helper()
	out := make([]bool, 0, n)
	for i := 0; i < n; i++ {
		env, err := ReadEnvelope(conn)
		require.NoError(t, err)
		dto, err := DecodeMediaRtp(env)
		require.NoError(t, err)
		out = append(out, dto.Keyframe)
	}
	return out
}

func TestSendQueue_DelayCountsUnwrittenFrames(t *testing.T) {
	q := newSendQueue()
	defer q.close()

	// no writer is running, so the frame stays queued and its delay grows
	require.NoError(t, q.enqueue([]byte{1, 2, 3}, permissiveBP, true))
	time.Sleep(20 * time.Millisecond)
	require.GreaterOrEqual(t, q.Delay(), 20*time.Millisecond)

	// past the hard limit a droppable frame is refused, a non-droppable one is still queued
	bp := permissiveBP
	bp.hardDelay = 10 * time.Millisecond
	require.ErrorIs(t, q.enqueue([]byte{4}, bp, true), ErrMediaBackpressure)
	require.NoError(t, q.enqueue([]byte{5}, bp, false))
}

func TestSendQueue_FramesWrittenInOrder(t *testing.T) {
	a, b := net.Pipe()
	defer b.Close()

	q := newSendQueue()
	defer q.close()
	q.start(a, func(error) {}, nil)

	const n = 300
	got := make(chan []byte, n)
	go func() {
		for i := 0; i < n; i++ {
			var hdr [4]byte
			if _, err := io.ReadFull(b, hdr[:]); err != nil {
				return
			}
			buf := make([]byte, binary.LittleEndian.Uint32(hdr[:]))
			if _, err := io.ReadFull(b, buf); err != nil {
				return
			}
			got <- buf
		}
	}()

	for i := 0; i < n; i++ {
		require.NoError(t, q.enqueue([]byte{byte(i >> 8), byte(i), 0xAB}, permissiveBP, false))
	}
	for i := 0; i < n; i++ {
		select {
		case frame := <-got:
			require.Equal(t, []byte{byte(i >> 8), byte(i), 0xAB}, frame, "frame %d", i)
		case <-time.After(5 * time.Second):
			t.Fatalf("frame %d not received", i)
		}
	}
}

func TestLink_ControlNeverDroppedUnderBackpressure(t *testing.T) {
	bp := backpressure{hardDelay: 5 * time.Millisecond, disconnectDelay: 10 * time.Second, maxBytes: 1 << 30}
	l := newTestLink(bp)
	a, b := net.Pipe()
	defer b.Close()
	require.NoError(t, l.setControl(a))

	// the peer does not read yet: the first frame is stuck, the queue is over the hard limit
	require.NoError(t, l.WriteControl(heartbeatEnv(1)))
	time.Sleep(20 * time.Millisecond)
	require.NoError(t, l.WriteControl(heartbeatEnv(2)))
	require.False(t, l.IsClosed())
	require.Equal(t, uint64(0), l.DroppedFrames())

	for i := uint64(1); i <= 2; i++ {
		env, err := ReadEnvelope(b)
		require.NoError(t, err)
		require.Equal(t, fbs.EnvelopeBodyHeartbeat, env.Body.Type)
		require.Equal(t, i, env.Seq)
	}
	_ = l.Close()
}

func TestLink_ControlDisconnectsPastDisconnectLimit(t *testing.T) {
	bp := backpressure{hardDelay: 5 * time.Millisecond, disconnectDelay: 50 * time.Millisecond, maxBytes: 1 << 30}
	l := newTestLink(bp)
	a, b := net.Pipe()
	defer b.Close()
	require.NoError(t, l.setControl(a))

	require.NoError(t, l.WriteControl(heartbeatEnv(1)))
	time.Sleep(80 * time.Millisecond)
	require.ErrorIs(t, l.WriteControl(heartbeatEnv(2)), ErrLinkClosed)
	require.True(t, l.IsClosed())
	select {
	case <-l.Done():
	default:
		t.Fatal("link done channel not closed")
	}
}

func TestLink_ControlDisconnectsPastByteLimit(t *testing.T) {
	size := len(mustEncode(t, heartbeatEnv(1)))
	bp := backpressure{hardDelay: time.Hour, disconnectDelay: time.Hour, maxBytes: int64(size) * 3 / 2}
	l := newTestLink(bp)
	a, b := net.Pipe()
	defer b.Close()
	require.NoError(t, l.setControl(a))

	// the first frame fits, the second one takes the unwritten queue past the byte limit
	require.NoError(t, l.WriteControl(heartbeatEnv(1)))
	require.ErrorIs(t, l.WriteControl(heartbeatEnv(2)), ErrLinkClosed)
	require.True(t, l.IsClosed())
}

func TestLink_VideoDroppedUntilKeyFrame(t *testing.T) {
	bp := backpressure{hardDelay: 5 * time.Millisecond, disconnectDelay: 10 * time.Second, maxBytes: 1 << 30}
	l := newTestLink(bp)
	a, b := net.Pipe()
	defer b.Close()
	require.NoError(t, l.setMedia(1, a))

	// video connection 1 is stuck: the first delta frame is in flight, the second one is refused
	require.NoError(t, l.WriteMediaRTP(1, testRTPPayload(t, 1, false), false))
	time.Sleep(20 * time.Millisecond)
	require.ErrorIs(t, l.WriteMediaRTP(1, testRTPPayload(t, 2, false), false), ErrMediaBackpressure)
	require.Equal(t, uint64(1), l.DroppedFrames())

	// a keyframe is never refused
	require.NoError(t, l.WriteMediaRTP(1, testRTPPayload(t, 3, true), true))
	require.False(t, l.IsClosed())

	require.Equal(t, []bool{false, true}, readMediaKeyframeFlags(t, b, 2))
}

func TestLink_AudioNeverDroppedUnderBackpressure(t *testing.T) {
	bp := backpressure{hardDelay: 5 * time.Millisecond, disconnectDelay: 10 * time.Second, maxBytes: 1 << 30}
	l := newTestLink(bp)
	a, b := net.Pipe()
	defer b.Close()
	require.NoError(t, l.setMedia(audioMediaIndex, a))

	require.NoError(t, l.WriteMediaRTP(audioMediaIndex, testRTPPayload(t, 1, false), false))
	time.Sleep(20 * time.Millisecond)
	require.NoError(t, l.WriteMediaRTP(audioMediaIndex, testRTPPayload(t, 2, false), false))
	require.Equal(t, uint64(0), l.DroppedFrames())
	require.False(t, l.IsClosed())

	require.Equal(t, []bool{false, false}, readMediaKeyframeFlags(t, b, 2))
}

// A write that fails closes the link, so the session ends and the link is re-established.
func TestLink_WriteFailureClosesLink(t *testing.T) {
	l := newTestLink(permissiveBP)
	a, b := net.Pipe()
	require.NoError(t, l.setControl(a))

	require.NoError(t, b.Close())
	require.NoError(t, l.WriteControl(heartbeatEnv(1)))
	require.Eventually(t, l.IsClosed, 2*time.Second, 10*time.Millisecond)
}

func TestBackpressureFromConfig(t *testing.T) {
	def := backpressureFromConfig(config.RelayTCPBackpressureConfig{})
	require.Equal(t, 300*time.Millisecond, def.hardDelay)
	require.Equal(t, time.Second, def.disconnectDelay)
	require.Equal(t, int64(8<<20), def.maxBytes)

	bp := backpressureFromConfig(config.RelayTCPBackpressureConfig{
		HardDelayMs:       50,
		DisconnectDelayMs: 200,
		MaxQueueBytes:     1024,
	})
	require.Equal(t, 50*time.Millisecond, bp.hardDelay)
	require.Equal(t, 200*time.Millisecond, bp.disconnectDelay)
	require.Equal(t, int64(1024), bp.maxBytes)
}

func heartbeatEnv(seq uint64) *fbs.RelayEnvelopeT {
	return &fbs.RelayEnvelopeT{
		Seq: seq,
		Body: &fbs.EnvelopeBodyT{
			Type:  fbs.EnvelopeBodyHeartbeat,
			Value: &fbs.HeartbeatT{SentAtUs: seq},
		},
	}
}

func mustEncode(t *testing.T, env *fbs.RelayEnvelopeT) []byte {
	t.Helper()
	payload, err := EncodeEnvelope(env)
	require.NoError(t, err)
	return payload
}

// A graceful close writes the control frames queued before it, so the peer still sees them.
func TestLink_CloseAfterFlushDeliversQueuedControl(t *testing.T) {
	l := newTestLink(permissiveBP)
	a, b := net.Pipe()
	defer b.Close()
	require.NoError(t, l.setControl(a))

	for i := uint64(1); i <= 3; i++ {
		require.NoError(t, l.WriteControl(heartbeatEnv(i)))
	}

	received := make(chan uint64, 3)
	go func() {
		// the peer reads late: the close must wait for the queue
		time.Sleep(30 * time.Millisecond)
		for i := 0; i < 3; i++ {
			env, err := ReadEnvelope(b)
			if err != nil {
				return
			}
			received <- env.Seq
		}
	}()

	require.NoError(t, l.closeAfterFlush(time.Now().Add(5*time.Second)))
	require.True(t, l.IsClosed())
	for i := uint64(1); i <= 3; i++ {
		select {
		case seq := <-received:
			require.Equal(t, i, seq)
		case <-time.After(5 * time.Second):
			t.Fatalf("frame %d not delivered before close", i)
		}
	}
}

// A peer that never reads does not hold the close past its deadline.
func TestLink_CloseAfterFlushBoundedByDeadline(t *testing.T) {
	l := newTestLink(permissiveBP)
	a, b := net.Pipe()
	defer b.Close()
	require.NoError(t, l.setControl(a))

	require.NoError(t, l.WriteControl(heartbeatEnv(1)))
	start := time.Now()
	require.NoError(t, l.closeAfterFlush(start.Add(50*time.Millisecond)))
	require.True(t, l.IsClosed())
	require.Less(t, time.Since(start), 2*time.Second)
}
