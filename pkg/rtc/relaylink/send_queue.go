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
	"net"
	"sync"
	"time"

	"github.com/livekit/livekit-server/pkg/config"
)

var (
	// ErrMediaBackpressure is returned for a video frame that was refused because its connection is congested.
	// The frame is not sent; the caller must not send the following frames until a keyframe.
	ErrMediaBackpressure = errors.New("relaylink: media connection congested, frame dropped")

	// errBackpressureDisconnect is returned when a connection's queue is past the disconnect limit. The link is
	// closed and reconnected.
	errBackpressureDisconnect = errors.New("relaylink: send queue past disconnect limit")
)

// backpressure is the policy of a send queue, from the config.
type backpressure struct {
	// hardDelay is the queueing delay from which video frames that are not keyframes are dropped
	hardDelay time.Duration
	// disconnectDelay is the queueing delay from which the link is closed
	disconnectDelay time.Duration
	// maxBytes is the queued size from which the link is closed
	maxBytes int64
}

// backpressureFromConfig returns the policy of the config, with the defaults for unset values.
func backpressureFromConfig(c config.RelayTCPBackpressureConfig) backpressure {
	bp := backpressure{
		hardDelay:       300 * time.Millisecond,
		disconnectDelay: time.Second,
		maxBytes:        8 << 20,
	}
	if c.HardDelayMs > 0 {
		bp.hardDelay = time.Duration(c.HardDelayMs) * time.Millisecond
	}
	if c.DisconnectDelayMs > 0 {
		bp.disconnectDelay = time.Duration(c.DisconnectDelayMs) * time.Millisecond
	}
	if c.MaxQueueBytes > 0 {
		bp.maxBytes = c.MaxQueueBytes
	}
	return bp
}

// closeFlushTimeout bounds how long a link waits for its queued control frames before it is closed.
const closeFlushTimeout = time.Second

// maxWriteBatch bounds how many frames one writev call sends.
const maxWriteBatch = 64

var framePool = sync.Pool{
	New: func() any {
		b := make([]byte, 0, 2048)
		return &b
	},
}

// queuedFrame is one length-prefixed frame that is not yet written. The buffer returns to framePool once written.
type queuedFrame struct {
	buf        *[]byte
	enqueuedAt time.Time
}

// sendQueue is the outbound queue of one TCP connection of a Link. Frames are queued without blocking and written
// in order by one goroutine. A frame counts as queued until it is written, so the queueing delay includes the
// frame in flight on a stalled socket.
type sendQueue struct {
	mu     sync.Mutex
	frames []queuedFrame
	bytes  int64
	closed bool

	// wake signals the writer that frames were queued; done is closed when the queue is closed
	wake chan struct{}
	done chan struct{}
	// onStats reports the queue depth after a write drained frames; nil is fine
	onStats func(delay time.Duration, bytes int64)
}

func newSendQueue() *sendQueue {
	return &sendQueue{
		wake: make(chan struct{}, 1),
		done: make(chan struct{}),
	}
}

// start runs the writer for conn. onErr is called once if a write fails. onStats may be nil.
func (q *sendQueue) start(conn net.Conn, onErr func(error), onStats func(delay time.Duration, bytes int64)) {
	q.onStats = onStats
	go q.run(conn, onErr)
}

// enqueue queues payload as one frame under the backpressure policy. A droppable frame is refused with
// ErrMediaBackpressure when the queueing delay is at or past the hard limit. Any frame is refused with
// errBackpressureDisconnect when the queue is past the disconnect limits.
// The payload is copied, so the caller may reuse it.
func (q *sendQueue) enqueue(payload []byte, bp backpressure, droppable bool) error {
	if len(payload) == 0 {
		return ErrEnvelopeEmpty
	}
	if len(payload) > MaxEnvelopeSize {
		return ErrEnvelopeTooLarge
	}

	q.mu.Lock()
	if q.closed {
		q.mu.Unlock()
		return ErrLinkClosed
	}
	now := time.Now()
	delay := q.delayLocked(now)
	if delay >= bp.disconnectDelay || q.bytes+int64(len(payload)) > bp.maxBytes {
		q.mu.Unlock()
		return errBackpressureDisconnect
	}
	if droppable && delay >= bp.hardDelay {
		q.mu.Unlock()
		return ErrMediaBackpressure
	}

	var hdr [4]byte
	binary.LittleEndian.PutUint32(hdr[:], uint32(len(payload)))
	bufPtr := framePool.Get().(*[]byte)
	buf := append((*bufPtr)[:0], hdr[:]...)
	buf = append(buf, payload...)
	*bufPtr = buf

	q.frames = append(q.frames, queuedFrame{buf: bufPtr, enqueuedAt: now})
	q.bytes += int64(len(buf))
	q.mu.Unlock()

	select {
	case q.wake <- struct{}{}:
	default:
	}
	return nil
}

// delayLocked returns how long the oldest unwritten frame has waited. q.mu must be held.
func (q *sendQueue) delayLocked(now time.Time) time.Duration {
	if len(q.frames) == 0 {
		return 0
	}
	return now.Sub(q.frames[0].enqueuedAt)
}

// Len returns the number of frames not yet written.
func (q *sendQueue) Len() int {
	q.mu.Lock()
	defer q.mu.Unlock()
	return len(q.frames)
}

// Bytes returns the queued outbound size, including the frame in flight.
func (q *sendQueue) Bytes() int64 {
	q.mu.Lock()
	defer q.mu.Unlock()
	return q.bytes
}

// Delay returns the current queueing delay.
func (q *sendQueue) Delay() time.Duration {
	q.mu.Lock()
	defer q.mu.Unlock()
	return q.delayLocked(time.Now())
}

// close stops the queue: queued frames are discarded and the writer exits. Idempotent.
func (q *sendQueue) close() {
	q.mu.Lock()
	defer q.mu.Unlock()
	if q.closed {
		return
	}
	q.closed = true
	q.frames = nil
	q.bytes = 0
	close(q.done)
}

// run writes frames to conn in order until the queue is closed or a write fails.
func (q *sendQueue) run(conn net.Conn, onErr func(error)) {
	var batch net.Buffers
	for {
		q.mu.Lock()
		if q.closed {
			q.mu.Unlock()
			return
		}
		n := len(q.frames)
		if n == 0 {
			q.mu.Unlock()
			select {
			case <-q.wake:
				continue
			case <-q.done:
				return
			}
		}
		if n > maxWriteBatch {
			n = maxWriteBatch
		}
		batch = batch[:0]
		for _, f := range q.frames[:n] {
			batch = append(batch, *f.buf)
		}
		q.mu.Unlock()

		// the frames stay queued until written, so a stalled write keeps the queueing delay up
		if _, err := batch.WriteTo(conn); err != nil {
			onErr(err)
			return
		}

		q.mu.Lock()
		if q.closed {
			q.mu.Unlock()
			return
		}
		for i := 0; i < n; i++ {
			f := q.frames[i]
			q.bytes -= int64(len(*f.buf))
			framePool.Put(f.buf)
			q.frames[i] = queuedFrame{}
		}
		q.frames = q.frames[n:]
		delay := q.delayLocked(time.Now())
		bytes := q.bytes
		onStats := q.onStats
		q.mu.Unlock()
		if onStats != nil {
			onStats(delay, bytes)
		}
	}
}
