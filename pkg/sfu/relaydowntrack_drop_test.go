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

package sfu

import (
	"sync"
	"testing"
	"time"

	"github.com/pion/rtp"
	"github.com/pion/webrtc/v4/pkg/media"
	"github.com/stretchr/testify/require"

	"github.com/livekit/livekit-server/pkg/sfu/buffer"
)

// dropOnDeltaSender is a bound LocalTrackSender that drops delta frames when drop is set, as a link under
// backpressure does, and accepts keyframes.
type dropOnDeltaSender struct {
	mu       sync.Mutex
	drop     bool
	accepted []bool
}

func (s *dropOnDeltaSender) IsBound() bool { return true }

func (s *dropOnDeltaSender) WriteRTP(_ *rtp.Packet, opts *SampleWriteOptions) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.drop && !opts.KeyFrame {
		return ErrPacketDroppedAwaitingKeyFrame
	}
	s.accepted = append(s.accepted, opts.KeyFrame)
	return nil
}

func (s *dropOnDeltaSender) WriteSample(_ media.Sample, _ *SampleWriteOptions) error { return nil }

func (s *dropOnDeltaSender) setDrop(drop bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.drop = drop
}

func writeLayerPacket(dt *RelayDownTrack, layer int32, keyFrame bool, seq uint16) error {
	return dt.WriteRTP(&buffer.ExtPacket{
		KeyFrame: keyFrame,
		Packet: &rtp.Packet{
			Header:  rtp.Header{PayloadType: 96, SequenceNumber: seq, SSRC: 1},
			Payload: []byte{1},
		},
	}, layer)
}

// A packet dropped under backpressure is not an error for the track, and it asks the publisher for a keyframe of
// the layer once. The layer counts as keyframe-seen again once a keyframe gets through.
func TestRelayDownTrack_DroppedPacketRequestsKeyFrame(t *testing.T) {
	sender := &dropOnDeltaSender{}
	pli := &countingPLIReceiver{relayTestReceiver: relayTestReceiver{id: "TR_sim"}}
	dt := newSimulcastRelayDownTrackWithReceiver(t, []LocalTrackSender{sender}, pli)

	require.NoError(t, writeLayerPacket(dt, 0, true, 1))
	require.True(t, dt.layerKeyFrameSeen[0].Load())

	sender.setDrop(true)
	require.NoError(t, writeLayerPacket(dt, 0, false, 2))
	require.NoError(t, writeLayerPacket(dt, 0, false, 3))
	require.False(t, dt.layerKeyFrameSeen[0].Load())

	// the requester asks the publisher for a keyframe of layer 0
	require.Eventually(t, func() bool { return pli.countLayer(0) >= 1 }, 5*time.Second, 10*time.Millisecond)

	sender.setDrop(false)
	require.NoError(t, writeLayerPacket(dt, 0, true, 4))
	require.True(t, dt.layerKeyFrameSeen[0].Load())

	sender.mu.Lock()
	defer sender.mu.Unlock()
	require.Equal(t, []bool{true, true}, sender.accepted)
}
