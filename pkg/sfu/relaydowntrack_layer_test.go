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

	"github.com/pion/rtp"
	"github.com/pion/webrtc/v4"
	"github.com/pion/webrtc/v4/pkg/media"
	"github.com/stretchr/testify/require"

	"github.com/livekit/protocol/livekit"
	"github.com/livekit/protocol/logger"

	"github.com/livekit/livekit-server/pkg/sfu/buffer"
	"github.com/livekit/livekit-server/pkg/sfu/mime"
)

// countingSender is a bound LocalTrackSender that counts the packets written to it.
type countingSender struct {
	mu      sync.Mutex
	packets int
}

func (c *countingSender) IsBound() bool { return true }

func (c *countingSender) WriteRTP(_ *rtp.Packet, _ *SampleWriteOptions) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.packets++
	return nil
}

func (c *countingSender) WriteSample(_ media.Sample, _ *SampleWriteOptions) error { return nil }

func (c *countingSender) count() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.packets
}

// relayTestReceiver only provides the identity a RelayDownTrack reads from its receiver.
type relayTestReceiver struct {
	TrackReceiver
	id livekit.TrackID
}

func (r *relayTestReceiver) TrackID() livekit.TrackID { return r.id }

func newSimulcastRelayDownTrackForTest(t *testing.T, senders []LocalTrackSender) *RelayDownTrack {
	t.Helper()
	dt, err := NewRelayDownTrack(RelayDownTrackParams{
		Codecs: []webrtc.RTPCodecParameters{{
			RTPCodecCapability: webrtc.RTPCodecCapability{MimeType: webrtc.MimeTypeVP8, ClockRate: 90000},
			PayloadType:        96,
		}},
		Source:            livekit.TrackSource_CAMERA,
		Receiver:          &relayTestReceiver{id: "TR_sim"},
		RelayDestNodeID:   "ND_remote",
		StreamID:          "ST_cam",
		PlayoutDelayLimit: &livekit.PlayoutDelay{Enabled: false},
		Logger:            logger.GetLogger(),
		IsSimulcast:       true,
		LocalTrackSenders: senders,
	})
	require.NoError(t, err)
	require.Equal(t, mime.MimeTypeVP8, dt.Mime())
	return dt
}

func writeOnePacketPerLayer(dt *RelayDownTrack, layers int32) {
	for layer := int32(0); layer < layers; layer++ {
		dt.WriteRTP(&buffer.ExtPacket{Packet: &rtp.Packet{
			Header:  rtp.Header{PayloadType: 96, SequenceNumber: uint16(layer), SSRC: 1},
			Payload: []byte{1},
		}}, layer)
	}
}

// Layers above the subscribed maximum are not written to their sender, and are written again once allowed.
func TestRelayDownTrack_MaxSpatialLayerGatesLayers(t *testing.T) {
	senders := []LocalTrackSender{&countingSender{}, &countingSender{}, &countingSender{}}
	dt := newSimulcastRelayDownTrackForTest(t, senders)

	require.Equal(t, buffer.DefaultMaxLayerSpatial, dt.MaxSpatialLayer())
	writeOnePacketPerLayer(dt, 3)
	require.Equal(t, []int{1, 1, 1}, sentPerSender(senders))

	dt.SetMaxSpatialLayer(1)
	writeOnePacketPerLayer(dt, 3)
	require.Equal(t, []int{2, 2, 1}, sentPerSender(senders))

	// a negative limit sends nothing at all
	dt.SetMaxSpatialLayer(-1)
	writeOnePacketPerLayer(dt, 3)
	require.Equal(t, []int{2, 2, 1}, sentPerSender(senders))

	dt.SetMaxSpatialLayer(buffer.DefaultMaxLayerSpatial)
	writeOnePacketPerLayer(dt, 3)
	require.Equal(t, []int{3, 3, 2}, sentPerSender(senders))
}

func sentPerSender(senders []LocalTrackSender) []int {
	out := make([]int, 0, len(senders))
	for _, s := range senders {
		out = append(out, s.(*countingSender).count())
	}
	return out
}
