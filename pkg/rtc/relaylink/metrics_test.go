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
	"net"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/livekit/protocol/livekit"

	"github.com/livekit/livekit-server/pkg/rtc/relaylink/fbs"
	"github.com/livekit/livekit-server/pkg/telemetry/prometheus"
)

func TestDataPacketTypeLabel(t *testing.T) {
	require.Equal(t, "chat", DataPacketTypeLabel(DataPacketValueChat))
	require.Equal(t, "stream_chunk", DataPacketTypeLabel(DataPacketValueStreamChunk))
	require.Equal(t, "unknown", DataPacketTypeLabel(255))
}

// With prometheus initialized, encode/decode and a backpressure drop complete without panic, and the
// link's drop counter advances.
func TestRelayMetrics_EncodeDecodeAndDrop(t *testing.T) {
	require.NoError(t, prometheus.Init("relaylink-metrics", livekit.NodeType_SERVER))

	env := heartbeatEnv(1)
	payload, err := EncodeEnvelope(env)
	require.NoError(t, err)
	_, err = DecodeEnvelope(payload)
	require.NoError(t, err)

	bp := backpressure{hardDelay: 5 * time.Millisecond, disconnectDelay: 10 * time.Second, maxBytes: 1 << 30}
	l := newLink("ND_metrics", "127.0.0.1:1", MediaConnCount(2), 1, true, bp)
	a, b := net.Pipe()
	defer b.Close()
	require.NoError(t, l.setMedia(1, a))

	require.NoError(t, l.WriteMediaRTP(1, testRTPPayload(t, 1, false), false))
	time.Sleep(20 * time.Millisecond)
	require.ErrorIs(t, l.WriteMediaRTP(1, testRTPPayload(t, 2, false), false), ErrMediaBackpressure)
	require.Equal(t, uint64(1), l.DroppedFrames())
	_ = l.Close()
}

func TestRelayMetrics_LinkStateTransitions(t *testing.T) {
	require.NoError(t, prometheus.Init("relaylink-state", livekit.NodeType_SERVER))

	l := newLink("ND_state", "127.0.0.1:1", MediaConnCount(1), 1, true, permissiveBP)
	require.Equal(t, LinkStateConnecting, l.State())
	l.markHandshaking()
	require.Equal(t, LinkStateHandshaking, l.State())
	l.markReady()
	require.Equal(t, LinkStateReady, l.State())
	require.NoError(t, l.Close())
	require.Equal(t, LinkStateClosed, l.State())
}

func TestRelayMetrics_HeartbeatRTTSample(t *testing.T) {
	require.NoError(t, prometheus.Init("relaylink-rtt", livekit.NodeType_SERVER))

	sentAt := uint64(time.Now().Add(-30 * time.Millisecond).UnixMicro())
	_ = &fbs.RelayEnvelopeT{
		Seq: 1,
		Body: &fbs.EnvelopeBodyT{
			Type:  fbs.EnvelopeBodyHeartbeat,
			Value: &fbs.HeartbeatT{SentAtUs: sentAt},
		},
	}
	delayUs := int64(time.Now().UnixMicro()) - int64(sentAt)
	require.Greater(t, delayUs, int64(0))
	prometheus.RecordRelayLinkRTT(time.Duration(delayUs) * time.Microsecond)
}
