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

package prometheus

import (
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus/promhttp"
	"github.com/stretchr/testify/require"

	"github.com/livekit/protocol/livekit"
)

func scrapeMetrics(t *testing.T) string {
	t.Helper()
	req := httptest.NewRequest(http.MethodGet, "/metrics", nil)
	rr := httptest.NewRecorder()
	promhttp.Handler().ServeHTTP(rr, req)
	require.Equal(t, http.StatusOK, rr.Code)
	body, err := io.ReadAll(rr.Body)
	require.NoError(t, err)
	return string(body)
}

func metricPresent(body, name string) bool {
	for _, line := range strings.Split(body, "\n") {
		if strings.HasPrefix(line, "#") {
			continue
		}
		if strings.HasPrefix(line, name+"{") ||
			strings.HasPrefix(line, name+" ") ||
			strings.HasPrefix(line, name+"_bucket{") ||
			strings.HasPrefix(line, name+"_sum") ||
			strings.HasPrefix(line, name+"_count") {
			return true
		}
	}
	return false
}

func TestRelayMetrics_RecordHelpers(t *testing.T) {
	require.NoError(t, Init("relay-metrics-test", livekit.NodeType_SERVER))

	RecordRelayLinkStateChange("", RelayLinkStateConnecting)
	RecordRelayLinkStateChange(RelayLinkStateConnecting, RelayLinkStateHandshaking)
	RecordRelayLinkStateChange(RelayLinkStateHandshaking, RelayLinkStateReady)
	RecordRelayLinkStateChange(RelayLinkStateReady, "")

	RecordRelayDroppedFrames(3)
	RecordRelayReconnect()
	RecordRelaySendQueue("ND_peer", "control", 25*time.Millisecond, 4096)
	ClearRelaySendQueue("ND_peer", "control")
	RecordRelayDataPacket("chat", RelayDataDirectionOut)
	RecordRelayDataPacket("chat", RelayDataDirectionIn)
	RecordRelayFbEncode(12 * time.Microsecond)
	RecordRelayFbDecode(8 * time.Microsecond)
	RecordRelayLinkRTT(40 * time.Millisecond)

	body := scrapeMetrics(t)
	for _, name := range []string{
		"livekit_relay_link_state",
		"livekit_relay_link_rtt_ms",
		"livekit_relay_dropped_frames_total",
		"livekit_relay_reconnects_total",
		"livekit_relay_fb_encode_us",
		"livekit_relay_fb_decode_us",
		"livekit_relay_data_packets_total",
	} {
		require.True(t, metricPresent(body, name), "missing metric %s", name)
	}
	require.Contains(t, body, `livekit_relay_data_packets_total{direction="out"`)
	require.Contains(t, body, `type="chat"`)
}

func TestRelayMediaConnLabel(t *testing.T) {
	require.Equal(t, "0", RelayMediaConnLabel(0))
	require.Equal(t, "2", RelayMediaConnLabel(2))
}
