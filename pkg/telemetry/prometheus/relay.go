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
	"strconv"
	"time"

	"github.com/prometheus/client_golang/prometheus"

	"github.com/livekit/protocol/livekit"
)

const (
	RelayLinkStateConnecting  = "connecting"
	RelayLinkStateHandshaking = "handshaking"
	RelayLinkStateReady       = "ready"

	RelayDataDirectionOut = "out"
	RelayDataDirectionIn  = "in"
)

var (
	promRelayLinkState      *prometheus.GaugeVec
	promRelayLinkRTT        prometheus.Histogram
	promRelaySendQueueDelay *prometheus.GaugeVec
	promRelaySendQueueBytes *prometheus.GaugeVec
	promRelayDroppedFrames  prometheus.Counter
	promRelayReconnects     prometheus.Counter
	promRelayFbEncodeUs     prometheus.Histogram
	promRelayFbDecodeUs     prometheus.Histogram
	promRelayDataPackets    *prometheus.CounterVec
)

func initRelayStats(nodeID string, nodeType livekit.NodeType) {
	labels := prometheus.Labels{"node_id": nodeID, "node_type": nodeType.String()}

	promRelayLinkState = prometheus.NewGaugeVec(prometheus.GaugeOpts{
		Namespace:   livekitNamespace,
		Subsystem:   "relay",
		Name:        "link_state",
		Help:        "Number of RelayLinks in each non-closed state.",
		ConstLabels: labels,
	}, []string{"state"})
	promRelayLinkRTT = prometheus.NewHistogram(prometheus.HistogramOpts{
		Namespace:   livekitNamespace,
		Subsystem:   "relay",
		Name:        "link_rtt_ms",
		Help:        "One-way delay derived from Heartbeat.sent_at_us (requires roughly synced clocks).",
		ConstLabels: labels,
		Buckets:     []float64{5, 10, 25, 50, 100, 150, 200, 250, 500, 750, 1000, 2000},
	})
	promRelaySendQueueDelay = prometheus.NewGaugeVec(prometheus.GaugeOpts{
		Namespace:   livekitNamespace,
		Subsystem:   "relay",
		Name:        "send_queue_delay_ms",
		Help:        "Queuing delay of the oldest unwritten frame on a RelayLink connection.",
		ConstLabels: labels,
	}, []string{"remote_node", "conn"})
	promRelaySendQueueBytes = prometheus.NewGaugeVec(prometheus.GaugeOpts{
		Namespace:   livekitNamespace,
		Subsystem:   "relay",
		Name:        "send_queue_bytes",
		Help:        "Queued outbound bytes of a RelayLink connection, including the frame in flight.",
		ConstLabels: labels,
	}, []string{"remote_node", "conn"})
	promRelayDroppedFrames = prometheus.NewCounter(prometheus.CounterOpts{
		Namespace:   livekitNamespace,
		Subsystem:   "relay",
		Name:        "dropped_frames_total",
		Help:        "Video frames refused by a RelayLink send queue under backpressure.",
		ConstLabels: labels,
	})
	promRelayReconnects = prometheus.NewCounter(prometheus.CounterOpts{
		Namespace:   livekitNamespace,
		Subsystem:   "relay",
		Name:        "reconnects_total",
		Help:        "RelayLink reconnect attempts scheduled after a dialer-side disconnect.",
		ConstLabels: labels,
	})
	promRelayFbEncodeUs = prometheus.NewHistogram(prometheus.HistogramOpts{
		Namespace:   livekitNamespace,
		Subsystem:   "relay",
		Name:        "fb_encode_us",
		Help:        "Time to pack a RelayEnvelope FlatBuffer, in microseconds.",
		ConstLabels: labels,
		Buckets:     []float64{5, 10, 25, 50, 100, 250, 500, 1000, 2500, 5000},
	})
	promRelayFbDecodeUs = prometheus.NewHistogram(prometheus.HistogramOpts{
		Namespace:   livekitNamespace,
		Subsystem:   "relay",
		Name:        "fb_decode_us",
		Help:        "Time to unpack a RelayEnvelope FlatBuffer, in microseconds.",
		ConstLabels: labels,
		Buckets:     []float64{5, 10, 25, 50, 100, 250, 500, 1000, 2500, 5000},
	})
	promRelayDataPackets = prometheus.NewCounterVec(prometheus.CounterOpts{
		Namespace:   livekitNamespace,
		Subsystem:   "relay",
		Name:        "data_packets_total",
		Help:        "DataPacketRelay envelopes sent to or received from a peer node.",
		ConstLabels: labels,
	}, []string{"type", "direction"})

	prometheus.MustRegister(promRelayLinkState)
	prometheus.MustRegister(promRelayLinkRTT)
	prometheus.MustRegister(promRelaySendQueueDelay)
	prometheus.MustRegister(promRelaySendQueueBytes)
	prometheus.MustRegister(promRelayDroppedFrames)
	prometheus.MustRegister(promRelayReconnects)
	prometheus.MustRegister(promRelayFbEncodeUs)
	prometheus.MustRegister(promRelayFbDecodeUs)
	prometheus.MustRegister(promRelayDataPackets)
}

// RecordRelayLinkStateChange adjusts the count of RelayLinks in from/to. Closed is not kept: a closed link is
// removed from the gauges of its previous state.
func RecordRelayLinkStateChange(from, to string) {
	if promRelayLinkState == nil {
		return
	}
	if from != "" {
		promRelayLinkState.WithLabelValues(from).Dec()
	}
	if to != "" {
		promRelayLinkState.WithLabelValues(to).Inc()
	}
}

// RecordRelayLinkRTT records a one-way delay sample in milliseconds.
func RecordRelayLinkRTT(d time.Duration) {
	if promRelayLinkRTT == nil || d < 0 {
		return
	}
	promRelayLinkRTT.Observe(float64(d) / float64(time.Millisecond))
}

// RecordRelaySendQueue sets the queueing delay and queued bytes of one connection of a link.
// conn is "control" or a media index ("0", "1", ...).
func RecordRelaySendQueue(remoteNode livekit.NodeID, conn string, delay time.Duration, bytes int64) {
	if promRelaySendQueueDelay == nil {
		return
	}
	remote := string(remoteNode)
	promRelaySendQueueDelay.WithLabelValues(remote, conn).Set(float64(delay) / float64(time.Millisecond))
	promRelaySendQueueBytes.WithLabelValues(remote, conn).Set(float64(bytes))
}

// ClearRelaySendQueue removes the queue gauges of a closed link so stale series do not linger.
func ClearRelaySendQueue(remoteNode livekit.NodeID, conns ...string) {
	if promRelaySendQueueDelay == nil {
		return
	}
	remote := string(remoteNode)
	for _, conn := range conns {
		promRelaySendQueueDelay.DeleteLabelValues(remote, conn)
		promRelaySendQueueBytes.DeleteLabelValues(remote, conn)
	}
}

// RecordRelayDroppedFrames increments the video frames refused under backpressure.
func RecordRelayDroppedFrames(n uint64) {
	if promRelayDroppedFrames == nil || n == 0 {
		return
	}
	promRelayDroppedFrames.Add(float64(n))
}

// RecordRelayReconnect increments the reconnect-attempt counter.
func RecordRelayReconnect() {
	if promRelayReconnects == nil {
		return
	}
	promRelayReconnects.Inc()
}

// RecordRelayFbEncode records FlatBuffer pack time.
func RecordRelayFbEncode(d time.Duration) {
	if promRelayFbEncodeUs == nil {
		return
	}
	promRelayFbEncodeUs.Observe(float64(d) / float64(time.Microsecond))
}

// RecordRelayFbDecode records FlatBuffer unpack time.
func RecordRelayFbDecode(d time.Duration) {
	if promRelayFbDecodeUs == nil {
		return
	}
	promRelayFbDecodeUs.Observe(float64(d) / float64(time.Microsecond))
}

// RecordRelayDataPacket increments the DataPacketRelay counter for type and direction ("in" or "out").
func RecordRelayDataPacket(packetType, direction string) {
	if promRelayDataPackets == nil {
		return
	}
	if packetType == "" {
		packetType = "unknown"
	}
	promRelayDataPackets.WithLabelValues(packetType, direction).Inc()
}

// RelayMediaConnLabel returns the conn label of a media connection index.
func RelayMediaConnLabel(index int) string {
	return strconv.Itoa(index)
}
