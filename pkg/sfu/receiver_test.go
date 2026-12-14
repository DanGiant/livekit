// Copyright 2023 LiveKit, Inc.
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
	"fmt"
	"hash/fnv"
	"math/rand"
	"runtime"
	"sync"
	"testing"

	"github.com/gammazero/workerpool"
	"github.com/pion/sdp/v3"
	"github.com/pion/webrtc/v4"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.uber.org/atomic"

	"github.com/livekit/protocol/livekit"
	"github.com/livekit/protocol/logger"

	dd "github.com/livekit/livekit-server/pkg/sfu/rtpextension/dependencydescriptor"
)

func TestWebRTCReceiver_OnCloseHandler(t *testing.T) {
	type args struct {
		fn func()
	}
	tests := []struct {
		name string
		args args
	}{
		{
			name: "Must set on close handler function",
			args: args{
				fn: func() {},
			},
		},
	}
	for _, tt := range tests {
		tt := tt
		t.Run(tt.name, func(t *testing.T) {
			w := &WebRTCReceiver{}
			w.OnCloseHandler(tt.args.fn)
			assert.NotNil(t, w.onCloseHandler)
		})
	}
}

func BenchmarkWriteRTP(b *testing.B) {
	cases := []int{1, 2, 5, 10, 100, 250, 500}
	workers := runtime.NumCPU()
	wp := workerpool.New(workers)
	for _, c := range cases {
		// fills each bucket with a max of 50, i.e. []int{50, 50} for c=100
		fill := make([]int, 0)
		for i := 50; ; i += 50 {
			if i > c {
				fill = append(fill, c%50)
				break
			}

			fill = append(fill, 50)
			if i == c {
				break
			}
		}

		// splits c into numCPU buckets, i.e. []int{9, 9, 9, 9, 8, 8, 8, 8, 8, 8, 8, 8} for 12 cpus and c=100
		split := make([]int, workers)
		for i := range split {
			split[i] = c / workers
		}
		for i := 0; i < c%workers; i++ {
			split[i]++
		}

		b.Run(fmt.Sprintf("%d-Downtracks/Control", c), func(b *testing.B) {
			benchmarkNoPool(b, c)
		})
		b.Run(fmt.Sprintf("%d-Downtracks/Pool(Fill)", c), func(b *testing.B) {
			benchmarkPool(b, wp, fill)
		})
		b.Run(fmt.Sprintf("%d-Downtracks/Pool(Hash)", c), func(b *testing.B) {
			benchmarkPool(b, wp, split)
		})
		b.Run(fmt.Sprintf("%d-Downtracks/Goroutines", c), func(b *testing.B) {
			benchmarkGoroutine(b, split)
		})
		b.Run(fmt.Sprintf("%d-Downtracks/LoadBalanced", c), func(b *testing.B) {
			benchmarkLoadBalanced(b, workers, 2, c)
		})
		b.Run(fmt.Sprintf("%d-Downtracks/LBPool", c), func(b *testing.B) {
			benchmarkLoadBalancedPool(b, wp, workers, 2, c)
		})
	}
}

func benchmarkNoPool(b *testing.B, downTracks int) {
	for i := 0; i < b.N; i++ {
		for dt := 0; dt < downTracks; dt++ {
			writeRTP()
		}
	}
}

func benchmarkPool(b *testing.B, wp *workerpool.WorkerPool, buckets []int) {
	for i := 0; i < b.N; i++ {
		var wg sync.WaitGroup
		for j := range buckets {
			downTracks := buckets[j]
			if downTracks == 0 {
				continue
			}
			wg.Add(1)
			wp.Submit(func() {
				defer wg.Done()
				for dt := 0; dt < downTracks; dt++ {
					writeRTP()
				}
			})
		}
		wg.Wait()
	}
}

func benchmarkGoroutine(b *testing.B, buckets []int) {
	for i := 0; i < b.N; i++ {
		var wg sync.WaitGroup
		for j := range buckets {
			downTracks := buckets[j]
			if downTracks == 0 {
				continue
			}
			wg.Add(1)
			go func() {
				defer wg.Done()
				for dt := 0; dt < downTracks; dt++ {
					writeRTP()
				}
			}()
		}
		wg.Wait()
	}
}

func benchmarkLoadBalanced(b *testing.B, numProcs, step, downTracks int) {
	for i := 0; i < b.N; i++ {
		start := atomic.NewUint64(0)
		step := uint64(step)
		end := uint64(downTracks)

		var wg sync.WaitGroup
		wg.Add(numProcs)
		for p := 0; p < numProcs; p++ {
			go func() {
				defer wg.Done()
				for {
					n := start.Add(step)
					if n >= end+step {
						return
					}

					for i := n - step; i < n && i < end; i++ {
						writeRTP()
					}
				}
			}()
		}
		wg.Wait()
	}
}

func benchmarkLoadBalancedPool(b *testing.B, wp *workerpool.WorkerPool, numProcs, step, downTracks int) {
	for i := 0; i < b.N; i++ {
		start := atomic.NewUint64(0)
		step := uint64(step)
		end := uint64(downTracks)

		var wg sync.WaitGroup
		wg.Add(numProcs)
		for p := 0; p < numProcs; p++ {
			wp.Submit(func() {
				defer wg.Done()
				for {
					n := start.Add(step)
					if n >= end+step {
						return
					}

					for i := n - step; i < n && i < end; i++ {
						writeRTP()
					}
				}
			})
		}
		wg.Wait()
	}
}

func writeRTP() {
	s := []byte("simulate some work")
	stop := 1900 + rand.Intn(200)
	for j := 0; j < stop; j++ {
		h := fnv.New128()
		s = h.Sum(s)
	}
}

// relayedTrackRemote is a TrackRemote for a track that arrives over a RelayLink: there is no webrtc.TrackRemote.
type relayedTrackRemote struct {
	id    string
	codec webrtc.RTPCodecParameters
}

func (t *relayedTrackRemote) ID() string                       { return t.id }
func (t *relayedTrackRemote) RID() string                      { return "" }
func (t *relayedTrackRemote) Msid() string                     { return "" }
func (t *relayedTrackRemote) SSRC() webrtc.SSRC                { return 0 }
func (t *relayedTrackRemote) StreamID() string                 { return "stream" }
func (t *relayedTrackRemote) Kind() webrtc.RTPCodecType        { return webrtc.RTPCodecTypeVideo }
func (t *relayedTrackRemote) Codec() webrtc.RTPCodecParameters { return t.codec }
func (t *relayedTrackRemote) RTCTrack() *webrtc.TrackRemote    { return nil }

func relayedVP8Track() *relayedTrackRemote {
	return &relayedTrackRemote{
		id: "TR_relayed",
		codec: webrtc.RTPCodecParameters{
			RTPCodecCapability: webrtc.RTPCodecCapability{MimeType: webrtc.MimeTypeVP8, ClockRate: 90000},
			PayloadType:        96,
		},
	}
}

func newRelayedReceiver(t *testing.T, track TrackRemote, opts ...ReceiverOpts) *WebRTCReceiver {
	t.Helper()
	ti := &livekit.TrackInfo{Sid: "TR_relayed", Type: livekit.TrackType_VIDEO}
	w := NewWebRTCReceiver(nil, track, ti, logger.GetLogger(), nil, DefaultStreamTrackerManagerConfig, opts...)
	require.NotNil(t, w)
	return w
}

// A relayed track has no RTPReceiver: construction and the accessors must not dereference it.
func TestWebRTCReceiver_NilRTPReceiverWithoutHeaderExtensions(t *testing.T) {
	w := newRelayedReceiver(t, relayedVP8Track())

	require.Nil(t, w.receiver)
	require.Nil(t, w.HeaderExtensions())
	require.Equal(t, webrtc.MimeTypeVP8, w.Codec().MimeType)
	require.Equal(t, livekit.TrackID("TR_relayed"), w.TrackID())
	require.Equal(t, "stream", w.StreamID())
	require.Equal(t, webrtc.RTPCodecTypeVideo, w.Kind())
	require.Nil(t, w.streamTrackerManager.ddTracker)
}

// The injected extensions are what the receiver reports, and they stand in for the RTPReceiver's.
func TestWebRTCReceiver_NilRTPReceiverWithInjectedHeaderExtensions(t *testing.T) {
	exts := []webrtc.RTPHeaderExtensionParameter{
		{URI: sdp.SDESMidURI, ID: 1},
		{URI: sdp.AudioLevelURI, ID: 3},
	}
	w := newRelayedReceiver(t, relayedVP8Track(), WithHeaderExtensions(exts))

	require.Nil(t, w.receiver)
	require.Equal(t, exts, w.HeaderExtensions())
}

// Injected extensions are used even when empty: an explicit empty list means "no extensions", not "unknown".
func TestWebRTCReceiver_InjectedEmptyHeaderExtensions(t *testing.T) {
	w := newRelayedReceiver(t, relayedVP8Track(), WithHeaderExtensions([]webrtc.RTPHeaderExtensionParameter{}))

	require.NotNil(t, w.HeaderExtensions())
	require.Empty(t, w.HeaderExtensions())
}

// An SVC track needs the dependency descriptor extension to build its DD tracker; with a nil RTPReceiver it
// must come from the injected extensions.
func TestWebRTCReceiver_NilRTPReceiverSVCUsesInjectedDependencyDescriptor(t *testing.T) {
	svcTrack := &relayedTrackRemote{
		id: "TR_svc",
		codec: webrtc.RTPCodecParameters{
			RTPCodecCapability: webrtc.RTPCodecCapability{MimeType: webrtc.MimeTypeVP9, ClockRate: 90000},
			PayloadType:        98,
		},
	}

	withDD := newRelayedReceiver(t, svcTrack, WithHeaderExtensions([]webrtc.RTPHeaderExtensionParameter{
		{URI: dd.ExtensionURI, ID: 9},
	}))
	require.NotNil(t, withDD.streamTrackerManager.ddTracker)

	withoutDD := newRelayedReceiver(t, svcTrack, WithHeaderExtensions([]webrtc.RTPHeaderExtensionParameter{
		{URI: sdp.SDESMidURI, ID: 1},
	}))
	require.Nil(t, withoutDD.streamTrackerManager.ddTracker)

	noInjection := newRelayedReceiver(t, svcTrack)
	require.Nil(t, noInjection.streamTrackerManager.ddTracker)
}
