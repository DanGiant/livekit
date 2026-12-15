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

package rtc

import (
	"sync"
	"testing"
	"time"

	"github.com/pion/webrtc/v4"
	"github.com/stretchr/testify/require"

	"github.com/livekit/protocol/livekit"
	"github.com/livekit/protocol/logger"

	"github.com/livekit/livekit-server/pkg/rtc/relaylink"
	"github.com/livekit/livekit-server/pkg/rtc/relaylink/fbs"
	"github.com/livekit/livekit-server/pkg/rtc/types"
	"github.com/livekit/livekit-server/pkg/rtc/types/typesfakes"
	"github.com/livekit/livekit-server/pkg/sfu"
	"github.com/livekit/livekit-server/pkg/sfu/buffer"
	"github.com/livekit/livekit-server/pkg/sfu/mime"
)

// relayDownTrackReceiver only provides the identity a RelayDownTrack reads from its receiver.
type relayDownTrackReceiver struct {
	sfu.TrackReceiver
	id livekit.TrackID
}

func (r *relayDownTrackReceiver) TrackID() livekit.TrackID { return r.id }

func newRelayDownTrackForLayerTest(t *testing.T, id livekit.TrackID) *sfu.RelayDownTrack {
	t.Helper()
	dt, err := sfu.NewRelayDownTrack(sfu.RelayDownTrackParams{
		Codecs: []webrtc.RTPCodecParameters{{
			RTPCodecCapability: webrtc.RTPCodecCapability{MimeType: webrtc.MimeTypeVP8, ClockRate: 90000},
			PayloadType:        96,
		}},
		Source:            livekit.TrackSource_CAMERA,
		Receiver:          &relayDownTrackReceiver{id: id},
		RelayDestNodeID:   "ND_remote",
		StreamID:          "ST_cam",
		PlayoutDelayLimit: &livekit.PlayoutDelay{Enabled: false},
		Logger:            logger.GetLogger(),
		IsSimulcast:       true,
	})
	require.NoError(t, err)
	require.Equal(t, mime.MimeTypeVP8, dt.Mime())
	return dt
}

// simulcastLayerTrack returns a simulcast video track with LOW, MEDIUM and HIGH layers, relayed through dt.
func simulcastLayerTrack(dt *sfu.RelayDownTrack) *keyFrameTrack {
	video := &keyFrameTrack{FakeMediaTrack: &typesfakes.FakeMediaTrack{}}
	video.IDReturns("TR_sim")
	video.KindReturns(livekit.TrackType_VIDEO)
	video.IsSimulcastReturns(true)
	video.ToProtoReturns(&livekit.TrackInfo{
		Sid:       "TR_sim",
		Name:      "cam",
		Type:      livekit.TrackType_VIDEO,
		Simulcast: true,
		Layers: []*livekit.VideoLayer{
			{Quality: livekit.VideoQuality_LOW},
			{Quality: livekit.VideoQuality_MEDIUM},
			{Quality: livekit.VideoQuality_HIGH},
		},
	})
	video.RelayChannelsReturns([]relaylink.TrackChannelDTO{
		{ChannelID: 10, MediaConn: 1, SSRC: 1001, Quality: livekit.VideoQuality_LOW, MimeType: webrtc.MimeTypeVP8, PayloadType: 96, ClockRate: 90000},
		{ChannelID: 11, MediaConn: 1, SSRC: 1002, Quality: livekit.VideoQuality_MEDIUM, MimeType: webrtc.MimeTypeVP8, PayloadType: 96, ClockRate: 90000},
		{ChannelID: 12, MediaConn: 1, SSRC: 1003, Quality: livekit.VideoQuality_HIGH, MimeType: webrtc.MimeTypeVP8, PayloadType: 96, ClockRate: 90000},
	})
	video.AddLinkRelayReturns(&RelayedTrack{params: RelayedTrackParams{MediaTrack: video, DownTrack: dt}}, nil)
	return video
}

// Relayed simulcast always keeps every spatial layer on the link; peer LayerSubscription does not gate.
// The publisher is told this peer wants HIGH while the track is relayed, and OFF when the relay ends.
func TestRemoteRoom_LayerSubscriptionKeepsAllRelayedLayers(t *testing.T) {
	rm, local := newRemoteRoomForRelayLinkTest(t)

	dt := newRelayDownTrackForLayerTest(t, "TR_sim")
	video := simulcastLayerTrack(dt)
	local.GetPublishedTracksReturns([]types.MediaTrack{video})

	mgr := &fakeLinkRoomManager{
		fakeRelayEnvelopeSender: &fakeRelayEnvelopeSender{},
		writer:                  &fakeMediaWriter{ready: true},
	}
	rr := NewRemoteRoom(RemoteRoomParams{
		Logger:       logger.GetLogger(),
		RoomManager:  mgr,
		Room:         rm,
		RemoteNodeID: "ND_remote",
	})
	defer rr.Close()

	rr.AddParticipant(local.ID())
	require.Eventually(t, func() bool {
		return mgr.count() == 2 && video.AddLinkRelayCallCount() == 1 && local.UpdateSubscribedQualityCallCount() >= 1
	}, 3*time.Second, 10*time.Millisecond)

	require.Equal(t, buffer.DefaultMaxLayerSpatial, dt.MaxSpatialLayer())
	nodeID, trackID, qualities := local.UpdateSubscribedQualityArgsForCall(0)
	require.Equal(t, livekit.NodeID("ND_remote"), nodeID)
	require.Equal(t, livekit.TrackID("TR_sim"), trackID)
	require.Equal(t, []types.SubscribedCodecQuality{{CodecMime: mime.MimeTypeVP8, Quality: livekit.VideoQuality_HIGH}}, qualities)

	// peer asks for LOW only: every layer still flows, publisher demand stays HIGH
	beforeCalls := local.UpdateSubscribedQualityCallCount()
	rr.UpdateLayerSubscription("TR_sim", []livekit.VideoQuality{livekit.VideoQuality_LOW})
	require.Equal(t, buffer.DefaultMaxLayerSpatial, dt.MaxSpatialLayer())
	require.Equal(t, beforeCalls+1, local.UpdateSubscribedQualityCallCount())
	_, _, qualities = local.UpdateSubscribedQualityArgsForCall(beforeCalls)
	require.Equal(t, livekit.VideoQuality_HIGH, qualities[0].Quality)

	// peer asks for nothing: still keep every layer and HIGH demand on the link
	beforeCalls = local.UpdateSubscribedQualityCallCount()
	rr.UpdateLayerSubscription("TR_sim", nil)
	require.Equal(t, buffer.DefaultMaxLayerSpatial, dt.MaxSpatialLayer())
	_, _, qualities = local.UpdateSubscribedQualityArgsForCall(beforeCalls)
	require.Equal(t, livekit.VideoQuality_HIGH, qualities[0].Quality)

	// the relay ends: the peer's demand is dropped from the publisher's dynacast
	beforeCalls = local.UpdateSubscribedQualityCallCount()
	rr.RemoveParticipant(local.ID())
	require.Eventually(t, func() bool {
		return video.RemoveRelayCallCount() == 1 && local.UpdateSubscribedQualityCallCount() == beforeCalls+1
	}, 3*time.Second, 10*time.Millisecond)
	_, _, qualities = local.UpdateSubscribedQualityArgsForCall(beforeCalls)
	require.Equal(t, livekit.VideoQuality_OFF, qualities[0].Quality)
}

// A LayerSubscription that arrives before the track is relayed does not lower the link; bind still keeps all layers.
func TestRemoteRoom_LayerSubscriptionBeforeRelayKeepsAllLayers(t *testing.T) {
	rm, local := newRemoteRoomForRelayLinkTest(t)

	dt := newRelayDownTrackForLayerTest(t, "TR_sim")
	video := simulcastLayerTrack(dt)
	local.GetPublishedTracksReturns([]types.MediaTrack{video})

	mgr := &fakeLinkRoomManager{
		fakeRelayEnvelopeSender: &fakeRelayEnvelopeSender{},
		writer:                  &fakeMediaWriter{ready: true},
	}
	rr := NewRemoteRoom(RemoteRoomParams{
		Logger:       logger.GetLogger(),
		RoomManager:  mgr,
		Room:         rm,
		RemoteNodeID: "ND_remote",
	})
	defer rr.Close()

	rr.UpdateLayerSubscription("TR_sim", []livekit.VideoQuality{livekit.VideoQuality_MEDIUM})
	require.Equal(t, 0, video.AddLinkRelayCallCount())

	rr.AddParticipant(local.ID())
	require.Eventually(t, func() bool {
		return mgr.count() == 2 && video.AddLinkRelayCallCount() == 1
	}, 3*time.Second, 10*time.Millisecond)
	require.Eventually(t, func() bool {
		return dt.MaxSpatialLayer() == buffer.DefaultMaxLayerSpatial && local.UpdateSubscribedQualityCallCount() >= 1
	}, 3*time.Second, 10*time.Millisecond)
	_, _, qualities := local.UpdateSubscribedQualityArgsForCall(0)
	require.Equal(t, livekit.VideoQuality_HIGH, qualities[0].Quality)
}

// senderReportTrack is a simulcast video track whose publisher reports a sender report per spatial layer.
type senderReportTrack struct {
	*keyFrameTrack
	mu      sync.Mutex
	reports map[int32]*livekit.RTCPSenderReportState
}

func (s *senderReportTrack) SenderReportData(layer int32) *livekit.RTCPSenderReportState {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.reports[layer]
}

func (s *senderReportTrack) setReport(layer int32, sr *livekit.RTCPSenderReportState) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.reports[layer] = sr
}

// sentSenderReports decodes the sender reports written to the media writer, in order.
func sentSenderReports(t *testing.T, w *fakeMediaWriter) []relaylink.SenderReportDTO {
	t.Helper()
	w.mu.Lock()
	defer w.mu.Unlock()
	var out []relaylink.SenderReportDTO
	for _, env := range w.envs {
		if env.Body.Type != fbs.EnvelopeBodySenderReport {
			continue
		}
		dto, err := relaylink.DecodeSenderReport(env)
		require.NoError(t, err)
		out = append(out, dto)
	}
	return out
}

// The publisher's sender report of each layer is sent on that layer's channel, once per new report. A layer the
// peer does not want is not sent.
func TestRemoteRoom_SendsSenderReportPerLayer(t *testing.T) {
	rm, local := newRemoteRoomForRelayLinkTest(t)

	dt := newRelayDownTrackForLayerTest(t, "TR_sim")
	video := &senderReportTrack{
		keyFrameTrack: simulcastLayerTrack(dt),
		reports:       make(map[int32]*livekit.RTCPSenderReportState),
	}
	video.AddLinkRelayReturns(&RelayedTrack{params: RelayedTrackParams{MediaTrack: video, DownTrack: dt}}, nil)
	local.GetPublishedTracksReturns([]types.MediaTrack{video})

	writer := &fakeMediaWriter{ready: true}
	mgr := &fakeLinkRoomManager{
		fakeRelayEnvelopeSender: &fakeRelayEnvelopeSender{},
		writer:                  writer,
	}
	rr := NewRemoteRoom(RemoteRoomParams{
		Logger:       logger.GetLogger(),
		RoomManager:  mgr,
		Room:         rm,
		RemoteNodeID: "ND_remote",
	})
	defer rr.Close()

	rr.AddParticipant(local.ID())
	require.Eventually(t, func() bool {
		return mgr.count() == 2 && video.AddLinkRelayCallCount() == 1
	}, 3*time.Second, 10*time.Millisecond)

	sr := func(rtpTime uint32, ntpTime uint64) *livekit.RTCPSenderReportState {
		return &livekit.RTCPSenderReportState{RtpTimestamp: rtpTime, NtpTimestamp: ntpTime, Packets: 10, Octets: 1000}
	}

	// the publisher has not reported yet: nothing is sent
	rr.sendSenderReports()
	require.Empty(t, sentSenderReports(t, writer))

	// LOW reports: resent every tick so a late RelayIn buffer still receives a SenderReport
	video.setReport(0, sr(1000, 111))
	rr.sendSenderReports()
	rr.sendSenderReports()
	got := sentSenderReports(t, writer)
	require.Len(t, got, 2)
	require.Equal(t, uint32(10), got[0].ChannelID)
	require.Equal(t, uint32(1000), got[0].RTPTime)
	require.Equal(t, uint64(111), got[0].NTPTime)
	require.Equal(t, uint32(10), got[0].Packets)
	require.Equal(t, uint32(1000), got[0].Octets)
	require.Equal(t, got[0], got[1])

	// MEDIUM reports: both LOW and MEDIUM are sent on their own channels
	video.setReport(1, sr(2000, 222))
	rr.sendSenderReports()
	got = sentSenderReports(t, writer)
	require.Len(t, got, 4)
	require.ElementsMatch(t, []uint32{10, 11}, []uint32{got[2].ChannelID, got[3].ChannelID})

	// peer LayerSubscription no longer gates layers: LOW and MEDIUM SenderReports both still go out
	rr.UpdateLayerSubscription("TR_sim", []livekit.VideoQuality{livekit.VideoQuality_LOW})
	video.setReport(1, sr(3000, 333))
	video.setReport(0, sr(4000, 444))
	rr.sendSenderReports()
	got = sentSenderReports(t, writer)
	require.Len(t, got, 6)
	require.ElementsMatch(t, []uint32{10, 11}, []uint32{got[4].ChannelID, got[5].ChannelID})
}
