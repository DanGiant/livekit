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
	"context"
	"io"
	"net"
	"sync"
	"testing"
	"time"

	"github.com/pion/rtcp"
	"github.com/pion/rtp"
	"github.com/pion/webrtc/v4"
	"github.com/stretchr/testify/require"

	"github.com/livekit/protocol/livekit"
	"github.com/livekit/protocol/logger"

	"github.com/livekit/livekit-server/pkg/config"
	"github.com/livekit/livekit-server/pkg/rtc/relaylink"
	"github.com/livekit/livekit-server/pkg/rtc/relaylink/fbs"
	"github.com/livekit/livekit-server/pkg/sfu"
	"github.com/livekit/livekit-server/pkg/sfu/buffer"
	"github.com/livekit/livekit-server/pkg/sfu/mime"
)

// fakeMediaWriter stands in for a RelayLink: it records the MediaRtp payloads written to it
type fakeMediaWriter struct {
	mu       sync.Mutex
	ready    bool
	payloads [][]byte
	envs     []*fbs.RelayEnvelopeT
}

func (w *fakeMediaWriter) IsReady() bool {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.ready
}

func (w *fakeMediaWriter) WriteMedia(_ int, env *fbs.RelayEnvelopeT) error {
	w.mu.Lock()
	defer w.mu.Unlock()
	w.envs = append(w.envs, env)
	return nil
}

func (w *fakeMediaWriter) WriteMediaRTP(index int, payload []byte, _ bool) error {
	return w.WriteMediaPayload(index, payload)
}

func (w *fakeMediaWriter) WriteMediaPayload(_ int, payload []byte) error {
	w.mu.Lock()
	defer w.mu.Unlock()
	// the sender reuses its builder after the call, so keep a copy
	w.payloads = append(w.payloads, append([]byte(nil), payload...))
	return nil
}

func (w *fakeMediaWriter) count() int {
	w.mu.Lock()
	defer w.mu.Unlock()
	return len(w.payloads)
}

func (w *fakeMediaWriter) rtpAt(t *testing.T, i int) (uint32, *rtp.Packet) {
	w.mu.Lock()
	payload := w.payloads[i]
	w.mu.Unlock()

	env, err := relaylink.DecodeEnvelope(payload)
	require.NoError(t, err)
	dto, err := relaylink.DecodeMediaRtp(env)
	require.NoError(t, err)
	var pkt rtp.Packet
	require.NoError(t, pkt.Unmarshal(dto.RTPPacket))
	return dto.ChannelID, &pkt
}

// newRelayMediaTrackFactory is newRelayMediaTrack without a testing.T, for use in the relay callbacks
func newRelayMediaTrackFactory(ti *livekit.TrackInfo) (*MediaTrack, *buffer.Factory) {
	factory := buffer.NewFactoryOfBufferFactory(500, 100).CreateBufferFactory()
	mt := NewMediaTrack(MediaTrackParams{
		ParticipantID:       "PA_remote",
		ParticipantIdentity: "remote",
		BufferFactory:       factory,
		Logger:              logger.GetLogger(),
		OnRTCP:              func([]rtcp.Packet) {},
	}, ti)
	return mt, factory
}

func audioRelayTrackInfo() *livekit.TrackInfo {
	return &livekit.TrackInfo{Sid: "TR_relay", Name: "mic", Type: livekit.TrackType_AUDIO}
}

func relayRTPPacket(ssrc uint32, seq uint16) []byte {
	pkt := rtp.Packet{
		Header: rtp.Header{
			Version:        2,
			PayloadType:    111,
			SequenceNumber: seq,
			Timestamp:      uint32(seq) * 960,
			SSRC:           ssrc,
		},
		Payload: []byte{byte(seq), 0xAA, 0xBB},
	}
	raw, err := pkt.Marshal()
	if err != nil {
		panic(err)
	}
	return raw
}

func TestMediaTrackRelayChannelsDescribePrimaryCodec(t *testing.T) {
	mt, _ := newRelayMediaTrack(t, audioRelayTrackInfo())
	track := opusRelayTrack(4321)
	_, err := mt.AddRelayReceiver(track)
	require.NoError(t, err)

	var allocated int
	channels := mt.RelayChannels(func() uint32 {
		allocated++
		return 42
	})
	require.Equal(t, 1, allocated)
	require.Len(t, channels, 1)

	ch := channels[0]
	require.Equal(t, uint32(42), ch.ChannelID)
	require.Equal(t, uint32(4321), ch.SSRC)
	require.Equal(t, uint8(111), ch.PayloadType)
	require.Equal(t, uint32(48000), ch.ClockRate)
	require.Equal(t, uint16(2), ch.Channels)
	require.Equal(t, "audio/opus", ch.MimeType)
	require.Equal(t, relayHeaderExtensions(track.HeaderExtensions()), ch.HeaderExtensions)
}

// A RED-only publisher has no separate Opus receiver. RelayChannels must still advertise Opus/111,
// matching the packets RedPrimaryReceiver emits after unwrapping RED.
func TestMediaTrackRelayChannelsMapsREDToOpus(t *testing.T) {
	mt, _ := newRelayMediaTrack(t, audioRelayTrackInfo())
	_, err := mt.AddRelayReceiver(redRelayTrack(4321))
	require.NoError(t, err)
	require.NotNil(t, mt.Receiver(mime.MimeTypeRED))

	channels := mt.RelayChannels(func() uint32 { return 7 })
	require.Len(t, channels, 1)

	ch := channels[0]
	require.Equal(t, uint32(7), ch.ChannelID)
	require.Equal(t, uint32(4321), ch.SSRC)
	require.Equal(t, "audio/opus", ch.MimeType)
	require.Equal(t, uint8(relayOpusPayloadType), ch.PayloadType)
	require.Equal(t, OpusCodecCapability.ClockRate, ch.ClockRate)
	require.Equal(t, uint16(OpusCodecCapability.Channels), ch.Channels)
	require.Equal(t, OpusCodecCapability.SDPFmtpLine, ch.Fmtp)
}

func TestMediaTrackRelayChannelsEmptyWithoutReceiver(t *testing.T) {
	mt, _ := newRelayMediaTrack(t, audioRelayTrackInfo())
	require.Nil(t, mt.RelayChannels(func() uint32 { return 1 }))
}

// Closing the track ends its relayed stream. A relayed track has no webrtc.TrackRemote, so the Buffer must be
// closed here: that ends the receiver loop, and the Buffer removes itself from the factory.
func TestMediaTrackCloseClosesRelayBuffers(t *testing.T) {
	mt, factory := newRelayMediaTrack(t, audioRelayTrackInfo())
	_, err := mt.AddRelayReceiver(opusRelayTrack(4321))
	require.NoError(t, err)

	buff := factory.GetBuffer(4321)
	require.NotNil(t, buff)
	_, err = buff.Write(relayRTPPacket(4321, 1))
	require.NoError(t, err)

	mt.Close(false)

	require.Nil(t, factory.GetBuffer(4321))
	_, err = buff.Write(relayRTPPacket(4321, 2))
	require.ErrorIs(t, err, io.EOF)
	require.ErrorIs(t, mt.WriteRelayRTP(1, relayRTPPacket(4321, 3)), errUnknownRelayChannel)
}

func TestMediaTrackWriteRelayRTPUnknownChannel(t *testing.T) {
	mt, _ := newRelayMediaTrack(t, audioRelayTrackInfo())
	_, err := mt.AddRelayReceiver(opusRelayTrack(4321))
	require.NoError(t, err)

	// channel 1 is the one opusRelayTrack describes; any other channel has no receiver
	require.ErrorIs(t, mt.WriteRelayRTP(99, relayRTPPacket(4321, 1)), errUnknownRelayChannel)
	require.NoError(t, mt.WriteRelayRTP(1, relayRTPPacket(4321, 1)))
}

// The sender side: RTP of a relayed track is written to the link as MediaRtp on the channel of the sender.
func TestMediaTrackAddLinkRelayForwardsRTP(t *testing.T) {
	mt, factory := newRelayMediaTrack(t, audioRelayTrackInfo())
	_, err := mt.AddRelayReceiver(opusRelayTrack(4321))
	require.NoError(t, err)

	writer := &fakeMediaWriter{ready: true}
	sender, err := relaylink.NewFbTrackSender(relaylink.FbTrackSenderParams{
		Writer:    writer,
		ChannelID: 5,
		MediaConn: 0,
		RoomID:    relaylink.RoomID("room"),
	})
	require.NoError(t, err)
	sender.SetBound(true)

	relayed, err := mt.AddLinkRelay("ND_remote", []sfu.LocalTrackSender{sender}, logger.GetLogger())
	require.NoError(t, err)
	require.NotNil(t, relayed)
	require.Equal(t, livekit.NodeID("ND_remote"), relayed.DestNodeID())
	require.Same(t, mt, relayed.MediaTrack())

	// a second relay to the same node is rejected
	_, err = mt.AddLinkRelay("ND_remote", []sfu.LocalTrackSender{sender}, logger.GetLogger())
	require.ErrorIs(t, err, errAlreadyRelayed)

	buff := factory.GetBuffer(4321)
	require.NotNil(t, buff)
	for seq := uint16(1); seq <= 3; seq++ {
		_, err := buff.Write(relayRTPPacket(4321, seq))
		require.NoError(t, err)
	}

	require.Eventually(t, func() bool { return writer.count() == 3 }, 5*time.Second, 10*time.Millisecond)
	for i := 0; i < 3; i++ {
		ch, pkt := writer.rtpAt(t, i)
		require.Equal(t, uint32(5), ch)
		require.Equal(t, uint16(i+1), pkt.SequenceNumber)
		require.Equal(t, []byte{byte(i + 1), 0xAA, 0xBB}, pkt.Payload)
	}
}

// Full audio path between two nodes over real RelayLink TCP connections. Node A (dialer) publishes an audio track,
// announces it with TrackPublish and streams its RTP as MediaRtp. Node B (acceptor) creates the relayed track
// from TrackPublish and feeds the MediaRtp into it, the way RoomManager does.
func TestRelayAudioOverRealLinkReachesRemoteTrack(t *testing.T) {
	keys := map[string]string{"APItest": "secret-test-value-123456"}
	nodeA := livekit.NodeID("ND_aaa")
	nodeB := livekit.NodeID("ND_zzz")
	const sourceSSRC = 4321
	roomID := relaylink.RoomID("audio-room")

	ln, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	listenAddr := ln.Addr().String()
	require.NoError(t, ln.Close())

	// node B: the relayed track, and its channels by ID
	var (
		routesLock sync.Mutex
		routes     = make(map[uint32]*MediaTrack)
		published  = make(chan *MediaTrack, 1)
		factoryB   *buffer.Factory
	)
	acceptor, err := relaylink.NewManager(relaylink.ManagerParams{
		LocalNodeID: nodeB,
		Config: config.RelayTCPConfig{
			Listen:           listenAddr,
			VideoConnections: 1,
		},
		Keys: keys,
		OnEnvelope: func(_ *relaylink.Link, env *fbs.RelayEnvelopeT) {
			switch env.Body.Type {
			case fbs.EnvelopeBodyTrackPublish:
				dto, err := relaylink.DecodeTrackPublish(env)
				if err != nil {
					return
				}
				mt, factory := newRelayMediaTrackFactory(dto.Track)
				for _, ch := range dto.Channels {
					track := relaylink.NewRelayTrackRemote(relaylink.RelayTrackRemoteParams{
						TrackID:  dto.Track.Sid,
						StreamID: string(dto.ParticipantSID),
						Kind:     webrtc.RTPCodecTypeAudio,
						Channel:  ch,
					})
					if _, err := mt.AddRelayReceiver(track); err != nil {
						return
					}
				}
				routesLock.Lock()
				factoryB = factory
				for _, ch := range dto.Channels {
					routes[ch.ChannelID] = mt
				}
				routesLock.Unlock()
				select {
				case published <- mt:
				default:
				}

			case fbs.EnvelopeBodyMediaRtp:
				dto, err := relaylink.DecodeMediaRtp(env)
				if err != nil {
					return
				}
				routesLock.Lock()
				mt := routes[dto.ChannelID]
				routesLock.Unlock()
				if mt != nil {
					_ = mt.WriteRelayRTP(dto.ChannelID, dto.RTPPacket)
				}
			}
		},
	})
	require.NoError(t, err)
	require.NoError(t, acceptor.Start())
	defer acceptor.Stop()

	// node A: the published audio track, relayed to B
	dialer, err := relaylink.NewManager(relaylink.ManagerParams{
		LocalNodeID: nodeA,
		Config:      config.RelayTCPConfig{VideoConnections: 1},
		Keys:        keys,
	})
	require.NoError(t, err)
	defer dialer.Stop()

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	link, err := dialer.Dial(ctx, nodeB, listenAddr)
	require.NoError(t, err)
	require.True(t, link.IsReady())

	mtA, factoryA := newRelayMediaTrack(t, audioRelayTrackInfo())
	_, err = mtA.AddRelayReceiver(opusRelayTrack(sourceSSRC))
	require.NoError(t, err)

	channels := mtA.RelayChannels(dialer.NextChannelID)
	require.Len(t, channels, 1)
	sender, err := relaylink.NewFbTrackSender(relaylink.FbTrackSenderParams{
		Writer:    link,
		ChannelID: channels[0].ChannelID,
		MediaConn: int(channels[0].MediaConn),
		RoomID:    roomID,
	})
	require.NoError(t, err)

	// TrackPublish goes out before the media is relayed, and node B creates the track from it
	publish := relaylink.EncodeTrackPublish(0, relaylink.TrackPublishDTO{
		RoomID:         roomID,
		ParticipantSID: "PA_alice",
		Track:          audioRelayTrackInfo(),
		Channels:       channels,
	})
	require.NoError(t, dialer.Send(nodeB, publish))
	select {
	case <-published:
	case <-time.After(5 * time.Second):
		require.FailNow(t, "node B did not publish the relayed track")
	}

	_, err = mtA.AddLinkRelay(nodeB, []sfu.LocalTrackSender{sender}, logger.GetLogger())
	require.NoError(t, err)
	sender.SetBound(true)

	bufA := factoryA.GetBuffer(sourceSSRC)
	require.NotNil(t, bufA)
	for seq := uint16(1); seq <= 5; seq++ {
		_, err := bufA.Write(relayRTPPacket(sourceSSRC, seq))
		require.NoError(t, err)
	}

	// the RTP arrived on node B and was written into the relayed track's buffer
	require.Eventually(t, func() bool {
		routesLock.Lock()
		fb := factoryB
		routesLock.Unlock()
		if fb == nil {
			return false
		}
		buff := fb.GetBuffer(sourceSSRC)
		return buff != nil && buff.GetStats() != nil && buff.GetStats().Packets > 0
	}, 5*time.Second, 10*time.Millisecond)
}

// Simulcast video: RelayChannels emits one TrackChannel per active spatial layer, and AddLinkRelay
// forwards each layer's RTP on its own FbTrackSender / ChannelID.
func TestMediaTrackSimulcastRelayChannelsAndForwarding(t *testing.T) {
	ti := &livekit.TrackInfo{
		Sid:       "TR_sim_video",
		Name:      "cam",
		Type:      livekit.TrackType_VIDEO,
		Source:    livekit.TrackSource_CAMERA,
		Simulcast: true,
		MimeType:  webrtc.MimeTypeVP8,
		Layers: []*livekit.VideoLayer{
			{Quality: livekit.VideoQuality_LOW},
			{Quality: livekit.VideoQuality_MEDIUM},
			{Quality: livekit.VideoQuality_HIGH},
		},
	}
	mt, factory := newRelayMediaTrack(t, ti)

	layers := []struct {
		rid     string
		quality livekit.VideoQuality
		ssrc    uint32
		chID    uint32
	}{
		{rid: buffer.QuarterResolution, quality: livekit.VideoQuality_LOW, ssrc: 2001, chID: 10},
		{rid: buffer.HalfResolution, quality: livekit.VideoQuality_MEDIUM, ssrc: 2002, chID: 11},
		{rid: buffer.FullResolution, quality: livekit.VideoQuality_HIGH, ssrc: 2003, chID: 12},
	}
	for _, l := range layers {
		remote := relaylink.NewRelayTrackRemote(relaylink.RelayTrackRemoteParams{
			TrackID:  ti.Sid,
			StreamID: "ST_cam",
			RID:      l.rid,
			Kind:     webrtc.RTPCodecTypeVideo,
			Channel: relaylink.TrackChannelDTO{
				ChannelID:   l.chID,
				MediaConn:   1,
				SSRC:        l.ssrc,
				Quality:     l.quality,
				MimeType:    webrtc.MimeTypeVP8,
				PayloadType: 96,
				ClockRate:   90000,
			},
		})
		_, err := mt.AddRelayReceiver(remote)
		require.NoError(t, err)
	}

	var nextID uint32 = 100
	channels := mt.RelayChannels(func() uint32 {
		nextID++
		return nextID
	})
	require.Len(t, channels, 3)
	for i, l := range layers {
		require.Equal(t, uint32(101+i), channels[i].ChannelID)
		require.Equal(t, uint32(1), channels[i].MediaConn)
		require.Equal(t, l.ssrc, channels[i].SSRC)
		require.Equal(t, l.quality, channels[i].Quality)
	}

	writer := &fakeMediaWriter{ready: true}
	senders := make([]sfu.LocalTrackSender, 3)
	for i, ch := range channels {
		s, err := relaylink.NewFbTrackSender(relaylink.FbTrackSenderParams{
			Writer:    writer,
			ChannelID: ch.ChannelID,
			MediaConn: int(ch.MediaConn),
			Layer:     byte(ch.Quality),
			RoomID:    1,
		})
		require.NoError(t, err)
		s.SetBound(true)
		senders[i] = s
	}

	_, err := mt.AddLinkRelay("ND_remote", senders, logger.GetLogger())
	require.NoError(t, err)

	for _, l := range layers {
		buff := factory.GetBuffer(l.ssrc)
		require.NotNil(t, buff)
		pkt := &rtp.Packet{
			Header: rtp.Header{
				Version:        2,
				PayloadType:    96,
				SequenceNumber: 1,
				Timestamp:      3000,
				SSRC:           l.ssrc,
			},
			Payload: []byte{0x10, 0x00, 0x00},
		}
		raw, err := pkt.Marshal()
		require.NoError(t, err)
		_, err = buff.Write(raw)
		require.NoError(t, err)
	}

	require.Eventually(t, func() bool {
		seen := make(map[uint32]bool)
		n := writer.count()
		for i := 0; i < n; i++ {
			chID, _ := writer.rtpAt(t, i)
			seen[chID] = true
		}
		return seen[101] && seen[102] && seen[103]
	}, 5*time.Second, 10*time.Millisecond)
}

// Real WebRTC publications wrap their WebRTCReceiver inside a DummyReceiver; primaryRelayReceiver must unwrap
// it so RelayChannels can read LayerSSRCs for simulcast video tracks.
func TestPrimaryRelayReceiverUnwrapsDummyReceiver(t *testing.T) {
	ti := &livekit.TrackInfo{
		Sid:       "TR_dummy_sim",
		Name:      "cam",
		Type:      livekit.TrackType_VIDEO,
		Simulcast: true,
		MimeType:  webrtc.MimeTypeVP8,
		Layers: []*livekit.VideoLayer{
			{Quality: livekit.VideoQuality_LOW},
			{Quality: livekit.VideoQuality_HIGH},
		},
	}
	mt, _ := newRelayMediaTrack(t, ti)

	// Simulate a real WebRTC track: DummyReceiver is placed first, then upgraded by AddRelayReceiver / SetupReceiver
	dummy := NewDummyReceiver(livekit.TrackID(ti.Sid), "ST_cam", webrtc.RTPCodecParameters{
		RTPCodecCapability: webrtc.RTPCodecCapability{
			MimeType:  webrtc.MimeTypeVP8,
			ClockRate: 90000,
		},
		PayloadType: 96,
	}, nil)
	mt.MediaTrackReceiver.SetupReceiver(dummy, 0, "")

	// Before upgrade, RelayChannels returns nil (DummyReceiver wraps nil)
	require.Nil(t, mt.RelayChannels(func() uint32 { return 1 }))

	remote := relaylink.NewRelayTrackRemote(relaylink.RelayTrackRemoteParams{
		TrackID:  ti.Sid,
		StreamID: "ST_cam",
		RID:      buffer.QuarterResolution,
		Kind:     webrtc.RTPCodecTypeVideo,
		Channel: relaylink.TrackChannelDTO{
			ChannelID:   1,
			MediaConn:   1,
			SSRC:        3001,
			Quality:     livekit.VideoQuality_LOW,
			MimeType:    webrtc.MimeTypeVP8,
			PayloadType: 96,
			ClockRate:   90000,
		},
	})
	_, err := mt.AddRelayReceiver(remote)
	require.NoError(t, err)

	channels := mt.RelayChannels(func() uint32 { return 42 })
	require.Len(t, channels, 1)
	require.Equal(t, uint32(42), channels[0].ChannelID)
	require.Equal(t, uint32(3001), channels[0].SSRC)
	require.Equal(t, livekit.VideoQuality_LOW, channels[0].Quality)
}
