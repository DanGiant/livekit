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
	"bytes"
	"context"
	"net"
	"sync"
	"testing"
	"time"

	"github.com/pion/rtp"
	"github.com/pion/webrtc/v4/pkg/media"
	"github.com/stretchr/testify/require"

	"github.com/livekit/protocol/livekit"

	"github.com/livekit/livekit-server/pkg/config"
	"github.com/livekit/livekit-server/pkg/rtc/relaylink/fbs"
	"github.com/livekit/livekit-server/pkg/sfu"
)

// recordingMediaWriter captures MediaRtp payloads written by FbTrackSender.
type recordingMediaWriter struct {
	ready bool
	lock  sync.Mutex
	raw   [][]byte
}

func (r *recordingMediaWriter) IsReady() bool { return r.ready }

func (r *recordingMediaWriter) WriteMedia(index int, env *fbs.RelayEnvelopeT) error {
	payload, err := EncodeEnvelope(env)
	if err != nil {
		return err
	}
	return r.WriteMediaPayload(index, payload)
}

func (r *recordingMediaWriter) WriteMediaRTP(index int, payload []byte, _ bool) error {
	return r.WriteMediaPayload(index, payload)
}

func (r *recordingMediaWriter) WriteMediaPayload(_ int, payload []byte) error {
	r.lock.Lock()
	defer r.lock.Unlock()
	cp := make([]byte, len(payload))
	copy(cp, payload)
	r.raw = append(r.raw, cp)
	return nil
}

func (r *recordingMediaWriter) count() int {
	r.lock.Lock()
	defer r.lock.Unlock()
	return len(r.raw)
}

func (r *recordingMediaWriter) last() *fbs.RelayEnvelopeT {
	r.lock.Lock()
	defer r.lock.Unlock()
	env, err := DecodeEnvelope(r.raw[len(r.raw)-1])
	if err != nil {
		return nil
	}
	return env
}

func TestEncodeDecodeMediaRtp(t *testing.T) {
	env := EncodeMediaRtp(7, 99, MediaRtpDTO{
		ChannelID:  3,
		SendTimeUs: 12345,
		Layer:      1,
		Keyframe:   true,
		Marker:     true,
		RTPPacket:  []byte{0x80, 0x11, 0x00, 0x01},
	})
	require.Equal(t, fbs.EnvelopeBodyMediaRtp, env.Body.Type)

	dto, err := DecodeMediaRtp(env)
	require.NoError(t, err)
	require.Equal(t, uint32(3), dto.ChannelID)
	require.Equal(t, uint64(12345), dto.SendTimeUs)
	require.Equal(t, byte(1), dto.Layer)
	require.True(t, dto.Keyframe)
	require.True(t, dto.Marker)
	require.Equal(t, []byte{0x80, 0x11, 0x00, 0x01}, dto.RTPPacket)
}

func TestFbTrackSender_WriteRTP(t *testing.T) {
	w := &recordingMediaWriter{ready: true}
	sender, err := NewFbTrackSender(FbTrackSenderParams{
		Writer:    w,
		ChannelID: 11,
		MediaConn: 0,
		Layer:     0,
		RoomID:    RoomID("room"),
	})
	require.NoError(t, err)

	require.False(t, sender.IsBound())
	pkt := &rtp.Packet{
		Header: rtp.Header{
			Version:        2,
			PayloadType:    111,
			SequenceNumber: 42,
			Timestamp:      1000,
			SSRC:           0xabc,
			Marker:         true,
		},
		Payload: []byte{1, 2, 3, 4},
	}
	require.ErrorIs(t, sender.WriteRTP(pkt, nil), ErrTrackSenderNotBound)

	sender.SetBound(true)
	require.True(t, sender.IsBound())
	require.NoError(t, sender.WriteRTP(pkt, &sfu.SampleWriteOptions{KeyFrame: true}))
	require.Equal(t, 1, w.count())

	env := w.last()
	require.NotNil(t, env)
	require.Equal(t, RoomID("room"), env.RoomId)
	require.Equal(t, fbs.EnvelopeBodyMediaRtp, env.Body.Type)

	dto, err := DecodeMediaRtp(env)
	require.NoError(t, err)
	require.Equal(t, uint32(11), dto.ChannelID)
	require.Equal(t, byte(0), dto.Layer)
	require.True(t, dto.Marker)
	require.True(t, dto.Keyframe)
	require.NotZero(t, dto.SendTimeUs)

	var roundTrip rtp.Packet
	require.NoError(t, roundTrip.Unmarshal(dto.RTPPacket))
	require.Equal(t, pkt.PayloadType, roundTrip.PayloadType)
	require.Equal(t, pkt.SequenceNumber, roundTrip.SequenceNumber)
	require.Equal(t, pkt.Timestamp, roundTrip.Timestamp)
	require.Equal(t, pkt.SSRC, roundTrip.SSRC)
	require.Equal(t, pkt.Payload, roundTrip.Payload)
	require.True(t, roundTrip.Marker)

	require.ErrorIs(t, sender.WriteSample(media.Sample{}, nil), ErrWriteSampleNotSupported)

	sender.Close()
	require.False(t, sender.IsBound())
	require.ErrorIs(t, sender.WriteRTP(pkt, nil), ErrTrackSenderClosed)
}

func TestFbTrackSender_NilWriter(t *testing.T) {
	_, err := NewFbTrackSender(FbTrackSenderParams{ChannelID: 1})
	require.ErrorIs(t, err, ErrNilMediaWriter)
}

// End-to-end: FbTrackSender writes MediaRtp on a real Link media connection; the peer reads it.
func TestFbTrackSender_WriteRTPOverLink(t *testing.T) {
	smallID := livekit.NodeID("ND_fb_a")
	largeID := livekit.NodeID("ND_fb_z")
	keys := testKeys()

	ln, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	listenAddr := ln.Addr().String()
	require.NoError(t, ln.Close())

	// the acceptor's media reader consumes the media connection, so the envelope is observed via OnEnvelope
	received := make(chan *fbs.RelayEnvelopeT, 4)
	acceptor, err := NewManager(ManagerParams{
		LocalNodeID: largeID,
		Config: config.RelayTCPConfig{
			Listen:           listenAddr,
			VideoConnections: 1,
		},
		Keys: keys,
		OnEnvelope: func(_ *Link, env *fbs.RelayEnvelopeT) {
			received <- env
		},
	})
	require.NoError(t, err)
	require.NoError(t, acceptor.Start())
	defer acceptor.Stop()

	dialer, err := NewManager(ManagerParams{
		LocalNodeID: smallID,
		Config: config.RelayTCPConfig{
			VideoConnections: 1,
		},
		Keys: keys,
	})
	require.NoError(t, err)
	defer dialer.Stop()

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	link, err := dialer.Dial(ctx, largeID, listenAddr)
	require.NoError(t, err)
	require.True(t, link.IsReady())

	require.Eventually(t, func() bool {
		peer := acceptor.Get(smallID)
		return peer != nil && peer.IsReady()
	}, 5*time.Second, 10*time.Millisecond)

	sender, err := NewFbTrackSender(FbTrackSenderParams{
		Writer:    link,
		ChannelID: 5,
		MediaConn: 0,
		Layer:     0,
		RoomID:    RoomID("audio"),
	})
	require.NoError(t, err)
	sender.SetBound(true)

	pkt := &rtp.Packet{
		Header:  rtp.Header{Version: 2, PayloadType: 111, SequenceNumber: 9, Timestamp: 99, SSRC: 7},
		Payload: []byte{9, 8, 7},
	}
	require.NoError(t, sender.WriteRTP(pkt, nil))

	var env *fbs.RelayEnvelopeT
	select {
	case env = <-received:
	case <-time.After(5 * time.Second):
		require.FailNow(t, "MediaRtp not received on media connection")
	}
	dto, err := DecodeMediaRtp(env)
	require.NoError(t, err)
	require.Equal(t, uint32(5), dto.ChannelID)
	var got rtp.Packet
	require.NoError(t, got.Unmarshal(dto.RTPPacket))
	require.Equal(t, pkt.Payload, got.Payload)
	require.Equal(t, pkt.SequenceNumber, got.SequenceNumber)
}

func TestEncodeMediaRtpPayload_MatchesEncodeEnvelope(t *testing.T) {
	dto := MediaRtpDTO{
		ChannelID:  2,
		SendTimeUs: 50,
		Layer:      1,
		Marker:     true,
		RTPPacket:  []byte{0xaa, 0xbb},
	}
	env := EncodeMediaRtp(3, 10, dto)
	viaT, err := EncodeEnvelope(env)
	require.NoError(t, err)

	builder := acquireBuilder()
	defer releaseBuilder(builder)
	viaDirect, err := encodeMediaRtpPayload(builder, 3, 10, dto)
	require.NoError(t, err)

	// both decode to the same logical MediaRtp
	a, err := DecodeEnvelope(viaT)
	require.NoError(t, err)
	b, err := DecodeEnvelope(append([]byte(nil), viaDirect...))
	require.NoError(t, err)
	da, err := DecodeMediaRtp(a)
	require.NoError(t, err)
	db, err := DecodeMediaRtp(b)
	require.NoError(t, err)
	require.Equal(t, da, db)

	// WriteEnvelopePayload round-trip still works with the direct payload
	var buf bytes.Buffer
	require.NoError(t, WriteEnvelopePayload(&buf, viaDirect))
	out, err := ReadEnvelope(&buf)
	require.NoError(t, err)
	dtoOut, err := DecodeMediaRtp(out)
	require.NoError(t, err)
	require.Equal(t, dto, dtoOut)
}
