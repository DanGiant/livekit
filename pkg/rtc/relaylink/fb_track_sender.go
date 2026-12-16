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
	"errors"
	"sync"
	"time"

	"github.com/pion/rtp"
	"github.com/pion/webrtc/v4/pkg/media"
	"go.uber.org/atomic"

	"github.com/livekit/livekit-server/pkg/rtc/relaylink/fbs"
	"github.com/livekit/livekit-server/pkg/sfu"
)

var (
	ErrTrackSenderNotBound     = errors.New("relaylink: FbTrackSender not bound")
	ErrTrackSenderClosed       = errors.New("relaylink: FbTrackSender closed")
	ErrWriteSampleNotSupported = errors.New("relaylink: WriteSample is not used for FlatBuffer media relay")
	ErrNilMediaWriter          = errors.New("relaylink: nil MediaWriter")
	ErrNilRTPPacket            = errors.New("relaylink: nil RTP packet")
)

// MediaWriter is the Link subset FbTrackSender needs: readiness and a media-conn write path.
// *Link implements it. Tests can substitute a recorder.
type MediaWriter interface {
	IsReady() bool
	WriteMedia(index int, env *fbs.RelayEnvelopeT) error
	WriteMediaPayload(index int, payload []byte) error
	// WriteMediaRTP queues a MediaRtp payload that may be dropped under backpressure unless it is a keyframe
	WriteMediaRTP(index int, payload []byte, keyframe bool) error
}

var (
	// Ensure FbTrackSender satisfies the SFU LocalTrackSender that RelayDownTrack writes into.
	_ sfu.LocalTrackSender = (*FbTrackSender)(nil)
	_ MediaWriter          = (*Link)(nil)
)

// FbTrackSenderParams configures one layer's FlatBuffer RTP sender on a RelayLink.
type FbTrackSenderParams struct {
	Writer    MediaWriter
	ChannelID uint32
	// MediaConn is the media TCP index (0 = audio, 1.. = video).
	MediaConn int
	Layer     byte
	RoomID    uint32
}

// FbTrackSender implements sfu.LocalTrackSender by packing each RTP packet into a MediaRtp
// FlatBuffer and writing it on the chosen media connection. Builders are pooled.
//
// IsBound is true only when the writer is ready and SetBound(true) was called (TrackPublish
// confirmed by a later step). WriteSample is unused for relay and returns an error.
//
// Under backpressure a video packet that is not a keyframe may be dropped. The sender then sends nothing more for
// the layer until a keyframe, so the peer never decodes across the gap; the drop is reported as
// sfu.ErrPacketDroppedAwaitingKeyFrame. Audio is never dropped.
type FbTrackSender struct {
	writer    MediaWriter
	channelID uint32
	mediaConn int
	layer     byte
	roomID    uint32

	bound  atomic.Bool
	closed atomic.Bool
	seq    atomic.Uint64

	// awaitingKeyFrame is set after a drop, until the next keyframe is sent
	awaitingKeyFrame atomic.Bool

	rtpBufPool sync.Pool
}

// NewFbTrackSender builds a sender for one TrackChannel / layer.
func NewFbTrackSender(params FbTrackSenderParams) (*FbTrackSender, error) {
	if params.Writer == nil {
		return nil, ErrNilMediaWriter
	}
	if params.MediaConn < 0 {
		return nil, ErrMediaIndexOutOfRange
	}
	s := &FbTrackSender{
		writer:    params.Writer,
		channelID: params.ChannelID,
		mediaConn: params.MediaConn,
		layer:     params.Layer,
		roomID:    params.RoomID,
	}
	s.rtpBufPool.New = func() any {
		b := make([]byte, 1500)
		return &b
	}
	return s, nil
}

// SetBound marks the track as published on the peer (TrackPublish confirmed / first KeyFrameRequest).
func (s *FbTrackSender) SetBound(bound bool) {
	s.bound.Store(bound)
}

// IsBound reports whether RTP may be written: the sender is open, marked bound, and the link is ready.
func (s *FbTrackSender) IsBound() bool {
	return !s.closed.Load() && s.bound.Load() && s.writer != nil && s.writer.IsReady()
}

// Close stops further writes. Idempotent.
func (s *FbTrackSender) Close() {
	s.closed.Store(true)
	s.bound.Store(false)
}

// WriteRTP marshals p into a MediaRtp FlatBuffer and writes it on the media connection.
func (s *FbTrackSender) WriteRTP(p *rtp.Packet, opts *sfu.SampleWriteOptions) error {
	if s.closed.Load() {
		return ErrTrackSenderClosed
	}
	if !s.IsBound() {
		return ErrTrackSenderNotBound
	}
	if p == nil {
		return ErrNilRTPPacket
	}

	keyframe := false
	if opts != nil {
		keyframe = opts.KeyFrame
	}
	droppable := s.mediaConn != audioMediaIndex
	if droppable && !keyframe && s.awaitingKeyFrame.Load() {
		// nothing but a keyframe may follow a drop: the peer cannot decode across the gap
		return sfu.ErrPacketDroppedAwaitingKeyFrame
	}

	bufPtr := s.rtpBufPool.Get().(*[]byte)
	buf := *bufPtr
	size := p.MarshalSize()
	if cap(buf) < size {
		buf = make([]byte, size)
		*bufPtr = buf
	}
	n, err := p.MarshalTo(buf[:size])
	if err != nil {
		s.rtpBufPool.Put(bufPtr)
		return err
	}
	rtpBytes := buf[:n]

	dto := MediaRtpDTO{
		ChannelID:  s.channelID,
		SendTimeUs: uint64(time.Now().UnixMicro()),
		Layer:      s.layer,
		Keyframe:   keyframe,
		Marker:     p.Marker,
		RTPPacket:  rtpBytes,
	}

	builder := acquireBuilder()
	payload, err := encodeMediaRtpPayload(builder, s.seq.Inc(), s.roomID, dto)
	// CreateByteVector copied rtpBytes into the builder; the marshal buffer can return to the pool.
	s.rtpBufPool.Put(bufPtr)
	if err != nil {
		releaseBuilder(builder)
		return err
	}

	writeErr := s.writer.WriteMediaRTP(s.mediaConn, payload, keyframe)
	releaseBuilder(builder)

	switch {
	case errors.Is(writeErr, ErrMediaBackpressure):
		s.awaitingKeyFrame.Store(true)
		return sfu.ErrPacketDroppedAwaitingKeyFrame
	case writeErr == nil && keyframe:
		s.awaitingKeyFrame.Store(false)
	}
	return writeErr
}

// WriteSenderReport sends an RTCP sender report of the layer on the media connection of its RTP. The media
// connection keeps it in order with the packets it describes. ChannelID is set by the sender.
func (s *FbTrackSender) WriteSenderReport(dto SenderReportDTO) error {
	if s.closed.Load() {
		return ErrTrackSenderClosed
	}
	if !s.IsBound() {
		return ErrTrackSenderNotBound
	}
	dto.ChannelID = s.channelID
	return s.writer.WriteMedia(s.mediaConn, EncodeSenderReport(s.seq.Inc(), s.roomID, dto))
}

// WriteSample is unused for FlatBuffer media relay.
func (s *FbTrackSender) WriteSample(_ media.Sample, _ *sfu.SampleWriteOptions) error {
	return ErrWriteSampleNotSupported
}
