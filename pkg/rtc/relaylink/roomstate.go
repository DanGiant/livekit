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
	"encoding/json"
	"errors"
	"fmt"

	"google.golang.org/protobuf/encoding/protojson"

	"github.com/livekit/livekit-server/pkg/rtc/relaylink/fbs"
	"github.com/livekit/protocol/livekit"
)

var (
	ErrNilParticipant = errors.New("relaylink: nil participant")
	ErrBadEnvelope    = errors.New("relaylink: unexpected envelope body")
)

// RoomSnapshotDTO is the internal form of a RoomSnapshot FlatBuffer body.
type RoomSnapshotDTO struct {
	RoomName     string
	RoomID       uint32
	Participants []*livekit.ParticipantInfo
}

// RoomUpdateDTO is the internal form of a RoomUpdate FlatBuffer body. Metadata and ActiveRecording are authoritative
// for the peer's room view; NumParticipants is informational (the peer keeps its own local+RelayIn count).
type RoomUpdateDTO struct {
	RoomID           uint32
	RoomName         string
	Metadata         string
	ActiveRecording  bool
	NumParticipants  uint32
	EmptyTimeout     uint32
	DepartureTimeout uint32
}

// ParticipantJoinDTO is the internal form of a ParticipantJoin FlatBuffer body.
type ParticipantJoinDTO struct {
	RoomID      uint32
	Participant *livekit.ParticipantInfo
}

// ParticipantUpdateDTO is the internal form of a ParticipantUpdate FlatBuffer body.
type ParticipantUpdateDTO struct {
	RoomID      uint32
	Participant *livekit.ParticipantInfo
}

// ParticipantLeaveDTO is the internal form of a ParticipantLeave FlatBuffer body.
type ParticipantLeaveDTO struct {
	RoomID         uint32
	ParticipantSID livekit.ParticipantID
	Reason         livekit.DisconnectReason
}

func newEnvelope(seq uint64, roomID uint32, bodyType fbs.EnvelopeBody, value interface{}) *fbs.RelayEnvelopeT {
	return &fbs.RelayEnvelopeT{
		Seq:    seq,
		RoomId: roomID,
		Body: &fbs.EnvelopeBodyT{
			Type:  bodyType,
			Value: value,
		},
	}
}

// --- ParticipantInfo mapping ---

func ParticipantInfoToFb(p *livekit.ParticipantInfo) (*fbs.ParticipantInfoFbT, error) {
	if p == nil {
		return nil, ErrNilParticipant
	}

	attrsJSON := ""
	if len(p.Attributes) > 0 {
		b, err := json.Marshal(p.Attributes)
		if err != nil {
			return nil, fmt.Errorf("marshal attributes: %w", err)
		}
		attrsJSON = string(b)
	}

	permJSON := ""
	if p.Permission != nil {
		b, err := protojson.Marshal(p.Permission)
		if err != nil {
			return nil, fmt.Errorf("marshal permission: %w", err)
		}
		permJSON = string(b)
	}

	return &fbs.ParticipantInfoFbT{
		Sid:            p.Sid,
		Identity:       p.Identity,
		Name:           p.Name,
		State:          int8(p.State),
		Metadata:       p.Metadata,
		AttributesJson: attrsJSON,
		PermissionJson: permJSON,
		IsPublisher:    p.IsPublisher,
		Kind:           int8(p.Kind),
	}, nil
}

func ParticipantInfoFromFb(fb *fbs.ParticipantInfoFbT) (*livekit.ParticipantInfo, error) {
	if fb == nil {
		return nil, ErrNilParticipant
	}

	p := &livekit.ParticipantInfo{
		Sid:         fb.Sid,
		Identity:    fb.Identity,
		Name:        fb.Name,
		State:       livekit.ParticipantInfo_State(fb.State),
		Metadata:    fb.Metadata,
		IsPublisher: fb.IsPublisher,
		Kind:        livekit.ParticipantInfo_Kind(fb.Kind),
	}

	if fb.AttributesJson != "" {
		attrs := make(map[string]string)
		if err := json.Unmarshal([]byte(fb.AttributesJson), &attrs); err != nil {
			return nil, fmt.Errorf("unmarshal attributes: %w", err)
		}
		p.Attributes = attrs
	}

	if fb.PermissionJson != "" {
		perm := &livekit.ParticipantPermission{}
		if err := protojson.Unmarshal([]byte(fb.PermissionJson), perm); err != nil {
			return nil, fmt.Errorf("unmarshal permission: %w", err)
		}
		p.Permission = perm
	}

	return p, nil
}

// --- TrackInfo mapping ---

func TrackInfoToFb(t *livekit.TrackInfo) *fbs.TrackInfoFbT {
	if t == nil {
		return nil
	}
	fb := &fbs.TrackInfoFbT{
		Sid:       t.Sid,
		Name:      t.Name,
		Type:      int8(t.Type),
		Source:    int8(t.Source),
		Muted:     t.Muted,
		Width:     t.Width,
		Height:    t.Height,
		Simulcast: t.Simulcast,
		MimeType:  t.MimeType,
	}
	for i, layer := range t.Layers {
		if layer == nil {
			continue
		}
		fb.Layers = append(fb.Layers, &fbs.TrackChannelT{
			ChannelId: uint32(i + 1),
			Ssrc:      layer.Ssrc,
			Quality:   fbs.VideoQuality(layer.Quality),
			MimeType:  t.MimeType,
			Width:     layer.Width,
			Height:    layer.Height,
			Bitrate:   layer.Bitrate,
		})
	}
	return fb
}

func TrackInfoFromFb(fb *fbs.TrackInfoFbT) *livekit.TrackInfo {
	if fb == nil {
		return nil
	}
	t := &livekit.TrackInfo{
		Sid:       fb.Sid,
		Name:      fb.Name,
		Type:      livekit.TrackType(fb.Type),
		Source:    livekit.TrackSource(fb.Source),
		Muted:     fb.Muted,
		Width:     fb.Width,
		Height:    fb.Height,
		Simulcast: fb.Simulcast,
		MimeType:  fb.MimeType,
	}
	for _, ch := range fb.Layers {
		if ch == nil {
			continue
		}
		t.Layers = append(t.Layers, videoLayerFromTrackChannel(ch))
	}
	return t
}

func videoLayerFromTrackChannel(ch *fbs.TrackChannelT) *livekit.VideoLayer {
	return &livekit.VideoLayer{
		Quality: livekit.VideoQuality(ch.Quality),
		Ssrc:    ch.Ssrc,
		Width:   ch.Width,
		Height:  ch.Height,
		Bitrate: ch.Bitrate,
	}
}

func trackPublishToFb(roomID uint32, participantSID string, t *livekit.TrackInfo) *fbs.TrackPublishT {
	fbTrack := TrackInfoToFb(t)
	var channels []*fbs.TrackChannelT
	if fbTrack != nil {
		channels = fbTrack.Layers
	}
	return &fbs.TrackPublishT{
		RoomId:         roomID,
		ParticipantSid: participantSID,
		Track:          fbTrack,
		Channels:       channels,
	}
}

func trackPublishFromFb(tp *fbs.TrackPublishT) *livekit.TrackInfo {
	if tp == nil {
		return nil
	}
	t := TrackInfoFromFb(tp.Track)
	if t == nil {
		return nil
	}
	// Prefer explicit channels when layers were empty on the track table.
	if len(t.Layers) == 0 && len(tp.Channels) > 0 {
		for _, ch := range tp.Channels {
			if ch == nil {
				continue
			}
			t.Layers = append(t.Layers, videoLayerFromTrackChannel(ch))
		}
	}
	return t
}

// --- DisconnectReason mapping (1:1 numeric parity with livekit.DisconnectReason) ---

func EncodeDisconnectReason(r livekit.DisconnectReason) fbs.DisconnectReason {
	fb := fbs.DisconnectReason(r)
	if _, ok := fbs.EnumNamesDisconnectReason[fb]; ok {
		return fb
	}
	return fbs.DisconnectReasonUNKNOWN_REASON
}

func DecodeDisconnectReason(r fbs.DisconnectReason) livekit.DisconnectReason {
	lk := livekit.DisconnectReason(r)
	if _, ok := livekit.DisconnectReason_name[int32(lk)]; ok {
		return lk
	}
	return livekit.DisconnectReason_UNKNOWN_REASON
}

// --- Encode / Decode room-state envelopes ---

// EncodeRoomUpdate builds a RelayEnvelope carrying RoomUpdate for dto.RoomID.
func EncodeRoomUpdate(seq uint64, dto RoomUpdateDTO) *fbs.RelayEnvelopeT {
	return newEnvelope(seq, dto.RoomID, fbs.EnvelopeBodyRoomUpdate, &fbs.RoomUpdateT{
		RoomId:           dto.RoomID,
		RoomName:         dto.RoomName,
		Metadata:         dto.Metadata,
		ActiveRecording:  dto.ActiveRecording,
		NumParticipants:  dto.NumParticipants,
		EmptyTimeout:     dto.EmptyTimeout,
		DepartureTimeout: dto.DepartureTimeout,
	})
}

// DecodeRoomUpdate extracts RoomUpdateDTO from a RelayEnvelope.
func DecodeRoomUpdate(env *fbs.RelayEnvelopeT) (RoomUpdateDTO, error) {
	body, err := envelopeBody[*fbs.RoomUpdateT](env, fbs.EnvelopeBodyRoomUpdate)
	if err != nil {
		return RoomUpdateDTO{}, err
	}
	return RoomUpdateDTO{
		RoomID:           body.RoomId,
		RoomName:         body.RoomName,
		Metadata:         body.Metadata,
		ActiveRecording:  body.ActiveRecording,
		NumParticipants:  body.NumParticipants,
		EmptyTimeout:     body.EmptyTimeout,
		DepartureTimeout: body.DepartureTimeout,
	}, nil
}

func EncodeRoomSnapshot(seq uint64, dto RoomSnapshotDTO) (*fbs.RelayEnvelopeT, error) {
	joins := make([]*fbs.ParticipantJoinT, 0, len(dto.Participants))
	for _, p := range dto.Participants {
		join, err := participantJoinBody(dto.RoomID, p)
		if err != nil {
			return nil, err
		}
		joins = append(joins, join)
	}
	return newEnvelope(seq, dto.RoomID, fbs.EnvelopeBodyRoomSnapshot, &fbs.RoomSnapshotT{
		RoomName:     dto.RoomName,
		RoomId:       dto.RoomID,
		Participants: joins,
	}), nil
}

func DecodeRoomSnapshot(env *fbs.RelayEnvelopeT) (RoomSnapshotDTO, error) {
	body, err := envelopeBody[*fbs.RoomSnapshotT](env, fbs.EnvelopeBodyRoomSnapshot)
	if err != nil {
		return RoomSnapshotDTO{}, err
	}
	dto := RoomSnapshotDTO{
		RoomName: body.RoomName,
		RoomID:   body.RoomId,
	}
	for _, join := range body.Participants {
		p, err := participantFromJoin(join)
		if err != nil {
			return RoomSnapshotDTO{}, err
		}
		dto.Participants = append(dto.Participants, p)
	}
	return dto, nil
}

func EncodeParticipantJoin(seq uint64, dto ParticipantJoinDTO) (*fbs.RelayEnvelopeT, error) {
	body, err := participantJoinBody(dto.RoomID, dto.Participant)
	if err != nil {
		return nil, err
	}
	return newEnvelope(seq, dto.RoomID, fbs.EnvelopeBodyParticipantJoin, body), nil
}

func DecodeParticipantJoin(env *fbs.RelayEnvelopeT) (ParticipantJoinDTO, error) {
	body, err := envelopeBody[*fbs.ParticipantJoinT](env, fbs.EnvelopeBodyParticipantJoin)
	if err != nil {
		return ParticipantJoinDTO{}, err
	}
	p, err := participantFromJoin(body)
	if err != nil {
		return ParticipantJoinDTO{}, err
	}
	return ParticipantJoinDTO{RoomID: body.RoomId, Participant: p}, nil
}

func EncodeParticipantUpdate(seq uint64, dto ParticipantUpdateDTO) (*fbs.RelayEnvelopeT, error) {
	fb, err := ParticipantInfoToFb(dto.Participant)
	if err != nil {
		return nil, err
	}
	return newEnvelope(seq, dto.RoomID, fbs.EnvelopeBodyParticipantUpdate, &fbs.ParticipantUpdateT{
		RoomId:      dto.RoomID,
		Participant: fb,
	}), nil
}

func DecodeParticipantUpdate(env *fbs.RelayEnvelopeT) (ParticipantUpdateDTO, error) {
	body, err := envelopeBody[*fbs.ParticipantUpdateT](env, fbs.EnvelopeBodyParticipantUpdate)
	if err != nil {
		return ParticipantUpdateDTO{}, err
	}
	p, err := ParticipantInfoFromFb(body.Participant)
	if err != nil {
		return ParticipantUpdateDTO{}, err
	}
	return ParticipantUpdateDTO{RoomID: body.RoomId, Participant: p}, nil
}

func EncodeParticipantLeave(seq uint64, dto ParticipantLeaveDTO) *fbs.RelayEnvelopeT {
	return newEnvelope(seq, dto.RoomID, fbs.EnvelopeBodyParticipantLeave, &fbs.ParticipantLeaveT{
		RoomId:         dto.RoomID,
		ParticipantSid: string(dto.ParticipantSID),
		Reason:         EncodeDisconnectReason(dto.Reason),
	})
}

func DecodeParticipantLeave(env *fbs.RelayEnvelopeT) (ParticipantLeaveDTO, error) {
	body, err := envelopeBody[*fbs.ParticipantLeaveT](env, fbs.EnvelopeBodyParticipantLeave)
	if err != nil {
		return ParticipantLeaveDTO{}, err
	}
	return ParticipantLeaveDTO{
		RoomID:         body.RoomId,
		ParticipantSID: livekit.ParticipantID(body.ParticipantSid),
		Reason:         DecodeDisconnectReason(body.Reason),
	}, nil
}

func participantJoinBody(roomID uint32, p *livekit.ParticipantInfo) (*fbs.ParticipantJoinT, error) {
	fb, err := ParticipantInfoToFb(p)
	if err != nil {
		return nil, err
	}
	tracks := make([]*fbs.TrackPublishT, 0, len(p.Tracks))
	for _, t := range p.Tracks {
		tracks = append(tracks, trackPublishToFb(roomID, p.Sid, t))
	}
	return &fbs.ParticipantJoinT{
		RoomId:      roomID,
		Participant: fb,
		Tracks:      tracks,
	}, nil
}

func participantFromJoin(join *fbs.ParticipantJoinT) (*livekit.ParticipantInfo, error) {
	if join == nil {
		return nil, ErrNilParticipant
	}
	p, err := ParticipantInfoFromFb(join.Participant)
	if err != nil {
		return nil, err
	}
	for _, tp := range join.Tracks {
		if t := trackPublishFromFb(tp); t != nil {
			p.Tracks = append(p.Tracks, t)
		}
	}
	return p, nil
}

func envelopeBody[T any](env *fbs.RelayEnvelopeT, want fbs.EnvelopeBody) (T, error) {
	var zero T
	if env == nil || env.Body == nil || env.Body.Type != want {
		return zero, ErrBadEnvelope
	}
	v, ok := env.Body.Value.(T)
	if !ok {
		return zero, ErrBadEnvelope
	}
	return v, nil
}
