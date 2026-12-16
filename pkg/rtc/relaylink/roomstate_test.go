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
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/livekit/livekit-server/pkg/rtc/relaylink/fbs"
	"github.com/livekit/protocol/livekit"
)

func sampleParticipant() *livekit.ParticipantInfo {
	return &livekit.ParticipantInfo{
		Sid:      "PA_abc",
		Identity: "alice",
		Name:     "Alice",
		State:    livekit.ParticipantInfo_ACTIVE,
		Metadata: `{"role":"host"}`,
		Attributes: map[string]string{
			"team": "red",
		},
		Permission: &livekit.ParticipantPermission{
			CanSubscribe:   true,
			CanPublish:     true,
			CanPublishData: true,
		},
		IsPublisher: true,
		Kind:        livekit.ParticipantInfo_STANDARD,
		Tracks: []*livekit.TrackInfo{
			{
				Sid:       "TR_cam",
				Name:      "camera",
				Type:      livekit.TrackType_VIDEO,
				Source:    livekit.TrackSource_CAMERA,
				Muted:     false,
				Width:     1280,
				Height:    720,
				Simulcast: true,
				MimeType:  "video/VP8",
				Layers: []*livekit.VideoLayer{
					{Quality: livekit.VideoQuality_LOW, Width: 320, Height: 180, Bitrate: 160000, Ssrc: 111},
					{Quality: livekit.VideoQuality_HIGH, Width: 1280, Height: 720, Bitrate: 1700000, Ssrc: 222},
				},
			},
			{
				Sid:      "TR_mic",
				Name:     "mic",
				Type:     livekit.TrackType_AUDIO,
				Source:   livekit.TrackSource_MICROPHONE,
				MimeType: "audio/opus",
			},
		},
	}
}

func roundTripEnvelope(t *testing.T, env *fbs.RelayEnvelopeT) *fbs.RelayEnvelopeT {
	t.Helper()
	var buf bytes.Buffer
	require.NoError(t, WriteEnvelope(&buf, env))
	out, err := ReadEnvelope(&buf)
	require.NoError(t, err)
	return out
}

func TestParticipantInfo_RoundTrip(t *testing.T) {
	in := sampleParticipant()
	fb, err := ParticipantInfoToFb(in)
	require.NoError(t, err)

	out, err := ParticipantInfoFromFb(fb)
	require.NoError(t, err)
	require.Equal(t, in.Sid, out.Sid)
	require.Equal(t, in.Identity, out.Identity)
	require.Equal(t, in.Name, out.Name)
	require.Equal(t, in.State, out.State)
	require.Equal(t, in.Metadata, out.Metadata)
	require.Equal(t, in.Attributes, out.Attributes)
	require.Equal(t, in.IsPublisher, out.IsPublisher)
	require.Equal(t, in.Kind, out.Kind)
	require.NotNil(t, out.Permission)
	require.True(t, out.Permission.CanPublish)
	require.True(t, out.Permission.CanSubscribe)
	require.True(t, out.Permission.CanPublishData)
}

func TestTrackInfo_RoundTrip(t *testing.T) {
	in := sampleParticipant().Tracks[0]
	fb := TrackInfoToFb(in)
	out := TrackInfoFromFb(fb)
	require.Equal(t, in.Sid, out.Sid)
	require.Equal(t, in.Name, out.Name)
	require.Equal(t, in.Type, out.Type)
	require.Equal(t, in.Source, out.Source)
	require.Equal(t, in.Width, out.Width)
	require.Equal(t, in.Height, out.Height)
	require.Equal(t, in.Simulcast, out.Simulcast)
	require.Equal(t, in.MimeType, out.MimeType)
	require.Len(t, out.Layers, 2)
	require.Equal(t, livekit.VideoQuality_LOW, out.Layers[0].Quality)
	require.Equal(t, uint32(111), out.Layers[0].Ssrc)
	require.Equal(t, uint32(320), out.Layers[0].Width)
	require.Equal(t, uint32(180), out.Layers[0].Height)
	require.Equal(t, uint32(160000), out.Layers[0].Bitrate)
	require.Equal(t, livekit.VideoQuality_HIGH, out.Layers[1].Quality)
	require.Equal(t, uint32(1280), out.Layers[1].Width)
	require.Equal(t, uint32(720), out.Layers[1].Height)
	require.Equal(t, uint32(1700000), out.Layers[1].Bitrate)
}

func TestEncodeDecode_RoomUpdate(t *testing.T) {
	in := RoomUpdateDTO{
		RoomID:           11,
		RoomName:         "shared",
		Metadata:         "room-meta",
		ActiveRecording:  true,
		NumParticipants:  3,
		EmptyTimeout:     300,
		DepartureTimeout: 20,
	}
	env := EncodeRoomUpdate(4, in)
	require.Equal(t, fbs.EnvelopeBodyRoomUpdate, env.Body.Type)
	require.Equal(t, uint32(11), env.RoomId)

	decoded, err := DecodeRoomUpdate(roundTripEnvelope(t, env))
	require.NoError(t, err)
	require.Equal(t, in, decoded)

	_, err = DecodeRoomUpdate(EncodeParticipantLeave(0, ParticipantLeaveDTO{RoomID: 1, ParticipantSID: "PA_x"}))
	require.ErrorIs(t, err, ErrBadEnvelope)
}

func TestEncodeDecode_RoomSnapshot(t *testing.T) {
	in := RoomSnapshotDTO{
		RoomName:     "demo",
		RoomID:       7,
		Participants: []*livekit.ParticipantInfo{sampleParticipant()},
	}
	env, err := EncodeRoomSnapshot(10, in)
	require.NoError(t, err)
	require.Equal(t, fbs.EnvelopeBodyRoomSnapshot, env.Body.Type)

	decoded, err := DecodeRoomSnapshot(roundTripEnvelope(t, env))
	require.NoError(t, err)
	require.Equal(t, in.RoomName, decoded.RoomName)
	require.Equal(t, in.RoomID, decoded.RoomID)
	require.Len(t, decoded.Participants, 1)

	p := decoded.Participants[0]
	require.Equal(t, "alice", p.Identity)
	require.Equal(t, "PA_abc", p.Sid)
	require.Len(t, p.Tracks, 2)
	require.Equal(t, "TR_cam", p.Tracks[0].Sid)
	require.Len(t, p.Tracks[0].Layers, 2)
	require.Equal(t, "TR_mic", p.Tracks[1].Sid)
}

func TestEncodeDecode_ParticipantJoin(t *testing.T) {
	in := ParticipantJoinDTO{
		RoomID:      3,
		Participant: sampleParticipant(),
	}
	env, err := EncodeParticipantJoin(1, in)
	require.NoError(t, err)

	decoded, err := DecodeParticipantJoin(roundTripEnvelope(t, env))
	require.NoError(t, err)
	require.Equal(t, in.RoomID, decoded.RoomID)
	require.Equal(t, "alice", decoded.Participant.Identity)
	require.Len(t, decoded.Participant.Tracks, 2)
	require.Equal(t, map[string]string{"team": "red"}, decoded.Participant.Attributes)
}

func TestEncodeDecode_ParticipantUpdate(t *testing.T) {
	p := sampleParticipant()
	p.Tracks = nil // updates carry info only
	p.Name = "Alice Updated"
	p.Metadata = "new-meta"

	in := ParticipantUpdateDTO{RoomID: 9, Participant: p}
	env, err := EncodeParticipantUpdate(2, in)
	require.NoError(t, err)

	decoded, err := DecodeParticipantUpdate(roundTripEnvelope(t, env))
	require.NoError(t, err)
	require.Equal(t, uint32(9), decoded.RoomID)
	require.Equal(t, "Alice Updated", decoded.Participant.Name)
	require.Equal(t, "new-meta", decoded.Participant.Metadata)
	require.Equal(t, livekit.ParticipantInfo_ACTIVE, decoded.Participant.State)
}

func TestEncodeDecode_ParticipantLeave(t *testing.T) {
	in := ParticipantLeaveDTO{
		RoomID:         4,
		ParticipantSID: "PA_abc",
		Reason:         livekit.DisconnectReason_CLIENT_INITIATED,
	}
	env := EncodeParticipantLeave(3, in)
	decoded, err := DecodeParticipantLeave(roundTripEnvelope(t, env))
	require.NoError(t, err)
	require.Equal(t, in.RoomID, decoded.RoomID)
	require.Equal(t, in.ParticipantSID, decoded.ParticipantSID)
	require.Equal(t, livekit.DisconnectReason_CLIENT_INITIATED, decoded.Reason)
}

func TestDisconnectReason_Mapping(t *testing.T) {
	for val := range livekit.DisconnectReason_name {
		lk := livekit.DisconnectReason(val)
		fb := EncodeDisconnectReason(lk)
		require.Equal(t, fbs.DisconnectReason(val), fb, "encode %v", lk)
		require.Equal(t, lk, DecodeDisconnectReason(fb), "decode %v", fb)
	}
	require.Equal(t, fbs.DisconnectReasonUNKNOWN_REASON, EncodeDisconnectReason(livekit.DisconnectReason(99)))
	require.Equal(t, livekit.DisconnectReason_UNKNOWN_REASON, DecodeDisconnectReason(fbs.DisconnectReason(99)))
}

func TestDecode_WrongBodyType(t *testing.T) {
	env := EncodeParticipantLeave(1, ParticipantLeaveDTO{RoomID: 1, ParticipantSID: "PA_x"})
	_, err := DecodeRoomSnapshot(env)
	require.ErrorIs(t, err, ErrBadEnvelope)
	_, err = DecodeParticipantJoin(env)
	require.ErrorIs(t, err, ErrBadEnvelope)
}
