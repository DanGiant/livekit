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
	"testing"

	"github.com/pion/rtcp"
	"github.com/stretchr/testify/require"

	"github.com/livekit/livekit-server/pkg/rtc/relaylink"
)

// Only a PLI or FIR of a relayed track's SSRC becomes a KeyFrameRequest for its channel. Other RTCP is dropped.
func TestRelayRTCP_ForwardsKeyFrameRequestsToChannel(t *testing.T) {
	var requested []uint32
	p := &ParticipantImpl{params: ParticipantParams{
		RelayKeyFrameRequest: func(channelID uint32) { requested = append(requested, channelID) },
	}}
	handler := p.relayRTCP([]relaylink.TrackChannelDTO{
		{ChannelID: 3, SSRC: 1001},
		{ChannelID: 4, SSRC: 1002},
	})

	handler([]rtcp.Packet{
		&rtcp.ReceiverReport{SSRC: 1},
		&rtcp.PictureLossIndication{SenderSSRC: 9, MediaSSRC: 1001},
		&rtcp.FullIntraRequest{FIR: []rtcp.FIREntry{{SSRC: 1002}}},
		&rtcp.PictureLossIndication{SenderSSRC: 9, MediaSSRC: 555},
	})
	require.Equal(t, []uint32{3, 4}, requested)
}

// Without a callback there is nowhere to send the request, so RTCP is simply dropped.
func TestRelayRTCP_NoCallbackDropsFeedback(t *testing.T) {
	p := &ParticipantImpl{}
	handler := p.relayRTCP([]relaylink.TrackChannelDTO{{ChannelID: 3, SSRC: 1001}})
	require.NotPanics(t, func() {
		handler([]rtcp.Packet{&rtcp.PictureLossIndication{MediaSSRC: 1001}})
	})
}
