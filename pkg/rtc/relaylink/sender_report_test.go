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
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/livekit/livekit-server/pkg/rtc/relaylink/fbs"
)

func TestSenderReport_RoundTrip(t *testing.T) {
	in := SenderReportDTO{
		ChannelID: 7,
		RTPTime:   90000,
		NTPTime:   0xE1A2B3C4D5E6F708,
		Packets:   1200,
		Octets:    987654,
	}
	env := EncodeSenderReport(5, 42, in)
	require.Equal(t, fbs.EnvelopeBodySenderReport, env.Body.Type)
	require.Equal(t, uint32(42), env.RoomId)

	out, err := DecodeSenderReport(roundTripEnvelope(t, env))
	require.NoError(t, err)
	require.Equal(t, in, out)
}

func TestSenderReport_WrongBodyType(t *testing.T) {
	env := EncodeKeyFrameRequest(1, 1, KeyFrameRequestDTO{ChannelID: 2})
	_, err := DecodeSenderReport(env)
	require.ErrorIs(t, err, ErrBadEnvelope)
}
