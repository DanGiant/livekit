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

package config

import (
	"flag"
	"testing"

	"github.com/stretchr/testify/require"
	"github.com/urfave/cli/v2"

	"github.com/livekit/livekit-server/pkg/config/configtest"
)

func TestConfig_UnmarshalKeys(t *testing.T) {
	conf, err := NewConfig("", true, nil, nil)
	require.NoError(t, err)

	require.NoError(t, conf.unmarshalKeys("key1: secret1"))
	require.Equal(t, "secret1", conf.Keys["key1"])
}

func TestConfig_DefaultsKept(t *testing.T) {
	const content = `room:
  empty_timeout: 10`
	conf, err := NewConfig(content, true, nil, nil)
	require.NoError(t, err)
	require.Equal(t, true, conf.Room.AutoCreate)
	require.Equal(t, uint32(10), conf.Room.EmptyTimeout)
}

func TestConfig_RtcRelayTCP(t *testing.T) {
	conf, err := NewConfig("", true, nil, nil)
	require.NoError(t, err)
	require.False(t, conf.RtcRelay.Enabled)
	require.Equal(t, "0.0.0.0:7890", conf.RtcRelay.TCP.Listen)
	require.Equal(t, 2, conf.RtcRelay.TCP.VideoConnections)
	require.Equal(t, 100, conf.RtcRelay.TCP.Backpressure.SoftDelayMs)
	require.Equal(t, int64(8<<20), conf.RtcRelay.TCP.Backpressure.MaxQueueBytes)

	const content = `rtc_relay:
  enabled: true
  nats:
    address: nats://10.0.0.10:4222
  tcp:
    listen: 127.0.0.1:7900
    advertise: 10.0.0.21:7900
    video_connections: 3
    tls:
      cert_file: /etc/livekit/relay.crt
      key_file: /etc/livekit/relay.key
      ca_file: /etc/livekit/relay-ca.crt
    backpressure:
      soft_delay_ms: 50
      hard_delay_ms: 200
      disconnect_delay_ms: 800
      max_queue_bytes: 1048576`
	conf, err = NewConfig(content, true, nil, nil)
	require.NoError(t, err)
	require.True(t, conf.RtcRelay.Enabled)
	require.Equal(t, "nats://10.0.0.10:4222", conf.RtcRelay.Nats.Address)
	require.True(t, conf.RtcRelay.TCP.IsConfigured())
	require.Equal(t, "127.0.0.1:7900", conf.RtcRelay.TCP.Listen)
	require.Equal(t, "10.0.0.21:7900", conf.RtcRelay.TCP.Advertise)
	require.Equal(t, 3, conf.RtcRelay.TCP.VideoConnections)
	require.True(t, conf.RtcRelay.TCP.TLS.IsConfigured())
	require.Equal(t, "/etc/livekit/relay-ca.crt", conf.RtcRelay.TCP.TLS.CAFile)
	require.Equal(t, 50, conf.RtcRelay.TCP.Backpressure.SoftDelayMs)
	require.Equal(t, 200, conf.RtcRelay.TCP.Backpressure.HardDelayMs)
	require.Equal(t, 800, conf.RtcRelay.TCP.Backpressure.DisconnectDelayMs)
	require.Equal(t, int64(1048576), conf.RtcRelay.TCP.Backpressure.MaxQueueBytes)
}

func TestConfig_UnknownKeys(t *testing.T) {
	const content = `unknown: 10
room:
  empty_timeout: 10`
	_, err := NewConfig(content, true, nil, nil)
	require.Error(t, err)
}

func TestGeneratedFlags(t *testing.T) {
	generatedFlags, err := GenerateCLIFlags(nil, false)
	require.NoError(t, err)

	app := cli.NewApp()
	app.Name = "test"
	app.Flags = append(app.Flags, generatedFlags...)

	set := flag.NewFlagSet("test", 0)
	set.Bool("rtc.use_ice_lite", true, "")                     // bool
	set.String("redis.address", "localhost:6379", "")          // string
	set.Uint("prometheus.port", 9999, "")                      // uint32
	set.Bool("rtc.allow_tcp_fallback", true, "")               // pointer
	set.Bool("rtc.reconnect_on_publication_error", true, "")   // pointer
	set.Bool("rtc.reconnect_on_subscription_error", false, "") // pointer

	c := cli.NewContext(app, set, nil)
	conf, err := NewConfig("", true, c, nil)
	require.NoError(t, err)

	require.True(t, conf.RTC.UseICELite)
	require.Equal(t, "localhost:6379", conf.Redis.Address)
	require.Equal(t, uint32(9999), conf.Prometheus.Port)

	require.NotNil(t, conf.RTC.AllowTCPFallback)
	require.True(t, *conf.RTC.AllowTCPFallback)

	require.NotNil(t, conf.RTC.ReconnectOnPublicationError)
	require.True(t, *conf.RTC.ReconnectOnPublicationError)

	require.NotNil(t, conf.RTC.ReconnectOnSubscriptionError)
	require.False(t, *conf.RTC.ReconnectOnSubscriptionError)
}

func TestYAMLTag(t *testing.T) {
	require.NoError(t, configtest.CheckYAMLTags(Config{}))
}
