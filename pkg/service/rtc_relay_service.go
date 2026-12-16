package service

import (
	"context"
	"errors"
	"time"

	"github.com/livekit/livekit-server/pkg/config"
	"github.com/livekit/livekit-server/pkg/routing"
	"github.com/livekit/livekit-server/pkg/rpc"
	"github.com/livekit/livekit-server/pkg/rtc/relaylink"
	"github.com/livekit/protocol/livekit"
	"github.com/livekit/protocol/logger"
	"github.com/livekit/psrpc"
	"github.com/nats-io/nats.go"
)

var ErrRtcRelayNotEnabled = errors.New("RTC relay is not enabled")
var ErrNatsNotConfigured = errors.New("Nats is not configured")

type RTCRelayService struct {
	natsConn     *nats.Conn
	bus          psrpc.MessageBus
	signalServer *CloudRelaySignalServer
	signalClient *CloudRelaySignalClient

	relaySvcClient rpc.TypedCloudRelayServiceClient
	linkManager    *relaylink.Manager
}

func getNatsConnection(conf *config.NatsConfig) (*nats.Conn, error) {
	if conf == nil {
		return nil, ErrNatsNotConfigured
	}

	if !conf.IsConfigured() {
		return nil, ErrNatsNotConfigured
	}

	option := func(options *nats.Options) error {
		options.AllowReconnect = true
		options.MaxReconnect = -1
		options.ReconnectWait = 15 * time.Second
		return nil
	}

	conn, err := nats.Connect(conf.Address, option)
	return conn, err
}

func getNatsMessageBus(nc *nats.Conn) psrpc.MessageBus {
	return psrpc.NewNatsMessageBus(nc)
}

func NewRTCRelayService(conf config.RtcRelayConfig, node routing.LocalNode, roomManager *RoomManager) (*RTCRelayService, error) {
	if !conf.Enabled {
		return nil, nil
	}
	if !conf.TCP.IsConfigured() {
		return nil, errors.New("RTC relay enabled but TCP is not configured")
	}

	natsConn, err := getNatsConnection(&conf.Nats)
	if err != nil {
		return nil, err
	}

	bus := getNatsMessageBus(natsConn)

	roomName := livekit.RoomName("room.*")
	signalRelayConfig := config.SignalRelayConfig{
		RetryTimeout:     7500 * time.Millisecond,
		MinRetryInterval: 500 * time.Millisecond,
		MaxRetryInterval: 4 * time.Second,
		StreamBufferSize: 1000,
		ConnectAttempts:  3,
	}
	relayAddr := conf.TCP.Advertise
	signalServer, err := NewDefaultCloudRelaySignalServer(node, roomName, bus, signalRelayConfig, roomManager, relayAddr)
	if err != nil {
		return nil, err
	}

	// relay service client
	relaySvcClient, err := rpc.NewTypedCloudRelayServiceClient(node.NodeID(), roomName, bus)
	if err != nil {
		return nil, err
	}

	signalClient, err := NewCloudRelayServiceSignalClientFromTypedClient(node.NodeID(), roomName, bus, signalRelayConfig, relaySvcClient, relayAddr)
	if err != nil {
		//log.Fatalf("create relay service client failed! %v", err)
		return nil, err
	}

	keys := map[string]string{}
	if roomManager != nil && roomManager.config != nil {
		keys = roomManager.config.Keys
	}
	linkManager, err := relaylink.NewManager(relaylink.ManagerParams{
		LocalNodeID: node.NodeID(),
		Config:      conf.TCP,
		Logger:      logger.GetLogger(),
		Keys:        keys,
		OnEnvelope:  roomManager.onRelayEnvelope,
		OnReady:     roomManager.onRelayLinkReady,
		OnClosed:    roomManager.onRelayLinkClosed,
	})
	if err != nil {
		return nil, err
	}

	return &RTCRelayService{
		natsConn:       natsConn,
		bus:            bus,
		signalServer:   signalServer,
		signalClient:   &signalClient,
		relaySvcClient: relaySvcClient,
		linkManager:    linkManager,
	}, nil
}

// Start starts the TCP FlatBuffer relay listener.
// RoomOnline, RoomOffline, and NodeOffline are registered when the signal server
// is constructed. The PeerConnection RoomSignalRelay node topic is not registered.
func (s *RTCRelayService) Start() error {
	if s.linkManager == nil {
		return errors.New("RTC relay TCP link manager is not configured")
	}
	return s.linkManager.Start()
}

// Stop closes the TCP link manager and NATS relay signal server.
func (s *RTCRelayService) Stop() {
	if s.linkManager != nil {
		s.linkManager.Stop()
	}
	if s.signalServer != nil {
		s.signalServer.Stop()
	}
	if s.relaySvcClient != nil {
		s.relaySvcClient.Close()
	}
	if s.natsConn != nil {
		s.natsConn.Close()
	}
}

// BroadcastNodeOffline notifies peer nodes over NATS that this node is shutting down,
// so they immediately drop remote rooms and RelayIns originated by this node.
func (s *RTCRelayService) BroadcastNodeOffline(timeout time.Duration) {
	if s == nil || s.signalClient == nil || *s.signalClient == nil {
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()

	nodes, err := (*s.signalClient).NodeOffline(ctx)
	if err != nil {
		logger.Warnw("relay service NodeOffline broadcast failed", err)
	} else {
		logger.Infow("relay service NodeOffline broadcast completed", "ackedNodes", len(nodes))
	}
	if s.natsConn != nil {
		_ = s.natsConn.FlushTimeout(timeout)
	}
}

func (s *RTCRelayService) LinkManager() *relaylink.Manager {
	return s.linkManager
}
