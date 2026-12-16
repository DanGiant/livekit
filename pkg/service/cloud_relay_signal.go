package service

import (
	"context"
	"github.com/livekit/livekit-server/pkg/config"
	"github.com/livekit/livekit-server/pkg/routing"
	"github.com/livekit/livekit-server/pkg/rpc"
	"github.com/livekit/protocol/livekit"
	"github.com/livekit/protocol/logger"
	lrpc "github.com/livekit/protocol/rpc"
	"github.com/livekit/psrpc"
	"github.com/livekit/psrpc/pkg/middleware"
	"go.uber.org/atomic"
	"log"
	"time"
)

// RemoteRelayNode is a peer SFU discovered via RoomOnline, including its TCP relay advertise address.
type RemoteRelayNode struct {
	NodeID    livekit.NodeID
	RelayAddr string
}

//counterfeiter:generate . SessionHandler
type RelaySessionHandler interface {
	Logger(ctx context.Context) logger.Logger

	HandleRoomOnline(ctx context.Context, roomName livekit.RoomName, fromNode livekit.NodeID, isServerNode bool, relayAddr string) error

	HandleRoomOffline(ctx context.Context, roomName livekit.RoomName, fromNode livekit.NodeID) error

	HandleNodeOffline(ctx context.Context, fromNode livekit.NodeID) error
}

type defaultRelaySessionHandler struct {
	currentNode routing.LocalNode
	currentRoom livekit.RoomName
	roomManager *RoomManager
}

func (s *defaultRelaySessionHandler) Logger(ctx context.Context) logger.Logger {
	return logger.GetLogger()
}

func (s *defaultRelaySessionHandler) HandleRoomOnline(ctx context.Context, roomName livekit.RoomName, remoteNode livekit.NodeID, isServerNode bool, relayAddr string) error {

	logger.Infow("HandleRoomOnline", "roomName", roomName,
		"localNodeID", s.roomManager.currentNode.NodeID(), "remoteNodeID", remoteNode, "relayAddr", relayAddr)

	if s.roomManager.currentNode.NodeID() == remoteNode {
		logger.Infow("loopback request, abandoned!", "roomName", roomName,
			"localNodeID", s.roomManager.currentNode.NodeID(), "remoteNodeID", remoteNode)
		return ErrRoomNotFound
	}

	room, err := s.roomManager.GetRoomByName(context.Background(), roomName)
	if err != nil {
		logger.Infow("room not found in the node", "roomName", roomName,
			"localNodeID", s.roomManager.currentNode.NodeID(), "remoteNodeID", remoteNode)
		return ErrRoomNotFound
	}
	defer room.Release()

	if isServerNode {
		logger.Infow("add remote node", "roomName", roomName,
			"localNodeID", s.roomManager.currentNode.NodeID(), "remoteNodeID", remoteNode, "relayAddr", relayAddr)
		s.roomManager.AddRemoteNodeToRoom(ctx, roomName, remoteNode, relayAddr)
	}

	return nil
}

func (s *defaultRelaySessionHandler) HandleRoomOffline(ctx context.Context, roomName livekit.RoomName, remoteNode livekit.NodeID) error {
	if s.roomManager.currentNode != nil && s.roomManager.currentNode.NodeID() == remoteNode {
		return nil
	}

	room, err := s.roomManager.GetRoomByName(context.Background(), roomName)
	if err != nil {
		return ErrRoomNotFound
	}
	defer room.Release()

	s.roomManager.RemoveRemoteNodeFromRoom(ctx, roomName, remoteNode)
	return nil
}

func (s *defaultRelaySessionHandler) HandleNodeOffline(ctx context.Context, remoteNode livekit.NodeID) error {
	if s.roomManager.currentNode != nil && s.roomManager.currentNode.NodeID() == remoteNode {
		return nil
	}
	s.roomManager.RemoveRemoteNode(ctx, remoteNode)
	return nil
}

//counterfeiter:generate . SignalClient
type CloudRelaySignalClient interface {
	ActiveCount() int
	RoomOnline(ctx context.Context, roomName livekit.RoomName, isServerNode bool) (nodes []RemoteRelayNode, err error)
	RoomOffline(ctx context.Context, roomName livekit.RoomName) (nodes *[]livekit.NodeID, err error)
	NodeOffline(ctx context.Context) (nodes []livekit.NodeID, err error)
}

type cloudRelayServiceSignalClient struct {
	localNode livekit.NodeID
	roomName  livekit.RoomName
	config    config.SignalRelayConfig
	client    rpc.TypedCloudRelayServiceClient
	relayAddr string
	active    atomic.Int32
}

func NewCloudRelayServiceSignalClientFromTypedClient(nodeID livekit.NodeID, roomName livekit.RoomName, bus psrpc.MessageBus,
	config config.SignalRelayConfig, c rpc.TypedCloudRelayServiceClient, relayAddr string) (CloudRelaySignalClient, error) {
	return &cloudRelayServiceSignalClient{
		localNode: nodeID,
		roomName:  roomName,
		config:    config,
		client:    c,
		relayAddr: relayAddr,
	}, nil
}

func NewCloudRelayServiceSignalClient(nodeID livekit.NodeID, roomName livekit.RoomName, bus psrpc.MessageBus,
	config config.SignalRelayConfig, relayAddr string) (CloudRelaySignalClient, error) {
	c, err := rpc.NewTypedCloudRelayServiceClient(
		nodeID, roomName, bus,
		middleware.WithClientMetrics(lrpc.PSRPCMetricsObserver{}),
		psrpc.WithClientChannelSize(config.StreamBufferSize),
	)
	if err != nil {
		return nil, err
	}

	return &cloudRelayServiceSignalClient{
		localNode: nodeID,
		roomName:  roomName,
		config:    config,
		client:    c,
		relayAddr: relayAddr,
	}, nil
}

func (r *cloudRelayServiceSignalClient) ActiveCount() int {
	return int(r.active.Load())
}

func (r *cloudRelayServiceSignalClient) RoomOnline(ctx context.Context, roomName livekit.RoomName, isServerNode bool) ([]RemoteRelayNode, error) {
	req := &rpc.RoomOnlineRequest{
		RoomName:     string(roomName),
		NodeId:       string(r.localNode),
		IsServerNode: isServerNode,
		RelayAddr:    r.relayAddr,
	}
	res, err := r.client.RoomOnline(context.Background(), rpc.RoomTopic("room.*"), req)
	if err != nil {
		logger.Errorw("RoomOnline failed! ", err,
			"roomName", roomName, "relayAddr", r.relayAddr)
		log.Printf("RoomOnline failed! error: %v", err)
		return nil, err
	}

	nodes := make([]RemoteRelayNode, 0)
	timeout := time.After(15 * time.Second)

	for {
		select {
		case resp, ok := <-res:
			if !ok {
				// 通道已关闭
				logger.Debugw("RoomOnline response channel closed", "roomName", roomName)
				if len(nodes) == 0 {
					return nil, ErrRoomNotFound
				}
				return nodes, nil
			}

			if resp == nil || resp.Result == nil {
				continue
			}

			if resp.Result.RoomName == req.RoomName &&
				resp.Result.NodeId != string(r.localNode) {
				nodes = append(nodes, RemoteRelayNode{
					NodeID:    livekit.NodeID(resp.Result.NodeId),
					RelayAddr: resp.Result.RelayAddr,
				})
			}

		case <-timeout:
			// 15秒超时
			logger.Debugw("RoomOnline no response timer", "roomName", roomName)
			if len(nodes) == 0 {
				return nil, ErrRoomNotFound
			}
			return nodes, nil
		}
	}
}

func (r *cloudRelayServiceSignalClient) RoomOffline(ctx context.Context, roomName livekit.RoomName) (*[]livekit.NodeID, error) {
	req := &rpc.RoomOfflineRequest{
		RoomName: string(roomName),
		NodeId:   string(r.localNode),
	}
	res, err := r.client.RoomOffline(context.Background(), rpc.RoomTopic("room.*"), req)
	if err != nil {
		logger.Errorw("RoomOffline failed! ", err,
			"roomName", roomName)
		log.Printf("RoomOffline failed! error: %v", err)
		return nil, err
	}

	nodes := make([]livekit.NodeID, 0)
	timeout := time.After(15 * time.Second)

	for {
		select {
		case resp, ok := <-res:
			if !ok {
				logger.Debugw("RoomOffline response channel closed", "roomName", roomName)
				if len(nodes) == 0 {
					return nil, ErrRoomNotFound
				}
				return &nodes, nil
			}

			if resp == nil || resp.Result == nil {
				continue
			}

			if resp.Result.RoomName == req.RoomName &&
				resp.Result.NodeId != string(r.localNode) {
				nodes = append(nodes, livekit.NodeID(resp.Result.NodeId))
			}

		case <-timeout:
			// 15秒超时
			logger.Debugw("RoomOffline no response timer", "roomName", roomName)
			if len(nodes) == 0 {
				return nil, ErrRoomNotFound
			}
			return &nodes, nil
		}
	}

}

func (r *cloudRelayServiceSignalClient) NodeOffline(ctx context.Context) ([]livekit.NodeID, error) {
	req := &rpc.NodeOfflineRequest{
		NodeId: string(r.localNode),
	}
	res, err := r.client.NodeOffline(ctx, rpc.RoomTopic("room.*"), req)
	if err != nil {
		logger.Warnw("NodeOffline failed", err, "nodeID", r.localNode)
		return nil, err
	}

	nodes := make([]livekit.NodeID, 0)
	for {
		select {
		case resp, ok := <-res:
			if !ok {
				return nodes, nil
			}
			if resp == nil || resp.Result == nil {
				continue
			}
			if resp.Result.NodeId != "" && resp.Result.NodeId != string(r.localNode) {
				nodes = append(nodes, livekit.NodeID(resp.Result.NodeId))
			}

		case <-ctx.Done():
			return nodes, nil
		}
	}
}

type CloudRelaySignalServer struct {
	server   rpc.TypedCloudRelayServiceServer
	nodeID   livekit.NodeID
	roomName livekit.RoomName
}

func NewCloudRelaySignalServer(
	nodeID livekit.NodeID,
	roomName livekit.RoomName,
	region string,
	bus psrpc.MessageBus,
	config config.SignalRelayConfig,
	sessionHandler RelaySessionHandler,
	relayAddr string,
) (*CloudRelaySignalServer, error) {
	s, err := rpc.NewTypedCloudRelayServiceServer(
		nodeID,
		roomName,
		&CloudRelayService{region, nodeID, sessionHandler, config, relayAddr},
		bus,
		middleware.WithServerMetrics(lrpc.PSRPCMetricsObserver{}),
		psrpc.WithServerChannelSize(config.StreamBufferSize),
	)
	if err != nil {
		return nil, err
	}
	return &CloudRelaySignalServer{s, nodeID, roomName}, nil
}

func NewDefaultCloudRelaySignalServer(
	currentNode routing.LocalNode,
	roomName livekit.RoomName,
	bus psrpc.MessageBus,
	config config.SignalRelayConfig,
	roomManager *RoomManager,
	relayAddr string,
) (r *CloudRelaySignalServer, err error) {
	return NewCloudRelaySignalServer(currentNode.NodeID(), roomName, currentNode.Region(), bus, config,
		&defaultRelaySessionHandler{currentNode, roomName, roomManager}, relayAddr)
}

// Start registers nothing. RoomOnline, RoomOffline, and NodeOffline are already
// registered when the server is constructed. The PeerConnection RoomSignalRelay
// node topic is intentionally not registered.
func (s *CloudRelaySignalServer) Start() error {
	return nil
}

func (s *CloudRelaySignalServer) Stop() {
	s.server.Kill()
}
