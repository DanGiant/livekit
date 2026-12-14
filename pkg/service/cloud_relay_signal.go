package service

import (
	"context"
	"github.com/livekit/livekit-server/pkg/config"
	"github.com/livekit/livekit-server/pkg/routing"
	"github.com/livekit/livekit-server/pkg/rpc"
	"github.com/livekit/livekit-server/pkg/telemetry/prometheus"
	"github.com/livekit/protocol/livekit"
	"github.com/livekit/protocol/logger"
	lrpc "github.com/livekit/protocol/rpc"
	"github.com/livekit/protocol/utils/guid"
	"github.com/livekit/psrpc"
	"github.com/livekit/psrpc/pkg/middleware"
	"go.uber.org/atomic"
	"google.golang.org/protobuf/proto"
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

	HandleRelaySession(
		ctx context.Context,
		pi routing.ParticipantRelayInit,
		connectionID livekit.ConnectionID,
		requestSource routing.MessageSource,
		responseSink routing.MessageSink,
	) error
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

func (s *defaultRelaySessionHandler) HandleRelaySession(
	ctx context.Context,
	pri routing.ParticipantRelayInit,
	connectionID livekit.ConnectionID,
	requestSource routing.MessageSource,
	responseSink routing.MessageSink,
) error {
	prometheus.IncrementParticipantRtcInit(1)

	room := s.roomManager.GetRoom(context.Background(), livekit.RoomName(pri.RoomName))
	if room == nil {
		logger.Infow("HandleRelaySession: room not found", "room", pri.RoomName)
		return ErrRoomNotFound
	}

	return s.roomManager.StartRelayInSession(ctx, pri, requestSource, responseSink, false)

	//go func() {
	//	defer func() {
	//		requestSource.Close()
	//	}()
	//
	//	respTicker := time.NewTicker(5 * time.Second)
	//	defer respTicker.Stop()
	//
	//	for {
	//		select {
	//		case <-respTicker.C:
	//			log.Printf("timed out while waiting for signal response")
	//			return
	//		case msg := <-requestSource.ReadChan():
	//			if msg == nil {
	//				log.Printf("No message! Close relay session's request channel")
	//				return
	//			}
	//
	//			req := msg.(*livekit.SignalRequest)
	//			switch req.GetMessage().(type) {
	//			case *livekit.SignalRequest_Offer:
	//				log.Printf("Received offer")
	//			case *livekit.SignalRequest_Answer:
	//				log.Printf("Received answer")
	//			case *livekit.SignalRequest_PingReq:
	//				log.Printf("Received Request: %v", req)
	//				respTicker.Stop()
	//				respTicker = time.NewTicker(5 * time.Second)
	//				go func() {
	//					resMsg := livekit.SignalResponse_PongResp{PongResp: &livekit.Pong{
	//						Timestamp: time.Now().UnixMilli(),
	//					}}
	//					resMessageOut := &livekit.SignalResponse{
	//						Message: &resMsg,
	//					}
	//					err := responseSink.WriteMessage(resMessageOut)
	//					if err != nil {
	//						log.Printf("Error writing response: %v", err)
	//					}
	//					log.Printf("Response: %v", resMsg)
	//				}()
	//			}
	//		}
	//	}
	//}()
	//
	//return nil
}

//counterfeiter:generate . SignalClient
type CloudRelaySignalClient interface {
	ActiveCount() int
	RoomOnline(ctx context.Context, roomName livekit.RoomName, isServerNode bool) (nodes []RemoteRelayNode, err error)
	RoomOffline(ctx context.Context, roomName livekit.RoomName) (nodes *[]livekit.NodeID, err error)
	NodeOffline(ctx context.Context) (nodes []livekit.NodeID, err error)
	StartParticipantRelaySignal(ctx context.Context, roomName livekit.RoomName, toNode livekit.NodeID, pri routing.ParticipantRelayInit) (connectionID livekit.ConnectionID, reqSink routing.MessageSink, resSource routing.MessageSource, err error)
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

func (r *cloudRelayServiceSignalClient) StartParticipantRelaySignal(
	ctx context.Context,
	roomName livekit.RoomName,
	toNode livekit.NodeID,
	pri routing.ParticipantRelayInit,
) (
	connectionID livekit.ConnectionID,
	reqSink routing.MessageSink,
	resSource routing.MessageSource,
	err error,
) {
	connectionID = livekit.ConnectionID(guid.New("CO_"))

	srs, err := pri.ToStartRelaySession(roomName, connectionID)
	if err != nil {
		return
	}

	l := logger.GetLogger().WithValues(
		"room", roomName,
		"toNode", toNode,
		"pID", pri.ID,
		"participant", pri.Identity,
		"connID", connectionID,
	)

	l.Infow("starting cloud relay signal connection")

	stream, err := r.client.RoomSignalRelay(ctx, toNode)
	if err != nil {
		l.Errorw("failed to start cloud relay signal stream", err)
		prometheus.MessageCounter.WithLabelValues("cloud_relay_signal", "failure").Add(1)
		return connectionID, nil, nil, err
	}

	err = stream.Send(&rpc.RoomSignalRelayRequest{StartRelaySession: srs})
	if err != nil {
		l.Errorw("failed to send RoomSignalRelayRequest", err)
		prometheus.MessageCounter.WithLabelValues("cloud_relay_signal", "failure").Add(1)
		err2 := stream.Close(err)
		if err2 != nil {
			l.Errorw("failed to close relay signal stream", err2)
		}
		return connectionID, nil, nil, err
	}

	sink := routing.NewSignalMessageSink(routing.SignalSinkParams[*rpc.RoomSignalRelayRequest, *rpc.RoomSignalRelayResponse]{
		Logger:         l,
		Stream:         stream,
		Config:         r.config,
		Writer:         roomSignalRelayRequestMessageWriter{},
		CloseOnFailure: true,
		BlockOnClose:   true,
		ConnectionID:   connectionID,
	})
	resChan := routing.NewDefaultMessageChannel(connectionID)

	go func() {
		r.active.Inc()
		defer r.active.Dec()

		err := routing.CopySignalStreamToMessageChannel[*rpc.RoomSignalRelayRequest, *rpc.RoomSignalRelayResponse](
			stream,
			resChan,
			roomSignalRelayResponseMessageReader{},
			r.config,
		)
		l.Debugw("could relay signal stream closed", "error", err)

		resChan.Close()
	}()

	return connectionID, sink, resChan, nil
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

func (s *CloudRelaySignalServer) Start() error {
	logger.Debugw("starting relay signal server", "topic", s.nodeID)
	log.Printf("starting relay signal server with topic: %s", s.nodeID)
	return s.server.RegisterAllNodeTopics(s.nodeID)
}

func (s *CloudRelaySignalServer) Stop() {
	s.server.Kill()
}

type roomSignalRelayRequestMessageWriter struct{}

func (e roomSignalRelayRequestMessageWriter) Write(seq uint64, close bool, msgs []proto.Message) *rpc.RoomSignalRelayRequest {
	r := &rpc.RoomSignalRelayRequest{
		Seq:      seq,
		Requests: make([]*livekit.SignalRequest, 0, len(msgs)),
		Close:    close,
	}
	for _, m := range msgs {
		r.Requests = append(r.Requests, m.(*livekit.SignalRequest))
	}
	return r
}

type roomSignalRelayResponseMessageReader struct{}

func (e roomSignalRelayResponseMessageReader) Read(rm *rpc.RoomSignalRelayResponse) ([]proto.Message, error) {
	msgs := make([]proto.Message, 0, len(rm.Responses))
	for _, m := range rm.Responses {
		msgs = append(msgs, m)
	}
	return msgs, nil
}

type roomSignalRelayResponseMessageWriter struct{}

func (e roomSignalRelayResponseMessageWriter) Write(seq uint64, close bool, msgs []proto.Message) *rpc.RoomSignalRelayResponse {
	r := &rpc.RoomSignalRelayResponse{
		Seq:       seq,
		Responses: make([]*livekit.SignalResponse, 0, len(msgs)),
		Close:     close,
	}
	for _, m := range msgs {
		r.Responses = append(r.Responses, m.(*livekit.SignalResponse))
	}
	return r
}

type roomSignalRelayRequestMessageReader struct{}

func (e roomSignalRelayRequestMessageReader) Read(rm *rpc.RoomSignalRelayRequest) ([]proto.Message, error) {
	msgs := make([]proto.Message, 0, len(rm.Requests))
	for _, m := range rm.Requests {
		msgs = append(msgs, m)
	}
	return msgs, nil
}
