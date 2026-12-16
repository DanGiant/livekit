package service

import (
	"context"

	"github.com/livekit/livekit-server/pkg/config"
	"github.com/livekit/livekit-server/pkg/rpc"
	"github.com/livekit/protocol/livekit"
	"github.com/livekit/protocol/logger"
	"github.com/livekit/psrpc"
	"github.com/pkg/errors"
)

type CloudRelayService struct {
	region         string
	nodeID         livekit.NodeID
	sessionHandler RelaySessionHandler
	config         config.SignalRelayConfig
	relayAddr      string
}

func (s *CloudRelayService) RoomOnline(ctx context.Context, req *rpc.RoomOnlineRequest) (*rpc.RoomOnlineResponse, error) {
	logger.Infow("receive RoomOnline request", "RoomName", req.RoomName, "RemoteNodeID", req.NodeId, "RelayAddr", req.RelayAddr)

	err := s.sessionHandler.HandleRoomOnline(ctx, livekit.RoomName(req.RoomName), livekit.NodeID(req.NodeId), req.IsServerNode, req.RelayAddr)
	if err == nil {
		logger.Infow("handle RoomOnline request success",
			"RoomName", req.RoomName, "RemoteNodeID", req.NodeId, "LocalRelayAddr", s.relayAddr)

		return &rpc.RoomOnlineResponse{
			RoomName:  req.RoomName,
			NodeId:    string(s.nodeID),
			RelayAddr: s.relayAddr,
		}, nil
	} else {
		if errors.Is(err, ErrRoomNotFound) {
			logger.Infow("handle RoomOnline request but find no local room",
				"RoomName", req.RoomName, "RemoteNodeID", req.NodeId)
		} else {
			logger.Errorw("handle RoomOnline request failed", err,
				"RoomName", req.RoomName, "RemoteNodeID", req.NodeId)
		}

		return nil, err
	}
}

func (s *CloudRelayService) RoomOffline(ctx context.Context, req *rpc.RoomOfflineRequest) (*rpc.RoomOfflineResponse, error) {
	if livekit.NodeID(req.NodeId) == s.nodeID {
		return &rpc.RoomOfflineResponse{
			RoomName: req.RoomName,
			NodeId:   string(s.nodeID),
		}, nil
	}

	logger.Infow("Receive RoomOffline request", "RoomName", req.RoomName, "RemoteNodeID", req.NodeId)

	err := s.sessionHandler.HandleRoomOffline(ctx, livekit.RoomName(req.RoomName), livekit.NodeID(req.NodeId))
	if err != nil {
		if errors.Is(err, ErrRoomNotFound) {
			logger.Debugw("handle RoomOffline request but find no local room",
				"RoomName", req.RoomName, "RemoteNodeID", req.NodeId)
		} else {
			logger.Errorw("handle RoomOffline request failed", err,
				"RoomName", req.RoomName, "RemoteNodeID", req.NodeId)
		}
		return nil, err
	}

	return &rpc.RoomOfflineResponse{
		RoomName: req.RoomName,
		NodeId:   string(s.nodeID),
	}, nil
}

func (s *CloudRelayService) NodeOffline(ctx context.Context, req *rpc.NodeOfflineRequest) (*rpc.NodeOfflineResponse, error) {
	logger.Infow("Receive NodeOffline request", "RemoteNodeID", req.NodeId)

	if livekit.NodeID(req.NodeId) == s.nodeID {
		return &rpc.NodeOfflineResponse{NodeId: string(s.nodeID)}, nil
	}

	if err := s.sessionHandler.HandleNodeOffline(ctx, livekit.NodeID(req.NodeId)); err != nil {
		logger.Errorw("handle NodeOffline request failed", err, "RemoteNodeID", req.NodeId)
		return nil, err
	}

	return &rpc.NodeOfflineResponse{
		NodeId: string(s.nodeID),
	}, nil
}

func (s *CloudRelayService) RoomSignalRelay(psrpc.ServerStream[*rpc.RoomSignalRelayResponse, *rpc.RoomSignalRelayRequest]) error {
	return errors.New("RoomSignalRelay PeerConnection path removed; use TCP FlatBuffer relay")
}
