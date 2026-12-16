# 跨 LiveKit Server 同名 Room 的级联时序（NATS 发现 + TCP FlatBuffer 中继）

同名 room 落在不同 livekit-server 上时，级联把它们拼成互相可见、互相订阅、可文字聊天的房间。

| 平面 | 路径 |
| --- | --- |
| 房间 / 节点发现 | NATS + psrpc MULTI：`RoomOnline` / `RoomOffline` / `NodeOffline`，topic 固定为 `room.*`；请求体带 `relay_addr` |
| 参与者信令、房间态、DataPacket | **TCP FlatBuffer** `RelayEnvelope`（控制连接） |
| 媒体 RTP / RTCP | **TCP FlatBuffer** `MediaRtp` / `MediaRtcp`（媒体连接） |

**NATS 只做发现与交换 `relay_addr`。** Participant 信令流、PeerConnection 中继、`RoomSignalRelay` 已移除；启用 `rtc_relay` 后必须配置 TCP，中继一律走 RelayLink。

两台 server 各自只推**本机真实 participant**。对端用同一 identity / SID 建 `IsRemoteRelay = true` 的 RelayIn（无 PeerConnection）。本地参与者看到的是这个 RelayIn，订阅的是它在本机 SFU 上由 `Buffer.Write` 喂出的轨道。

PlantUML 源文件：

- [01-service-startup.puml](uml/01-service-startup.puml)
- [02-room-online-discovery.puml](uml/02-room-online-discovery.puml)
- [03-participant-signal-relay.puml](uml/03-participant-signal-relay.puml)
- [04-track-relay-and-subscribe.puml](uml/04-track-relay-and-subscribe.puml)
- [05-participant-leave.puml](uml/05-participant-leave.puml)
- [06-datapacket-relay.puml](uml/06-datapacket-relay.puml)

下面的 Mermaid 与 PlantUML 同一套时序。图中 Server A 新建 room，Server B 上已有同名 room；P 落在 A，Q 落在 B。

## 1. 启动：NATS 发现订阅 + TCP RelayLink 监听

`rtc_relay.enabled = false` 时 `NewRTCRelayService` 返回 nil。启用后必须配置 TCP（`advertise` 等）；否则服务启动失败。NATS 默认连 `localhost:4222`，断线会一直重连。

`CloudRelaySignalServer` 在构造时订阅：

1. `RegisterAllRoomTopics("room.*")`：`RoomOnline`、`RoomOffline`、`NodeOffline`，MULTI。
2. **不**注册 `RoomSignalRelay` 节点 topic（旧 PeerConnection 信令路径已删除）。

`relaylink.Manager` 监听 TCP（可选 TLS），握手后走 FlatBuffer `LinkHello` / `LinkHelloAck`。`RoomManager` 持有 Manager，用于 `EnsureLink` / `SendRelayEnvelope`。

```mermaid
sequenceDiagram
    autonumber
    participant S as LivekitServer
    participant R as RTCRelayService
    participant N as nats-server
    participant C as CloudRelaySignalServer
    participant L as relaylink.Manager
    participant M as RoomManager

    S->>R: NewRTCRelayService(rtc_relay)
    alt 未启用
        R-->>S: nil
    else 已启用且 TCP 已配置
        R->>N: nats.Connect(address)
        N-->>R: Conn
        R->>R: psrpc.NewNatsMessageBus
        R->>C: NewDefaultCloudRelaySignalServer(room.*, relay_addr)
        C->>N: 订阅 RoomOnline / RoomOffline / NodeOffline @ room.*
        Note over C,N: 启动时注册一次；不按 room 订阅；不注册 RoomSignalRelay
        R->>L: NewManager(OnEnvelope, OnReady, OnClosed)
        R->>R: 创建 CloudRelay SignalClient（带本机 relay_addr）
        S->>R: Start()
        R->>L: Start() 监听 TCP advertise
        S->>M: relaySignalClient + relayLinkManager
    end
```

## 2. 同名 Room 发现 + 建立 RelayLink

A 在 `getOrCreateRoom` 后异步 `RoomOnline(room, isServerNode=true)`。MULTI RPC 带上本机 `relay_addr`。

处理规则与原先相同（环回丢弃、本地无 room 返回 `ErrRoomNotFound`、有 room 则 `AddRemoteNodeToRoom`），并额外：

- 响应 / 请求里交换 `relay_addr`。
- `AddRemoteNodeToRoom` / 收齐远端节点后调用 `ensureRelayLinkAsync`：nodeID **字典序较小** 的一方 `EnsureLink` 拨号；较大方只等对端连入。已有 READY 链路则复用（多 room 共用一组控制+媒体 TCP）。
- 链路 READY 后双方 `onRelayLinkReady` → 对共享 room 发 `RoomSnapshot`，对端 upsert RelayIn。

```mermaid
sequenceDiagram
    autonumber
    participant RA as RoomManager A
    participant CA as SignalClient A
    participant N as nats-server
    participant SB as CloudRelay B
    participant RB as RoomManager B
    participant LA as RelayLink A
    participant LB as RelayLink B

    RA->>RA: getOrCreateRoom
    RA->>CA: RoomOnline(room, isServerNode=true)
    CA->>N: RoomOnlineRequest {room, nodeA, relay_addr A}

    N->>SB: RoomOnlineRequest
    SB->>RB: GetRoomByName → AddRemoteNodeToRoom(nodeA, relay_addr A)
    RB->>RB: NewRemoteRoom(nodeA) + 排队 B 的本地 participant
    SB-->>N: RoomOnlineResponse {nodeB, relay_addr B}
    CA-->>RA: nodes = [B]
    RA->>RA: NewRemoteRoom(nodeB) + 排队 A 的本地 participant

    Note over RA,RB: nodeID 较小方拨号；已有链路则复用
    RA->>LA: ensureRelayLinkAsync(B, addr B)
    LA->>LB: TCP 控制 + 媒体连接
    LA->>LB: FlatBuffer LinkHello
    LB-->>LA: LinkHelloAck
    LA->>LB: RoomSnapshot（A 本地 participant / tracks）
    LB->>LA: RoomSnapshot
    Note over RA,RB: 对端 applyRoomSnapshot → 建 RelayIn；后续 Join 见图 3
```

## 3. Participant 互见（FlatBuffer ParticipantJoin）

`RemoteRoom` reconcile：需要对某本地 participant 开始中继时，经控制连接发 `ParticipantJoin`（identity / SID / ParticipantInfo 与源端一致）。**不再**打开 NATS `RoomSignalRelay`，也**不再**建 publisher PeerConnection。

对端 `StartRelayLinkParticipant`：

1. 建 `IsRemoteRelay=true`、`TransportMode=RelayLink`、`AutoSubscribe=false` 的 `ParticipantImpl`（无 TransportManager）。
2. `Room.Join` → `broadcastParticipantState`；本机 Q 列表里出现 identity=P。
3. Join 里已带的 tracks 可随后由 `TrackPublish` / snapshot 补齐；`syncTrackRelays` 对已发布轨道走图 4。

反向（Q → A）是对称的另一条 `ParticipantJoin`。RelayIn 的 `onMediaTrack` / 数据出口不会再向外中继（防环）。

```mermaid
sequenceDiagram
    autonumber
    participant RoomA as Room A
    participant RR as RemoteRoom A→B
    participant RA as RoomManager A
    participant TCP as RelayLink TCP
    participant RB as RoomManager B
    participant PI as RelayIn identity=P
    participant RoomB as Room B
    participant Q as Participant Q

    RoomA->>RR: AddParticipant(P)
    RR->>RR: reconcile, needsBeginRelay
    RR->>RA: SendRelayEnvelope(ParticipantJoin)
    RA->>TCP: RelayEnvelope {ParticipantJoin}
    TCP->>RB: onRelayEnvelope
    RB->>PI: NewParticipant IsRemoteRelay TransportMode=RelayLink
    RB->>RoomB: Join(RelayIn)
    RoomB->>Q: ParticipantUpdate，Q 看到 identity=P
    RR->>RR: state=ACTIVE，syncTrackRelays
```

## 4. 轨道中继与互相订阅（TrackPublish + MediaRtp）

P 发布且非 RelayIn 时，`RemoteRoom` / `MediaTrackRelays.AddLinkRelay`：

1. 为每层分配 `channel_id`，建 `FbTrackSender`。
2. 控制连接发 `TrackPublish`（track SID **沿用源端**）。
3. 对端 `AddRelayReceiver` + `Buffer.Bind`；本机客户端可 `SubscribeToTrack`。
4. `RelayDownTrack` → `FbTrackSender.WriteRTP` → 媒体连接上的 `MediaRtp{channel_id, rtp_packet}`。
5. 对端 `Buffer.Write(rtp_packet)` → SFU → Q。

视频层订阅与关键帧：Q 订阅后 B→A 发 `LayerSubscription` / `KeyFrameRequest`；A 侧 PLI，并只推订阅层。

```mermaid
sequenceDiagram
    autonumber
    participant P as Participant P on A
    participant MT as MediaTrack
    participant TS as FbTrackSender
    participant TCP as RelayLink TCP
    participant PI as RelayIn on B
    participant RoomB as Room B
    participant Q as Participant Q on B

    P->>MT: 发布音频/视频
    MT->>TCP: TrackPublish {sid, channels}
    TCP->>PI: AddRelayReceiver + Buffer
    PI->>RoomB: onTrackPublished
    RoomB->>Q: ParticipantUpdate / SubscribeToTrack
    Q->>TCP: LayerSubscription / KeyFrameRequest（视频）
    MT->>TS: RelayDownTrack RTP
    TS->>TCP: MediaRtp {channel_id, rtp_packet}
    TCP->>PI: Buffer.Write → SFU
    PI->>Q: DownTrack RTP
    Note over P,Q: 反向对称；RelayIn 不再 AddLinkRelay
```

媒体路径：

```text
P → Server A SFU receiver
  → RelayDownTrack → FbTrackSender
  → TCP FlatBuffer MediaRtp
  → Server B Buffer.Write → RelayIn / WebRTCReceiver
  → Server B SFU → Q
```

## 5. DataPacket：文字聊天、DataStream、RPC

本机 `Room.onDataPacket` 在 `BroadcastDataPacketForRoom`（只发给本机真实客户端）之后，对可中继类型调用 `relayDataPacketToRemoteRooms`：

- 类型：ChatMessage、UserPacket、Stream Header/Chunk/Trailer、RPC、SipDtmf；Transcription 仅 agent 源。
- 载荷：`DataPacketRelay.data_packet_proto = proto.Marshal(dp)`；FlatBuffer 只做路由信封（kind、sender、destination、nonce、value_type）。
- 走**控制连接**保序；定向包只发到可能持有目标的节点；仅本机目标则不外发。
- 对端 `DeliverRelayedDataPacket` → 再 `BroadcastDataPacketForRoom`；**不再**打入跨节点出口（防环）。

```mermaid
sequenceDiagram
    autonumber
    participant P as Participant P on A
    participant RoomA as Room A
    participant TCP as RelayLink 控制连接
    participant RoomB as Room B
    participant Q as Participant Q on B

    P->>RoomA: DataPacket（Chat / Stream / RPC / …）
    RoomA->>RoomA: BroadcastDataPacketForRoom（本机客户端）
    RoomA->>TCP: DataPacketRelay {kind, proto bytes}
    TCP->>RoomB: DeliverRelayedDataPacket
    RoomB->>Q: SendDataPacket（本机 DataChannel）
    Note over RoomB: fromRelay 不再 relayDataPacketToRemoteRooms
```

## 6. 离开、RoomOffline、链路断开

P `DISCONNECTED`：A 的 `RemoteRoom` 发 `ParticipantLeave`，拆本机 track relay；B 移除 RelayIn，Q 收到 ParticipantUpdate。

`Room.Close` → `announceRoomOffline`（NATS `RoomOffline`）+ Close 全部 `RemoteRoom`（Leave 已 relay 的 participant，无共享 room 时 `releaseRelayLinkIfUnshared`）。对端 `RemoveRemoteNodeFromRoom` 关 RemoteRoom 并 `dropRelayInsFromNode`。

TCP 断开：`onRelayLinkClosed` 启动 grace；期内重连成功则 `RoomSnapshot` 恢复；超时则丢弃该节点发起的 RelayIn。重连后链路 epoch 递增。

```mermaid
sequenceDiagram
    autonumber
    participant P as Participant P
    participant RoomA as Room A
    participant RR as RemoteRoom
    participant TCP as RelayLink TCP
    participant N as nats-server
    participant RoomB as Room B
    participant Q as Participant Q

    P->>RoomA: DISCONNECTED
    RoomA->>RR: RemoveParticipant(P)
    RR->>TCP: ParticipantLeave
    TCP->>RoomB: 移除 RelayIn
    RoomB->>Q: ParticipantUpdate

    RoomA->>RoomA: Room.Close
    RoomA->>N: RoomOffline
    RoomA->>RR: Close + leaveRelayedParticipants
    Note over TCP: 无共享 room 时 Remove RelayLink

    TCP--xTCP: 连接断开
    Note over RoomA,RoomB: grace 内重连 → Snapshot 恢复；超时 drop RelayIn
```
