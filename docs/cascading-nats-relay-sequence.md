# 跨 LiveKit Server 同名 Room 的 NATS 级联时序

`cascading` 分支用 nats-server 做控制面，把落在不同 livekit-server 上的同名 room 拼成一个互相可见、互相订阅的房间。媒体不进 NATS。

两台 server 各自只推**本机真实 participant** 的轨道。对端收到后，用**同一个 identity / SID** 建一个 `IsRemoteRelay = true` 的 participant 加入本地 room。本地参与者看到的是这个 relay participant，订阅的是它在本机 SFU 上重新发布的轨道。

| 平面 | 路径 |
| --- | --- |
| 房间发现 | psrpc MULTI：`RoomOnline` / `RoomOffline`，topic 固定为 `room.*` |
| 参与者信令 | psrpc server stream：`RoomSignalRelay`，topic 为目标 `nodeID`，`single_server` |
| 媒体 | 源 server 的 `RelayParticipant` 作为 WebRTC publisher，直接推到目标 server 上的 RelayIn |

NATS topic 在进程启动时注册一次，不按 room 名字订阅。room 名在 `RoomOnlineRequest.room_name` 里。`room.*` 是字面 topic，靠各节点自己判断本地有没有这个 room。

PlantUML 源文件：

- [01-service-startup.puml](uml/01-service-startup.puml)
- [02-room-online-discovery.puml](uml/02-room-online-discovery.puml)
- [03-participant-signal-relay.puml](uml/03-participant-signal-relay.puml)
- [04-track-relay-and-subscribe.puml](uml/04-track-relay-and-subscribe.puml)
- [05-participant-leave.puml](uml/05-participant-leave.puml)

下面的 Mermaid 与上面的 PlantUML 是同一套时序，方便在仓库里直接预览。图中 Server A 新建 room，Server B 上已经有同名 room；P 落在 A，Q 落在 B。

## 1. 启动并注册 NATS 服务

`rtc_relay.enabled = false` 时 `NewRTCRelayService` 返回 nil，server 不连 NATS。启用后连接默认 `localhost:4222`，断线会一直重连。

`CloudRelaySignalServer` 做两件订阅：

1. `RegisterAllRoomTopics("room.*")`：`RoomOnline`、`RoomOffline`，MULTI，所有开了级联的 server 都会收到。
2. `Start()` → `RegisterAllNodeTopics(nodeID)`：`RoomSignalRelay`，stream，只由该 node 处理。

`RoomManager.relaySignalClient` 留着，等本机创建 room 时向外广播。

```mermaid
sequenceDiagram
    autonumber
    participant S as LivekitServer
    participant R as RTCRelayService
    participant N as nats-server
    participant C as CloudRelaySignalServer
    participant M as RoomManager

    S->>R: NewRTCRelayService(rtc_relay)
    alt 未启用
        R-->>S: nil
    else NATS 已配置
        R->>N: nats.Connect(address)
        N-->>R: Conn
        R->>R: psrpc.NewNatsMessageBus
        R->>C: NewDefaultCloudRelaySignalServer(room.* )
        C->>N: 订阅 RoomOnline / RoomOffline @ room.*
        Note over C,N: 启动时注册一次，不按 room 订阅
        R->>R: 创建 CloudRelay SignalClient
        S->>C: Start()
        C->>N: 订阅 RoomSignalRelay @ nodeID
        S->>M: relaySignalClient = signalClient
    end
```

## 2. 同名 Room 发现

A 在 `getOrCreateRoom` 里创建 room 之后，异步调用 `RoomOnline(room, isServerNode=true)`。这是一次 MULTI RPC：每个订阅了 `room.*` 的节点都会进 `CloudRelayService.RoomOnline`。

处理规则：

- 自己发出的请求：`localNodeID == remoteNodeID`，返回 `ErrRoomNotFound`，避免把自己加成远端。
- 本地没有这个 room：同样返回 `ErrRoomNotFound`，调用方不记录该节点。
- 本地有这个 room，且 `isServerNode = true`：`AddRemoteNodeToRoom`，为对端建 `RemoteRoom`，并把本机已 `JOINED` 或 `ACTIVE` 的非 recorder、非 dependent participant 放进中继队列。

A 收响应直到 channel 关闭或 15 秒超时，忽略自己的 nodeID。每个回包节点在 A 上也建一个 `RemoteRoom`，并排队中继 A 的本地 participant。

于是两个方向同时出现，互不调用：

- B → A：B 处理 `RoomOnline` 时 `AddRemoteNodeToRoom`
- A → B：A 收到 `RoomOnlineResponse` 后 `AddRemoteRoom`

之后若本机 participant 变为 `ACTIVE`，`Room.OnParticipantStateChange` 会对该 participant 再执行一次 `AddParticipant`。变为 `DISCONNECTED` 时执行 `RemoveParticipant`。

```mermaid
sequenceDiagram
    autonumber
    participant RA as RoomManager A
    participant CA as SignalClient A
    participant N as nats-server
    participant SA as CloudRelay A
    participant SB as CloudRelay B
    participant RB as RoomManager B
    participant RoomB as Room B

    RA->>RA: getOrCreateRoom
    RA->>CA: RoomOnline(room, isServerNode=true)
    CA->>N: RoomOnlineRequest {room, nodeA, true}

    par 环回
        N->>SA: RoomOnlineRequest
        SA->>SA: node 相同，丢弃
        SA-->>N: ErrRoomNotFound
    and B 上已有同名 room
        N->>SB: RoomOnlineRequest
        SB->>RB: GetRoomByName
        RB-->>SB: Room
        SB->>RB: AddRemoteNodeToRoom(nodeA)
        RB->>RoomB: NewRemoteRoom(nodeA)
        loop B 上 JOINED 或 ACTIVE 的本地 participant
            RB->>RoomB: AddParticipant
        end
        SB-->>N: RoomOnlineResponse {nodeB}
    end

    CA->>CA: 收集响应，忽略 nodeA，最多 15s
    CA-->>RA: nodes = [B]
    RA->>RA: NewRemoteRoom(nodeB) 并为 A 的本地 participant 排队
    Note over RA,RoomB: B 到 A、A 到 B 两条中继队列都已建立，后续信令见图 3
```

## 3. Participant 信令中继，双方互相看见

`RemoteRoom` 的 reconcile 每秒跑一次，也吃即时队列。某个 participant 需要开始中继时：

1. `RoomManager.CreateRelayParticipantToNode` 复制 grants，把 `CanSubscribe` 设为 false，`RoomJoin` 设为 true。
2. `StartParticipantRelaySignal` 向**目标 nodeID** 打开 `RoomSignalRelay` 流，第一帧必须是 `StartRelaySession`。identity 和 SID 与源 participant 相同。
3. 目标 server 的 `RoomSignalRelay` 校验首包、`Hijack` 流，再 `StartRelayInSession`。
4. 目标 room 加入一个 `IsRemoteRelay = true`、`AutoSubscribe = false` 的 `ParticipantImpl`。它使用源端的 identity 和 SID。
5. 目标 room 在该 participant 状态变化时 `broadcastParticipantState`。本机参与者因此在列表里看到对方。后加入的人则从 `JoinResponse.OtherParticipants` 里看到。
6. 源端 `RelayParticipant.Start()` 读到 `JoinResponse` 后协商 publisher PeerConnection。Offer、Answer、Trickle 都包进同一条 NATS 流，帧类型仍是 `SignalRequest` / `SignalResponse`。
7. ICE 连通后，A 与 B 之间是一条单向 publisher WebRTC。媒体不经过 NATS。

RelayIn 不订阅本机轨道，所以不会把对端媒体再转发回去。反方向是另一条独立的 RelayParticipant。

```mermaid
sequenceDiagram
    autonumber
    participant RoomA as Room A
    participant RR as RemoteRoom A到B
    participant RA as RoomManager A
    participant RP as RelayParticipant
    participant N as nats-server
    participant SB as CloudRelay B
    participant RB as RoomManager B
    participant PI as RelayIn identity=P
    participant RoomB as Room B
    participant Q as Participant Q

    RoomA->>RR: AddParticipant(P)
    RR->>RR: reconcile, state=STARTING
    RR->>RA: CreateRelayParticipantToNode(P, nodeB)
    RA->>RA: grants.CanSubscribe=false, identity 与 SID 不变
    RA->>N: OpenStream RoomSignalRelay(nodeB)
    N->>SB: server stream
    RA->>N: StartRelaySession
    N->>SB: 首包
    SB->>RB: StartRelayInSession
    RB->>PI: NewParticipant IsRemoteRelay=true AutoSubscribe=false
    RB->>RoomB: Join(RelayIn)
    RoomB->>PI: JoinResponse
    RoomB->>Q: ParticipantUpdate，Q 看到 identity=P
    RoomB-->>N: SignalResponse 写入中继流

    RA->>RP: NewRelaySignalClient，响应先进入 channel
    RR->>RP: AddRelayParticipantToNode + Start()
    RP->>RP: 读到 JoinResponse，再建 publisher PeerConnection
    RP->>N: Offer + Trickle
    N->>PI: HandleParticipantSignal
    PI-->>N: Answer + Trickle
    N-->>RP: SetRemoteDescription
    Note over RP,PI: 信令继续走这条 NATS 流。媒体走 A 到 B 的 WebRTC，RelayIn 不订阅 Q
```

## 4. 轨道中继与互相订阅

P 不是 RelayIn 时，`onMediaTrack` 调用 `AddTrackRelayToAllNodes`。`RelayManager` 对每个已经连上的远端节点做 reconcile，再 `MediaTrack.AddRelay`：

- simulcast 按 layer 建 `LocalTrack`，否则一条。RED 转成 Opus。
- `RelayParticipant.PublishTrack` / `PublishSimulcastTrack` 先发 `AddTrack`，再在 publisher PC 上 `AddTrack` 并重新 Negotiate。
- `RelayDownTrack` 从 A 的 receiver 读 RTP，写入这些 `LocalTrack`。
- B 上的 RelayIn 走普通发布路径，在 B 上得到**新的 track SID**，`onTrackPublished` 广播 `ParticipantUpdate`。

Q 订阅的是 B 上这条新轨道，发布者身份仍是 P：

- Q 已经 `ACTIVE` 且自动订阅：`onTrackPublished` 里直接 `SubscribeToTrack`。
- Q 稍后才 `ACTIVE`，或更晚才加入：`subscribeToExistingTracks` 订阅 RelayIn 已发布的轨道。后加入时 `JoinResponse` 里已经带有 P。

Q 的轨道按对称路径出现在 A 上 identity 为 Q 的 RelayIn 里，P 再订阅。RelayIn 自己的 `onMediaTrack` 不会再 `AddTrackRelayToAllNodes`。

```mermaid
sequenceDiagram
    autonumber
    participant P as Participant P on A
    participant RM as RelayManager
    participant MT as MediaTrack
    participant RP as RelayParticipant A到B
    participant N as nats-server
    participant PI as RelayIn on B
    participant RoomB as Room B
    participant Q as Participant Q on B

    P->>RM: onMediaTrack 后 AddTrackRelayToAllNodes
    RM->>RM: reconcileTrackRelay
    RM->>MT: AddRelay(RelayParticipant)
    MT->>RP: PublishTrack / PublishSimulcastTrack
    RP->>N: SignalRequest AddTrack
    N->>PI: HandleParticipantSignal
    RP->>N: Offer
    N->>PI: Offer
    PI-->>N: Answer 与 TrackPublished
    N-->>RP: Answer
    MT->>RP: RelayDownTrack 读 RTP
    RP->>PI: WebRTC RTP，不经 NATS
    PI->>PI: onMediaTrack，B 上新 track SID
    PI->>RoomB: onTrackPublished
    RoomB->>Q: ParticipantUpdate
    alt Q 已 ACTIVE 且自动订阅
        RoomB->>Q: SubscribeToTrack
    else Q 之后变为 ACTIVE 或之后才加入
        RoomB->>Q: subscribeToExistingTracks
    end
    PI->>Q: SFU DownTrack RTP
    Note over P,Q: 反向由 B 的 RelayParticipant 把 Q 推到 A 上 identity=Q 的 RelayIn，P 再订阅
```

媒体整条路径：

```text
P → Server A SFU receiver
  → RelayDownTrack / LocalTrack
  → A 与 B 之间的 publisher PeerConnection
  → Server B 上 identity=P 的 RelayIn
  → Server B SFU
  → Q
```

## 5. 离开与拆除

P 变为 `DISCONNECTED` 时，A 的 room 通知每个 `RemoteRoom`。reconcile 走 `needsEndRelay`：先 `UnpublishTrack` 并拆 `RelayDownTrack`，再 `RelayParticipant.Close()`。Close 向信令流发送 `Leave`，并关掉 publisher PC。

B 上的 RelayIn 按普通 participant 离开。Q 收到 `ParticipantUpdate`，对应订阅关闭。

`Room.Close` 会 `Close` 全部 `RemoteRoom`，reconcile 停止。各条中继随 participant 关闭或信令断开收尾。

`RoomOffline` 已经注册在同一个 `room.*` topic 上，`HandleRoomOffline` 会调用 `RemoveRemoteNodeFromRoom`。这个方法目前是空的，房间关闭路径也没有发送 `RoomOffline`。现在的拆除靠 participant `DISCONNECTED` 和 `Room.Close`。

```mermaid
sequenceDiagram
    autonumber
    participant P as Participant P
    participant RoomA as Room A
    participant RR as RemoteRoom
    participant RP as RelayParticipant
    participant N as nats-server
    participant RoomB as Room B
    participant Q as Participant Q

    P->>RoomA: 状态 DISCONNECTED
    RoomA->>RR: RemoveParticipant(P)
    RR->>RR: needsEndRelay
    RR->>RP: UnpublishTrack，RemoveRelay
    RR->>RP: Close()
    RP->>N: SignalRequest Leave
    RP->>RP: 关闭 publisher PC
    N->>RoomB: RelayIn 离开
    RoomB->>Q: ParticipantUpdate，订阅拆除

    RoomA->>RR: Room.Close 时 Close 全部 RemoteRoom
    Note over N: RoomOffline 已实现但未接入关闭路径，RemoveRemoteNodeFromRoom 为空
```
