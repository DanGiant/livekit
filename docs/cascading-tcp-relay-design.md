# 跨 Server 同名 Room 拓展：TCP + FlatBuffer 中继方案

## 目标

在保持现有「多台 livekit-server 上同名 room 互通」语义的前提下：

1. **节点间不再用 WebRTC PeerConnection 中继媒体。**
2. **节点间建立 TCP 长连接**（沿用本文原先描述的拨号、复用、TLS、心跳、重连方式）。
3. **房间状态、控制消息、音视频 RTP、DataChannel 等全部用单一 FlatBuffer 根表封装**，再经该 TCP 链路传输。
4. 客户端 ↔ server 仍是 WebRTC；只有 **server ↔ server** 换成 TCP + FlatBuffer。

实现后效果：**在现有 cascading「同名 room 互见 + 音视频互订」之上**，补齐文字聊天等 DataPacket 以及若干房间态中继，使跨 server 体验接近单机 room。

## 结论

可行。发送侧 `RelayDownTrack` 仍写 `LocalTrackSender`；接收侧继续用 `Buffer.Write` 吃原始 RTP 字节。变的是：

- 传输：PeerConnection → 节点间 TCP
- 封装：SDP/SignalRequest 流 → **统一 FlatBuffer `RelayEnvelope`**
- 会话：每 participant 一条 PC → 每对节点一组 TCP，多 room 复用

## 现有 cascading 能力缺口（必须在本方案补齐）

依据当前代码路径核对：

| 类别 | 单机 room 行为 | 现 cascading | 本方案 |
| --- | --- | --- | --- |
| 同名 room 发现 | n/a | 有（NATS `RoomOnline`） | 保留 |
| Participant 进出 / 互见 | Join + ParticipantUpdate | 有（RelayIn） | FlatBuffer Join/Leave/Update |
| 音视频 RTP | SFU 转发 | 有（PeerConnection 中继） | `MediaRtp` |
| Track 发布/取消发布 | TrackPublished / Unpublished | 有（经中继 PC 的 AddTrack） | `TrackPublish` / `TrackUnpublish` |
| **文字聊天 `DataPacket.ChatMessage`** | DataChannel 广播 | **无**。`BroadcastDataPacketForRoom` 只用 `GetLocalParticipants()`，排除 RelayIn，也**从未**调用 `RelayParticipant.PublishDataPacket` | **必须实现** `DataPacketRelay` |
| **自定义 UserPacket / topic** | 同上 | **无**（同上） | **必须** |
| **DataStream**（Header/Chunk/Trailer，含文本流） | 同上 | **无** | **必须** |
| **RPC**（Request/Ack/Response） | 同上 | **无** | **必须**（按 destination 定向） |
| SipDtmf / Transcription | 条件转发 | **无** | 按单机同样规则中继 |
| Track mute 状态 | ParticipantUpdate + 停媒体 | **弱/无**。`MediaTrackRelays.SetMuted` 整段注释，无跨节点 `TrackMuted` | **必须** `TrackMuted` |
| Participant metadata / name / attributes / permission 变更 | ParticipantUpdate | **弱/无**。RemoteRoom 只盯 ACTIVE/DISCONNECTED，入房后变更不推对端 RelayIn | **必须** 持续 `ParticipantUpdate` |
| Room metadata / ActiveRecording 等 | `SendRoomUpdate` | **无**（只发给本机 participant） | **必须** `RoomUpdate` |
| SubscriptionPermission | 发布者限制订阅者 | **无**跨节点 | **应实现** `SubscriptionPermissionUpdate` |
| Active Speakers | 本机测音量后 `SpeakersChanged` | 对端若已有中继音频，RelayIn 可被本机测到；**不依赖**显式中继。可选优化：显式 `SpeakersChanged` 降采样 | 默认靠媒体；可选 envelope |
| ConnectionQuality | 本机 CQ 广播 | 远端人的 CQ **不会**出现在本机列表 | **应实现** `ConnectionQualityUpdate`（降频） |
| Client Metrics batch | 本机 Metrics 路径 | 无跨节点；一般**不需要**为聊天/通话中继 | **默认不中继** |
| Agent job / Egress 控制面 | 本机 agent/egress | 各节点自管；**不**经 cascading 中继 | 不纳入 |
| ICE/DTLS/客户端 Signal | 客户端↔本机 | 不跨 server | 不纳入 |

结论：现 cascading **没有**把房间内文字聊天及整类 DataPacket 送到其他 server。`RelayParticipant` / `RelayRTCEngine` 虽有 DataChannel API，但 room 层未接线。TCP 方案必须显式做 DataPacket 中继，并补 mute、入房后资料变更、RoomUpdate、订阅权限、连接质量。

## 与现有 cascading 的关系

| 能力 | 现实现 | 本方案 |
| --- | --- | --- |
| 同名 room 发现 | NATS `RoomOnline` / `RoomOffline` @ `room.*` | **保留**。请求/响应增加 `relay_addr`（无 transport 协商） |
| participant 互相看见 | NATS `RoomSignalRelay` + 对端 `IsRemoteRelay` participant | TCP 上发 FlatBuffer `ParticipantJoin/Update/Leave`，对端建 RelayIn |
| 媒体中继 | 每 participant 一条 PeerConnection | TCP 上发 FlatBuffer `MediaRtp`（内嵌原始 RTP bytes） |
| 文字聊天 / DataPacket / DataStream / RPC | **未实现跨 server** | FlatBuffer `DataPacketRelay`（含 ChatMessage） |
| Room / mute / CQ / 订阅权限 | 部分缺失 | 见上表对应 envelope |
| 客户端入房 | WebRTC，不变 | 不变 |

NATS 只做发现与交换 `relay_addr`；participant 信令流、媒体、DataPacket **不再走 NATS / PeerConnection**。

## 总体架构

```mermaid
flowchart LR
    subgraph A[Server A]
        PA[本地 Participant P]
        RDT[RelayDownTrack]
        TS[FbTrackSender]
        LA[RelayLink A]
        RA[RelayIn Q]
    end
    subgraph B[Server B]
        LB[RelayLink B]
        RB[RelayIn P]
        BUF[Buffer + WebRTCReceiver]
        QB[本地 Participant Q]
    end
    N[(nats-server)]

    A -- RoomOnline 携带 relay_addr --> N
    N -- RoomOnlineResponse 携带 relay_addr --> A
    PA --> RDT --> TS --> LA
    LA == TCP 连接组<br/>帧均为 FlatBuffer RelayEnvelope ==> LB
    LB --> RB --> BUF --> QB
    LB -. KeyFrameRequest / LayerSubscription .-> LA
    LB --> RA
```

连接约定（与原 TCP 方案一致）：

- NATS 发现后，由 **nodeID 字典序较小** 的一方主动拨号，避免双拨。
- **每对节点一组连接**：1 条控制连接 + K 条媒体连接（默认音频 1、视频 2）。所有连接上的应用帧都是 FlatBuffer。
- **多 room 复用同一组连接**；帧内带 `room_id`（链路内短 ID）。

## 统一 FlatBuffer 协议

### 传输外壳

TCP 上仍用 length-prefix 定界（FlatBuffer 本身不带长度）：

```text
+---------------------------+------------------------------+
| length uint32 LE          | FlatBuffer root: RelayEnvelope |
| (不含自身 4 字节)         |                              |
+---------------------------+------------------------------+
```

单帧上限 64 KiB。**不再使用自研 type/flags 二进制头，也不再使用 protobuf 控制消息。**  
`length` 之后整段 payload 就是一份 FlatBuffer；类型、通道号、房间、媒体都在 schema 里。

### Schema 大纲

文件：`flatbuffers/relay_link.fbs`

```fbs
namespace livekit.relay;

enum VideoQuality : byte { LOW = 0, MEDIUM = 1, HIGH = 2, OFF = 3 }
enum DisconnectReason : byte { UNKNOWN = 0, CLIENT_INITIATED = 1, DUPLICATE_IDENTITY = 2, SERVER_SHUTDOWN = 3, ROOM_CLOSED = 4 }

table HeaderExtension {
  id:uint;
  uri:string;
}

table TrackChannel {
  channel_id:uint;       // 链路内轨道通道号，媒体帧用它寻址
  media_conn:uint;       // 走哪条媒体 TCP（0=音频，1..=视频）
  ssrc:uint;
  quality:VideoQuality;
  mime_type:string;
  payload_type:uint;
  clock_rate:uint;
  channels:uint;
  fmtp:string;
  header_extensions:[HeaderExtension];
}

table ParticipantInfoFb {
  sid:string;
  identity:string;
  name:string;
  state:byte;
  metadata:string;
  // attributes / permission 用 JSON 或平行 string 向量；实现时定稿
  attributes_json:string;
  permission_json:string;
  is_publisher:bool;
  kind:byte;
}

table TrackInfoFb {
  sid:string;
  name:string;
  type:byte;             // audio / video
  source:byte;
  muted:bool;
  width:uint;
  height:uint;
  simulcast:bool;
  mime_type:string;
  layers:[TrackChannel]; // 或单独 VideoLayer；实现时定稿
}

table LinkHello {
  node_id:string;
  version:uint;
  auth_token:string;
  epoch:ulong;
  media_conn_ids:[uint];
}

table LinkHelloAck {
  node_id:string;
  epoch:ulong;
}

table Heartbeat {
  sent_at_us:ulong;
}

table RoomSnapshot {
  room_name:string;
  room_id:uint;
  participants:[ParticipantJoin];
}

table ParticipantJoin {
  room_id:uint;
  participant:ParticipantInfoFb;
  tracks:[TrackPublish];
}

table ParticipantUpdate {
  room_id:uint;
  participant:ParticipantInfoFb;
}

table ParticipantLeave {
  room_id:uint;
  participant_sid:string;
  reason:DisconnectReason;
}

table TrackPublish {
  room_id:uint;
  participant_sid:string;
  track:TrackInfoFb;
  channels:[TrackChannel];
}

table TrackUnpublish {
  room_id:uint;
  track_sid:string;
}

table TrackMuted {
  room_id:uint;
  track_sid:string;
  muted:bool;
}

table KeyFrameRequest {
  channel_id:uint;
}

table LayerSubscription {
  track_sid:string;
  qualities:[VideoQuality];
}

table SenderReport {
  channel_id:uint;
  rtp_time:uint;
  ntp_time:ulong;
  packets:uint;
  octets:uint;
}

// 媒体：FlatBuffer 外壳 + 原始 RTP 字节（不二次编解码）
table MediaRtp {
  channel_id:uint;
  send_time_us:ulong;
  layer:ubyte;
  keyframe:bool;
  marker:bool;
  rtp_packet:[ubyte];    // 含 RTP 头与扩展头，原样转发
}

table MediaRtcp {
  channel_id:uint;
  rtcp_packet:[ubyte];
}

// DataChannel / DataPacket 中继（文字聊天、UserPacket、DataStream、RPC 等）
// payload = proto.Marshal(livekit.DataPacket)，避免在 FlatBuffer 里复制整棵 DataPacket oneof
table DataPacketRelay {
  room_id:uint;
  kind:ubyte;                 // reliable=0 / lossy=1，与 DataPacket_Kind 一致
  sender_identity:string;
  sender_sid:string;
  destination_identities:[string];
  destination_sids:[string];
  nonce:[ubyte];              // UserPacket 去重；无则空
  packet_value_type:ubyte;    // 便于快速过滤：User/Chat/Stream/Rpc/...
  data_packet_proto:[ubyte];  // 完整 livekit.DataPacket protobuf 字节
}

table RoomUpdate {
  room_id:uint;
  room_name:string;
  metadata:string;
  active_recording:bool;
  num_participants:uint;      // 可选，仅供对端展示；权威人数仍以本地+RelayIn 为准
  empty_timeout:uint;
  departure_timeout:uint;
}

table SpeakersChanged {
  room_id:uint;
  speakers:[SpeakerInfoFb];   // 可选优化；默认可不发
}

table SpeakerInfoFb {
  participant_sid:string;
  level:float;
  active:bool;
}

table ConnectionQualityUpdate {
  room_id:uint;
  updates:[ConnectionQualityInfoFb];
}

table ConnectionQualityInfoFb {
  participant_sid:string;
  quality:ubyte;
  score:float;
}

table SubscriptionPermissionUpdate {
  room_id:uint;
  publisher_sid:string;
  // 与 livekit.SubscriptionPermission 对齐的精简表示
  permission_proto:[ubyte];
}

union EnvelopeBody {
  LinkHello,
  LinkHelloAck,
  Heartbeat,
  RoomSnapshot,
  ParticipantJoin,
  ParticipantUpdate,
  ParticipantLeave,
  TrackPublish,
  TrackUnpublish,
  TrackMuted,
  KeyFrameRequest,
  LayerSubscription,
  SenderReport,
  MediaRtp,
  MediaRtcp,
  DataPacketRelay,
  RoomUpdate,
  SpeakersChanged,
  ConnectionQualityUpdate,
  SubscriptionPermissionUpdate
}

table RelayEnvelope {
  seq:ulong;
  room_id:uint;          // 0 = 链路级（hello/heartbeat）
  body:EnvelopeBody;
}

root_type RelayEnvelope;
```

约定：

- **所有**应用数据（含 RTP、DataChannel）都必须是 `RelayEnvelope`。
- `MediaRtp.rtp_packet` 是原始 RTP 字节；FlatBuffer 只做统一信封与零拷贝切片访问，不重新打包编解码器 payload。
- 控制类消息与媒体类消息共用同一 root；走哪条 TCP 由发送端决定（hello/heartbeat/房间状态走控制连接；`MediaRtp`/`MediaRtcp` 走对应 `media_conn`）。

## 时序

详细分步时序（含 PlantUML）：[cascading-nats-relay-sequence.md](cascading-nats-relay-sequence.md) 与 [docs/uml/](uml/)。要点：**NATS 仅发现 / 交换 `relay_addr`；中继仅为 TCP + FlatBuffer**（含 DataPacket）。

```mermaid
sequenceDiagram
    autonumber
    participant A as Server A
    participant N as nats-server
    participant B as Server B
    participant Q as Participant Q on B

    A->>N: RoomOnline {room, nodeA, relay_addr A}
    N->>B: RoomOnlineRequest
    B-->>N: RoomOnlineResponse {nodeB, relay_addr B}
    N-->>A: nodes = [B]

    Note over A,B: nodeID 较小方拨号；已有链路则复用
    A->>B: TCP 控制 + 媒体连接（TLS）
    A->>B: FlatBuffer LinkHello
    B-->>A: FlatBuffer LinkHelloAck
    A->>B: FlatBuffer RoomSnapshot（A 本地 participant/轨道）
    B->>A: FlatBuffer RoomSnapshot
    B->>B: 为远端 P 建 RelayIn + Buffer
    B->>Q: ParticipantUpdate（Q 看到 P）

    Q->>B: 订阅 P 视频
    B->>A: FlatBuffer LayerSubscription
    B->>A: FlatBuffer KeyFrameRequest
    A->>A: RelayDownTrack → SendPLI
    A->>B: FlatBuffer MediaRtp{channel_id, rtp_packet}
    B->>B: Buffer.Write(rtp_packet) → SFU → Q

    P->>A: DataPacket
    A->>B: FlatBuffer DataPacketRelay
    B->>Q: 本机 DataChannel 下发

    A->>B: FlatBuffer ParticipantLeave
    B->>Q: ParticipantUpdate（P 离开）
```

## 发送端

### `FbTrackSender`（实现 `sfu.LocalTrackSender`）

```go
type LocalTrackSender interface {
	IsBound() bool
	WriteRTP(p *rtp.Packet, opts *SampleWriteOptions) error
	WriteSample(sample media.Sample, opts *SampleWriteOptions) error
}
```

- `IsBound()`：链路 `READY`，且对端已确认 `TrackPublish`。
- `WriteRTP`：`Marshal` RTP → 建 `MediaRtp` FlatBuffer → 入对应媒体连接发送队列。
- `WriteSample`：中继不用，返回错误。

`MediaTrackRelays.AddRelay` 一律走 TCP + FlatBuffer：

1. 为每层分配 `channel_id`，选择 `media_conn`。
2. 发 `TrackPublish` FlatBuffer，等确认或首个 `KeyFrameRequest`。
3. 用 `FbTrackSender` 构造现有 `RelayDownTrack`，挂到 `WrappedReceiver`。
4. 删除/不再调用基于 PeerConnection 的 `PublishTrack` / `PublishSimulcastTrack` 中继路径。

### DataPacket / 文字聊天（现 cascading 缺口，本方案必做）

**现状缺口：** `Room.onDataPacket` → `BroadcastDataPacketForRoom` 只遍历 `GetLocalParticipants()`（显式排除 `IsRemoteRelay`），没有任何 `RemoteRoom` / `RelayParticipant.PublishDataPacket` 出口，因此：

- 文字聊天（`DataPacket.ChatMessage`）
- 自定义数据（`UserPacket` / topic）
- DataStream（含文本流 Header/Chunk/Trailer）
- RPC Request/Ack/Response
- SipDtmf、符合条件的 Transcription

都不会离开本机 server。

**本方案接线：**

1. 在 `BroadcastDataPacketForRoom`（或并列的 `relayDataPacketToRemoteRooms`）中，对本机产生的包：
   - 广播：发给该 room 上每一个已建立的 `RelayLink`（`DataPacketRelay`）。
   - 定向：若 `destination_identities` / `sids` 命中对端节点上的 RelayIn 或「未知本地、可能在远端」的 identity，则发到对应 Link；全部目标都在本机则不发。
2. 载荷：`data_packet_proto = proto.Marshal(dp)`，保留 ChatMessage、User、Stream、Rpc 等完整 oneof；FlatBuffer 只做路由信封。
3. 对端收到后：`proto.Unmarshal` → 以 **源 identity** 为发送者，调用仅面向本机真实客户端的下发（`SendDataPacket`），**禁止**再次打入跨节点出口（见防环）。
4. 可靠/不可靠：`kind` 映射到本机 reliable/lossy DataChannel。
5. 去重：带上 `UserPacket.nonce`；对端走现有 `IsDataMessageUserPacketDuplicate`。
6. 默认走**控制连接**（聊天与信令同可靠有序）。若控制连接拥塞，可将 lossy UserPacket 改走一条低优先级媒体连接，但 ChatMessage / Stream / RPC 必须走控制连接以保序。

**防环：**

- 每个 `DataPacketRelay` 隐式「来自对端节点」；对端下发时打 `fromRelay=true`，`BroadcastDataPacketForRoom` 对 `fromRelay` 包**不再**外发。
- 或维护 `relayedNonce` / `seq` 集合；三节点同名 room 时只做 **source 节点发出、其他节点只落地**，不做洪泛转发（v1：全连接下每条边只传「本机真实 participant 产生」的包）。

**与 Participant/Room 状态的分工：**

| 事件 | Envelope |
| --- | --- |
| 聊天 / User / Stream / RPC / DTMF / Transcription | `DataPacketRelay` |
| 入房后 name/metadata/attributes/permission | `ParticipantUpdate`（源 participant `OnParticipantUpdate` 时推送） |
| Track mute/unmute | `TrackMuted` + 可选停发 RTP |
| Room metadata / ActiveRecording | `RoomUpdate` |
| 订阅权限 | `SubscriptionPermissionUpdate` |
| 连接质量 | `ConnectionQualityUpdate`（建议 ≥2s 降频） |
| Active Speakers | 默认不发；可选 `SpeakersChanged` |

### 反向控制

- `KeyFrameRequest` → `Receiver().SendPLI`
- `LayerSubscription` → 只推订阅层，暂停其余 `FbTrackSender`，并走 dynacast
- `SenderReport` → 约 1s 一次，供对端音视频同步

## 接收端

无 PeerConnection 的 RelayIn：

1. `ParticipantJoin` → 建 `ParticipantImpl`（`IsRemoteRelay=true`，`TransportMode=RelayLink`，不建 `TransportManager`），`Room.Join`，`AutoSubscribe=false`。
2. `TrackPublish` → `AddRelayReceiver` + `Buffer.Bind`；`MediaRtp` → `Buffer.Write(rtp_packet)`。
3. `WebRTCReceiver` 允许 `receiver==nil`，header extensions 来自 `TrackChannel`。
4. `RelayTrackRemote` 实现 `sfu.TrackRemote`，字段来自 FlatBuffer。
5. track SID **沿用源端** `TrackInfo.sid`，两边一致。
6. `ParticipantLeave` / `TrackUnpublish` / `TrackMuted` / `RoomUpdate` / `SubscriptionPermissionUpdate` / `ConnectionQualityUpdate` 更新本机 RelayIn 或 room 视图，并广播给本机真实客户端。
7. `DataPacketRelay`：Unmarshal 后只下发给本机真实 participant；`fromRelay` 防环。
8. Buffer 产生的 PLI/FIR → 回 `KeyFrameRequest`；NACK 丢弃（TCP 可靠）。

## 背压与可靠性

与原先 TCP 方案相同：

| 状态 | 排队时延 | 动作 |
| --- | --- | --- |
| 正常 | < 100ms | 全发 |
| 轻度 | 100–300ms | 暂停最高视频层 |
| 重度 | 300–1000ms | 只留最低层；视频丢到下一关键帧后 PLI |
| 断开 | > 1000ms 或队列 > 8MiB | 重连该媒体连接 |

- 音频连接不参与视频丢帧；`TCP_NODELAY`；应用层队列为主。
- 心跳：控制连接每 2s `Heartbeat`，6s 无收则断。
- 重连：指数退避；`epoch` 未变则差异 `RoomSnapshot`；变了则清 RelayIn 重建。
- 断开宽限期 10s；room 关闭发 Leave，并实现 `RoomOffline` + `RemoveRemoteNodeFromRoom`。

## 安全与配置

- TLS 1.3；`LinkHello.auth_token` 用 API secret 签发短时 JWT。
- `relay_addr` 仅来自已认证 NATS 的 `RoomOnline`。

```yaml
rtc_relay:
  enabled: true
  # 仅支持 TCP + FlatBuffer；不再提供 webrtc PeerConnection 中继
  nats:
    address: nats://10.0.0.10:4222
  tcp:
    listen: 0.0.0.0:7890
    advertise: 10.0.0.21:7890
    video_connections: 2
    tls:
      cert_file: /etc/livekit/relay.crt
      key_file: /etc/livekit/relay.key
      ca_file: /etc/livekit/relay-ca.crt
    backpressure:
      soft_delay_ms: 100
      hard_delay_ms: 300
      disconnect_delay_ms: 1000
      max_queue_bytes: 8388608
```

`rtc_relay.enabled = true` 时只启用 TCP + FlatBuffer 中继。不保留 `transport: webrtc` 开关，也不做与旧 PeerConnection 中继的双栈兼容；升级节点需全部切换到本方案。

## 主要代码落点

| 路径 | 职责 |
| --- | --- |
| `flatbuffers/relay_link.fbs` | 统一 schema |
| `pkg/rtc/relaylink/` | TCP Link、FlatBuffer 编解码、发送队列、`FbTrackSender`、`RelayTrackRemote` |
| `pkg/service/rtc_relay_service.go` | 监听、`nodeID→Link`、与 RoomManager 对接 |
| `protobufs/rpc/cloud_relay.proto` | `RoomOnline*` 增 `relay_addr`（发现仍用 psrpc/protobuf） |
| `pkg/config/config.go` | `TCP` 监听/advertise/TLS/背压配置 |
| `pkg/rtc/remote_room.go` / `relaymanager.go` | reconcile 改为发 FlatBuffer 会话，不建 RelayParticipant PC |
| `pkg/rtc/mediatrackrelays.go` / `mediatrack.go` | TCP+FB 发布/接收分支 |
| `pkg/sfu/receiver.go` | `receiver==nil` |
| `pkg/rtc/participant.go` | `RelayLink` 模式 |
| `pkg/service/roommanager.go` | Join/Leave/Snapshot、`RemoveRemoteNodeFromRoom` |
| `pkg/rtc/room.go` | `BroadcastDataPacketForRoom` 增加跨节点出口；RoomUpdate / mute / CQ / 订阅权限挂钩 RemoteRoom |

说明：NATS 上的 `RoomOnline` 仍是 psrpc/protobuf——那是**发现总线**，不是 server↔server 中继载荷。中继载荷 100% FlatBuffer。

## 测试与指标

`tc netem`：0/1/3/5% 丢包，RTT 50/150ms；对比现有 WebRTC 中继 vs TCP+FlatBuffer。

指标：`relay_link_state`、`relay_link_rtt_ms`、`relay_send_queue_delay_ms`、`relay_send_queue_bytes`、`relay_dropped_frames_total`、`relay_reconnects_total`、`relay_fb_encode_us` / `relay_fb_decode_us`。

---

## 实现步骤（以 git commit 为粒度）

下列每个条目对应一次独立、可编译（或至少可审查）的 commit。建议在分支 `cascading-tcp-flatbuffer` 上顺序提交；commit message 可用条目标题。

### Phase 0 — 脚手架与发现扩展

1. **`docs: revise cascading design for TCP + unified FlatBuffer relay`**  
   本文件定稿（本 commit 可只含文档）。

2. **`build: add flatbuffers schema and generated Go for RelayEnvelope`**  
   - 新增 `flatbuffers/relay_link.fbs`  
   - 引入 `flatbuffers` 代码生成（Makefile/mage 目标）  
   - 生成 `pkg/rtc/relaylink/fbs/...`  
   - CI 校验 schema 与生成代码一致  

3. **`config: add rtc_relay tcp listen/advertise/tls/backpressure settings`**  
   - `RtcRelayConfig` 增加 `TCP`（listen、advertise、TLS、backpressure、video_connections）  
   - `enabled=true` 即启用 TCP+FlatBuffer；无 `transport` 枚举  

4. **`rpc: extend RoomOnline request/response with relay_addr`**  
   - 改 `cloud_relay.proto`，重新生成 psrpc  
   - SignalClient / CloudRelayService 读写 `relay_addr`；中继固定为 TCP+FlatBuffer  

### Phase 1 — TCP 链路与 FlatBuffer 帧收发

5. **`relaylink: implement length-prefixed FlatBuffer framer`**  
   - `ReadEnvelope` / `WriteEnvelope`  
   - 单测：往返 `Heartbeat`、`LinkHello`  

6. **`relaylink: add TLS TCP dialer, listener, and connection pair manager`**  
   - 控制连接 + K 条媒体连接  
   - nodeID 小端拨号；`nodeID → *Link` 表  
   - `rtc_relay.enabled` 时在 `RTCRelayService.Start` 中启动监听  

7. **`relaylink: LinkHello handshake, heartbeat, and reconnect with epoch`**  
   - JWT 鉴权  
   - 心跳超时断链、指数退避重连  
   - 单测：假对端握手 / 超时  

8. **`relay: wire RoomOnline to open or reuse RelayLink by relay_addr`**  
   - 发现对端后建立/复用 Link  
   - 尚不发业务 snapshot（可先只打日志）  

### Phase 2 — 房间状态中继（无媒体）

9. **`relaylink: encode/decode room snapshot and participant join/update/leave`**  
   - FlatBuffer ↔ 内部 DTO / 部分 `livekit.ParticipantInfo` 映射  
   - 单测覆盖字段往返  

10. **`room: add RelayLink transport mode on ParticipantImpl without PeerConnection`**  
    - `IsRemoteRelay` + 不建 TransportManager  
    - 空 Signal sink；状态可置 `ACTIVE`  
    - 不触发 `AddTrackRelayToAllNodes`  

11. **`roommanager: create RelayIn participant from ParticipantJoin FlatBuffer`**  
    - `Room.Join`，`AutoSubscribe=false`  
    - 本地客户端能通过 ParticipantUpdate **看见**远端人（仍无轨道）  

12. **`remote_room: reconcile emits FlatBuffer ParticipantJoin/Leave instead of RelayParticipant PC`**  
    - 去掉创建/启动 `RelayParticipant` PeerConnection 的路径  
    - 统一走 FlatBuffer 会话  

13. **`relay: exchange RoomSnapshot after hello for each shared room`**  
    - 双向 snapshot；按 identity 幂等 upsert  
    - 集成测试：A/B 各一人，互见列表  

14. **`relay: implement RoomOffline and RemoveRemoteNodeFromRoom cleanup`**  
    - 补齐空实现；room 关闭时 Leave + 可选拆 Link 引用  

### Phase 3 — 音频媒体

15. **`relaylink: FbTrackSender implements LocalTrackSender via MediaRtp`**  
    - 池化 builder；写入媒体连接队列  

16. **`sfu: allow WebRTCReceiver with nil RTPReceiver and injected header extensions`**  
    - 纯单测  

17. **`mediatrack: AddRelayReceiver binds Buffer from TrackChannel metadata`**  
    - `RelayTrackRemote`  
    - `TrackPublish` → 建 track / receiver / buffer  

18. **`relay: forward audio RTP over FlatBuffer and play out to local subscribers`**  
    - `AddRelay` TCP 分支  
    - PLI 暂可简化  
    - 集成测试：A 推音频，B 订阅可听  

### Phase 4 — 视频、simulcast、同步

19. **`relay: video single-layer MediaRtp path with KeyFrameRequest`**  
    - Buffer RTCP PLI → FlatBuffer `KeyFrameRequest` → `SendPLI`  

20. **`relay: simulcast layers as multiple TrackChannels and FbTrackSenders`**  
    - 每层独立 `channel_id`  

21. **`relay: LayerSubscription to push only subscribed qualities`**  
    - 对接 dynacast / `UpdateSubscribedQuality`  

22. **`relay: SenderReport FlatBuffer for A/V sync on RelayIn`**  
    - `Buffer.SetSenderReportData`  

### Phase 5 — 文字聊天 / DataPacket 与房间态补齐（现 cascading 缺口）

23. **`relay: DataPacketRelay for ChatMessage and UserPacket across nodes`**  
    - 改 `BroadcastDataPacketForRoom`：本机真实 participant 产生的包外发到各 `RelayLink`  
    - 对端 `fromRelay` 下发、防环  
    - **集成测试：A 发文字聊天，B 收到；定向 identity；nonce 去重**  

24. **`relay: DataPacketRelay for DataStream and RPC payloads`**  
    - Stream Header/Chunk/Trailer 保序走控制连接  
    - RPC 按 destination 定向；无目标在对端则不发  
    - 测试：跨节点文本 DataStream、RPC 往返  

25. **`relay: SipDtmf and agent Transcription forward with same local rules`**  
    - 与 `participant.onDataMessage` 的 shouldForward 条件对齐  

26. **`relay: TrackMuted FlatBuffer and stop/resume MediaRtp on mute`**  
    - 接通现注释掉的 mute→relay 路径  
    - 对端更新 RelayIn track muted，并通知本机订阅者  

27. **`relay: continuous ParticipantUpdate after join for metadata/attributes/name`**  
    - 源 `OnParticipantUpdate` → FlatBuffer `ParticipantUpdate`  
    - 对端更新 RelayIn 并 `broadcastParticipantState`  

28. **`relay: RoomUpdate for metadata and active_recording`**  
    - 本机 `protoProxy.Updated` / `SetMetadata` → 对端 `SendRoomUpdate` 给真实客户端  

29. **`relay: SubscriptionPermissionUpdate across nodes`**  
    - 发布者权限变更推到持有该 track 订阅者的节点  

30. **`relay: ConnectionQualityUpdate at low frequency`**  
    - ≥2s；映射到对端关于 RelayIn 的 CQ 广播  

### Phase 6 — 背压、清理旧 PC 中继、测试与文档

31. **`relaylink: per-connection send queue with backpressure drop-to-keyframe`**  
    - 音频优先；Chat/Stream/RPC 不丢，只阻塞或断开  

32. **`telemetry: prometheus metrics for relay link, queue, drops, fb codec latency, data relay`**  
    - 含 `relay_data_packets_total{type,direction}`  

33. **`cleanup: remove PeerConnection-based participant/media relay path`**  
    - 删除或停用 `RelayParticipant` 媒体中继、`RoomSignalRelay` 会话建 PC 等旧路径  
    - cascading 仅保留：NATS 发现 + TCP FlatBuffer 中继  
    - 不保留 webrtc/tcp 双栈开关  

34. **`test: integration suite for same-name room over TCP FlatBuffer relay`**  
    - 互见、互订、**文字聊天**、DataStream、mute、RoomUpdate、断线重连、epoch、room 关闭  

35. **`docs: update cascading sequence diagrams for TCP FlatBuffer path`**  
    - 同步 `docs/cascading-nats-relay-sequence.md` 与 `docs/uml/*`  
    - 标明 NATS 仅发现；中继仅为 TCP+FB；补 DataPacket 时序  

### Commit 粒度约定

- 每个 commit **只做上表一件事**；测试与其生产代码同 commit。  
- schema 变更与生成代码同 commit（#2、以及之后改 `.fbs` 的 commit）。  
- `rtc_relay.enabled` 控制是否启用级联；启用后**只**走 TCP+FlatBuffer。  
- 合并前至少跑通：#13（互见）、#18（音频）、#19（视频）、**#23（文字聊天）**、#24（DataStream/RPC）、#26（mute）、#34（重连与房间态）。

## 风险摘要

- TCP 队头阻塞：靠多媒体连接 + 背压丢层缓解。  
- FlatBuffer 每包建 buffer 的 CPU：媒体路径必须对象池 + 复用 builder；可用 `rtp_packet` 零拷贝切片。  
- 无双栈回退：集群需一次性切到本方案；未升级节点无法与新节点做媒体/数据中继。
