# FHBP / FHTP v1 —— 后端下发与任务通信协议

本文定义**通讯器（Communicator = console 本身）**与**调度器（Scheduler = 公网服务器）**之间的两套协议：

- **FHBP**（FreeHand Backend Provisioning）：调度器把 gvx 后端下发到通讯器，通讯器落盘到自己的运行目录 `backend/`。
- **FHTP**（FreeHand Task Protocol）：调度器下发任务、通讯器驱动执行器（gvx_backend）并回报结果。

它与现有 `scheduler-protocol.md`（FHSP v1，调度器 ↔ 沙箱工作负载的 stdin/stdout 单次信封）互补，不替换后者。沿用其三条公理：**验证者不与被验证者共享命运；生命周期只有一个所有者；能力不在沙箱内。**

## v1 定稿决策（本轮确认）

1. **身份**：通讯器就是 console 本身；任务执行器是 `gvx_backend`（容器内 freehand-mbt ELF）；调度器是公网服务器。
2. **首次确认**：调度器先部署 → 调度器生成连接 apikey → 运维在 console 填「调度器地址 + apikey」完成认证连接。
3. **秘钥边界**：调度器把「模型地址 / 模型 apikey / 模型名称 / 模型参数」下发给通讯器，由通讯器注入容器，保持现有 `run_task` 行为不变。容器只拿到运行时需要的模型 apikey，拿不到调度器连接凭据。
4. **签名**：apikey 作 Bearer 连接凭据；保留 Ed25519 清单签名与外层任务签名；公钥在握手时下发并由通讯器固定（pin）。
5. **传输**：wss://（加密 WebSocket 长连接），理由见 §1.4。
6. **制品传输**：小文件 inline；大制品走「调度器签发下载地址 + 一次性下载票据」经 HTTPS 直下到通讯器本地，wss 只传信令，大字节不流经连接网关；wss 分块仅作受限网络兜底，见 §2.3。
7. **revision 绑定（G5 定稿）**：沙箱创建时绑定当时 active revision，任务按沙箱绑定的 revision 校验；允许调度器把某 revision 标为**强制退役**以推安全升级——退役后该 revision 的沙箱不再接新任务，在跑任务跑完后强制停止，见 §2.5、§3.2。
8. **执行器归属与容量下发**：执行器生命周期归 console 自管，协议不设 `sandbox.create/delete/start/stop` 消息；调度器只看通讯器上报的容量，有 free 就下发、没有就等下次上报；提前终止用 `task.cancel`，见 §3.9。
9. **型号保底 + 本地扩缩（混合方案定稿）**：每个 backend_id 保底 1 个执行器（解决「free=0 不下发」的死锁），其余由 console 按负载本地扩缩；容量仍按已运行空闲上报，协议零改动，见 §3.9。
10. **后端移除（两阶段确认 + 24 h 宽限）**：调度器先 `backend.remove.prepare` 拿到只读 plan（回显 active / 在跑 / 空闲 / 预计回收字节），再以 `backend.remove.commit` + confirm 令牌提交；提交后 24 h 宽限期内可 `backend.remove.cancel` 撤销，期满才真正删磁盘制品。它与 `retire`（停止接新任务）是不同操作，见 §2.5。

## 0. 角色与当前问题

| 角色 | 职责 | 持有密钥 |
|---|---|---|
| 调度器 Scheduler（公网服务器） | 后端制品与版本的所有者；任务签名与按容量下发；权威账本；四路核对裁决；模型配置下发；**不管理执行器生命周期** | 连接 apikey 的签发方、清单签名私钥、任务签名 seed、模型 apikey |
| 通讯器 Communicator（= console 进程） | 填地址+apikey 连接调度器；接收后端/任务/模型配置；驱动 gvx_backend；回报结果；管理 `<runtime>/backend/`；**自管执行器生命周期并上报容量** | 仅「连接 apikey」（运维填入）+ 握手固定的两个**公钥** |
| 执行器 Executor（= gvx_backend，容器内） | 给 agent 一个独立环境，跑 freehand-mbt 完成一次任务 | 仅任务期由通讯器注入的模型 apikey；无任何调度器凭据 |

通讯器与 console 是**同一进程内的同一个角色**；`gvx_backend` 是它驱动的执行器，不是通讯器本身。协议按角色边界定义。

**执行器归属（定稿）**：执行器生命周期完全由 console 自管——创建、启停、销毁、数量上限都是本地决策，协议不设 `sandbox.create/delete/start/stop` 消息。调度器不识别单个执行器，只看通讯器上报的**容量**（按 backend/revision 分组的 total/busy/free）；有 free 就下发任务，没有就等下一次容量上报，不排队堆积。任务需提前结束时下发 `task.cancel`（§3.8），执行器是否在取消后销毁由 console 本地决定。

**现状回答**：`freehand-console` 最初的 `gvx_backend` 不是下发的，而是启动时由 `GvxConfig::from_env()` 从环境变量读取（`GVX_RUNGVX`/`GVX_IMAGE`/`GVX_BINARY`/`GVX_TEMPLATE`/`GVX_SESSION_DIR`/`GVX_ENV_KEYS`），没有任何调度器参与，也没有版本、摘要或签名。FHBP 把它换成「调度器签发清单 + 通讯器原子落盘」。

**首次连接流程（定稿）**：

1. 调度器部署完成，生成一个连接 apikey（建议按通讯器实例一机一钥，便于吊销）。
2. 运维在 console 的设置界面填写 `scheduler_url` 与 `conn_apikey`。
3. console 用 `Authorization: Bearer <conn_apikey>` 发起 wss 握手；调度器校验通过后返回 `hello_ack`。
4. `hello_ack` 携带 `scheduler_pub` / `task_pub` 两个公钥（hex）；console 本地计算其 SHA-256 前 16 hex 作为指纹并显示，人工确认后固定到 `<runtime>/trust/`（pin）。指纹不在帧内传输。
5. 之后每次连接比对指纹，不一致则拒绝连接并告警——防止中间人换钥。

## 1. 通用控制通道

### 1.1 传输
公网 `wss://` 全双工、保序、单条长连接。通讯器主动外连调度器，能穿 NAT，无需容器回连、不用 `ExposeService`、不用 HTTP 长轮询。执行器（沙箱内工作负载）仍只走 stdin/stdout，看不到本通道。

### 1.2 帧格式
每帧一行 UTF-8 JSON（与 FHSP v1 一致，便于复用解析与日志脱敏）：

{"v":1,"type":"backend.offer","mid":"m_01J...","ts":1765000000000,"ack":null,"body":{}}

| 字段 | 约束 |
|---|---|
| `v` | 必须 1，否则 `unsupported_version` |
| `type` | 见各协议消息表，未知类型 `unsupported_type` |
| `mid` | 消息 id，`[A-Za-z0-9._-]`，64 B，全局唯一；重发沿用同一 `mid` |
| `ts` | 毫秒时钟，新鲜度 ±120 s；重发帧保留原 `ts` 并带 `resent:true`，接收方对重发跳过新鲜度、仅按 `mid` 去重 |
| `ack` | 应答所指的 `mid`；单向通知为 null |
| `body` | 类型相关对象；**不得含任何密钥明文**，唯一例外是 `model.credential.value`（见 §2.7），且该值不落盘、不回显、不进日志、独立 mid |

**控制帧签名**：破坏性/状态变更消息（`backend.activate`、`backend.retire`、`backend.remove.commit`、`backend.remove.cancel`、`task.cancel`）必须带 `sig`，签名域为 `type|mid|ts|canonical_json(body)`，用清单签名私钥（`scheduler_pub` 对应）签发；验签失败回 `unauthorized`。`backend.remove.commit.confirm` 只是防误操作令牌（公开值哈希），**不是认证凭证**——认证由本签名与 TLS 共同提供。

### 1.3 握手与身份认证
1. console 首次启动填写 `scheduler_url` 与 `conn_apikey`，二者存到本地配置。连接 apikey 只作为 `Authorization: Bearer <conn_apikey>` 出现在 wss 握手头，不进帧体、不进 URL、不进日志、不进 argv。
2. wss 握手：TLS 服务器证书必须校验（公网必须开），Bearer 只在 Upgrade 请求头出现一次。
3. `hello { v, node_id, caps:["gvx","sha256","chunked"], client_nonce }`；`node_id` 由通讯器启动时随机生成并本地保存，仅用于日志关联。调度器在 `hello_ack` 下发由连接 apikey 派生的 `conn_id`（`sha256(apikey)[0:16]`），它是**鉴权身份**，票据与任务绑定它而非自述的 `node_id`。
4. 调度器校验 Bearer 通过后回 `hello_ack { session_id, conn_id, scheduler_pub, task_pub, model, backend_policy, server_ts }`，两个 Ed25519 公钥以 hex 下发；`model` 仅为非敏感提示，**唯一权威是已签名清单内的 model**（§2.1）。
5. 通讯器把收到的两个公钥指纹（SHA-256 前 16 hex）显示在 UI，**由人确认后**写入 `<runtime>/trust/` 固定。后续连接若指纹变化，拒绝连接并告警（防中间人）；不提供静默信任选项。
6. 模型配置的唯一权威是已签名清单内的 `model`；`hello_ack.model` / `model.profile` 仅作提示或热更新提议，须落入新 revision 才生效，不得直接覆盖会话配置。apikey **值**只经 `model.credential` 下发（§1.2 的唯一帧体例外），明文只在内存，不写入 `backend/`、不写入日志（§2.2）。

### 1.4 传输选型：安全性与性能
用户问「安全性和性能哪个最好」，结论：**安全性三者等价（都在 TLS 上），性能 wss 最好，因此选 wss。**

- **安全性**：三者都跑在 TLS 上，链路机密性与身份认证能力等价。差别只在攻击面与实现约束：
  - wss：攻击面是「一次 Upgrade + 长连接上的帧」。Bearer 只在握手头出现一次，帧体无密钥明文，配合公钥固定可收敛中间人风险。
  - HTTPS SSE + POST：每条上行是独立请求，短连接天然隔离；但需两套端点与状态对齐，重连语义复杂。
  - gRPC / gRPC-Web：强类型 schema 利于审计；native console 不需要 Web 兼容层，但引入 protobuf 与 tonic 依赖。
- **性能**：wss 单连接、无逐条 HTTP 头开销、延迟最低、全双工，最契合「一行 JSON + 租约心跳 + 进度行」的消息模型；SSE + POST 上行每条新请求有额外开销；gRPC 的 protobuf 更紧凑但增加序列化成本。
- **结论**：`wss://`。安全等价且攻击面可用「Bearer 只在握手 + 公钥固定 + 帧内无密钥」收敛，性能最优。

### 1.5 上万通讯器/执行器规模下的选型（定稿）

用户补充：连接 apikey **一个 console 绑定一个**；调度器最高预期扩展到**上万通讯器和执行器**。

**结论：wss 仍是正确选择，不需要换协议。** 关键认识是——三种方案在「持久连接数 = 10k」上等价：

- wss：每通讯器 1 条持久连接。
- gRPC 双向流：每通讯器 1 条 HTTP/2 持久流，连接数同样是 10k。
- SSE + POST：下行 SSE 仍是 10k 条持久连接，**并未减少**；只有上行 POST 无状态。

也就是说，没有哪种传输能消灭「上万条长连接」这个事实。差异在运维特性，不在连接数。

**10k 量级资源估算（量级正确即可）**：内存约 1 GB（每连接内核缓冲 64 KB + TLS 会话 10 KB + 应用态 30 KB）；租约续期约 167 msg/s，WS ping 约 333 msg/s；滚动发布时带 jitter 的重连惊群约 333 次/s。**真正的大头是 `task.progress`**：1 万并发任务按 ≤500 ms 节流可达约 2 万帧/s，比上述心跳高约两个数量级。因此 progress 必须按节点批量聚合、走可丢弃通道、默认关全文，且不参与账本裁决。TLS 握手开销由 session resumption 摊掉。10k 在 WebSocket 已验证的规模区间内。

**不换协议的理由**：行 JSON 帧由 wss 直接承载，不引入 protobuf 工具链（本机已有 cmake/aws-lc 构建负担）；gRPC 的 HTTP/2 流控与强类型在「每客户端单连接、低频任务信封」场景收益有限；SSE+POST 的 CDN 友好在 native 客户端 + 点对点下发场景不显著。

**但必须按规模化要求设计（这是真正的瓶颈所在）**：

1. 拆出**连接网关层**：网关只维持连接与转发，不持有调度状态。
2. **无状态鉴权**：10k 个 apikey 只存加盐哈希，握手时校验，网关不保存会话态。
3. 重连**退避 + 抖动（jitter）**，避免滚动发布时 10k 同时重连的惊群。
4. **session_id 重绑定**：断线重连后凭 session_id 恢复上下文，不依赖连接粘性。
5. 大上行（`task.finished` 带产物）走独立的 **stateless POST** 路径，减轻长连接负担；协议保留该可选路径。
6. 一机一钥在 10k 下的运维要求：批量下发/吊销/轮换，吊销经控制消息即时生效而非等下次握手。
7. 后端制品**不走 wss**：调度器签发下载票据，通讯器经 HTTPS 直下（见 §2.3）。10k 客户端同时拉上百 MB 镜像若全经连接网关，网关带宽即为瓶颈；票据下载可交给对象存储 / CDN 分担。

**何时重新评估**：连接数 >100k，或需要多区 active-active、客户端在移动网络/严格代理后 → gRPC 双向流（流控、强类型、deadline）或 SSE+POST（CDN 友好）；任务信封变得频繁且很大 → gRPC 流控或 POST 上行；客户端改为浏览器 → gRPC-Web 或 SSE+POST（但 wss 在浏览器同样可用）。

## 2. FHBP v1 —— 后端下发协议

### 2.1 后端清单 BackendManifest
调度器签发的唯一权威描述。通讯器只执行清单，不自行决定后端内容。

清单字段：`v, backend_id, revision, kind:"gvx", created, expires_at, retired:bool, artifacts[], model, sig`。`retired` 由调度器签发，标记该 revision 强制退役，默认 false。
每个 `artifacts[]` 元素：`{role, name, digest:"sha256:<hex>", size, transport, meta?}`，role 取 `rungvx | image | workload | template | policy`。

- `artifacts[].meta` 直接填充 `ImageInfo { name, tag, id, created, size, source }`；`source` 由通讯器改写为落盘后的本地绝对路径。
- `model` 是**非敏感**配置：`{ api_base, model, provider, params, api_key_env }`，其中 `api_key_env` 只是变量名（如 `TOKENPLUS_API_KEY`），不含值。它随清单签名并持久化到 `manifest.json`。
- 模型 apikey 的**值**不进清单、不落盘：由调度器经 `model.credential` 消息在加密通道下发，通讯器仅驻留内存。
- 镜像只能来自清单中 role=image 的已校验制品；禁止使用本地扫描的未签名 tar（「只执行清单」的供应链底线，不设离线旁路）。
- `model` 的唯一权威是本节已签名字段；`model.profile` / `hello_ack.model` 只提示，须落新 revision 才生效。
- `artifacts/` 是只读且按清单摘要校验的权威目录；派生/合并结果写入独立的 `effective/`，不进入清单摘要集合。
- `retired=true` 表示因安全升级强制退役：绑定该 revision 的沙箱不再接新任务、在跑任务跑完后强制停止（§2.5）；退役标记必须随清单签名，通讯器不得本地自行置位。
- 签名域（canonical JSON：键按字典序、无空白、数组保序、不含 `sig` 字段）：`sig = ed25519_sign(manifest_key, canonical_json(manifest_without_sig))`。验签用固定的 `scheduler_pub`；摘要不符或签名不符一律拒绝激活。

### 2.2 模型配置下发与注入（对齐现有 run_task 行为）
1. 模型配置以 `manifest.model`（已签名）为唯一权威，`hello_ack.model` / `model.profile` 仅提议；`model.credential` 下发 apikey 值。`model` 字段为 `{api_base, model, provider, params, api_key_env}`，`api_key_env` 只是变量名。
2. **env_keys 的唯一来源**：`GvxConfig::from_manifest(active_revision)` 必须以 `manifest.model.api_key_env` 构造 `env_keys = [api_key_env]`，**不再读取 `GVX_ENV_KEYS`**。v1 约束为单变量；多变量须扩展清单字段 `api_key_envs: [String]`，不得就地拆分字符串。
3. **apikey 值不经进程环境**：禁止 `std::env::set_var`——否则所有子进程继承。值保存在通讯器内存的 `GvxConfig.credentials: HashMap<String, String>`；`run_task` 从该 map 取值，写入**本次任务**的 `SpawnRequest.env`，经 `rungvx -e <NAME>` 注入容器。
4. **子进程隔离**：`StdProcessRunner::apply` 在写入 `request.env` 前必须 `cmd.env_clear()`，保证 apikey 只到它所属的那一个 guest 进程；`health()` / `launch()` 等 `env: Vec::new()` 的派生进程继承不到任何敏感变量。
5. **config.json 的落点**：`artifacts/template/` 保持与清单摘要一致、只读；通讯器把 `manifest.model` 与模板合成后写入 `backend/revisions/<rev>/effective/config.json`（prompt.md 从模板复制或引用），`GvxConfig.template` 指向 `effective/`；现有 `run_task` 仍把模板文件复制到任务会话目录——**复制逻辑不变**，但源是 `effective/` 而非被改写的 artifacts。`effective/` 是派生产物，不参与清单摘要校验。
6. 容器里的 freehand-mbt 仍从环境变量读 apikey，行为与现有 E2E 完全一致；通讯器不向容器下发调度器连接 apikey。
7. apikey 值只存在于「调度器 → 通讯器内存 → 本次任务 SpawnRequest.env → 容器环境变量」这条链上，不进 argv、不进 `manifest.json`、不进日志、不进 stderr/进度行。
8. 调度器轮换 apikey 时发新的 `model.credential`，通讯器更新内存 map，下一次任务生效，已运行任务不受影响。
9. **任务级模型候选（D-038）**：`task.assign.models` 非空时，调度器在发送 `task.assign` 之前按候选顺序为涉及的 provider 发送 `model.credential` 帧（`api_key_env = WORLDTODO_PROVIDER_<provider_id>_API_KEY`，值为该供应商 API Key，仅驻留连接内存）。通讯器按顺序尝试候选，每次尝试将 `api_base/api_key_env` 等覆盖写入本次 `attempt-N/config.json`（保留 `effective/config.json` 模板中的 params），并通过 `rungvx -e <api_key_env>` 仅向本次子进程注入对应凭据；`TaskAssign.models` 为空时继续使用 `manifest.model` 单一候选与既有 `MODEL_API_KEY` 链路。

### 2.3 制品传输：HTTPS 下载票据为主，wss 分块为兜底
**为什么不让大制品走 wss**：现有 chunked 方案把二进制 base64 后塞进 JSON 帧，在 10k 规模有三个硬伤：(1) WebSocket 是保序 TCP，一个 tar 的下载会队头阻塞同连接上的 task.assign / lease.renew；(2) base64 +33% 带宽，每 256 KiB 一次 JSON 解析与编解码；(3) 所有字节流经连接网关，网关带宽成为分发瓶颈，且无法用 CDN 缓存。

**定稿方案：控制面 / 数据面分离**。wss 只传清单与「下载票据」，字节走 HTTPS 直达下载端点（调度器自身或它签发的对象存储预签名 URL），不经过连接网关。

1. **票据（download grant）**：调度器在 download.grant 消息中逐制品下发 {role, name, url, token, expires_at, digest, size}。票据是**授权凭证**，不是完整性凭证——完整性由 §2.1 已签名的 digest 负责；即便 URL 被篡改，字节与摘要不符就拒收。
2. **票据安全约束**：
   - 128 bit 随机、TTL 5–15 min、绑定 (conn_id, backend_id, revision, digest)——`conn_id` 是握手派生的鉴权身份，不是自述的 `node_id`；不同通讯器不得复用；
   - 用 Authorization: Bearer <token> 头传递，**不进 URL query**（避免被代理/访问日志记录），绝不复用连接 apikey；
   - 必须 HTTPS，调度器拒绝签发 http:// URL；
   - TTL 内允许多个 Range 请求（支持断点续传），按已下发字节数设上限；过期后由 download.renew 换发新票据，不重新握手。
3. **下载与校验**：通讯器流式写入 staging/<revision>/artifacts/<role>/<name>.part，完成后用清单摘要核对整个文件；通过才 rename 为正式文件。摘要不符 → backend.reject，清理该 revision 暂存。
4. **断点续传**：用 HTTP Range: bytes=<offset>- 续传；服务端返回 200（而非 206）则从零重下。在途 revision 的 `.part` 跨重启保留，已验证字节数写入该 revision `state.json` 的 `partials` 表；重启后 `backend.status` 上报 offset，调度器重发票据续传。仅已 remove / 已过期的 revision 才清 staging。
5. **inline 保留**：小于 64 KiB 的 policy/template 仍直接随 backend.offer 下发，省一次往返。
6. **兜底路径**：下载端点不可达或网络策略禁止直连时，回退到 wss chunked（按 digest 分块、逐块确认、按 offset 续传）。这是受限网络兜底，不是常态路径；两者产出的文件在 staging 中校验方式一致。

### 2.4 落盘布局
通讯器运行目录由 `FH_RUNTIME_DIR` 指定，默认 Windows `%LOCALAPPDATA%/FreeHand/console`：

<runtime>/
  trust/  scheduler.pub  task.pub  conn_apikey  node.json    # 公钥固定、连接 apikey、node_id
  backend/
    active.json            {"revision":37,"backend_id":"gvx-win-amd64"}   # 原子替换
    revisions/
      37/manifest.json
        effective/config.json   # model 与模板合成的派生产物，不入清单摘要
        artifacts/rungvx.exe
        artifacts/images/<image-id>.tar
        artifacts/workload/freehand-mbt.exe
        artifacts/template/config.json
        artifacts/template/prompt.md
        artifacts/policy.json
        state.json         {"state":"active","observed":{},"health":"ok"}
    staging/<revision>/    # 在途 .part 跨重启保留，offset 记入该 revision state.json.partials
                          # 仅 remove / 过期时清理；下载票据只驻留内存
                          # 下载票据只驻留内存，不写入 staging
  sessions/                # 任务会话（原 GVX_SESSION_DIR 的角色，config.json 在此按 model 生成）
  ledger/                  # 通讯器侧镜像，权威在调度器

### 2.5 原子激活、健康探测与回滚
1. 全部制品到齐（HTTPS 下载或 wss 兜底）→ 通讯器校验每个 artifact 摘要与清单签名 → 从 `staging/<revision>` 的 `.part` rename 为正式文件并 fsync。
2. 健康探测：`rungvx version`（现有 `health()` 即此命令）；探针沙箱与 `rungvx status` 属可选增强，默认不启用，不作为验收前置条件。
3. 通过后才原子 rename 到 `revisions/<revision>`；`active.json` 在 Windows 上必须用 `ReplaceFile` / `MoveFileEx(MOVEFILE_REPLACE_EXISTING)` 覆盖（同卷 rename 覆盖已存在文件并非原子），并 fsync 所在目录。
4. `activate` 保留上一 revision 至少 7 天；新 revision 连续两次健康失败则自动回滚到上一 `active` 并上报。`active.json` 记单调 `revision_high_water`；低 revision 的合法签名清单也不得降级激活，回滚须走显式签名的 `backend.activate`，否则回 `revision_downgrade`。
5. **revision 绑定（定稿）**：沙箱创建时把当时 active revision 写入 `state.json` 的 `bound_revision`；此后该沙箱的任务一律按 `bound_revision` 校验，不随全局 active 切换而改变；新沙箱一律用 active revision。
6. **强制退役逃生口**：调度器把某 revision 的清单标为 `retired=true`（安全级升级）或下发 `backend.retire` 消息后，通讯器对绑定该 revision 的沙箱：拒绝任何新 `task.assign`（`revision_retired`，提示重建沙箱）；已运行的任务允许跑完，终态上报后通讯器主动 stop 该沙箱。非安全升级不置 retired，旧沙箱自然退役。
7. **后端移除（两阶段确认 + 24 h 宽限）**：`backend.remove` 是**不可恢复**的破坏性操作，采用两阶段 + 可撤销，防止发错目标：
   - **预演**：S→C `backend.remove.prepare {backend_id, revision, reason}`；C→S `backend.remove.plan {plan_id, nonce, backend_id, revision, active, busy, idle, bytes_estimate, affected_sandboxes, expires_at}`。plan 只读、不改盘，回显真实状态供调度器/运维确认删的是不是目标。
   - **提交**：S→C `backend.remove.commit {plan_id, nonce, confirm, execute_at, sig}`，`confirm = sha256(plan_id + "|" + nonce + "|" + backend_id + "|" + revision)[0:16]` 只是**防误操作令牌、不是认证凭证**；认证由 §1.2 的控制帧签名 `sig` 与 TLS 提供。通讯器重算 confirm、核对 plan_id 未用过且未过期、nonce 匹配并验 `sig`，任一不符回 `bad_remove_confirm` / `plan_expired` / `unauthorized`。`execute_at = 提交时刻 + 24 h`。
   - **宽限与撤销**：24 h 内可 S→C `backend.remove.cancel {plan_id}` 中止；超时或已开始执行则回 `plan_expired`。`backend.remove_ack` 带 `state: scheduled|done`，让调度器区分排队与完成。
   - **执行**：期满后先停掉空闲的绑定沙箱、取消该 revision 的在途下载（`download.grant` / wss 分块），再删 `revisions/<revision>/` 与 `staging/<revision>/`；`bytes_freed` 为两者合计，最后更新 `capacity.update`（该槽位消失）。前置条件：非 active、无在跑任务的绑定沙箱——违反回 `backend_in_use`（先 retire 并等任务排空）。
   - **remove 与 retire 正交**：retire 只停止接新任务、保留制品；remove 删制品、不可恢复。冷门型号典型流程：retire → 任务排空 → prepare → plan 确认 → commit → 24 h 宽限 → 删除。

### 2.6 租约与离线降级
- 清单带 `expires_at`；连接保持期间由 `lease.renew` 续期（周期 60 s）。
- 过期未续期：标记 `backend.state = stale`，拒绝创建新沙箱，已有沙箱继续运行。
- 冷启动连不上调度器：加载 `active.json` 指向的 revision，若未过期则进入 `degraded` 可用态；已过期则进入 `offline` 态并在 UI 显示原因，不猜测后端。

### 2.7 消息表

| 方向 | type | body | 说明 |
|---|---|---|---|
| C→S | `hello` | `{v, node_id, caps:[...], client_nonce}` | 握手请求（Bearer 在 Upgrade 头，不在帧内） |
| S→C | `hello_ack` | `{session_id, conn_id, scheduler_pub, task_pub, model, backend_policy, server_ts}` | 握手应答；conn_id 由 apikey 派生，是指鉴权身份；指纹本地计算不在帧内 |
| C→S | `trust.pin` | `{scheduler_fp, task_fp}` | 人确认后固定公钥指纹 |
| S→C | `model.profile` / `model.credential` | `model` 提示 / `{api_key_env, value, expires_at}` | profile 仅提议（须落新 revision）；credential.value 是帧体密钥唯一例外（§1.2） |
| S→C | `backend.offer` | manifest + inline 制品（小文件） | 提供新 revision，不含票据 |
| S→C | `download.grant` | `{backend_id, revision, artifacts:[{role,name,url,token,expires_at,digest,size}]}` | 逐制品下发下载票据（wss 内，TLS 保护） |
| C→S | `download.renew` | `{backend_id, revision, role, name, digest, offset}` | 票据过期/续传时换发 |
| S→C | `download.renew_ack` | `{url, token, expires_at, upper_bound?}` | 新票据，不重握手 |
| C→S | `backend.accept` | `{backend_id, revision, missing:[...], downloaded:[{role,name,bytes,ms}]}` | 接受并报告缺失/下载统计 |
| C→S | `backend.reject` | `{backend_id, revision, reason}` | 签名/摘要/策略不符 |
| S→C | `backend.chunk` | 见 §2.3 兜底 | wss 分块内容（仅兜底） |
| C→S | `backend.chunk_ack` | `{offset, verified}` | 逐块确认（仅兜底） |
| S→C | `backend.commit` | `{backend_id, revision}` | 要求校验并暂存 |
| C→S | `backend.commit_ack` | `{state:"staged"|"rejected", reason?}` | 暂存结果 |
| S→C | `backend.activate` | `{backend_id, revision, sig}` | 切换 active；带控制帧签名 |
| C→S | `backend.activate_ack` | `{revision, health, state}` | 激活结果 |
| S→C | `backend.retire` | `{backend_id, revision, reason, security:true, sig}` | 强制退役某 revision（安全升级），带控制帧签名 |
| C→S | `backend.retire_ack` | `{backend_id, revision, affected_sandboxes:[...]}` | 已标记并列出受影响的绑定沙箱 |
| S→C | `backend.remove.prepare` | `{backend_id, revision, reason}` | 预演：请求只读 plan，不改盘 |
| C→S | `backend.remove.plan` | `{plan_id, nonce, backend_id, revision, active, busy, idle, bytes_estimate, affected_sandboxes, expires_at}` | 回显真实状态供确认 |
| S→C | `backend.remove.commit` | `{plan_id, nonce, confirm, execute_at, sig}` | 提交删除，24 h 后执行，带控制帧签名 |
| S→C | `backend.remove.cancel` | `{plan_id, sig}` | 宽限期内撤销，带控制帧签名 |
| C→S | `backend.remove_ack` | `{plan_id, backend_id, revision, state:"scheduled"|"done", bytes_freed?, remaining_revisions:[...]}` | 排队或完成并上报释放字节 |
| C→S | `backend.status` | `{active, revisions:[...], downloads:[{role,name,offset,digest}]}` | 心跳/重连时上报续传位点 |
| S↔C | `lease.renew` / `lease.renew_ack` | `{expires_at}` | 租约续期 |

## 3. FHTP v1 —— 任务通信协议

### 3.1 双层信封（关键设计）
- **外层 `task.assign`**：调度器 → 通讯器，走控制通道，承载路由、后端绑定与执行策略。
- **内层 v1 TaskEnvelope**：通讯器 → 沙箱工作负载 stdin，**逐字节原样转发**，`communicator.mbt` 的 `Gate.accept` 与签名域 `id|ts|nonce|text` 完全不变，无需改 MoonBit 侧。

外层签名域（与 `task_pub` 对应的私钥签发）：

task_id + "|" + backend_id + "|" + revision + "|" + conn_id + "|" + sha256(inner_envelope_line) + "|" + gateway_key + "|" + ts + "|" + deadline_ms + "|" + request_id

把 `backend_id`/`revision`/`conn_id`/内层摘要/`gateway_key`/`ts`/`deadline_ms` 签进去：前三者防改投到别的后端、revision 或通讯器；`conn_id` 是握手派生的目标鉴权身份，防同一签名任务跨通讯器重放（request_id LRU 是每机本地的）；`gateway_key` 决定工作负载验签公钥，替换会造成定向 `bad_signature`；`ts` 是签发时刻供新鲜度校验；`deadline_ms` 影响误杀/僵尸任务，必须防篡改。

**可选模型候选签名扩展（D-038）**：当 `task.assign.body` 含非空 `models` 数组时，在上述 9 段域末尾追加 `"|" + sha256(canonical_json(models))`（对象键 ASCII 字典序、无空白、数组保序、整数数字）。`models` 缺失、`null` 或空数组时签名域与 v1 逐字节一致。`models` 元素为 `{model_id, provider_id, api_base, model, provider, api_key_env}`（非敏感，不含 key）；由于整段哈希纳入签名，篡改任一候选字段（尤其 `api_base`）或候选顺序都会导致 `bad_assign_signature`。

### 3.2 任务下发
`task.assign.body`：`{task_id, request_id, backend_id, revision, conn_id, envelope, gateway_key, deadline_ms, sig, ts, models?}`——**不含 `sandbox`**，执行器由通讯器按 §3.9 本地选择；`conn_id` 必须是目标通讯器的鉴权身份。`models` 为可选有序候选数组（见 §3.1 签名扩展）。

**有序模型候选与失败降级**：
- 候选校验：`provider` 仅允许 `openai-responses` / `openai-chat` / `anthropic`；`api_base` 必须以 `http://` 或 `https://` 开头且无空白/控制字符；`api_key_env` 必须为合法环境变量名；候选最多 20 个。任一非法时在预留容量前回 `task.reject {reason:"invalid_task_models"}`。
- 凭据：按候选顺序检查通讯器内存中未过期的 `model.credential`；缺失/过期候选跳过并记入 `model_attempts`（`status:"skipped_credential"`）；全部候选无可执行凭据且无默认回退时本地 `task.finished`（`exit_code=-1`，归还容量）。
- 顺序执行：每个候选使用独立会话子目录 `sessions/<task>/<request>/attempt-<index>`；`deadline_ms` 是整个任务的总时限，切换模型不重置；收到 `task.cancel` 或总 deadline 到期立即停止后续尝试。一次尝试 `exit_code==0` 且未取消/未超时即成功并停止；非零退出或启动错误则继续下一候选；全部失败以最后一次尝试结果回报。
- 结果：`task.finished.meta` 合入 `model_attempts:[{model_id, model, provider, exit_code, elapsed_ms, timed_out, cancelled, status}]`（绝不含凭据值）；`TaskRecord.session_dir` 指向最终尝试目录，上传/收集制品使用该目录。`models` 缺失或空数组时等价于单一 `manifest.model` 候选，沿用 v1 行为（缺凭据立即本地失败）。
- `envelope` 是原始 v1 信封字符串；`gateway_key` 是任务公钥（工作负载验签用），**不是私钥**，且已纳入外层签名域。
- **id 绑定（硬约束）**：调度器必须令 `task_id` 等于内层信封的 `id`（工作负载 `t_...`）。通讯器验外层签名后必须解析 `envelope` 并比对 `envelope.id == task_id`，不等则 `task.reject {reason:"task_id_mismatch"}`。这样 `task.finished` 的 `task_id` 才能直接作为四路核对的 `expected_id`（`crates/task/src/lib.rs` 的 `Crosscheck.expected_id`）。
- 通讯器验外层签名 → 校验 `conn_id == 本机 conn_id`（否则 `unauthorized`）→ 检查 revision 对应 backend **已安装且未 retired**（否则 `revision_retired`；与全局 active 是否一致无关）→ 本地挑一个 `free` 且 `bound_revision == revision` 的执行器（§3.9，无则 `no_capacity`）→ 检查 `request_id` 未在本机 LRU 中 → 校验 id 绑定 → 再驱动 gvx_backend 执行 `run_task(envelope_line)`，并把选中的执行器名写进 `task.accepted.sandbox`。
- 外层验签失败：`task.reject {reason:"bad_assign_signature"}`，不进沙箱。

### 3.3 状态机
调度器 →(task.assign)→ 通讯器验外层签名/版本/租约 →(task.accepted)→ 驱动 gvx_backend `run_task(stdin=内层信封)` → 工作负载 Gate.accept。
工作负载产出 stdout 终态 + exit + result.md + meta.json；通讯器本地预检后 →(task.progress 节流≤500ms, task.finished)→ 调度器。
调度器做权威四路核对 + 账本 done →(task.ack / task.reject)→ 通讯器。

`task.finished.body` 包含：`{task_id, request_id, envelope_id, terminal_line, exit_code, result_head, meta, session_digest, elapsed_ms, artifacts}`。
- `envelope_id` = 内层信封 `id`（与 `task_id` 相等，冗余携带便于核对与排障）。
- `session_digest` = 对按 role 排序的 `role + ":" + artifact_digest` 拼接串取 sha256（artifacts 见 §3.4）；`elapsed_ms` = `run_capture` 从发起到返回的墙钟毫秒。两者是新增采集字段——现有 `TaskRun`（`crates/gateway/src/lib.rs`）只有 `exit_code/terminal_line/result_head/meta`，必须扩展结构后才能上报。
- 调度器做权威四路核对（终态信封 / 退出码 / `result.md` 首行 / `meta.json`），`expected_id` 取 `task_id`；通讯器的本地预检只用于早期提示，不作为裁决。
- 任务级模型候选的尝试摘要附加在 `meta.model_attempts`；`meta` 原有字段与凭据脱敏规则保持不变（任何凭据值不得出现在 `meta`、`terminal_line`、`result_head` 或落盘制品中）。

### 3.4 执行状态、进度与结果的采集和上行

**前提**：执行器（容器内 freehand-mbt）只有三种输出——stdout 一行终态信封、stderr 人读进度行、bind-mount 的 session 目录文件。它**没有到调度器的网络通道**。因此「获取」是通讯器读宿主侧 session 目录与进程输出，「上传」是通讯器经 wss / POST 转发。执行器产出的任何字节都是数据，永远不是命令。

三条流可靠性不同，不可混为一谈：

| 流 | 来源 | 频率 | 可靠性 | 裁决权 |
|---|---|---|---|---|
| 状态 | 进程生命周期 + 终态信封 | 低（每任务数次） | 必须可靠、有序 | 调度器四路核对 |
| 进度 | journal.log + stderr | 高 | 可丢失、可去重 | 无，仅人读 |
| 结果 | stdout 终态 + session 文件 | 一次 | 必须可靠 | 调度器四路核对 |

**1. 状态采集与上行**
- 通讯器本地状态机：assigned → accepted → running → finished / error / rejected / cancelled；每次跃迁发一条消息，带 (task_id, request_id, state, state_seq, ts)。`state_seq` 单调，调度器按 seq 排序去重；**不得用 ts 丢弃乱序消息**（ts 是发送时刻，重连/重试下晚到者可能更权威）。
- 业务终态（done / error / rejected）**不由进度推断**，只由终态信封 + 退出码 + result.md 首行 + meta.json 四路核对得出（FHSP v1 §5）。
- task.started 在进程 spawn 成功后立即发；task.finished 在 run_capture 返回、完成本地预检后发。

**2. 进度采集与上行**
- 来源：session 目录里 journal.log 的 JSONL 行（turn / kind / request / tokens）与 stderr 文本。通讯器 tail 该文件（现有 watch_logs 已 300 ms 轮询），不读容器网络。
- task.progress {task_id, request_id, seq, ts, turn?, kind?, text}：seq 单调，调度器按 seq 去重与排序；节流 ≤500 ms，同窗口多行合并为摘要；重连后从 last_seq 续传。
- 进度是提示不是裁决：调度器不得据 progress 改账本或任务状态；progress 不携带命令、路径或凭据。单行超长截断（如 4 KiB），防止撑爆 wss 帧。

**3. 结果采集与上行**
- 小字段随 task.finished 内联：terminal_line、exit_code、result_head（result.md 首行）、meta（meta.json 解析对象）、session_digest、elapsed_ms。这是四路核对的输入，必须内联以便调度器立即裁决。
- 大文件走独立 stateless POST + 上传票据（§1.5 第 5 点）：
  - task.finished 带 artifacts:[{role, path, digest, size}] 声明可用文件，不传内容；
  - 调度器按需回 upload.grant {task_id, request_id, artifacts:[{role, url, token, expires_at, digest}]}；
  - 通讯器用 Authorization: Bearer <token> 逐个 POST/PUT，上传后回 artifact.uploaded {task_id, role, digest, status}；
  - 票据规则同下载票据（§2.3）：短 TTL、绑定 node_id + task_id + request_id + digest、不进 URL query、强制 HTTPS。
- 采集白名单**按内容判定而非文件名**：result.md、.state/meta.json、log/journal.log 默认可上行；`transcript.json` 与 `.trace/*` 通常含完整请求体/凭据，默认排除，仅当调度器显式要求且经脱敏（去请求头 / apikey 值 / 任务全文）后开启；config.json、prompt.md 一律排除。精确串扫描是尽力而为，不能当主控制。
- 上传前通讯器做凭据扫描：命中模型 apikey 值或连接 apikey 则拒绝上传并报 credential_leak。

**失败与边界**
- 进程被杀 / 无终态：task.finished 带 terminal_line:null、exit_code!=0，四路核对得 no_terminal_record；仍上报 artifacts 供排障。
- 取消：task.cancelled 带已落盘的 partial artifacts 列表。
- 进度 / 结果上行失败不改变任务裁决；账本以 task.finished 与调度器核对为准。
- **断线不终止在跑任务**：未收到 `task.ack` 的终态持久化到 `ledger/unacked/`，重连后按原 `mid` 原样重发（带 `resent:true`、保留原 `ts` 跳过新鲜度、仅按 mid 去重），直到 `task.ack`；调度器按 `deadline_ms` 兜底判 lost。权威围栏在调度器账本，通讯器 LRU 只是快速路径。

### 3.5 取消与围栏
- `task.cancel {task_id, request_id, reason}`：通讯器终止 guest 进程，回 `task.cancelled {task_id, request_id, partial_artifacts}`。字段与 §3.8 消息表一致。
- `request_id` 围栏：已回报 `task.finished` 的 `request_id` 在 24 h 内拒绝再次 assign；迟到的终态不得被账本接受。取消后重投必须换 `request_id`；「再跑一次」必须换 `task_id`。

### 3.6 密钥边界（最终版）
- **连接 apikey**：由调度器生成、运维填入通讯器，只在 wss 握手头作 Bearer；通讯器绝不把它下发给执行器，也不写进任何容器可见文件。
- **任务签名 seed**：只在调度器。通讯器只保存握手下发的 `task.pub` 公钥（固定后）；`TaskSigner` 不从 console 侧读 `FH_TASK_SEED`。通讯器的 `Ledger` 降级为镜像，权威账本在调度器。
- **模型配置**：地址 / 名称 / 参数随清单签名下发并写入会话 `config.json`（只含 `api_key_env` 变量名）；apikey 的值走 `model.credential` 只在内存，通讯器在 `run_task` 时按变量名设置环境，沿用 `rungvx -e <NAME>` 注入路径，不写盘、不进 argv、不进日志。
- 执行器（容器内）只拿到运行时需要的模型 apikey 与任务信封；拿不到连接 apikey、任务签名 seed 或任何调度器凭据。

### 3.7 拒绝码（稳定，不追加同义码）
复用 FHSP v1：`bad_json` `missing_field` `bad_timestamp` `stale_timestamp` `replayed_nonce` `duplicate_task` `bad_signature` `unsupported_version` `unsupported_kind`。
新增协议层：`unsupported_type` `unauthorized` `bad_assign_signature` `task_id_mismatch` `backend_not_active` `backend_in_use` `revision_mismatch` `revision_retired` `no_capacity` `lease_expired` `request_id_fenced` `trust_mismatch` `credential_leak` `plan_expired` `bad_remove_confirm`。拒绝是终态，不携带重试提示。

### 3.8 FHTP 消息表

| 方向 | type | body | 说明 |
|---|---|---|---|
| S→C | `task.assign` | `{task_id, request_id, backend_id, revision, conn_id, envelope, gateway_key, deadline_ms, sig, ts}` | 不含 sandbox；外层签名覆盖 conn_id/ts/deadline_ms |
| C→S | `capacity.update` | `{node_id, slots:[{backend_id, revision, total, busy, free}], ts}` | 握手后/容量变化/心跳上报，见 §3.9 |
| C→S | `task.accepted` | `{task_id, request_id, sandbox}` | 校验通过并已选中执行器 |
| C→S | `task.started` | `{task_id, request_id, ts}` | guest 进程 spawn 成功 |
| C→S | `task.progress` | `{task_id, request_id, seq, ts, turn?, kind?, text}` | 可丢失，≤500 ms 节流 |
| C→S | `task.finished` | `{task_id, request_id, envelope_id, terminal_line, exit_code, result_head, meta, session_digest, elapsed_ms, artifacts}` | 四路核对输入 |
| C→S | `task.cancelled` | `{task_id, request_id, partial_artifacts}` | 取消后已落盘产物 |
| S→C | `task.ack` / `task.reject` | `{task_id, request_id, reason?}` | 调度器裁决 |
| S→C | `task.cancel` | `{task_id, request_id, reason, sig}` | 取消任务，带控制帧签名 |
| S→C | `upload.grant` | `{task_id, request_id, artifacts:[{role, url, token, expires_at, digest}]}` | 结果上传票据 |
| C→S | `artifact.uploaded` | `{task_id, role, digest, status}` | 单文件上传完成 |

### 3.9 容量上报与按容量下发

**归属**：执行器生命周期归 console 自管（§0）；调度器不创建/删除/启停执行器，也不识别单个执行器名。

**容量模型**：通讯器上报 `capacity.update {node_id, slots:[{backend_id, revision, total, busy, free}], ts}`：
- `slots` 按 backend_id + revision 分组，因为任务带 revision 绑定（§3.2），调度器必须知道每个 revision 上还有多少空闲执行器；
- `total` 是当前已创建的执行器数（console 自管，受机器性能限制），`busy` 是正在跑任务的数量，`free = total - busy`；
- 上报时机：握手后首次、任何 total/busy 变化后、以及每次 `lease.renew` 心跳；
- 调度器只向对应 revision 的 `free > 0` 的通讯器下发任务；容量不足时**不下发**，等下一次上报，不排队堆积（避免过期任务）。

**本地准入（防竞态）**：容量上报有延迟，两个任务可能在下一次上报前先后到达。通讯器必须在接受任务时本地再查一次：没有空闲且绑定 revision 匹配的执行器，就回 `task.reject {reason:"no_capacity"}`，不进账本、不进沙箱；调度器可稍后重试（换 request_id）。

**executor 选择**：`task.assign` 不携带 `sandbox`（调度器不认识执行器）。通讯器在接受时从 `free` 且 `bound_revision == revision` 的执行器中挑一个，把选中的名字写进 `task.accepted.sandbox`；若该 revision 没有空闲执行器，按 `no_capacity` 拒绝。

**提前终止**：调度器下发 `task.cancel {task_id, request_id, reason}`（§3.8），通讯器终止对应 guest 并回 `task.cancelled`；是否一并销毁该执行器由 console 本地策略决定，协议不强制。

**本地扩缩（混合方案定稿）**：每个 backend_id（型号）**保底 1 个执行器**——它保证 `free >= 1`，调度器才有机会下发该型号的第一个任务，避免「没有执行器 → 容量 0 → 不下发 → 永远起不来」的死锁。**active revision 切换时必须为新 active 主动建立/迁移保底实例**（并上报其槽位），否则新版本没有绑定它的执行器，会永久收不到任务。此后 console 按本地观测的负载自行扩到 N 个、空闲再缩回 1：
- 扩容触发：**active revision 无空闲执行器时立即为其新建保底实例**（否则新版本永久收不到任务）；或 `busy / total` 持续高于阈值（本地策略，如 0.7）且机器有余量，新建同型号执行器；随后 `capacity.update` 的 `total` 增加；
- 缩容触发：连续空闲超过本地阈值（复用 `last_used` 与 idle_timeout），停掉多余执行器直到保底 1；
- 边界：`total` 的硬上限由 console 本地按机器性能设定，**不进协议**；调度器只见 `capacity.update` 的 `total/busy/free`，不参与扩缩决策。
- 代价：每型号 1 个常驻是基线开销，换取协议简单、无冷启动惩罚、无死锁；彻底回收冷门型号用 §2.5 第 7 点的两阶段 `backend.remove`（commit 后 24 h 宽限，连保底实例一起停掉并删制品）。

## 4. 与现有代码的映射

| 现有代码 | v1 改动 |
|---|---|
| `GvxConfig::from_env()` | 改为 `GvxConfig::from_manifest(active_revision)`：`env_keys = [model.api_key_env]`、`template` 指向 revision 模板目录、新增内存 `credentials` map；不再读 `GVX_ENV_KEYS` |
| `ImageInfo.source` | 由通讯器写为 `backend/revisions/<rev>/artifacts/images/<id>.tar` 绝对路径 |
| `Command` / `Event` | 增 `Command::BackendStatus`、`Event::Backend { active, state, health }` |
| `GatewayHandle::start(config, settings)` | 变为 `start(runtime_dir, comm_config)`；后端从 `backend/active.json` 加载 |
| `run_task` | 外层验签 + id 绑定后原样传内层 `envelope`；apikey 从内存 `credentials` 取而非 `std::env::var`；`task.finished` 回报调度器裁决 |
| `StdProcessRunner::apply` | 增 `cmd.env_clear()`，仅写入 request.env，阻断 apikey 被 health/launch 等子进程继承 |
| `TaskRun` | 扩展 `session_digest`/`elapsed_ms` 两字段，供 `task.finished` 上报 |
| `SandboxState` | 新增 `bound_revision:u64`（创建时 active）与运行时 `retired` 标记，持久化到 `state.json` |
| `config.json` 生成 | `manifest.model` 与模板合成写入 `revisions/<rev>/effective/`（artifacts/ 只读），模型 apikey 值只在内存 |
| 身份 / 票据绑定 | 握手派生 `conn_id`（apikey 哈希）替代自述 `node_id`，票据与 task.assign 绑 conn_id |
| 落盘原子性 / 防降级 | `active.json` 用 `ReplaceFile`/`MoveFileEx` + 目录 fsync，记单调 `revision_high_water` |
| 终态可靠性 | 未 ack 的 `task.finished` 持久化到 `ledger/unacked/`，重连按原 mid 重发 |
| 连接配置 UI | 新增「调度器地址 + 连接 apikey + 公钥指纹确认」首次连接流程 |
| `communicator.mbt` / `scheduler-protocol.md` | 不变；内层 v1 兼容是硬约束 |

## 5. 失败模式

| 情况 | 行为 |
|---|---|
| 连接 apikey 错误 / Bearer 无效 | 调度器拒绝握手，console 显示 `unauthorized` |
| 公钥指纹与已固定值不符 | 拒绝连接并显示 `trust_mismatch`，不静默换钥 |
| 清单签名不符 / 摘要不符 | `backend.reject`，不落 staging，不切 active |
| 下载中断 | HTTP Range 按 offset 续传；重启后由 `backend.status` 上报位点，调度器重发票据 |
| 票据过期 | `download.renew` 换发新票据，无需重连；旧 token 作废 |
| URL 被篡改 / 字节与摘要不符 | `backend.reject`，清理该 revision 暂存，active 不变 |
| 下载端点不可达 | 回退 wss `chunked` 兜底；仍失败则 `offline` 并上报 |
| 激活健康失败 | 自动回滚上一 revision，UI 显示 `rollback` |
| 租约过期 | 禁止新沙箱，已有沙箱继续；续期后恢复 |
| 任务 revision 无匹配 bound_revision 执行器 | `revision_mismatch`，不执行；与全局 active 是否一致无关 |
| 连接断开 | 在跑任务不终止；未 ack 终态按原 mid 重发直到 task.ack；调度器按 deadline_ms 兜底判 lost，账本裁决重复 |

## 6. 验收向量（离线可测）

| 用例 | 期望 |
|---|---|
| 正常下发 | 全块到齐 → 摘要/签名通过 → `active.json` 指向新 revision |
| 篡改 artifact 摘要 | `backend.reject`，active 不变 |
| 篡改 manifest 签名 | `backend.reject` |
| 断点续传 | 中断后重连，只补缺块，最终摘要正确 |
| 激活健康失败 | 自动回滚，active 回到旧 revision |
| 内层信封原样转发 | `Gate.accept` 产出 `READY`，四路一致 |
| 改投到别的 revision | `revision_mismatch`，不进沙箱 |
| 外层签名篡改 | `bad_assign_signature`，账本无记录 |
| 同一 `request_id` 重投 | `request_id_fenced` |
| 租约过期后启动 | 拒绝新沙箱，已有沙箱不受影响 |
| 指纹变化重连 | `trust_mismatch`，拒绝连接 |
| apikey 不落盘 | 全局搜索 `backend/` 与日志无 apikey 值，仅 `api_key_env` 变量名 |
| 模型配置注入 | revision 模板 `config.json` 含下发的地址/名称/参数与变量名；`env_keys == [api_key_env]`；会话 config.json 由模板复制得到 |
| apikey 不进进程环境 | health/launch 派生子进程环境无 apikey，仅任务 guest 的 `-e` 携带 |
| template 不覆盖 model | 通讯器不直接写会话 config.json，模板复制后配置仍是下发的 model |
| id 绑定 | `envelope.id != task_id` → `task_id_mismatch`，不进沙箱 |
| gateway_key 签名 | 篡改 `gateway_key` → `bad_assign_signature`，账本无记录 |
| 四路核对字段齐备 | `task_id == envelope_id == expected_id`，session_digest/elapsed_ms 可上报 |
| 状态有序 | 带单调 state_seq，调度器按 seq 排序去重；晚到但更权威的 finished 不因 ts 被丢弃 |
| 进度去重节流 | 同 seq 重复丢弃，≤500 ms 合并，重连从 last_seq 续传 |
| 结果四路核对 | terminal_line / exit_code / result_head / meta 一致才判 done |
| 大文件上传 | upload.grant 票据仅 POST 白名单文件，摘要一致才入库 |
| 凭据不外泄 | config.json / .trace/* 不上行；命中 apikey 值报 credential_leak |
| revision 绑定 | 任务 revision 必须等于沙箱 bound_revision；与 active 不同仍可执行 |
| 强制退役 | retired revision 的沙箱拒绝新任务（revision_retired）；在跑任务跑完后沙箱被主动 stop |
| 容量上报 | slots 按 backend/revision 分组，total/busy/free 一致；握手后、变化时、心跳均上报 |
| 按容量下发 | free==0 的 revision 不收到 task.assign；调度器不排队堆积 |
| 容量竞态 | 上报后两个任务到达，第二个回 no_capacity，不进账本 |
| 提前终止 | task.cancel 终止 guest 并回 task.cancelled；执行器销毁由 console 自定 |
| 型号保底 | 每个 backend_id 至少 1 个执行器，free>=1 才能收到首任务，无死锁 |
| 本地扩缩 | busy/total 超阈值本地扩容、空闲缩回 1；调度器不参与，total 硬上限不进协议 |
| 后端移除两阶段 | prepare 回显 plan 不改盘；confirm 不符回 bad_remove_confirm；24 h 内 cancel 可撤销 |
| 后端移除执行 | 期满停空闲沙箱 + 取消在途下载，删 revisions 与 staging，bytes_freed 为两者合计 |
| 新 revision 首任务 | active 切换后为新 active 建立保底实例并上报槽位，首任务可达 |
| staging 中移除 | remove 取消在途下载并删 staging，bytes_freed 含 .part，后续 grant 不能复活该 revision |
| 票据下载 | wss 只传 URL+票据，制品字节不经过连接网关；票据不出现在日志 |
| 票据篡改 URL | 下载字节摘要不符 → `backend.reject`，active 不变 |
| 票据过期续传 | `download.renew` 换票后 Range 续传，最终摘要正确 |
| 下载端点不可达 | 自动回退 wss 分块兜底，校验结果一致 |
| 票据越权复用 | 绑定 conn_id 与 digest，跨通讯器或跨 revision 复用被拒 |
| model.credential 例外 | 帧体唯一允许密钥明文的消息；不落盘、不回显、不进日志，独立 mid |
| 跨节点重放 assign | 签名域含 conn_id，非目标通讯器回 unauthorized |
| deadline_ms 篡改 | 签入外层域，篡改回 bad_assign_signature |
| 重发帧新鲜度 | 带 resent:true 的重发跳过 ±120 s 检查，按 mid 去重，不误杀 |
| 断线终态回收 | 在跑任务不终止；未 ack 终态重连后按原 mid 重发直到 task.ack |
| 降级激活 | 低 revision 的合法签名清单回 revision_downgrade，active 不变 |
| config.json 摘要可复核 | artifacts/ 摘要与清单一致；model 合成只在 effective/，复核不失败 |
| Windows 原子落盘 | ReplaceFile/MoveFileEx + 目录 fsync，崩溃后 active.json 不损坏 |
| 破坏性消息签名 | activate/retire/remove.commit/cancel 缺 sig → unauthorized；confirm 篡改 → bad_remove_confirm |

## 7. 开放项

- 调度器物理形态（独立服务 / 多实例）未定；协议只依赖一条 wss 连接。
- 连接 apikey **一机一钥已定稿**（§1.5：一个 console 一个 apikey，便于吊销）；此处仅剩指纹确认 UI 的交互细节。
- `model.credential` 的过期与轮换周期；apikey 在通讯器内存的驻留保护（进程隔离由 OS 负责，不额外自研加密）。
- 下载端点形态（调度器直出 / 对象存储预签名 URL / CDN）与票据 TTL（建议 5–15 min）；大镜像上 CDN 时的缓存键与失效策略。。