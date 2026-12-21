# FHBP / FHTP v1 —— 后端下发与任务通信协议（与当前实现同步）

本文定义 **通讯器（Communicator = console / `fh-console` 受管节点）** 与 **调度器（Scheduler）** 之间的两套协议：

- **FHBP**（FreeHand Backend Provisioning）：调度器下发后端清单与制品，通讯器落盘、校验、激活到运行目录 `backend/`。
- **FHTP**（FreeHand Task Protocol）：调度器下发任务，通讯器选择执行槽、驱动一次性 `rungvx run` 执行器并回报结果与制品。

> **同步基线**：本文以当前仓库代码（`crates/protocol`、`crates/node`、`crates/cli`）为准，描述的是**当前已实现的可互操作契约**，不是未来设计稿。
> - 所有消息体结构都由 Rust 结构体反序列化，默认启用 `deny_unknown_fields`；字段名、类型、可空性以 §2.5 / §3.5 消息表为准。
> - `FrameKind` 中已注册但当前节点不处理/不发送的消息类型（`model.profile`、`download.renew`、`download.renew_ack`、`backend.chunk`、`backend.chunk_ack`）集中列在 §6，调度器不得把它们当作已实现能力依赖。
> - 旧草案中提到的 `state_seq`、自动回滚、`revision_high_water` 字段名、`download.renew`、chunked 兜底等均未在代码中落地，已按实际实现更正或移入 §6。`task.progress` 已实现为节点级 2 s 批量快照流（best-effort、不进 outbox、无 ack），见 §3.5.1。
> - 负载与扩容：通讯器在 `hello.caps` 声明 `"load"`、`"scale"`，每 5 s 上报宿主机整体负载 `load.update`；调度器通过带控制签名的 `scale.command` 下发绝对目标 `target_slots` 与本地自动扩容上限 `max_slots`，通讯器回 `scale.ack` 并立即补发 `capacity.update`（见 §3.4 / §3.6）。

内层仍沿用既有的 FHSP v1 单次任务信封：console 不解析/不修改其内容，只做 `envelope.id == task_id` 绑定校验后**逐字节原样**写入 rungvx 的 stdin（附加一个换行），由容器内 `freehand-mbt` 的 `Gate.accept` 处理。

## 0. 角色、边界与首次连接

| 角色 | 职责 | 持有密钥/凭据 |
|---|---|---|
| 调度器 Scheduler | 签发后端清单；签发带签名的控制帧与 `task.assign`；下发模型凭据、租约、下载/上传票据；权威任务账本；**不管理执行槽生命周期** | 连接 apikey 签发方、清单/控制签名私钥、任务签名私钥（seed）、模型 apikey |
| 通讯器 Communicator（console 进程） | 用 Bearer 连接调度器；校验签名；管理 `<runtime>/backend/`、逻辑执行槽、任务、HTTPS 下载/上传、持久 outbox；上报状态/容量/结果 | 本地保存的「连接 apikey」+ 握手固定的两个 Ed25519 **公钥**；模型凭据仅驻留进程内存 |
| 执行器 Executor | **不是常驻沙箱/容器**，而是绑定 revision 的逻辑执行槽 `slot-N`；每个任务/尝试通过一次性 `rungvx run` 启动容器内工作负载 | 仅本次任务子进程环境中的模型 apikey（通过 `rungvx -e <ENV_NAME>` 注入）；无连接 apikey、无调度器密钥 |

- **执行槽归属**：协议不设 `sandbox.create/delete/start/stop` 等消息。执行槽的创建、缩容与移除仍由 console 本地执行；调度器只根据 `capacity.update` 的 `total/busy/free` 决定是否下发任务，并可通过 `scale.command` 下发绝对目标 `target_slots`（空闲缩容保底）与 `max_slots`（本地自动扩容上限）。不会终止运行中任务：超额的 busy 槽仅标记 `draining`，任务结束后再移除。
- **负载口径**：`load.update` 只上报宿主机整体 CPU 忙比例与物理内存使用量/使用率（整数百分比 0..100），不采集单进程指标，也不进入 outbox、不要求应答。
- **CLI 边界**：当前没有图形界面、本地管理 HTTP 或本地控制 IPC。`config set` / `trust` 用于离线配置和固定公钥；`run` 前台运行节点；`status/backends/executors/tasks/plans` 只读 `status.json` 快照。任务下发、取消、后端激活/退役/移除全部只接受已验签/校验的调度器消息。

**首次连接流程（对应当前 CLI）：**

1. 调度器部署完成并生成连接 apikey（一个 console 实例一个 key）。
2. `fh-console config set --scheduler wss://scheduler.example/ws`：地址只允许 `wss://`、无用户名密码/查询串/片段/空白/控制字符（保存时去掉结尾 `/`）；apikey 只从 stdin 读取，保存在 `trust/conn_apikey`，不写入 `connection.json`、日志或 argv。改变 URL 会清除已固定公钥；仅更换 apikey 且 URL 相同则保留固定公钥。
3. `fh-console trust`：取得运行目录独占锁、要求交互终端；用 Bearer 完成一次只读 TLS/WSS 握手（`hello` → `hello_ack`），不发送业务帧、不写后端目录、不发送 `trust.pin`。程序在本地计算并显示 `scheduler_pub` / `task_pub` 指纹，人工依次确认两个指纹后才原子写入 `trust/connection.json`。已固定公钥与握手不一致时返回 `trust_mismatch`，不提供覆盖选项。
4. `fh-console run`：每次成功握手后核对 `hello_ack` 公钥与本地固定公钥**完全相等**；不一致进入 `attention` 并退出。核对通过后发送 `trust.pin`，再发 `backend.status`、`capacity.update`，最后重发 outbox 中未确认的 `task.finished`（`resent:true`）。

**公钥指纹**：对 32 字节 Ed25519 公钥原始字节取 SHA-256，取小写十六进制前 16 个字符。指纹由本地计算，不接受帧内传入。

## 1. 通用控制通道

### 1.1 传输与连接生命周期

- 仅支持 `wss://` 长连接；TLS 证书与主机名校验始终开启，不支持跳过校验。连接超时 15 s；握手等待 `hello_ack` 超时 15 s。
- Upgrade 请求头携带一次 `Authorization: Bearer <conn_apikey>`；apikey 不进帧体、URL、日志、状态快照或命令行参数。
- WebSocket 文本帧携带一行 UTF-8 JSON；最大帧 1 MiB（`MAX_FRAME_BYTES = 1048576`）；拒绝二进制帧；收到 WebSocket Ping 自动回 Pong。
- **每次成功握手后的启动发送顺序**：`hello` → `hello_ack` → `trust.pin` → `backend.status` → `capacity.update` → outbox 中待确认 `task.finished`（逐帧加 `resent:true`）。
- **运行期周期（1 s tick）**：清理过期模型凭据；执行到期的移除计划；采样一次宿主机负载（Windows 用 Kernel32 FFI，Linux 读 `/proc`，其它平台静默跳过）；本地扩缩容（受内存/CPU 守卫与调度器下发的 target/max 约束）；发送一次完整 `capacity.update`；每 5 s 且存在有效采样时发送一次 `load.update`（独立新 mid、`ack:null`、不写 outbox、无应答）；每 60 s 发送一次 `lease.renew`（体为当前本地租约到期时间，未知/无租约时为 0）。`backend.status` 只在每次新连接启动时发送一次，不周期发送。
- **断线重连**：握手/连接错误中若错误文本包含 `unauthorized`、`trust_mismatch`、`401`、`403`，快照置 `attention` 并终止 `run`；其余连接错误与运行中断线按带抖动指数退避重连（上限 30 s，实际等待为 `[0, cap)` 随机毫秒）。退避期间仍处理运行中任务完成事件并写入 outbox。
- **停止（Ctrl+C）**：第一次进入 `draining`：关闭 WebSocket、不再接收新任务（新 `task.assign` 回 `no_capacity`）、等待本地 `accepted/running` 任务完成并写入 outbox；第二次强制退出。异常退出/重启时，`accepted/running/finishing` 任务在启动时被标为 `interrupted`，生成一条合成 `task.finished` 放入 outbox（见 §1.4）。
- 连接快照状态实际取值为 `connecting`、`connected`、`backoff`、`attention`、`disconnected`（排空/停止时 detail 为 `draining`/`stopped`）。

### 1.2 帧格式

每帧是一行 UTF-8 JSON（帧内不允许 `\n` / `\r`，不是二进制）：

```json
{"v":1,"type":"backend.offer","mid":"m_<32hex>","ts":1765000000000,"resent":true,"ack":null,"body":{}}
```

| 字段 | 约束与当前行为 |
|---|---|
| `v` | 必填整数，必须为 `1`，否则 `unsupported_version` |
| `type` | 必填字符串，必须是 `FrameKind` 已注册类型之一，否则 `unsupported_type` |
| `mid` | 必填；1..=64 字节，字符集 `[A-Za-z0-9._-]`。console 生成格式为 `m_` + 16 随机字节的 32 位 hex；重发沿用原 `mid` |
| `ts` | 必填毫秒时间戳整数；`ts < 0` 一律拒绝（`bad_timestamp`）；非 `resent:true` 帧要求 `|now - ts| <= 120000`，否则 `stale_timestamp`。**帧级 `ts` 只用于新鲜度/控制签名域**；`task.assign.body.ts` 是消息体内字段并单独参与外层签名，二者不要求相等 |
| `resent` | 可选布尔；仅值为 `true` 时跳过 ±120 s 新鲜度校验（不跳过 `ts < 0` 检查）。重发帧保留原 `mid`、原 `ts`、原 `body`，仅附加 `resent:true`。非重发帧序列化时省略该字段 |
| `ack` | 可为 `null` 或合法 `mid` 字符串；**当前 console 发出的所有帧 `ack` 恒为 `null`**，请求/应答靠消息类型 + body 内 ID（`task_id/request_id`、`plan_id` 等）关联 |
| `body` | 必填 JSON 对象；各消息结构严格校验，未知字段会被拒绝 |

**新鲜度/解析失败的处理**：收到帧后先做语法校验与新鲜度校验。新鲜度失败（`stale_timestamp`/`bad_timestamp`）时记录日志并**丢弃该帧**，连接保持；文本非 JSON、含换行、超 1 MiB、未知 `type`、非文本帧等解析错误会使接收端报错并**断开当前连接进入退避重连**（握手阶段则直接握手失败）。当前没有通用 `protocol.error` / NAK 帧。已识别消息的 `body` 反序列化失败、控制帧验签失败等由 `dispatch_frame` 返回错误的场景，会让当前 `run` 直接以运行时错误（如 `protocol: unauthorized` / `protocol: invalid body`）终止，而不是回一帧拒绝。

### 1.3 规范化 JSON 与签名

**规范化 JSON（canonical_json）**：对象键按字典序升序、无空白、数组保持顺序、UTF-8 字符串（serde_json 转义）、仅接受整数（`i64`/`u64`）；**遇到浮点数一律报错拒绝**（因此含浮点的清单/候选 `models` 无法通过相应签名校验）；嵌套深度超过 128 层拒绝。

**签名算法**：Ed25519；签名为小写 hex（128 个 hex 字符）；公钥为 32 字节 hex（64 hex 字符）。

| 签名对象 | 签名域 | 验签公钥 | 失败行为 |
|---|---|---|---|
| 后端清单 `manifest` | `canonical_json(manifest 去掉顶层 sig 字段)` | 固定 `scheduler_pub` | `backend.offer` 回 `backend.reject`；commit/staged/installed 读取校验失败按各流程返回错误 |
| 控制帧 `sig`（放在 body 内） | `{type}\|{mid}\|{ts}\|{canonical_json(body 去掉顶层 sig)}`（`type` 如 `backend.activate`；`ts` 是帧级 ts） | 固定 `scheduler_pub` | 返回运行时错误 `protocol: unauthorized`，终止 `run`（不发拒绝帧） |
| 外层 `task.assign` | 见下式 | 固定 `task_pub` | 回 `task.reject {reason:"bad_assign_signature"}`，不占用槽、不写任务记录 |
| `backend.remove.commit` 的 `confirm` | `sha256_hex("{plan_id}\|{nonce}\|{backend_id}\|{revision}")` 的前 16 个 hex 字符 | 公开值（防误操作，**不是认证**） | 不匹配回 `backend.remove_ack {state:"rejected", reason:"bad_remove_confirm"}`；认证仍靠上面的控制帧 `sig` |

**必须带控制帧 `sig` 的消息**：`backend.activate`、`backend.retire`、`backend.remove.commit`、`backend.remove.cancel`、`task.cancel`、`scale.command`（`sig` 均为 body 字段，验签公钥是 `scheduler_pub`，不是 `task_pub`）。其中 `scale.command` 的签名域为 `scale.command|{mid}|{ts}|{canonical_json({command_id,backend_id,revision,target_slots,max_slots,reason})}`（验签时 body 去掉顶层 `sig`，与 Rust `verify_control_signature` 及调度器 `sp_signed_scale_command` 逐字节一致）。`backend.offer`、`backend.commit`、`backend.remove.prepare`、`download.grant`、`upload.grant`、`model.credential`、`lease.renew` 等不带 `sig`。

**`task.assign` 外层签名域（`task_pub` 验签）：**

```text
{task_id}|{backend_id}|{revision}|{conn_id}|{sha256_hex(envelope)}|{gateway_key}|{ts}|{deadline_ms}|{request_id}
```

- `sha256_hex(envelope)` = 对 `body.envelope` 字符串的 UTF-8 原始字节取 SHA-256 的小写 64 位 hex（不带 `sha256:` 前缀、不含结尾换行；实际写入 stdin 时 console 会追加一个换行）。
- 上式的 `ts` 是 **`body.ts`**（`TaskAssign.ts`），`deadline_ms` 是 `body.deadline_ms`。
- **模型候选扩展**：当 `body.models` 是非空数组时，在上述 9 段后追加 `"|" + sha256_hex(canonical_json(models))`；`models` 缺失、`null` 或空数组时签名域与 9 段式逐字节一致（注意：`models:null` 能通过签名域计算，但会在随后 `TaskAssign` 反序列化时因类型不符失败，线上应省略字段或传空数组）。
- 候选元素 `{model_id?, provider_id?, api_base, model, provider, api_key_env}` 的顺序、任一字段（尤其 `api_base`）或增删都被签名覆盖；篡改均回 `bad_assign_signature`。
- **任务级 max_turns 扩展**：当 `body.max_turns` 为非 null 整数时，在 models 后缀之后再追加 `"|max_turns:" + n`（字段缺省或 null 时与旧签名域逐字节一致）。验签要求该字段若出现必须是整数（浮点/字符串/布尔导致 `bad_assign_signature`）；范围 1..=1,000,000 由运行时在验签后、占槽前校验，非法回 `task.reject invalid_max_turns`。

### 1.4 入站去重、确认与持久 outbox

**入站去重（`ledger/processed-inbound.json`，schema 2）**：

- 去重作用域是 `session_id`（来自最近一次 `hello_ack`）。每次新握手调用 `set_session(session_id)`：保留同 session 的历史记录，丢弃其它 session 的记录。也就是说重连到新 `session_id` 后，旧 `mid` 可被重新使用。
- 对每个通过语法/新鲜度校验的已识别入站帧，计算 `body_hash = sha256_hex(type + "|" + canonical_json(body))`（canonical 失败时退回 `body.to_string()`）。
  - 同 `mid` 且 `body_hash` 相同：判为重复，**重放首次处理时缓存的第一条应答帧（若存在）并标记 `resent:true`**，不重新执行状态变更；首次处理没有应答则不回帧。注意只缓存 `responses.first()`，例如无凭据任务首次返回 `[task.accepted, task.finished, capacity.update]` 时，重复 `task.assign` 只重放缓存的 `task.accepted`（`task.finished` 由 outbox 负责重发）。
  - 同 `mid` 但 `body_hash` 不同：返回错误 `mid reused with a different body`，终止当前 `run`。
  - 已在当前 session 记录过的 `mid` 即使首次无应答，重复时也不回帧。

**持久 outbox（`ledger/unacked/<mid>.json`）**：

- **只有 `task.finished` 帧写入 outbox**，且先原子落盘再发送。收到 `task.ack` 或 `task.reject` 后，按 body 的 `task_id` + `request_id` 找到并删除对应未确认 `task.finished`（不校验帧的 `ack` 字段）。其它消息（`task.accepted`、`task.started`、`task.cancelled`、`artifact.uploaded`、控制应答等）不持久化、不重发。
- 重连后启动流程按原 `mid`、原 `ts`、原 `body` 加 `resent:true` 重发 outbox 全部未确认帧；调度器对重发帧跳过新鲜度检查、按 `mid` 去重。
- **崩溃/重启恢复**：启动时把 `accepted/running/finishing` 状态任务改为 `interrupted`（detail：`node restarted before terminal report was recorded`），释放其槽位，收集已记录 `session_dir` 的白名单制品，生成一条新的 `task.finished`（`envelope_id=task_id`、`terminal_line:null`、`exit_code:-1`、`result_head:""`、`meta:null`、`session_digest`、`elapsed_ms`、`artifacts`）写入 outbox，并把该 `request_id` 加入 24 h 本地围栏。

**`request_id` 本地围栏（`ledger/fenced-request-ids.json`）**：任务完成、取消、本地失败、重启恢复时把 `request_id` 记为当前时间 + 24 h；有效期内再次 `task.assign` 回 `request_id_fenced`。持久化文件仅保存 `request_id -> 到期毫秒`，写入时清理已过期条目；权威围栏仍在调度器账本。

## 2. FHBP v1 —— 后端下发

### 2.1 后端清单 Manifest

调度器签发的唯一权威描述，在线传输为 `backend.offer.body.manifest` 对象。

```json
{
  "v": 1,
  "backend_id": "gvx-win-amd64",
  "revision": 37,
  "kind": "gvx",
  "created": 1765000000000,
  "expires_at": 1765086400000,
  "retired": false,
  "artifacts": [
    {"role":"rungvx","name":"rungvx.exe","digest":"sha256:<64hex>","size":123,"transport":"https","meta":null}
  ],
  "model": {
    "api_base": "https://model.example/v1",
    "model": "m",
    "provider": "openai-responses",
    "params": {"reasoning_effort":"high"},
    "api_key_env": "MODEL_API_KEY"
  },
  "sig": "<128hex>"
}
```

校验规则（`crates/protocol/src/manifest.rs` 的 `Manifest::validate` 与验签）：

- `v == 1`；`kind == "gvx"`；`backend_id` 1..=128 字节；`sig` 非空；`created > 0` 且 `expires_at > 0`（毫秒）；`artifacts` 非空。
- 每个 artifact 必须有：`role` ∈ `rungvx | image | workload | template | policy`；`name` 为安全相对 POSIX 路径（1..=512 字节，禁止开头 `/` 或 `\\`、反斜杠、冒号、NUL、空段/`.`/`..` 段、Windows 保留设备名、结尾点或空格）；`digest` 格式 `sha256:` + 64 hex；`size` 为 u64；`transport` ∈ `inline | https | chunked`（注意 `chunked` 仅在 schema 接受，当前未实现该传输）；`meta` 可选任意 JSON。`(role, name)` 不允许重复。
- `model` 必填字段：`api_base`、`model`、`provider`、`api_key_env`；`params` 可省略/为 null 或必须是 JSON 对象（其它类型拒绝）；`api_key_env` 必须是合法环境变量名（`[A-Za-z_][A-Za-z0-9_]*`）。`model.api_base` 等字符串在当前校验中不额外检查 URL/非空。
- 所有结构（Manifest / Artifact / ModelConfig）启用 `deny_unknown_fields`。
- `retired` 默认 false；由调度器签入清单。通讯器将 `manifest.retired` 持久化到 revision 记录；`retired=true` 的 revision 不能激活、不能接新任务（见 §2.3）。
- **签名**：`sig = Ed25519_scheduler_priv(canonical_json(manifest 去掉顶层 sig))`，验签用本地固定的 `scheduler_pub`。清单原文也写入 staging/revisions 的 `manifest.json`，每次 commit/activate/任务下发读取时都会重新验签与结构校验。

**制品落盘路径映射（`artifact_relative_path`）**：`role=image` → `images/<name>`；`role=workload` → `workload/<name>`；`role=template` → `template/<name>`；`role=rungvx` / `policy` → `<name>`（都相对于 `artifacts/` 根）。实际通过 `safe_join` 防路径穿越。

**模型配置合成（`effective/`）**：

- 模板制品 `artifacts/template/` 保持只读且与清单摘要一致，绝不修改。
- `backend.commit` 校验全部制品后，在 staging 的 `effective/` 生成 `config.json`：以模板中 `template/config.json` 对象为底（缺省为空对象）；先把 `manifest.model.params` 对象的各个键**平铺写入顶层**并删除顶层 `params` 键；最后强制覆盖 `api_base`、`model`、`provider`、`api_key_env` 四个字段（模板/params 不能重定向到其它模型）。模板存在 `prompt.md` 时复制到 `effective/prompt.md`。`effective/` 是派生产物，不在清单摘要集合内。
- **模型配置唯一权威是已签名清单内的 `model`**；`hello_ack.model`、`hello_ack.backend_policy` 与 `model.profile` 当前在运行时不参与任何配置更新（`model.profile` 直接忽略）。
- 模型 apikey 的值不进清单、不落盘，只经 `model.credential` 进入内存（§2.4）。

**Revision 命名空间**：`revisions/<revision>` 与 `staging/<revision>` 只按数字 `revision` 命名。当前实现要求一个 console 运行目录内 `revision` 号不能被不同 `backend_id` 复用（`index.json` 中任一已有记录占用该 revision 时，其它 backend 的 offer 会被 `backend.reject`）。

### 2.2 运行目录布局（`FH_RUNTIME_DIR`）

默认 Windows `%LOCALAPPDATA%/FreeHand/console`，其他系统 `$HOME/.local/share/freehand-console`（均可用 `FH_RUNTIME_DIR` 覆盖）。所有离线命令与 `run` 使用同一运行目录，并由 `.lock` 独占锁保证单实例。

```text
<runtime>/
  .lock                           单实例独占锁
  trust/
    connection.json               {schema:1, scheduler_url, trusted:{scheduler_pub,task_pub,scheduler_fp,task_fp,pinned_at}|null}
    conn_apikey                  连接 apikey（纯文本文件，单独存放）
    node.json                    {"node_id":"n_<24hex>"}
  backend/
    active.json                  {backend_id, revision, high_water, previous, activated_at_ms}
    index.json                   {schema:1, revisions:[RevisionRecord], tombstones:["backend_id:revision"]}
    executors.json               {schema:1, slots:[{slot_id,backend_id,revision,state,task_id,last_used_ms}]}
    remove-plans.json            {schema:1, plans:{plan_id: RemovePlan}}
    revisions/<revision>/
      manifest.json              调度器签发的清单原文
      artifacts/...              与清单摘要一致的只读制品（路径映射见 §2.1）
      effective/config.json      template + manifest.model 合成的派生配置
      effective/prompt.md       模板存在时复制
    staging/<revision>/          在途清单与制品：manifest.json、artifacts/（含 .part）、commit 后 effective/
  ledger/
    unacked/<mid>.json           未确认的 task.finished（持久 outbox）
    tasks/<sha256_hex(task_id)>.json   任务记录 TaskRecord
    fenced-request-ids.json      本机 request_id 24h 快速围栏
    processed-inbound.json       入站 mid 去重结果（按 session_id 分组）
  sessions/<hash(task_id)>/<hash(request_id)>/attempt-<候选下标>/
    config.json, prompt.md       从生效模板复制的会话配置
    .state/host-stdout.log       宿主捕获的 rungvx stdout
    .state/host-stderr.log       宿主捕获的 rungvx stderr
    .state/meta.json             工作负载产出（可选，参与终态 meta）
    log/result.md                工作负载产出（可选，首行参与 result_head）
    log/journal.jsonl | log/journal.log  工作负载产出（可选，捕获为 journal 制品）
  status.json                    不含秘密的状态快照（schema 1，见 §2.2）
```

关键文件说明：

- **`active.json`**：字段名是 `high_water`（不是 `revision_high_water`）；`previous` 是上一个 active revision（可为 null），`activated_at_ms` 为激活时间。写入采用临时文件写入 + `sync_all` + `rename` 原子替换（Windows 使用 `MoveFileExW(REPLACE_EXISTING)` 语义；目录 fsync 仅在 Unix 执行）。
- **`index.json` 的 RevisionRecord**：`{backend_id, revision, state, retired, health?, expires_at, installed_at_ms?, bytes_on_disk}`。代码可达的 `state`：`offered`、`staged`、`installed`、`active`、`rejected`；强制退役是 `retired=true` 标志并把 `health` 置为 `"retired"`，不新增 state。移除后的 `(backend_id, revision)` 记入 `tombstones`，不能再次 offer 或被 grant。
- **`remove-plans.json` 的 RemovePlan**：`{plan_id, nonce, backend_id, revision, active, busy, idle, bytes_estimate, affected_sandboxes, expires_at, state, created_at_ms, execute_at_ms?, bytes_freed?}`；`state` 可为 `planned | scheduled | cancelled | executing | done`，全部持久化、重启后保留。
- **`ledger/tasks/`**：每个任务一个 JSON（TaskRecord）：`{task_id, request_id, backend_id, revision, state, slot_id?, accepted_at_ms, started_at_ms?, finished_at_ms?, session_dir?, detail?}`；实际写入状态包括 `accepted | running | finished | cancelled | interrupted`（代码注释含 `finishing`，当前未用于跃迁）。任务正文、终端输出、进度正文、凭据均不写入任务记录。
- **没有**每 revision 的 `state.json`、`partials` 偏移表，也没有持久化下载票据；下载续传位点只体现在 staging 中保留的 `.part` 文件大小。
- **`status.json`**：`{schema:1, node_id, pid, started_at_ms, heartbeat_ms, draining, connection:{state,detail,connected_at_ms,retry_at_ms}, lease_expires_at?, active:{backend_id,revision,installed,retired,lease_state,reason?}|null, revisions:[RevisionSnapshot], slots:[{slot_id,backend_id,revision,state,task_id?}], tasks:[TaskSnapshot], plans:[PlanSnapshot], pending_outbox, last_error?}`。`active.lease_state` 仅在快照刷新时按租约是否有效写 `active`/`stale`。所有心跳/事件/1 s tick 时刷新写入。

### 2.3 后端下发、校验、激活与退役流程

1. **`backend.offer`**（S→C，body `{manifest, inline?}`）：
   - 先调用 `receive_offer`：验签 + `Manifest::validate`。失败返回 `backend.reject {backend_id, revision, reason}`（`backend_id/revision` 尽可能从 offer.manifest 提示字段取，取不到用 `""` / `0`），**不创建 staging、不落盘制品**。
   - 若该 `(backend_id, revision)` 已 tombstone，返回 `backend.reject`，reason 含 `revision was removed and cannot be recreated`。
   - 若该 revision 已被另一 `backend_id` 占用，返回 `backend.reject`。
   - 若记录已存在且 state 为 `active` 或 `installed`，视为已安装直接返回该 manifest（不重建 staging）；否则把清单原文写入 `staging/<revision>/manifest.json`，建/更新记录为 `state="offered"`、`retired=manifest.retired`、`expires_at`，保存 index。
   - 随后应用 `inline`：`inline` 可省略或为 `null`，或者是数组 `[{role, name, data(base64标准)}]`。每个条目必须能在已验签清单中找到相同 `(role,name)` 且该 artifact `transport == "inline"`；解码后大小必须等于 `size`、SHA-256 必须等于 `digest`；通过后原子写入 `staging/<revision>/artifacts/<映射路径>`。非数组/null以外的类型、条目不在清单、transport 不符、base64/大小/摘要不符 → 清理 staging、记录置 `rejected`（除非 active/installed），并回 `backend.reject`。
   - 成功回 `backend.accept {backend_id, revision, missing, downloaded: []}`，其中 `missing` 为清单中所有 `transport != "inline"` 的制品逻辑名 `"role:name"`（即使之前已下载也会列出）。当前未执行 64 KiB inline 大小限制（`MAX_INLINE_ARTIFACT_BYTES` 常量仅定义未引用），实际受 1 MiB 帧上限约束。
2. **`download.grant`**（S→C，body `{backend_id, revision, artifacts:[{role,name,url,token,expires_at,digest,size}]}`）：
   - 前置：该 `(backend_id, revision)` 必须在 `index.json` 有记录，且 `staging/<revision>/manifest.json` 存在并验签通过，`manifest.backend_id == grant.backend_id`；否则当前实现返回运行时错误并终止 `run`（不是回拒绝帧）。每个 grant 元素必须能在清单找到同 `(role,name)` 的 artifact，且 `digest`、`size` 完全相同、`transport == "https"`；否则同样返回错误终止 `run`。token 字段可为空字符串（为空时不发 Authorization 头），存入内存 `SecretString`，不落盘；`expires_at` 当前**不做校验**。
   - 下载走 HTTPS（不是 wss），并发启动后台任务。URL 必须是 `https://`、有 host、URL 中不能含用户名/密码；客户端强制 HTTPS、禁用重定向、连接超时 15 s。请求头仅当 token 非空时加 `Authorization: Bearer <token>`。不传 `expires_at`。
   - 目标文件是 `staging/<revision>/artifacts/<映射路径>.part`。已存在 `.part` 时：大小 > 预期则删掉从 0 重下；等于预期直接校验；否则发 `Range: bytes=<offset>-` 续传。响应处理：
     - `200 OK`：从 0 重下；
     - `206 Partial Content`：必须带合法 `Content-Range: bytes start-end/total`，`start == offset`、`end >= start`、`end < total`、`total == 清单 size`，否则按完整性错误处理；
     - `401/403/410`：鉴权错误（Auth）；
     - `416`：直接校验现有 `.part`；
     - 其它 `429/5xx/4xx`：按暂时/传输错误处理。
   - 流式写入并检查累计字节不得超过清单 size；flush + `sync_all` 后整体校验 SHA-256 与大小；摘要/大小不符删除 `.part` 并报完整性错误；字节未读满属于暂时错误（`.part` 保留）。
   - **结果上报**：单个下载成功先 `rename(.part → 正式路径)`，本 grant 所有任务完成后汇总回一条 `backend.accept {backend_id, revision, missing: [], downloaded:[{role,name,bytes,ms}]}`。遇到完整性错误时：`discard_staging`（删除该 revision staging 目录；若记录不是 active/installed 则置 `rejected`、health `rejected`），然后回 `backend.reject {backend_id, revision, reason}`。遇到暂时错误或鉴权错误时：只写标准错误日志，移除该 grant 的 tracker，**不回任何帧**；已收到的其余在途结果不再汇总；`.part` 保留（暂时错误）供调度器重新下发 `download.grant` 时按 Range 续传。**当前不实现 `download.renew` / `download.renew_ack` / `backend.chunk` 兜底。**
3. **`backend.commit`**（S→C，body `{backend_id, revision}`，无签名）：
   - 记录不存在/backend 不符/tombstone/清单验签失败/制品缺失或摘要大小不符/effective 生成失败等均回 `backend.commit_ack {state:"rejected", reason:<错误字符串>}`。
   - 若记录已为 `staged/installed/active` 直接成功（幂等）。
   - 正常流程：从 staging 重新验签 manifest；`verify_artifacts` 逐个校验 staging 中全部制品是普通文件且 SHA-256/大小匹配；生成 `staging/<revision>/effective/config.json`（及可选 `prompt.md`）；记录置 `state="staged"`、`health="unverified"`、`bytes_on_disk` 统计 staging 目录；保存 index；回 `backend.commit_ack {state:"staged"}`。
   - 若 commit 错误文本包含 `"integrity"` 或 `"signature"`，会额外调用 `discard_staging`（删除 staging，非 active/installed 记录置 `rejected`）；其它错误（如 `artifact ... is missing`、`unknown revision`）不清理 staging、不改记录状态。
4. **`backend.activate`**（S→C，body `{backend_id, revision, sig}`，必须控制签名）：
   - 验签失败 → 终止 `run`（`protocol: unauthorized`）。验签通过后：
   - 先在 staging 读取并验签 manifest，找 `role=rungvx` 制品路径；失败回 `backend.activate_ack {revision, health:<error>, state:"rejected"}`。
   - 健康探测：执行 `rungvx version`（清空继承环境，只给固定无秘密系统变量白名单，10 s 超时）；实现取 stdout 第一行 trim 后必须非空，否则视为探测失败。失败回 `backend.activate_ack {revision, health:<error>, state:"rejected"}`；通过时 `health` 即该版本字符串。
   - 调用 `backend.activate(..., allow_rollback=false)`：
     - 记录不存在/已 retired（`revision_retired`）/已 tombstone（`revision was removed`）/降级（`revision <= high_water` 且与当前 active revision 不同 → `revision_downgrade`）→ 失败；
     - state 为 `staged`：再次校验全部 staging 制品；若 `revisions/<rev>` 目录已存在则失败（`revision directory already exists`）；否则 `rename(staging/<rev> → revisions/<rev>)` 安装；
     - state 为 `installed` 或 `active`：允许直接切换（若高于 high_water 或为当前 revision）；其它状态失败（`revision is not staged`）。
     - 写 `active.json`：`revision`、`backend_id`、`high_water = max(原 high_water, revision)`、`previous` = 旧 active revision（若不同）、`activated_at_ms = now`；旧 active 记录（同 backend）若 state 为 active 改为 `installed`；新记录置 `state="active"`、`health="ok"`、`installed_at_ms=now`、`bytes_on_disk` 统计 `revisions/<rev>`。保存 index 与 active。
   - 成功：runtime 调用 `pool.drain_except(backend_id, revision)`（同一 backend 的其它 revision：busy 槽改为 `draining`，其余槽移除；所有 `draining` 状态的槽都会被清理），调用 `ensure_baseline(backend_id, revision)` 在没有任何该 backend/revision 槽时新建一个 `ready` 槽；同时把调度器目标复位（`scheduler_target_slots=None`）与策略复位为 `ScalePolicy::default()`，等待调度器按 desired 表对账重新下发；回 `backend.activate_ack {revision, health:<version>, state:"active"}` **并跟随一条 `capacity.update`**。
   - 失败：回 `backend.activate_ack {revision, health:<version或错误>, state:"rejected"}`；若失败发生在 `backend.activate` 阶段，还额外回 `backend.reject {backend_id, revision, reason:<错误字符串>}`。**失败不会自动回滚，也不会改动当前 active**；当前实现没有「连续两次健康失败自动回滚」逻辑，`mark_health_failed` 函数未被调用；由于 `allow_rollback=false` 且 `high_water` 单调不降，显式签名要求激活更低 revision 也会被 `revision_downgrade` 拒绝。上一 revision 的制品不会自动清理（无「保留至少 7 天/自动回收」逻辑）。
5. **`backend.retire`**（S→C，body `{backend_id, revision, reason, security, sig}`，必须控制签名）：
   - `reason` 与 `security` 字段仅反序列化，不参与分支（`security:true` 与 false 行为相同，不做强制取消）。未知 revision 返回错误终止 `run`。
   - 成功：将记录置 `retired=true`、`health="retired"`（保留原 state），持久化；回 `backend.retire_ack {backend_id, revision, affected_sandboxes:[所有匹配该 backend/revision 的 slot_id]}` + `capacity.update`。
   - **不会**主动终止正在运行的任务，也**不会**移除槽位；后续该 revision 的新 `task.assign` 回 `task.reject {reason:"revision_retired"}`，在跑任务自然跑完后槽位释放；由于 state 仍是 active/installed，相关槽位仍会留在容量里（若 idle 可被 remove 清理）。清单 `retired=true` 在 offer 时写入记录，效果同此（不能激活/不能接新任务）。
6. **移除两阶段（`backend.remove.prepare / commit / cancel / backend.remove_ack`）**：
   - 常量：`PLAN_TTL_MS = 10 分钟`（plan 的 `expires_at = 创建时刻 + 10 min`）；`REMOVE_GRACE_MS = 24 h`。
   - **prepare**（S→C，body `{backend_id, revision, reason}`，无签名）：只读计算并持久化一个 `planned` 计划，不校验 revision 是否存在、不改后端文件。`active` = 当前 active 是否等于该 backend+revision；`busy` = 该 backend+revision 的 `busy + draining` 槽数；`idle` = 全部槽数 - busy；`affected_sandboxes` = 所有匹配 slot_id；`bytes_estimate` = `staging/<revision>` 目录字节 + `revisions/<revision>` 目录字节（忽略符号链接、目录不存在为 0）；`plan_id = fresh_mid()`；`nonce` = 16 随机字节的 32 位 hex。回 `backend.remove.plan {plan_id, nonce, backend_id, revision, active, busy, idle, bytes_estimate, affected_sandboxes, expires_at}`。
   - **commit**（S→C，body `{plan_id, nonce, confirm, execute_at, sig}`，必须控制签名）：验签失败 → 终止 `run`。查不到 `plan_id` 回 `backend.remove_ack {plan_id, backend_id:"", revision:0, state:"rejected", reason:"plan_expired"}`。计划 state 不是 `planned/scheduled` 或 `now > plan.expires_at` 回 `backend.remove_ack {plan_id, backend_id, revision, state:"rejected", reason:"plan_expired"}`。`confirm` 不匹配或 `body.nonce != plan.nonce` 回 `... state:"rejected", reason:"bad_remove_confirm"`。`body.execute_at < now + 24h - 5min`（即必须至少约 23 h 55 min 后执行）回 `... reason:"plan_expired"`；**没有 `execute_at` 上限检查**。`plan.state == "planned"` 时保存 `state="scheduled"` 和 `execute_at_ms=body.execute_at`；若已是 `scheduled` 不更新 `execute_at_ms`（仍校验 confirm/nonce/execute_at 下界）。成功回 `backend.remove_ack {plan_id, backend_id, revision, state:"scheduled"}`（不包含 execute_at）。
   - **cancel**（S→C，body `{plan_id, sig}`，必须控制签名）：查不到 plan 不回任何帧。plan 为 `cancelled` 幂等成功；为 `done` 或 `executing` 返回 `backend.remove_ack {..., state:"rejected", reason:"plan_expired: ..."}`；为 `scheduled` 且 `execute_at_ms <= now` 同样 rejected（reason 以 `plan_expired:` 开头）；其余（`planned` 或未到期的 `scheduled`，注意 `planned` 即使超过 plan.expires_at 也可取消）置 `state="cancelled"`、`execute_at_ms=null` 持久化，回 `backend.remove_ack {plan_id, backend_id, revision, state:"cancelled"}`。
   - **到期执行**（每个 1 s tick）：对所有 `scheduled` 且 `execute_at_ms <= now` 的 plan：若该 revision 仍是 active，或存在 busy/draining 槽，则仅记录日志 `blocked by backend_in_use`，**不发任何帧**，计划保持 `scheduled` 下个 tick 继续重试。否则先持久化 `state="executing"`，执行 `pool.remove_revision(backend_id, revision)`（若仍有 busy 槽会报错；否则移除匹配槽位并保存）和 `backend.remove_revision(backend_id, revision)`：再次检查非 active；统计并递归删除 `revisions/<revision>` 与 `staging/<revision>`；从 index 删除记录；向 tombstones 添加 `backend_id:revision`（保存 index）；返回两者合计释放字节数。成功后计划置 `done` 并保存 `bytes_freed`，发送 `backend.remove_ack {plan_id, backend_id, revision, state:"done", bytes_freed, remaining_revisions:[同一 backend_id 剩余的 revision 列表]}`，随后发送 `capacity.update`。失败时（例如删除文件出错）只写日志，计划停留在 `executing`（不会重试，也不会回错误帧，cancel 会判 `plan_expired`）。
   - 移除**不会主动取消/中断**已经在途的 HTTPS 下载后台任务；它删除 staging 目录并写 tombstone，后续 `backend.offer` 会被 tombstone 拒绝，缺少记录时 `download.grant` 会令节点报错终止。
   - **与 retire 的关系**：retire 仅置退役标记、保留制品和槽位；remove 删除制品与槽位并写 tombstone，不可恢复。remove 要求非 active 且无 busy/draining 槽（由执行前检查和 `pool.remove_revision` 约束），典型顺序是 retire → 排空任务 → prepare → commit → 到期执行。

### 2.4 `backend.status`、租约、模型凭据

- **`backend.status`**（C→S，每次新连接发送一次）：body `{active: {backend_id, revision} | null, revisions:[RevisionSnapshot], downloads: []}`。`RevisionSnapshot` 为 `{backend_id, revision, state, retired, health, expires_at, bytes_on_disk, downloads: []}`（来自 `snapshot_revisions()`，`downloads` 当前恒为空）。运行期间不周期发送；下载续传位点不上报（见 §6）。
- **租约 `lease.renew` / `lease.renew_ack`**（双向同结构）：body 均为 `{expires_at: i64}`（毫秒时间戳）。
  - S→C `lease.renew`：设置本地 `lease_expires_at = body.expires_at`，并回 C→S `lease.renew_ack {expires_at: body.expires_at}`。
  - S→C `lease.renew_ack`：设置本地 `lease_expires_at = body.expires_at`，不回帧。
  - C→S 每 60 s 发送 `lease.renew {expires_at: 当前本地 lease_expires_at 或 0}`（无签名、不进 outbox、不重发）；调度器可回 `lease.renew_ack`。
  - `lease_expires_at` 初始为 `None`（握手/hello_ack 不携带租约），且**在进程内跨重连保留**（只有重启进程才清空）；收到 `lease.renew`/`lease.renew_ack` 才更新。
  - 租约当前**只用于门控新 `task.assign`**：`None` 或 `now >= expires_at` 时新任务回 `task.reject {reason:"lease_expired"}`；正在运行任务继续；`status.json` 中 `active.lease_state` 仅展示 `active/stale`。清单 `expires_at` 只存储/展示，不做超期拒绝；没有离线 `degraded` 模式或「租约过期拒绝激活」逻辑。
- **`model.profile`**（S→C）：仅类型注册；运行时直接忽略（不解析 body、不改配置、不回帧）。
- **`model.credential`**（S→C，无应答）：body `{api_key_env, value, expires_at}`。仅当 `value` 非空且 `expires_at > now` 时安装/覆盖内存中该 `api_key_env` 对应的凭据；否则忽略。到期条目每个 tick 清理。不返回 ack/任何帧；凭据只存在进程内存，不落盘、不进快照/日志；`Debug` 实现把 value 显示为 `<redacted>`。

### 2.5 FHBP 消息表（当前实现）

| 方向 | type | body 字段（严格结构） | 当前行为 |
|---|---|---|---|
| C→S | `hello` | `{v:1, node_id, caps, client_nonce, version, target}` | 连接后首帧；`node_id=n_<24hex>` 持久化；`client_nonce` 16 随机字节 hex；`version` 为编译期 `CARGO_PKG_VERSION`，`target` 为 `windows-x86_64` 或 `linux-x86_64`（**必填**，缺失/非法直接拒绝握手）；`caps` 基础项为 `gvx,sha256,chunked,load,scale`，允许自动更新时追加 `update`（`run --no-self-update` 不声明） |
| S→C | `hello_ack` | `{session_id, conn_id, scheduler_pub, task_pub, model?, backend_policy?, server_ts}` | 握手应答；pub key 必须为合法 32 字节 Ed25519 hex；`session_id/conn_id` 非空；`model/backend_policy` 可省略；`server_ts` 必填但运行时不使用；帧新鲜度需通过 |
| C→S | `trust.pin` | `{scheduler_fp, task_fp}` | 每次握手校验固定公钥一致后发送；不等 ack |
| S→C | `model.profile` | `{model}` | 当前忽略（不解析/不生效） |
| S→C | `model.credential` | `{api_key_env, value, expires_at}` | 未过期且非空则写入内存凭据存储；无应答；帧体明文密钥唯一例外 |
| S→C | `backend.offer` | `{manifest, inline?}` | 验签后落 staging；inline 条目 `{role,name,data(base64)}`；回 `backend.accept` 或 `backend.reject` |
| S→C | `download.grant` | `{backend_id, revision, artifacts:[{role,name,url,token,expires_at,digest,size}]}` | 仅接受 https 传输且摘要/大小与已签清单一致的制品；HTTPS Range 下载；不校验 `expires_at` |
| C→S | `backend.accept` | `{backend_id, revision, missing:[String], downloaded:[{role,name,bytes,ms}]}` | offer 成功时上报缺失（非 inline 列表）；下载完成时上报 `missing:[]` + 本次 downloaded |
| C→S | `backend.reject` | `{backend_id, revision, reason}` | offer/inline/下载完整性/激活失败报告，`reason` 为自由错误字符串 |
| S→C | `backend.commit` | `{backend_id, revision}` | 校验全部制品并生成 `effective/`；回 `backend.commit_ack` |
| C→S | `backend.commit_ack` | `{state:"staged"\|"rejected", reason?}` | `staged` 时不带 reason；`rejected` 时带错误字符串 |
| S→C | `backend.activate` | `{backend_id, revision, sig}` | 必须控制签名；探测 `rungvx version` 后安装/切换 active；回 `backend.activate_ack`（+可能 `capacity.update` / `backend.reject`） |
| C→S | `backend.activate_ack` | `{revision, health, state:"active"\|"rejected"}` | `active` 时 health 为版本字符串；成功时随后附 `capacity.update`，失败路径见 §2.3 |
| S→C | `backend.retire` | `{backend_id, revision, reason, security, sig}` | 必须控制签名；置 `retired=true`；回 `backend.retire_ack` + capacity |
| C→S | `backend.retire_ack` | `{backend_id, revision, affected_sandboxes:[slot_id]}` | 列出该 backend/revision 的槽位 ID |
| S→C | `backend.remove.prepare` | `{backend_id, revision, reason}` | 只读生成 10 min 有效 plan，不改盘 |
| C→S | `backend.remove.plan` | `{plan_id, nonce, backend_id, revision, active, busy, idle, bytes_estimate, affected_sandboxes, expires_at}` | 回显状态 |
| S→C | `backend.remove.commit` | `{plan_id, nonce, confirm, execute_at, sig}` | 必须控制签名；confirm/nonce/TTL/执行时间校验；回 `backend.remove_ack` |
| S→C | `backend.remove.cancel` | `{plan_id, sig}` | 必须控制签名；宽限期内撤销；回 `backend.remove_ack`（未知 plan 不回帧） |
| C→S | `backend.remove_ack` | `{plan_id, backend_id, revision, state:"scheduled"\|"cancelled"\|"done"\|"rejected", bytes_freed?, remaining_revisions?, reason?}` | 当前代码用 JSON 手动构造；rejected 带 `reason`，done 带 `bytes_freed` 与 `remaining_revisions` |
| C→S | `backend.status` | `{active:{backend_id,revision}\|null, revisions:[...], downloads:[]}` | 每次连接启动发一次 |

## 3. FHTP v1 —— 任务通信

### 3.1 `task.assign` 字段与校验顺序

`task.assign`（S→C）body 为严格结构：

```json
{
  "task_id": "t_...",
  "request_id": "r_...",
  "backend_id": "gvx-win-amd64",
  "revision": 37,
  "conn_id": "握手 hello_ack.conn_id",
  "envelope": "<FHSP v1 内层信封原始 JSON 字符串>",
  "gateway_key": "<工作负载验签公钥>",
  "deadline_ms": 120000,
  "sig": "<task_pub 对应的外层签名 hex>",
  "ts": 1765000000000,
  "models": [
    {"model_id":13,"provider_id":2,"api_base":"https://a/v1","model":"m1","provider":"openai-responses","api_key_env":"ENV_A"}
  ],
  "max_turns": 200
}
```

- `models` 可省略（默认空数组）；出现时必须是数组，最多 20 项；每项 `api_base/model/provider/api_key_env` 必填，`model_id/provider_id` 省略时默认 0。
- `max_turns` 可省略或 `null`（缺省按默认 **200** 生效）；出现时必须是整数；运行时在验签后、预留槽位前校验范围 1..=1,000,000，非法（0/负数/超上限）回 `task.reject {reason:"invalid_max_turns"}`（不占槽、不写任务记录）。字段缺省时通讯器以默认 200 覆盖会话 `config.json` 的 `max_turns`（保留其余 params），不沿用 effective/manifest 旧值。
- 模型候选校验（仅当 `models` 非空时，在预留槽位之前执行）：`provider` 仅允许 `openai-responses` / `openai-chat` / `anthropic`；`api_base` 必须以 `https://` 或 `http://` 开头且不能含空白/控制字符（只做字符串前缀检查，不解析完整 URL）；`api_key_env` 必须非空、首字符为 ASCII 字母或 `_`，其余字符只能是大写字母/数字/`_`；`model` trim 后非空且 `len <= 256` 字节。任一非法 → `task.reject {reason:"invalid_task_models"}`（不占槽、不写任务记录）。

**校验/响应顺序（严格按代码顺序）：**

1. 用固定 `task_pub` 验证外层签名 → 失败回 `task.reject {task_id, request_id, reason:"bad_assign_signature"}`（此时 `task_id/request_id` 尽可能从 body 取字符串，否则空串）。验签通过后反序列化为 `TaskAssign`（结构非法会让 `run` 报错终止）。
2. `assign.conn_id != 当前握手 conn_id` → `task.reject ... unauthorized`。
3. 当前正在 `draining` → `task.reject ... no_capacity`。
4. 无有效租约（`lease_expires_at` 为 None 或 `<= now`）→ `task.reject ... lease_expired`。
5. 在 `index.json` 查 `(backend_id, revision)` 记录：不存在 → `revision_mismatch`；该 key 已 tombstone → `revision_mismatch`；`record.retired` → `revision_retired`；`record.state` 不是 `active` 或 `installed` → `backend_not_active`。
6. 按 `request_id` 查已有任务记录（`TaskStore::by_request`）：
   - 已存在且 state 为 `accepted` 或 `running`：若 `existing.task_id == task_id` → 直接回 `task.accepted {task_id, request_id, sandbox: existing.slot_id 或 ""}`（幂等重投，不重新启动任务）；`task_id` 不同 → `task.reject {reason:"duplicate_task"}`。
   - 已存在但 state 为 `finished/cancelled/interrupted` 等 → `task.reject {reason:"request_id_fenced"}`。
7. 本地 24 h `request_id` 围栏命中 → `task.reject ... request_id_fenced`。
8. 解析 `envelope` 为 JSON 并取 `.id` 字符串；解析失败或 `envelope.id != task_id` → `task.reject ... task_id_mismatch`。（console 不验内层信封签名，也不限制内层其它字段。）
9. 读取并重新验签 `revisions/<revision>/manifest.json`（`installed_manifest`）；失败 → `task.reject ... backend_not_active`。
10. `models` 非空且未通过 §3.1 候选校验 → `task.reject ... invalid_task_models`。
11. `max_turns` 存在（非 null）但不在 1..=1,000,000 → `task.reject ... invalid_max_turns`（不占槽、不写任务记录）。
12. 用已安装清单构造制品路径，并必须找到 `role` 为 `rungvx`、`image`、`workload` 的制品；路径错误或缺少任一角色 → `task.reject ... revision_mismatch`。
13. 在本地槽池 `reserve(backend_id, revision)` 原子挑选一个 `backend_id`、`revision` 相同且 state == `ready` 的槽位并置为 `busy`、写 `task_id`；无可用槽 → `task.reject ... no_capacity`。
14. 创建 `TaskRecord{state:"accepted", slot_id, session_dir: sessions/<hash(task_id)>/<hash(request_id)>}` 持久化；应答 `task.accepted {task_id, request_id, sandbox: slot_id}`。
15. 凭据检查（见 §3.2）：必返回 `task.accepted`；若不可执行，同一响应批次紧跟本地失败 `task.finished` + `capacity.update`（槽位释放、记录 finished、request_id 入 fence、task.finished 入 outbox）。

**`task.accepted.sandbox`** 的值是逻辑槽位名（如 `slot-1`），不是容器 ID。

### 3.2 执行、模型候选、截止时间、取消与结果

**执行器驱动**：任务执行由 `crates/node/src/driver.rs` 调用一次性：

```text
rungvx run -image <revision>/artifacts/images/<image-name>
          -pull never
          -bin <revision>/artifacts/workload/<workload-name>
          -mount type=bind,src=<attempt-session-dir>,dst=/session
          -w /session
          [-e <api_key_env>] -host-ca-certs
          -- --session /session --gateway-key <gateway_key>
```

- 子进程通过 `env_clear()` 后仅注入固定无秘密系统变量白名单（Windows 如 SystemRoot/SystemDrive/WINDIR/TEMP/TMP/PATH/PATHEXT/COMSPEC/LOCALAPPDATA/USERPROFILE/SSL_CERT_FILE/SSL_CERT_DIR；非 Windows 为 PATH/TMPDIR/TEMP/TMP/HOME/SSL_CERT_FILE/SSL_CERT_DIR）+ 本次任务的单一模型凭据环境变量。`-e` 参数只出现变量**名**，值只在子进程环境中；apikey 绝不出现在 argv。`gateway_key` 是公钥，明文出现在 argv 的 `--gateway-key`。
- 从 `effective/` 复制 `config.json` / `prompt.md` 到 attempt 会话目录；创建 `.state/host-stdout.log`、`.state/host-stderr.log`；stdin 写入 `envelope + "\n"` 后关闭；stdout/stderr 重定向到上述宿主日志。`-host-ca-certs` 始终传递（`host_ca_certs: true`）。
- spawn 成功并写完 stdin 后触发回调：**只有第一次实际启动尝试**发送 `task.started {task_id, request_id, ts: now}`，并把记录置 `running`、写 `started_at_ms`。若 spawn 失败不发送 `task.started`。

**模型候选与多尝试（`models` 非空）：**

- 预留槽并接受任务后按候选顺序准备：依次检查内存凭据存储中 `api_key_env` 是否有未过期凭据。
  - 无有效凭据的候选标记为 `PreparedAttempt::Skipped`，不启动进程；其尝试摘要中 `status="skipped_credential"`、`exit_code=-1`、`elapsed_ms=0`、`timed_out=false`、`cancelled=false`。
  - 有凭据的候选按原顺序执行；候选下标 `index`（包含被跳过项的下标）用于会话子目录 `session_dir/attempt-<index>`。
  - 如果**没有任何可运行候选**（全部跳过）：走本地失败，直接返回 `task.accepted` + `task.finished {exit_code:-1, terminal_line:null, meta:null, result_head:"", elapsed_ms:0, artifacts:collect(session_dir)}` + `capacity.update`；记录 detail 为 `credential unavailable or expired`。此时不写 `model_attempts`。
- `models` 为空：使用清单 `manifest.model` 构造唯一的默认候选（摘要里 `model_id=0, provider_id=0`，使用 `manifest.model.api_key_env`）；无有效凭据时同样走上述本地失败（不启动进程）。
- 每个实际尝试：`TaskSpec` 带 `model_override`（覆盖会话 `config.json` 的 `api_base/model/provider/api_key_env` 四字段，保留模板其它字段与 params 合成出的顶层参数；摘要见下）、`max_turns`（取 `assign.max_turns`，缺省 200；覆盖会话 `config.json` 的 `max_turns`，其余 params 保留；同任务重试/降级候选使用同一值）及本次凭据；会话目录为 `attempt-<index>`；`deadline` 为剩余总时限。
- **总截止时间**：从后台执行任务启动时刻起算 `deadline_ms`（`deadline_ms.max(1)` 毫秒，作为整任务总时限，切换候选不重置）。每个尝试剩余时间为总截止减去已耗时；剩余为 0 时不再启动后续候选。
- 尝试结果判定（`RunCapture`）：
  - 子进程退出码为 0、未超时、未被取消且尚未收到取消请求：`status="succeeded"`，停止后续候选，整个任务采用该结果；
  - 非零退出或启动/等待错误：`status="failed"`，若有剩余候选则继续下一个；最终采用**最后一次实际尝试**的结果（若最后一次是 Err，则终态按错误路径处理）；
  - 超时：驱动用 `taskkill /PID <pid> /T /F`（Windows）或 `kill -KILL -<pid>`（Unix）+ `child.kill()` 终止进程树，`RunCapture.timed_out=true`，摘要 `status="timed_out"`、`exit_code=-1`，停止后续候选；
  - 收到取消：驱动终止进程树，`RunCapture.cancelled=true`，摘要 `status="cancelled"`、`exit_code=-1`（若驱动返回），停止后续候选；循环每次启动候选前检查取消通道，取消后不再启动后续候选。
- `elapsed_ms` 是驱动单次尝试从 spawn 到返回的墙钟毫秒；尝试摘要的 `elapsed_ms` 同理；`timed_out/cancelled` 布尔。
- `TaskRecord.session_dir` 在任务完成事件到达时更新为**最终尝试目录** `.../attempt-<last-index>`；本地失败时为初始基础会话目录。

**`task.cancel`（S→C，body `{task_id, request_id, reason, sig}`，必须控制签名）**：

- 验签失败 → `run` 终止（`protocol: unauthorized`）；解析失败 → `run` 终止。
- 仅按 `task_id` 在活动任务取消表中查找并触发 oneshot 取消；`request_id` 与 `reason` 不校验/不使用。找到则把 `task_id` 记入 `cancel_requested`；找不到（未知或已完成任务）直接忽略、不回帧。
- 实际终态由 worker 事件产生：若该任务记录了取消请求，`TaskDone` 走取消分支，**直接在当前连接回 `task.cancelled {task_id, request_id, partial_artifacts}` + `capacity.update`**（不发 `task.finished`，不写 outbox，不重发）；槽位释放、记录置 `cancelled`、写 `finished_at_ms`、`request_id` 加 fence。取消分支**不做凭据扫描/脱敏**（这是当前实现与 `task.finished` 路径的差异，见 §6）。
- 取消后不继续后续模型候选。

**终态采集与 `task.finished`**：

```json
{
  "task_id": "t_...",
  "request_id": "r_...",
  "envelope_id": "t_...",
  "terminal_line": "首行终态信封字符串或 null",
  "exit_code": 0,
  "result_head": "result.md 首行",
  "meta": {"...":"meta.json 解析对象或 model_attempts 合成对象或 null"},
  "session_digest": "<64hex>",
  "elapsed_ms": 1234,
  "artifacts": [
    {"role":"meta","path":".state/meta.json","digest":"sha256:<64hex>","size":10}
  ]
}
```

- `envelope_id` 恒等于 `task_id`（进入执行前已校验内层 `id == task_id`）。
- `terminal_line`：`.state/host-stdout.log` 文本的**第一行** trim 后非空则取该字符串（注意实现只取第一行，不是扫描第一个非空行），否则 null；超时时强制为 null。
- `exit_code`：子进程退出码，无退出码为 -1；超时强制 -1；驱动返回 Err（包括 meta.json 解析失败等）时终态字段为 `terminal_line:null, exit_code:-1, result_head:"", meta:null, elapsed_ms:0`。
- `result_head`：`log/result.md` 第一行 trim，文件不存在为空字符串。
- `meta`：读取 `.state/meta.json`；不存在、空白 → null；合法 JSON 解析为任意 Value；解析失败会使整个 `run_task` 返回 Err（走上面错误路径）。
- **制品白名单与摘要**：只采集三个 role（按 role 排序）：
  - `result` ← `log/result.md`（逻辑 `path:"result.md"`）
  - `meta` ← `.state/meta.json`（逻辑 `path:".state/meta.json"`）
  - `journal` ← 存在 `log/journal.jsonl` 时取它，否则 `log/journal.log`（逻辑 path 同名）
  - 只接受普通文件；不算目录/符号链接；`digest="sha256:<64hex>"` 为文件内容摘要，`size` 字节数；`path` 永远是逻辑相对名，不是宿主绝对路径。`config.json`、`prompt.md`、`.trace/*`、`transcript.json`、host stdout/stderr 等都不会被采集。
  - `session_digest` = 对按 `role` 升序排序后的 `"{role}:{digest}"` 用 `"\n"` 连接，再取 SHA-256 的 64 位小写 hex（空列表时为 SHA-256("")）。
- **`meta.model_attempts`**：若后台尝试摘要非空（任何实际尝试都会生成摘要，包括单清单模型的默认候选）：
  - 原 `meta` 是对象 → 插入/覆盖顶层键 `model_attempts: [...]`；
  - 原 `meta` 是其它非空 JSON → 变为 `{"result": 原值, "model_attempts": [...]}`；
  - 原 `meta` 为 null → 变为 `{"model_attempts": [...]}`。
  - 每条摘要字段：`{model_id, model, provider, exit_code, elapsed_ms, timed_out, cancelled, status}`；`status` ∈ `succeeded | failed | cancelled | timed_out | skipped_credential`。摘要不含 `api_base/api_key_env`/凭据值。
- **凭据扫描与脱敏（非取消路径）**：
  - `contains_credential` 对上面白名单采集到的文件逐字节扫描当前内存中所有模型凭据值 + 当前连接 apikey（非空值视为 `needle`）；命中（或扫描出错 `unwrap_or(true)`）则 `leaked=true`。
  - 无论是否 leaked，都会对 `terminal_line`、`result_head`、`meta` 做字符串替换：把当前所有内存模型凭据值以及连接 apikey 替换为 `"<redacted>"`（`meta` 是先序列化为 JSON 字符串替换再解析回来，可能改变数字/结构表示；解析失败会变 null）。
  - `leaked=true` 时：`TaskFinished.artifacts` 上报为空数组 `[]`，`TaskRecord.detail` 记录 `"credential_leak: uploads disabled"`；但 `session_digest` 仍按清理前采集到的 `artifacts` 列表计算（见 §6 实现细节）。
- 非取消任务完成时：释放槽位为 `ready`（draining 则移除）；记录置 `finished`、写入 `finished_at_ms`；`request_id` 加入 fence；先把 `task.finished` 帧写入 outbox，再发送 `[task.finished, capacity.update]`。

**任务失败/取消/恢复差异汇总**：

- 本地凭据失败（单模型或无任何可运行候选）：同批次返回 `[task.accepted, task.finished, capacity.update]`；`task.finished` 入 outbox；记录 `finished`、detail `credential unavailable or expired`；fence 生效；不启动进程。
- 运行中取消：返回 `[task.cancelled, capacity.update]`；不入 outbox；不重发；`partial_artifacts` 是白名单制品列表（未做凭据扫描/脱敏）。
- 断线期间完成：worker 事件仍被处理，终态写入 outbox 并保存；重连后按原 mid/ts/body + `resent:true` 重发；取消产生的 `task.cancelled` 不回 persist，断线时其帧会丢失（记录已变 cancelled，详见 §6）。
- 重启恢复：见 §1.4。

### 3.3 结果上传（`upload.grant` / `artifact.uploaded`）

- `upload.grant`（S→C，body `{task_id, request_id, artifacts:[{role, url, token, expires_at, digest}]}`）处理前置：任务记录存在且 `session_dir` 非空，并且 outbox 中**仍存在**同 `task_id + request_id` 的未确认 `task.finished` 帧（`find_unacked`）。任一不满足则整帧静默忽略。**这意味着调度器必须在回 `task.ack/task.reject` 确认 `task.finished` 之前下发 `upload.grant`；一旦 `task.finished` 被确认移出 outbox，之后到达的 `upload.grant` 会被忽略。**
- 只处理 grant 中能同时匹配该 `task.finished.body.artifacts` 中 `role` 和 `digest` 的条目：每条通过 `artifact_session_path(record.session_dir, role)` 映射到物理文件：
  - `result` → `log/result.md`
  - `meta` → `.state/meta.json`
  - `journal` → `log/journal.jsonl`（不存在则 `log/journal.log`）
  - 其它 role、未匹配的 role/digest 静默跳过。
- 每条启动后台 HTTPS 上传：URL 必须是 `https://` 且有 host（下载同款校验；上传不校验 userinfo、不校验 `expires_at`）；客户端禁用重定向、强制 HTTPS；读取整个文件；先计算 `sha256:<hex>`，与 grant 的 `digest` 不一致直接失败（不发请求）；方法为 **HTTP PUT**，token 非空时加 `Authorization: Bearer <token>`，否则不带认证；响应 2xx 即成功，响应体不解析。
- 上传结果回流一条 `artifact.uploaded {task_id, role, digest, status:"ok"|"failed"}`（**没有 `request_id` 字段**）。不持久化、不重试、不聚合；断线时发送失败触发连接断开；退避等待期间到达的 `WorkerEvent::Upload` 生成的帧会被 `wait_backoff` 丢弃（当前实现边界）。
- 凭据扫描已在上报阶段清空 leaked 任务的 `artifacts`，因此 leaked 任务不会有匹配角色/摘要可上传；上传前不再复扫。

### 3.4 执行槽、容量与本地扩缩

- 执行槽是**逻辑槽**（`backend/executors.json`，schema 1），绑定创建时的 `(backend_id, revision)`；每槽字段 `{slot_id:"slot-<n>", backend_id, revision, state, task_id?, last_used_ms}`。可达状态：`ready | busy | draining`（`provisioning` 仅在注释中出现，未使用）。没有常驻容器/进程，也没有 sandbox 级 `bound_revision` 持久化文件；槽位本身就是 revision 绑定。
- **保底槽位**：`Supervisor` 启动时若存在 active revision 且其记录未 retired，调用 `ensure_baseline(active.backend_id, active.revision)`：若该 backend/revision 没有任何槽位则创建一个 `ready` 槽。`backend.activate` 成功后同样 ensure baseline，并把调度器目标与策略复位为默认值；同时 `drain_except(backend_id, new_revision)`：同一 backend 的其它 revision 中 `busy` 槽改 `draining`，非 busy 槽移除；并清理已有 `draining` 槽。`release`：任务完成释放 `busy`→`ready`；`draining` 槽释放时直接从池中删除。`reserve` 只选 state == `ready` 且 backend/revision 完全匹配的槽；`draining` 槽不接新任务。
- **容量计算**：对每个有槽位的 `(backend_id, revision)` 分组（包含只有 draining 槽的分组）：`total` = state 为 `ready` 或 `busy` 的槽数（**不含 draining**）；`busy` = state 为 `busy` 的槽数（不含 draining）；`free = total - busy`。若一组全是 draining，则会出现在列表里且 `total=0,busy=0,free=0`。分组列表按 `(backend_id, revision)` 排序。
- **`capacity.update`**（C→S，body `{node_id, slots:[{backend_id, revision, total, busy, free}], ts}`）：发送时机为每次握手启动流程（`backend.status` 之后）、每个 1 s tick（无论是否变化），以及 `backend.activate` 成功、`backend.retire`、任务完成/取消/本地失败、移除计划完成、`scale.command` 应用成功时立即附加。没有 generation/version 字段。
- **本地扩缩策略与调度器 target/max 联动**：
  - 默认策略 `ScalePolicy{max_slots:6, high_water_percent:70, sustain_ms:5000, idle_timeout_ms:60000}`；每 tick 仅对当前 active backend/revision 检查：`high_water_reached` 当 live>0 且 `busy*100/live >= 70` 或 `busy==live`（这里 live 含 draining，busy 仅 busy），持续达到 `sustain_ms` 后若 live < policy.max_slots 则新建一个 `ready` 槽。
  - `shrink_idle` 增加保底参数 `min_live`：当该组 live > `max(1, min_live)` 时，按 `last_used_ms` 最旧优先（同时间按 slot_id 稳定排序）移除空闲超过 `idle_timeout_ms` 的 `ready` 槽直到 live 达到保底值（不碰 busy/draining）。runtime 传入 `scheduler_target_slots.unwrap_or(1)`；未收到 `scale.command` 时仍为 1，保持旧行为。
  - `scale.command` 的 `max_slots` 覆盖本地自动扩容上限（`policy.max_slots`），`target_slots` 是本地空闲缩容保底。二者只在当前 active revision 内存中生效，不写入 `executors.json`/`status.json`；进程重启或 active revision 切换后恢复默认 1/6，由调度器 `scheduler_node_scale` desired 表在首次或低于目标的容量上报时通过 `reconcile` 指令重新下发。
  - **高负载本地守卫（内存第一、CPU 第二）**：采样到宿主机负载时，本地内存冻结态按 80% 进入、严格低于 50% 退出滞回（50%~80% 保持原状态）；`maybe_scale_active` 仅当尚无负载采样（保持旧行为）或 `!frozen && memory_percent < 50 && cpu_percent <= 75` 时才允许本地自动扩容；否则跳过并记录日志（不杀任务、不自动缩减 target）。无 CPU 基线或平台不支持时不产生采样，也不发送 `load.update`。

**按容量下发的调度器责任**：调度器只能向某 `(backend_id, revision)` 的 `free > 0` 的 console 下发对应 revision 的 `task.assign`；由于上报延迟仍可能并发到达多个任务，console 在 `reserve` 时二次检查，没有匹配 `ready` 槽的第二个任务回 `no_capacity`（不排队、不占账本/记录）。调度器可按自己的策略重试，注意换新 `request_id` 或同一任务重投。

### 3.4.1 项目代码仓库工作区与任务凭据（D-044）

- 统一新协议（不兼容旧通讯器，无 hello.caps 门禁）：scheduler 对带 `agent_user_id` 的任务在 `task.assign` 前发送签名 `task.credential`，env 名 `WORLDTODO_API_TOKEN` 由通讯器通过现有 `-e <NAME>` 机制注入 rungvx 子进程环境（值不出现在 argv；凭证不写磁盘）；prompt 只说明环境变量。
- 对存在 `task_workspaces` 账本行的任务，scheduler 在 `task.assign` 前发送签名 `workspace.grant`；签名域 `workspace.grant|{mid}|{ts}|{canonical_json(body 去掉 sig)}`（task.credential 同范式），验签公钥为固定 `scheduler_pub`。`WorkspaceGrant`/`WorkspaceCredential`/`TaskCredential` 的 Debug 对 token/value 脱敏，禁止日志/status/落盘。
- 通讯器 `Supervisor` 仅在内存按 `(task_id, request_id)` 暂存 grant/credential；过期/重复/未知/conn_id 不匹配丢弃；`task.assign` 到达时消费。worker 在每次模型尝试前于宿主侧准备 `attempt_dir/repo`（`base_commit` 为空时用 `git clone --no-checkout --no-tags --depth 1 --branch <base_ref>` 浅克隆默认分支，避免大型仓库克隆超信封新鲜度窗口；`base_commit` 固定时用全量克隆并校验对象存在；随后固定 SHA，写模式建任务分支 `wt/task-<id>/a<attempt>`）并发送 `workspace.ready`；容器经既有 `/session` 挂载看到 `/session/repo`。
- 宿主 git 使用清洁环境（`GIT_TERMINAL_PROMPT=0`、`GIT_CONFIG_NOSYSTEM=1`、空 `GIT_CONFIG_GLOBAL`、`-c core.hooksPath=<空目录>`、`-c credential.helper=`），凭据仅经 `GIT_ASKPASS=<fh-console>` + `FH_GIT_ASKPASS=1`/`FH_GIT_ASKPASS_USERNAME`/`FH_GIT_ASKPASS_TOKEN` 环境变量传入；CLI 在正常命令解析前处理 askpass 模式。
- 任务成功且写模式：宿主补提交工作树改动、校验 HEAD 为 base 后代、校验保护路径 glob（** / * / ?）后以 `git push --porcelain origin HEAD:refs/heads/<branch>` 非 force 推送；只读模式或失败/取消/超时不推送；终态清理 `repo/`。`task.finished.workspace` 回报 `{workspace_id, state: pushed|done|failed|push_failed|released, base_commit, head_commit, branch, error}` 并进入 outbox 重发；调度器据此更新账本终态。
- 兼容策略：系统尚未启用，本协议不保留旧通讯器兼容分支/能力门禁；worldTodo 与全部 fh-console 须同步升级。旧 ledger 文件可直接清理重建。

### 3.5 FHTP 消息表（当前实现）

| 方向 | type | body 字段（严格结构） | 当前行为 |
|---|---|---|---|
| S→C | `task.assign` | `{task_id, request_id, backend_id, revision, conn_id, envelope, gateway_key, deadline_ms, sig, ts, models?}` | 见 §3.1 校验顺序；外层签名 + 模型候选扩展见 §1.3 |
| C→S | `task.accepted` | `{task_id, request_id, sandbox}` | `sandbox` 为逻辑 `slot-N`；校验通过并占用槽后发送（或幂等重投返回已有槽） |
| C→S | `task.started` | `{task_id, request_id, ts}` | 首次实际子进程 spawn 并写入 stdin 后发送 |
| C→S | `task.progress` | `{items:[{task_id, request_id, seq, attempt, kind:"snapshot", ts, turn?, snapshot}]}` | 运行中进度批量快照；每节点约每 2 s 最多一帧（items ≤64、目标 ≤512 KiB）；best-effort、不进 outbox、无 ack、无应答；见 §3.5.1 |
| C→S | `task.finished` | `{task_id, request_id, envelope_id, terminal_line, exit_code, result_head, meta, session_digest, elapsed_ms, artifacts, progress?, workspace?}` | 终态帧；写 outbox 并发送；`progress` 为可选终态进度快照（≤128 KiB，带 `seq`）；`workspace` 仅有工作区任务携带（见 §3.4.1）；字段见 §3.2 |
| S→C | `task.credential` | `{task_id, request_id, conn_id, env:[{name, value, expires_at}], sig}` | 必须 scheduler 控制签名；仅内存暂存、单次消费、TTL 到期清理；token 不落盘/不进 prompt；见 §3.4.1 |
| S→C | `workspace.grant` | `{grant_id, task_id, request_id, conn_id, workspace_id, repo_id, repo_name, repo_url, base_ref, base_commit, mode, branch, agent_user_id, agent_account, protected_paths:[...], credential:{username, token, expires_at}\|null, expires_at, sig}` | 必须 scheduler 控制签名；在 `task.assign` 前发送；凭证只驻留通讯器内存/宿主 git 子进程；见 §3.4.1 |
| C→S | `workspace.ready` | `{task_id, request_id, workspace_id, base_commit, branch}` | 宿主侧检出固定 commit 后上报；best-effort，不进 outbox |
| C→S | `task.cancelled` | `{task_id, request_id, partial_artifacts:[{role,path,digest,size}]}` | 取消分支完成时发送；不进 outbox |
| S→C | `task.ack` / `task.reject` | `{task_id, request_id, reason?}` | 两者都按 `TaskAck` 解析；用于删除 outbox 中匹配的未确认 `task.finished`；无应答 |
| S→C | `task.cancel` | `{task_id, request_id, reason, sig}` | 必须控制签名；触发活动任务取消，无立即应答 |
| S→C | `upload.grant` | `{task_id, request_id, artifacts:[{role, url, token, expires_at, digest}]}` | 仅在 `task.finished` 未确认时生效；HTTPS PUT 上传白名单制品，见 §3.3 |
| C→S | `artifact.uploaded` | `{task_id, role, digest, status:"ok"\|"failed"}` | 单文件上传结果；不持久化 |
| C→S | `capacity.update` | `{node_id, slots:[{backend_id, revision, total, busy, free}], ts}` | 启动、1s tick、容量相关事件后发送 |
| C→S | `load.update` | `{node_id, cpu_percent, memory_percent, memory_used_bytes, memory_total_bytes, ts}` | 每 5 s 上报宿主机整体负载；不签名、不写 outbox、无应答；无有效采样时不发送 |
| S→C | `scale.command` | `{command_id, backend_id, revision, target_slots, max_slots, reason, sig}` | 必须控制签名；仅作用于当前 active revision；成功回 `scale.ack applied` + `capacity.update`，校验失败回 rejected ack |
| C→S | `scale.ack` | `{command_id, backend_id, revision, status:"applied"\|"rejected", target_slots, max_slots, reason?}` | `applied` 省略 reason；`rejected` 带原因；不签名、不入 outbox |

### 3.5.1 任务进度流（`task.progress` / `task.finished.progress`）

- 通讯器在任务运行中每 2 s 轮询宿主机可见的 session 目录（`.state/meta.json`、`log/journal.jsonl`、`log/harness.log`、`transcript.json`），生成有界、自包含的快照：`{v:1, kind:"snapshot", task_id, attempt, status, model, provider, updated_at, turn, counters:{model_calls, tool_calls, bash_calls, input_tokens, cached_tokens, output_tokens, cost_usd, cost_known, max_turns, turns_remaining, elapsed_s, finish_summary}, result:"", events[:10], activity[:10], harness_log[:10]}`。运行快照 ≤32 KiB；发送前经通讯器凭据精确脱敏，不包含 session 绝对路径或白名单外 meta 字段。`max_turns`/`turns_remaining` 来自 workload meta，缺失时输出 `null`（兼容旧快照）；`cost_usd`/`cost_known` 保留供遥测，但不再展示给模型或管理端。
- `task.progress` 为节点级批次帧：`{items:[{task_id, request_id, seq, attempt, kind:"snapshot", ts, turn?, snapshot}]}`，每任务 `seq` 单调递增（跨 attempt 共享）；单批 ≤64 项、目标 ≤512 KiB、硬上限仍为帧 1 MiB。调度器逐项校验归属（task 属于该连接节点、`request_id` 匹配、任务状态 `assigned/running`）与大小后，按 `seq` 更大才 UPSERT 到 `scheduler_task_progress`（每任务最新一行）；非法项仅记日志/忽略，不断连；无应答帧。
- 进度帧为 best-effort：不进 outbox、不重发；断线/丢帧后由下一帧自包含快照或终态快照恢复。任务终态时通讯器生成 `kind:"final"` 快照（同一结构，`result` 为截断后的 `log/result.md` ≤30000 字符，`events[:30]`/`activity[:20]`/`harness_log[:20]`，带 `seq`，≤128 KiB），放入 `task.finished.progress` 随 outbox 可靠重发。取消路径不生成终态快照；进度表保留最后一条运行快照。
- 调度器处理 `task.finished` 时先把可选 `progress` 写入进度表，再从入库 `result` JSON 中剔除该字段（避免任务记录列表膨胀）。`worldTodo` 通过需登录鉴权的 `GET /api/v1/org/agent-users/{id}/task-records/{task_id}/progress` 返回 `{task_id, seq, progress}`；列表接口每行仅增加 `progress_seq`。

### 3.6 负载检测与扩容协议（`load.update` / `scale.command` / `scale.ack`）

**能力声明与兼容**：`hello.caps` 为 `["gvx","sha256","chunked","load","scale"]`，允许自动更新时追加 `"update"`（见 §3.7）。调度器只在节点已 trust 且 `caps` 包含 `"scale"` 时才发送 `scale.command`；旧通讯器不会收到该帧，旧调度器对未知的 `load.update` 落入忽略日志分支。

**负载指标口径（宿主机整体，整数百分比 0..100，饱和/截断到范围）**：

- `cpu_percent`：最近采样间隔内的 CPU 忙比例。Windows 使用 `GetSystemTimes` 的 kernel+user 总时间差扣除 idle 时间差（kernel 已含 idle）；Linux 读取 `/proc/stat` 第一行，`busy = total - idle - iowait`；总时间差为 0 时视为无 CPU 样本。
- `memory_used_bytes = memory_total_bytes - available_bytes`；`memory_percent = used * 100 / total`。Windows 使用 `GlobalMemoryStatusEx` 的 `ullTotalPhys`/`ullAvailPhys`；Linux 读取 `/proc/meminfo` 的 `MemTotal` 与 `MemAvailable`（缺失时回退 `MemFree + Buffers + Cached`）；总内存为 0 视为采样失败。
- 采样器首次只建立 CPU 时间基线，不返回读数；每次 1 s tick 尝试采样，只有当前存在有效读数且距上次上报 >= 5 s（`LOAD_REPORT_INTERVAL_MS = 5000`）才发送 `load.update`，使用新 `mid`、帧 `ts = now`、`ack:null`、不设 `resent`、不写 outbox、不要求应答。不支持平台（非 Windows/Linux）静默不发送。
- `status.json` 的 `load` 字段（可为 null）记录最近一次读数 `{cpu_percent, memory_percent, memory_used_bytes, memory_total_bytes, sampled_at_ms}`；`fh-console status` 普通输出显示 `load: cpu=..% memory=..% (used .. bytes / total .. bytes)` 或 `load: unavailable`。

**`scale.command`（S→C，控制帧必须验签）**：

body 严格结构 `{command_id, backend_id, revision, target_slots, max_slots, reason, sig}`；签名域见 §1.3；`command_id` 为 1..=64 字节 `[A-Za-z0-9._-]`。console 按顺序校验并回 `scale.ack`：

1. 验签失败 → 运行时错误 `protocol: unauthorized` 并终止 `run`（与其它控制帧一致，不回 ack）。
2. `command_id` 非法 → rejected `invalid_scale_command`。
3. `backend_id`/`revision` 不是当前 active（含 retired/tombstoned/非 active）→ rejected `revision_mismatch`。
4. 不满足 `1 <= target_slots <= max_slots <= 64` → rejected `scale_limit_exceeded`。
5. 应用：`policy.max_slots = max_slots`，记录 `scheduler_target_slots = target_slots`，清空高水位计时窗口，调用 `ExecutorPool::set_target_slots`：
   - live（ready+busy，不含 draining）< target：按 `slot-{next_id}` 追加 `target-live` 个 `ready` 槽（`last_used_ms=now`）；
   - live > target：先按 `last_used_ms` 最旧优先（同时间按 slot_id 稳定排序）移除超额 `ready` 槽；若仍超额，将等量最旧 `busy` 槽标记为 `draining`（任务继续运行，绝不杀进程；`release` 时删除该槽）；`draining` 不计入 `capacity.update` 的 total/busy/free；
   - 成功回 `scale.ack {status:"applied"}`（省略 reason）并紧跟一条 `capacity.update`；失败（如存储错误）回 rejected 且不改变槽位/策略（先校验后变更，槽位落盘失败时回滚内存修改）。
6. 幂等与重发：绝对目标语义使重复执行幂等；同一 WebSocket session 内相同 `mid`+body 的重发按 §1.4 去重并重放缓存的 `scale.ack`（`resent:true`）；跨 session 重发会重新执行。
`reason` 是调度器诊断标签（如 `auto:load_low`、`admin`、`reconcile`），不参与 console 决策。

**调度器侧自动策略（内存优先、CPU 次之；阈值为调度器代码常量，详见 `worldTodo/docs/SCHEDULER-INTEGRATION.md`）**：

- **滞回冻结**：内存 >= 80% 进入 frozen；进入后直到内存严格低于 50% 才退出（50%~80% 为滞回保持区）。`accepting = !frozen && memory_percent < 50 && cpu_percent <= 75`。`scale_state` 对外取值：无负载 `unknown`；frozen `frozen`；accepting `accepting`；其余有负载 `holding`。
- **自动扩容**：仅在 `accepting && pending 任务数 > 0 && free == 0 && target < 6` 时产生 `{target_slots: target+1, max_slots: 6, reason:"auto:load_low"}` 的 `scale.command`；frozen/holding 不产生任何自动扩容或缩容/压上限指令（保持当前容量继续运行，超额空闲由 console 既有 `shrink_idle` 按 target 保底自然回收）。
- **手动扩容**：管理员可通过 `POST /api/v1/scheduler/nodes/{node_id}/scale` 排队绝对目标指令；目标容量上升只允许在 `accepting` 状态，保持或降低 target/max 在任何状态都允许；每个节点同时最多一条 `pending/sent` 指令。
- **持久化与对账**：调度器维护 `scheduler_node_scale` desired 表（`target_slots/max_slots/source`）与 `scheduler_scale_commands`（`command_id/node_id/.../status/result`）；节点首次上报容量、或 active revision 的 `total < desired.target_slots` 且无活动指令时，排队一条 `reason:"reconcile"` 指令恢复 console 重启/重连后丢失的内存目标。连接断开时把 `sent` 重置为 `pending`，重连后重发。

**`scale.ack`（C→S）**：`{command_id, backend_id, revision, status:"applied"|"rejected", target_slots, max_slots, reason?}`；`applied` 时省略 `reason`，`rejected` 时 `reason` 为 `invalid_scale_command` / `revision_mismatch` / `scale_limit_exceeded` 或存储错误字符串。不签名、不写 outbox、不要求应答；调度器按 `command_id + node_id` 更新指令状态与结果。

### 3.7 通讯器远程自动更新（`update.offer` / `update.withdraw` / `update.status`）

**破坏性 v1 握手升级**：`hello.version` 与 `hello.target` 为必填非空字段，不保留缺省值、旧格式分支或 v2 双版本握手。调度器严格校验 `version` 为无前导零/无后缀的 `MAJOR.MINOR.PATCH`（各段 0..i64::MAX）且 `target` 受支持；缺失或非法直接拒绝握手、不发送任何业务帧。调度器与通讯器必须配套部署。`hello.caps` 含 `"update"` 只表示节点允许自动更新，`fh-console run --no-self-update` 完全禁用更新协议、下载预检与交接；未声明 `update` 的已握手节点既不接收也不发送任何 `update.*` 帧。

- **`update.offer`（S→C，控制帧必须验签）**：`{offer_id, version, target, artifact_id, url, token, digest, size, expires_at, sig}`。签名域为 `update.offer|{mid}|{ts}|canonical_json(body 去掉 sig)`，验签公钥为 `scheduler_pub`。`token` 是下载能力令牌，只放在下载请求的 `Authorization: Bearer` 头；Rust 结构体 `Debug` 脱敏，不写日志、快照或本地状态。节点启动下载前校验帧新鲜度、签名、`target` 与自身一致、`version` 严格高于当前运行版本、`size` 不超过 256 MiB、`https://` URL（不含内嵌凭据）、`sha256:<64hex>` 摘要及未过期；失败或命中本地失败抑制则忽略。
- **`update.withdraw`（S→C，控制帧必须验签）**：`{version, artifact_id, reason, sig}`，签名域同控制格式。按版本与制品标识撤回，不依赖 `offer_id`；节点在 `downloading/staged/draining` 阶段删除暂存与 `.part` 并回报 `idle/withdrawn`；`restarting` 是提交点，此后不再响应撤回。
- **`update.status`（C→S，不签名）**：`{offer_id, version, target, state, reason, bytes_downloaded}`，依赖已认证 WebSocket 会话与当前 `scheduler_node_updates.offer_id` 绑定。`state` 取 `downloading | staged | draining | restarting | failed | applied | idle`；`reason` 为稳定错误码（空串、`auth_expired`、`integrity_mismatch`、`install_dir_not_writable`、`apply_failed`、`version_mismatch`、`staging_failed`、`precheck_failed`、`withdrawn`、`version_deleted`、`superseded`、`download_retry`），不传自由文本或令牌。进度按时间节流，不写 outbox，不要求 ack。
- **选择与发布**：调度器对节点上报的 `version`/`target` 按语义版本选严格更高的最高版本，只使用 ready 且仍被版本库引用的包；每次新会话重新签发 `offer_id`，令牌 TTL 15 分钟。调度器在每个已信任且声明 `update` 的会话每次收到入站帧时核对目标（含每秒 `capacity.update`），发布后最迟约一秒下发新 offer；删除版本且节点尚未 `restarting` 时下发 `update.withdraw(version_deleted)`。`token` 过期/401 回报 `auth_expired`，调度器针对同一版本重签令牌。永久失败（摘要/大小不符、安装目录不可写、版本预检不符等）删除暂存并上报，调度器标记失败；启动失败回滚后由 `failed.json` 上报 `apply_failed` 或旧版本重新 `hello` 判定，进入 `suppressed`，不再自动报价直到出现更高版本（不同 artifact 的同版本重发视为新目标）。
- **节点状态机**：`<runtime>/update/` 与后端目录分离，含 `state.json`、`staging/`（`.part` 与校验后包）、`plan.json`、`helper/`、`helper.log`、`started.json`、`failed.json`。合法流程 `idle → downloading → staged → draining → restarting → 进程退出`；启动清理过期 `.part`，当前版本等于目标版本时标记 applied。下载复用 HTTPS 校验、Range 续传与流式 SHA-256；临时失败退避重试；暂存后把新包复制到原 exe 目录临时文件、赋予执行权限并运行 `--version` 预检（输出必须含目标版本，临时文件始终删除）。预检通过才进入排空：`task.assign` 回 `no_capacity`、`capacity.update` 空 `slots`、停止扩容并上报 `draining`，等待本地 `accepted/running/finishing` 任务全部结束（不设强制超时、不取消任务；长任务期间可无限期推迟，离线时只暂存且重连收到有效新 offer 后才继续交接）。空闲后上报 `restarting`、关闭 WebSocket、释放 `NodeLock` 并以退出码 `75` 返回更新结果；outbox 由新进程重发，不等待清空。
- **交接辅助程序**：CLI 把当前 exe 复制到 `update/helper/`，写只含计划 ID、父 PID、规范化原 exe 路径、暂存包路径、版本/摘要、原始参数、工作目录与超时的 `plan.json`（不含 apikey/环境变量/其他秘密，环境由辅助进程继承），启动隐藏内部命令 `__apply-update <plan>` 后原进程退出。辅助程序等待原进程退出并释放运行锁，备份原 exe、同目录临时复制并原子替换，使用原参数/工作目录/继承环境启动新进程；新进程取得运行锁并成功加载配置/连接信息后写 `started.json`（计划 ID、版本、PID）。超时内看到匹配标记且新进程存活即成功并清理备份与暂存；提前退出、标记不符或超时则终止新进程、恢复备份、重起旧 exe 并写 `failed.json`。辅助程序自身在替换瞬间被终止属系统故障，不承诺自动恢复，仅保留备份与日志。
- **可观测性**：`status.json` 的 `StatusSnapshot` 必填 `update` 摘要（`available_version/state/bytes_downloaded/size_bytes/reason`）；`fh-console status` 展示，`fh-console --version` 输出 `fh-console <CARGO_PKG_VERSION>`。

## 4. 错误码与拒绝语义

### 4.1 `RejectCode` 定义（`crates/protocol/src/error.rs`）

当前枚举共 24 个稳定字符串，**没有** `revision_downgrade` 枚举值（降级 reason 由 backend 层直接返回字符串 `"revision_downgrade"`）：

```text
bad_json missing_field bad_timestamp stale_timestamp replayed_nonce duplicate_task
bad_signature unsupported_version unsupported_type unsupported_kind unauthorized
bad_assign_signature task_id_mismatch backend_not_active backend_in_use
revision_mismatch revision_retired no_capacity lease_expired request_id_fenced
trust_mismatch credential_leak plan_expired bad_remove_confirm
```

### 4.2 各线上字段实际使用的 reason / state

| 线上位置 | 实际会出现的值（当前实现） |
|---|---|
| `task.reject.reason` | `bad_assign_signature`、`unauthorized`、`no_capacity`、`lease_expired`、`revision_mismatch`、`revision_retired`、`backend_not_active`、`duplicate_task`、`request_id_fenced`、`task_id_mismatch`、`invalid_task_models`（最后一个是字符串，不在 RejectCode 枚举中） |
| `backend.reject.reason` | 自由错误字符串：manifest 验签错误（如 `bad_signature: ...`）、`unsupported_kind: ...`、`bad_json: ...`、`revision was removed and cannot be recreated`、inline 错误、下载完整性错误文本、activate 失败错误（如 `revision_retired`、`revision_downgrade`、`revision is not staged`、`revision directory already exists`）等 |
| `backend.commit_ack` | `state:"staged"` 无 reason；`state:"rejected"` 带自由错误字符串（如 `artifact <role>:<name> is missing`、`artifact ... failed integrity check`、`unknown revision` 等） |
| `backend.activate_ack` | `state:"active"` 时 `health` 为版本字符串；`state:"rejected"` 时 `health` 为探测/错误字符串 |
| `backend.remove_ack` | 成功：`state:"scheduled"` / `"cancelled"` / `"done"`（done 带 `bytes_freed`、`remaining_revisions`）；失败：`state:"rejected", reason:"plan_expired"` / `"bad_remove_confirm"` / `"plan_expired: ..."`（cancel 的错误字符串来自 RemoveStore） |
| `task.finished` / 记录 detail | 凭据泄漏不打理由帧，而是在 `TaskRecord.detail` 写 `"credential_leak: uploads disabled"` 并把 `artifacts` 置空；本地凭据失败写 detail `"credential unavailable or expired"`；重启恢复写 `"node restarted before terminal report was recorded"` |
| `trust_mismatch` / `unsupported_*` 等 | 帧解析/握手/信任校验错误主要出现在标准错误日志、`status.json.connection.detail` 或进程错误输出中；当前没有通用 frame 级 NAK 发送路径 |
| `backend_in_use` | 仅作为内部/日志字符串出现（remove 到期检查 `blocked by backend_in_use`、backend/pool 删除 busy 槽错误）；当前不发同名 ack 帧 |
| `scale.ack` | `status:"applied"` 时省略 `reason`；`status:"rejected"` 时 `reason` 为 `invalid_scale_command`、`revision_mismatch`、`scale_limit_exceeded` 或槽位落盘错误字符串 |

## 5. 失败模式与边界行为（当前实现）

| 情况 | 当前行为 |
|---|---|
| 连接 apikey 无效 / Bearer 被拒 | 握手失败；错误文本含 `unauthorized`/`401`/`403` → 快照 `attention` 并终止 `run` |
| 握手公钥与已固定值不符 | `trust_mismatch`，快照 `attention` 并终止 `run`；不自动换钥、无轮换流程 |
| `hello_ack` 非首帧/超时/字段非法/公钥非法 | 握手失败并关闭连接（无业务帧） |
| 清单验签失败/结构非法 | `backend.offer` 回 `backend.reject`；不创建 staging、不写制品 |
| inline 条目不符 | 清理 staging、记录 rejected、回 `backend.reject` |
| 下载字节/摘要不符、Content-Range 与清单 size 不符、超长 | 删除 `.part`，`discard_staging`，回 `backend.reject`，active 不变 |
| 下载中断/暂时错误/鉴权失败 | 只记日志，无响应帧，tracker 清空；`.part` 保留（暂时错误）；需调度器重新发 `download.grant` 才能从现有偏移续传（不发送 `download.renew`） |
| 无效 `download.grant`（未知 revision、backend/revision/digest/size 不匹配清单、transport 非 https） | `start_downloads` 返回错误，终止当前 `run`（无拒绝帧） |
| `backend.commit` 完整性/签名失败 | `backend.commit_ack {state:"rejected", reason}`；若错误文本含 integrity/signature 还会清理 staging 并标 rejected；其它错误保留 staging |
| 激活健康探测失败 | `backend.activate_ack {revision, health:<error>, state:"rejected"}`；不切 active、无回滚 |
| 激活时降级/退役/已安装目录冲突/非 staged | 失败（`revision_downgrade` / `revision_retired` / 目录已存在 / `revision is not staged`），回 rejected ack；在 `backend.activate` 阶段失败时额外 `backend.reject`；当前 active 保持 |
| 控制帧（activate/retire/remove.commit/remove.cancel/task.cancel）签名失败 | 返回运行时错误 `protocol: unauthorized`，`run` 终止（不回拒绝帧） |
| `backend.retire` 未知 revision | 返回错误终止 `run` |
| `backend.remove` 计划到期执行时仍 active 或有 busy/draining 槽 | 每个 tick 记录 `blocked by backend_in_use`，不发帧，保持 `scheduled` 重试；cancel 在到期后回 rejected(`plan_expired: ...`) |
| 移除执行中（已标 executing）删除文件失败 | 只记日志，plan 停在 `executing`，无 ack，不重试 |
| 租约缺失/过期 | 新 `task.assign` 回 `lease_expired`；运行中任务继续；其它消息不受租约门控；收到有效租约后恢复 |
| 任务 revision 无匹配槽/无空闲槽 | `no_capacity`；未知/tombstoned revision 或缺少关键制品角色为 `revision_mismatch`；retired revision 为 `revision_retired`；记录非 active/installed 为 `backend_not_active` |
| 同一 `request_id` 重投 | 若已有同 `task_id` 且 accepted/running 回 `task.accepted`（不重跑）；不同 task_id 回 `duplicate_task`；已完成/取消/中断或命中去重围栏回 `request_id_fenced` |
| `envelope.id != task_id` 或 envelope 非 JSON | `task_id_mismatch` |
| `models` 非法（>20、provider 不在白名单、api_base 前缀/空白、env 命名、model 空/过长） | `invalid_task_models`，发生在占槽和写记录前 |
| 无可用模型凭据 | 已回 `task.accepted` 后同批次 `task.finished(exit=-1, terminal_line=null, meta=null)` + capacity，槽释放，记录 finished detail；`models` 非空但全部 skipped 时不输出 model_attempts |
| 单候选/多候选启动失败、非零退出 | 单候选完成即失败结果；多候选继续下一候选，最终采用最后一次尝试；`meta.model_attempts` 记录各尝试 |
| 总 deadline 到期 | 驱动杀进程树，exit=-1、terminal_line=null、摘要 timed_out；`deadline_ms` 是整任务总时限 |
| `task.cancel` | 终止当前尝试/阻止后续候选；取消分支回 `task.cancelled` + capacity；不写 outbox；不做凭据扫描/脱敏 |
| `scale.command` 验签失败 | 返回运行时错误 `protocol: unauthorized`，终止 `run`（不回 ack） |
| `scale.command` 校验失败（command_id/非 active revision/越界） | 回 `scale.ack rejected`，reason 分别为 `invalid_scale_command` / `revision_mismatch` / `scale_limit_exceeded`；槽位与策略不变 |
| `scale.command` 应用时槽位落盘失败 | 回 `scale.ack rejected`（错误字符串）；内存槽位与 next_id 回滚，策略不变 |
| 收到 `load.update` / `scale.ack`（console 入站） | 不属于 console 入站消息，dispatch 落到忽略分支、无应答 |
| 本地负载采样不可用（首次无基线/平台不支持/读取失败） | 不发送 `load.update`，`status.load` 为 null；本地自动扩容保持旧行为（无守卫） |
| 本地内存 >=80%（或冻结后未降回 <50%）或 CPU >75% | 跳过本次本地自动扩容并记录日志；不缩容、不杀任务 |
| 断线期间任务完成 | 运行中任务继续；终态写入 outbox，重连后按原 mid/ts/body + resent:true 重发直到收到 task.ack/task.reject；取消帧不重发（可能丢失） |
| 进程崩溃/重启后恢复 | 未终态任务标 interrupted 并合成 `task.finished(exit=-1,...)` 写入 outbox，重连后重发（按启动流程附加 resent:true） |
| `upload.grant` 在 `task.finished` 已 ack 后到达 | 静默忽略（outbox 已无 unacked 帧） |
| 上传摘要不符/网络失败/非 2xx | 回 `artifact.uploaded {status:"failed"}`；不重试；无 outbox |
| 凭据泄漏命中 | `task.finished.artifacts=[]`，detail 记录 `credential_leak: uploads disabled`，文本字段替换为 `<redacted>`；仍上报终态 |
| 收到重复 `mid`（同 body） | 重放首次缓存的第一条应答（若有）并 `resent:true`，不重复执行 |
| 收到重复 `mid`（不同 body） | 返回错误 `mid reused with a different body`，终止 `run` |
| 帧解析错误/未知类型/超长/二进制帧 | 断开连接并进入退避重连（握手期直接失败） |
| 帧时间戳过期/负数 | 记录并丢弃该帧，连接保持 |

## 6. 当前实现边界与未实现项（与旧草案差异）

以下内容在旧版协议草案或 `FrameKind` 中存在，但**当前代码没有实现或仅有限实现**，调度器与运维文档不得将其边界外能力当作已实现依赖：

1. **分块兜底下载**：`backend.chunk` / `backend.chunk_ack` 仅注册类型；inbound 落到 `_` 直接忽略，console 从不发送。`hello.caps` fixed 包含 `"chunked"` 但实际只支持 `inline` 与 `https` 下载；清单 schema 接受 `transport:"chunked"` 但 `download.grant` 只接受 `transport=="https"`。`MAX_INLINE_ARTIFACT_BYTES=64KiB` 常量未使用，无独立 inline 大小上限（仅受帧 1 MiB 限制）。
2. **`download.renew` / `download.renew_ack`**：`FrameKind` 与消息结构存在，但 console 既不发送也不处理（收到后 `_` 忽略）。调度器应通过重新下发 `download.grant` 触发续传；`backend.status` 不携带下载 offset（`downloads` 恒为空），`.part` 大小是唯一续传位点。
3. **进度流边界**：`task.progress` 已实现为节点级 2 s 批量快照（§3.5.1）；它仍是 best-effort（无 ack、不进 outbox、无字段级 delta），调度器不向终端推送，终端由 worldTodo 轮询进度 API。`task.accepted` / `task.started` / `task.finished` / `task.cancelled` 仍不带 `state_seq`。
4. **通用错误帧**：没有 `protocol.error`/通用 NAK；帧解析错误走连接断开；控制帧验签失败、已识别消息 body 解析失败、`download.grant` 校验失败、未知 revision 的 `backend.retire`、重复 `mid`+不同 body 等会使当前 `run` 以错误终止（而非返回拒绝帧）；生产调度器必须保证消息格式/签名合法。
5. **自动回滚与健康复检**：没有「连续两次健康失败自动回滚」；`mark_health_failed` 未被调用；激活失败只回 rejected ack + backend.reject，active 不变。`allow_rollback` 固定 false，任何低于 high_water 且非当前 active 的 revision 都会被 `revision_downgrade` 拒绝；无保留 7 天/自动清理旧 revision 逻辑。
6. **强制退役的强制停止**：`backend.retire` 的 `reason/security` 被忽略，只置记录 `retired`；不停止在跑任务、不移除槽位、不做不同 `security` 分支。运行中任务允许自然结束；新任务由 `revision_retired` 拒绝。
7. **移除细节**：`backend.remove` 到期执行不会主动取消在途 HTTPS 下载；被 active/busy 阻塞时只记日志无 ack；执行失败会停在 `executing`；`execute_at` 只检查下界（≥ now+23h55m）无上界；已 `scheduled` 后重复 commit 不会更新 `execute_at`；cancel 对未知 plan 不回帧。`BackendRemoveAck` 的 Rust 结构体没有 `reason` 字段，但 runtime 用 `json!` 直接发送带 `reason` 的 rejected body（结构体未用于反序列化该出站消息）。
8. **持久可靠性范围**：仅 `task.finished` 进 outbox；`task.cancelled`、`artifact.uploaded`、控制响应均不持久化、不重发。取消分支不扫描/脱敏 `partial_artifacts`。退避等待期间上传 worker 事件产生的 `artifact.uploaded` 帧会被忽略丢弃。
9. **上传约束**：`upload.grant` 只在 `task.finished` 未确认时有效；上传不校验 `expires_at`，上传 URL 不校验内嵌 username/password，不重试、不聚合；`artifact.uploaded` 不带 `request_id`。上传票据的短 TTL、绑定字段等旧草案规则当前没有在 console 侧校验，只依赖调度器签发与 HTTPS 传输。
10. **租约与清单有效期**：租约门控仅作用于新 `task.assign`；不阻塞激活、下载或运行中任务。`manifest.expires_at` 只存储/展示不强制过期；没有 `degraded`/`offline` 降级运行模式（无配置/无信任/连不上时分别是直接退出或退避重连）。
11. **握手重绑定**：`hello` 为 `{v,node_id,caps,client_nonce,version,target}`，没有 `session_id` 字段；`client_nonce` 不参与 `hello_ack` 回显/绑定；`hello_ack.server_ts`、`model`、`backend_policy` 在运行时不使用；`model.profile` 完全忽略。`trust.pin` 不进 outbox，发送失败只触发连接重建。
12. **密钥轮换**：无公钥合法轮换流程；固定公钥变化即 `trust_mismatch` 终止连接；`config set` 只有更换 scheduler URL 会清除 pin（同 URL 无法覆盖不同公钥）。
13. **签名/规范化边界**：canonical JSON 拒绝浮点数；含浮点 `model.params` 或候选字段会导致验签失败；`task.assign` 外层签名使用 body.ts 而新鲜度用帧 ts（两者不必相等）；`ack` 字段出站恒为 null，当前实现不使用 `ack` 关联应答。
14. **执行器形态**：只有逻辑槽与一次性 `rungvx run`；没有常驻沙箱、`SandboxState`、`state.json.bound_revision`、`sandbox.create/delete/start/stop` 消息，也不做沙箱健康探针/热升级。
15. **凭据泄漏时的摘要**：`leaked=true` 时 `artifacts` 上报为空，但 `session_digest` 仍按清理前采集到的列表计算（调度器不要假设空 artifacts 对应空集合摘要）。
16. **协议类型/名称差异**：文档旧称 `revision_high_water`，实际 `active.json` 字段名为 `high_water`；旧称每 revision `state.json`，实际无该文件；旧称取消计划只有 `scheduled|done`，实际有 `cancelled` 且 ack 也带 rejected。
17. **负载与扩容边界**：负载只包含宿主机整体 CPU 忙比例与物理内存使用量/使用率，不采集单进程/容器指标，也没有历史负载时序表或图表；仅 Windows/Linux 采样，其它平台静默不上报。`scale.command` 只允许针对当前 active revision，已 installed 但非 active 的旧 revision 返回 `revision_mismatch`；`target_slots`/`max_slots` 只存在于内存，不写入 `executors.json`/`status.json`，重启或激活新 revision 后恢复 1/6 并依赖调度器 reconcile。`draining` 槽等待任务自然结束，不会强杀任务。`load.update` 不重发/不持久化（丢一帧 5 s 后再报）；扩容阈值（内存 80%/50%、CPU 75%、自动上限 6、硬上限 64）是代码常量，未提供环境变量/管理界面配置；调度器不自动缩容；管理员手动扩容在 frozen/holding/unknown 状态被拒绝（仅接受保持或降低 target/max）。

## 7. 代码映射与验证入口

| 模块 | 当前协议职责 |
|---|---|
| `crates/protocol/src/frame.rs` | 帧结构/类型枚举/1 MiB 限制/单行校验/mid 生成/新鲜度校验 |
| `crates/protocol/src/messages.rs` | 所有消息 body 结构（严格 `deny_unknown_fields`）与敏感字段 Debug 脱敏 |
| `crates/protocol/src/manifest.rs` | 清单结构/validate/摘要与相对路径校验 |
| `crates/protocol/src/sign.rs` | Ed25519 签名/验签、清单/控制帧/外层任务签名域、confirm 令牌、指纹 |
| `crates/protocol/src/canonical.rs` | 规范化 JSON（排序键、无空白、仅整数） |
| `crates/protocol/src/error.rs` | 24 个稳定 `RejectCode` 字符串 |
| `crates/node/src/runtime.rs` | Supervisor 主循环、握手后启动帧、帧分发、任务状态机、模型候选尝试、取消、上传、本地扩缩与负载守卫、`load.update` 每 5 s 上报、`scale.command` 验签/应用/回执、outbox/去重 |
| `crates/node/src/wss.rs` | WSS 连接、Bearer 头、hello/hello_ack 握手（version/target/update 能力）、ping/pong |
| `crates/node/src/update.rs` | 更新状态存储、offer 校验、HTTPS 断点下载/摘要预检、可执行文件预检、交接辅助程序与 rollback |
| `crates/node/src/trust.rs` / `bootstrap.rs` | 配置/指纹固定/`trust` 探测流程 |
| `crates/node/src/backend.rs` | offer/commit/activate/retire/remove/effective/high_water/tombstone |
| `crates/node/src/pool.rs` | 逻辑槽、容量统计、保底/排空、本地扩缩、`set_target_slots`（增删 ready / busy 转 draining）与 `shrink_idle` 保底 |
| `crates/node/src/load.rs` | 宿主机整体 CPU/内存采样（Windows Kernel32 FFI、Linux `/proc`，其它平台返回 None）与纯函数换算 |
| `crates/node/src/tasks.rs` | TaskRecord 持久化、制品白名单采集、session_digest、凭据扫描 |
| `crates/node/src/driver.rs` | `rungvx run` 参数、`env_clear` 白名单、stdin 信封、超时/取消杀进程树、终态捕获 |
| `crates/node/src/transfer.rs` | HTTPS 下载、Range 续传、Content-Range/摘要/大小校验 |
| `crates/node/src/outbox.rs` | 持久 outbox、request_id 围栏、按 session 的入站 mid 去重 |
| `crates/node/src/remove.rs` | 移除计划 TTL/宽限/状态持久化 |
| `crates/node/src/credentials.rs` | 内存模型凭据、过期清理、文本脱敏 |
| `crates/node/src/storage.rs` / `snapshot.rs` | 运行目录/原子写/独占锁/status.json 快照（含可选 `load` 字段） |
| `crates/cli` | `fh-console` 命令解析、帮助与退出码 |

**离线测试入口**：`cargo test --workspace`（默认不访问公网、不需要 rungvx）。当前单测覆盖包括：帧解析/新鲜度、manifest 签名与路径校验、canonical JSON、control 签名（含 `scale.command` 签名域与固定签名向量）、task.assign（含 models 跨语言向量）、offer/commit/activate/摘要篡改、remove confirm/cancel、入站去重与 session 隔离、任务校验顺序/无凭据本地失败/模型降级与取消、扩缩策略与 `scale.command` 应用/拒绝/draining、负载采样与 80/50/75 本地守卫、outbox 重发、transfer URL/Range 校验等。真实回环 E2E 为 ignored 用例（`loopback_wss`），需要真实 `rungvx`、镜像、workload 与模型 key，验证真实 TLS WSS、模型调用、制品采集/上传、断线重发。

## 8. 开放项（尚未在代码中定义）

- `download.renew`、`backend.chunk`、`model.profile` 等已注册但未实现的消息，其线上字段/确认语义是否保留或移除。
- 协议层通用错误帧/NAK、畸形消息的稳定拒绝路径（当前部分错误会终止节点）。
- 公钥合法轮换/运维再固定流程；连接 apikey 批量吊销/轮换。
- 后端移除执行中的失败重试与最终状态收敛、对在途下载的显式中止。
- 取消路径的凭据扫描/脱敏与 `task.cancelled` 的可靠重发。
- `upload.grant` 与 `task.ack` 的时序约束是否需要协议化（当前要求先发送上传票据再确认 `task.finished`）。
- 多 revision/多 backend 的 high-water、回滚、自动清理策略；以及是否引入 `state_seq`、进度字段级 delta/跨节点聚合等后续扩展（当前为节点级 2 s 自包含快照批量）。
- 负载阈值（80/50/75）与自动扩容上限是否改为可配置；历史负载时序/图表；紧急缩容/强制终止任务策略（当前不杀运行中任务，仅管理员手动降低 target 并等待 busy 槽自然结束）。
