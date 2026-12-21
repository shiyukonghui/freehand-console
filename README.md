# freehand-console

`freehand-console` 是 FreeHand 后端下发协议（FHBP v1）和任务通信协议（FHTP v1）的通讯器（Communicator）实现。它是一个纯命令行程序：由运维配置调度器地址和连接 apikey，通过 `wss://` 连接调度器，在本机管理后端制品、revision 和执行槽，驱动真实的 `rungvx` 执行任务，并将结果和制品可靠上报。

当前版本不包含图形界面，也没有本地管理 HTTP 服务或本地控制 IPC。任务下发、取消、后端切换、退役和移除都由调度器消息驱动；CLI 只负责节点运行、停机配置、首次信任确认和只读状态查询。

## 目录结构

| 路径 | 说明 |
|---|---|
| `crates/protocol` | FHBP/FHTP v1 帧、消息、清单、规范化 JSON、签名和秘密类型；纯数据与密码学，无 IO |
| `crates/node` | 受管节点运行时：持久存储、WSS 连接、信任固定、后端与下载、执行槽、任务执行、outbox、移除计划和状态快照 |
| `crates/cli` | `fh-console` 可执行文件、参数解析和终端输出 |
| `crates/task` | 既有 FHSP v1 内层信封解析、签发、账本与四路核对工具；不改变 MoonBit 侧 `Gate.accept` 契约 |
| `crates/gateway`、`crates/core` | 旧 OpenShell/gvx 本地开发代码和共享类型；受管运行时逻辑不调用旧的手工沙箱/任务路径 |
| `crates/app` | 旧 egui 源码，已从 workspace 构建中移除 |

## 构建与运行

要求 Rust 1.95 及以上。

~~~powershell
# 构建 CLI
cargo build -p fh-cli

# 查看帮助
cargo run -p fh-cli -- help
# 或直接运行构建产物
.\target\debug\fh-console.exe help
~~~

在 Unix 系统上产物为 `target/debug/fh-console`。下文统一用 `fh-console` 表示该可执行文件。

## 一键初始化（推荐）

对于已由服务端管理员签发通讯器凭据的部署，可以用 `fh-console init` 一步完成清旧配置、自动发现 CA 证书、握手固定公钥，并在运行目录生成 `console.config.json`：

1. 把服务端提供的私有 CA 证书（如 `worldtodo-ca.pem`）放到运行目录（`FH_RUNTIME_DIR` 或默认运行目录）；也可放在可执行文件所在目录或当前目录，`init` 会自动发现并复制到运行目录。
2. 执行初始化命令，按提示输入连接 apikey（输入不回显；也支持管道输入）：

~~~powershell
fh-console init --scheduler wss://scheduler.example/ws
~~~

3. 握手成功后，运行目录自动生成 `console.config.json`（引用 `trust/conn_apikey` 与运行目录内的 CA 证书，不包含 apikey 明文），同时固定调度器和任务公钥。以后直接启动即可：

~~~powershell
fh-console run
~~~

无参数 `run` 检测到运行目录存在 `console.config.json` 时，会自动按配置模式完成引导并运行节点。若需校验已知指纹，可在 `init` 时同时提供 `--scheduler-fp` 与 `--task-fp`（详见下文“init”）。

`init` 会清除旧配置信息：`trust/connection.json`、`trust/conn_apikey`、`trust/node.json` 和运行目录下的 `console.config.json`；证书文件、`backend/`、`ledger/`、`sessions/`、`status.json` 等运行态与任务数据保留。

## 快速开始

首次连接调度器按以下顺序操作。

1. 安排一个终端运行节点，另开一个普通终端执行配置和查询命令。

2. 配置调度器地址和连接 apikey（此时节点必须未运行）：

~~~powershell
fh-console config set --scheduler wss://scheduler.example/ws
~~~

命令会提示输入连接 apikey，交互终端下输入内容不回显。apikey 只能从标准输入读取，不能通过命令行参数或环境变量传入。

3. 执行一次性信任确认（同样要求节点未运行，并且必须在交互终端中执行）：

~~~powershell
fh-console trust
~~~

程序通过 TLS/WSS 完成一次只读握手，显示调度器公钥和任务公钥的指纹。请将两个指纹与调度器部署信息核对；只有依次输入正确的两个指纹后，才会将公钥和指纹保存到本地。之后每次连接都会比对已固定公钥，指纹变化时拒绝连接。

4. 前台启动节点：

~~~powershell
fh-console run
~~~

`run` 不会弹出任何确认问题，也不会自动信任新公钥。配置缺失或尚未固定公钥时会直接退出。节点运行后日志写到标准错误，状态持续写入运行目录。

5. 在另一个终端查看状态：

~~~powershell
fh-console status
fh-console backends
fh-console executors
fh-console tasks
fh-console plans
~~~

6. 需要停止节点时，在运行 `run` 的终端按第一次 `Ctrl+C`：节点停止接收新任务并断开调度器，但等待正在执行的任务结束并把终态写入 outbox；再按一次 `Ctrl+C` 强制退出。

## 配置文件启动（run --config）

对于已经由服务端管理员签发节点凭据的部署，可以用一份 JSON 配置完成引导并前台运行节点，不需要先手动执行 `config set` 和 `trust`：

~~~powershell
fh-console run --config console.config.json
~~~

配置模板为 `console.config.example.json`（入库）；本地 `console.config.json`、`*.credential.json` 已加入 `.gitignore`，不应提交。配置中的所有相对路径以配置文件所在目录为基准。配置文件、`apikey_file` 与根证书文件应限制为本机用户可读。

### 字段说明

| 字段 | 必填 | 说明 |
|---|---|---|
| `runtime_dir` | 是 | 本机运行目录，绝对路径或相对配置文件目录；目录布局与 `FH_RUNTIME_DIR` 相同。配置模式不使用 `FH_RUNTIME_DIR`，查询命令仍通过该环境变量指向同一目录 |
| `scheduler_url` | 是 | 调度器 WSS 地址；必须为 `wss://`，不能包含用户名密码、查询串或片段，保存前会规范化 |
| `apikey` / `apikey_file` | 二选一 | 连接 apikey 明文或纯文本文件路径（路径相对配置文件目录，只读取一个 key）。两者都非空视为冲突；空字符串视为未提供；都未提供报错。apikey 内容不在日志/错误中输出 |
| `node_id` | 否 | 服务端签发的节点标识（1–64 位字母、数字、点、下划线、短横线）。提供时写入/核对 `<runtime_dir>/trust/node.json`；若运行目录已绑定不同 `node_id` 则报错拒绝，避免凭据与节点错配。未提供时沿用已有值或随机生成 `n_<hex>` |
| `tls_root_ca_file` | 否 | 私有 CA 根证书文件（PEM 首个 CERTIFICATE 块或原始 DER）。仅作为额外信任锚加入正常根证书池，证书链和主机名校验始终开启；未提供时使用系统根证书 |
| `expected` | 条件必填 | `{"scheduler_fp":"16位小写hex","task_fp":"16位小写hex"}`。运行目录尚未固定公钥（首次运行或更换了 `scheduler_url`）时必须提供；提供后握手本地计算结果必须与两枚指纹完全一致才会写入固定值；已有固定公钥时若提供也必须一致 |

### 配置模式行为

1. 读取并严格解析配置（未知字段会被拒绝），校验 URL、node_id、指纹格式与字段组合，并读取 apikey 与根证书（校验为单个 ASN.1 SEQUENCE）。
2. 创建运行目录布局并取得独占锁，全程持有到节点退出，避免引导与运行之间的锁竞态或自锁。
3. 核对/写入 `trust/node.json`；调用与 `config set` 相同的逻辑保存 `scheduler_url` 与 `conn_apikey`（同地址保留已有固定公钥，地址变化则清除旧固定值）。
4. 用保存后的连接信息做一次 `hello`/`hello_ack` 握手：若已有固定公钥则校验握手公钥一致；若配置了 `expected` 则比较本地计算的指纹。校验通过后原子写入固定公钥（若尚未固定）。
5. 直接进入节点前台运行；断线重连、outbox、排空、`Ctrl+C` 语义与手动流程完全一致。

幂等性：节点停止后用同一配置再次运行会复用运行目录中的 `conn_apikey`、`node.json` 与已固定公钥，不会重建节点。更换 `apikey` 但保持地址不变时保留固定公钥；更换 `scheduler_url` 后需要重新提供 `expected` 或先做一次显式信任确认。

退出码：参数错误返回 `2`；配置无效/缺失、根证书读取失败、缺 `expected`、握手/认证失败或指纹不一致返回 `3` 且不会覆盖已有固定公钥；运行目录锁冲突、认证后的运行时异常返回 `4`；正常排空返回 `0`。

### 单机测试与跨机部署

单机测试时，服务端与通讯器各自运行自己的配置与命令：服务端由 worldTodo 仓库的 `deploy/start-server.mjs start --config deploy/worldtodo.config.json` 托管启动并签发节点（`provision-node --out <credential.json>` 或组织页/API）；通讯器本机配置例如：

~~~json
{
  "runtime_dir": "D:/ZenTao/worldTodo/tmp/worldtodo-run/console-runtime",
  "scheduler_url": "wss://127.0.0.1:18443/scheduler/ws",
  "node_id": "n_cfg_example",
  "apikey_file": "D:/secure/conn_apikey.txt",
  "apikey": "",
  "tls_root_ca_file": "D:/ZenTao/worldTodo/tmp/worldtodo-run/certs/ca.der",
  "expected": { "scheduler_fp": "0123456789abcdef", "task_fp": "fedcba9876543210" }
}
~~~

`apikey_file` 是只含 apikey 的纯文本文件（从凭据 JSON 提取），不是凭据 JSON 本身。签发后另开终端查询状态需要设置 `FH_RUNTIME_DIR` 为配置里的 `runtime_dir`：

~~~powershell
$env:FH_RUNTIME_DIR = 'D:/ZenTao/worldTodo/tmp/worldtodo-run/console-runtime'
fh-console status --json
~~~

跨机部署时，通讯器机器只需复制 `fh-console` 可执行文件、自己的 `console.config.json`、apikey 文件与（使用私有 CA 时）CA 文件；配置里只填写本机相对/绝对路径与远端 `scheduler_url`，不包含 worldTodo 仓库路径、数据库凭据或管理员密码，也不需要安装 Node.js。服务端管理员提供：

- 节点凭据（`provision-node` 输出的 `node_id`、`conn_id`、一次性明文 `apikey`、`scheduler_url` 与 `expected` 指纹；`conn_id` 无需写入通讯器配置）；
- CA 根证书副本（若使用私有 CA/本地代理；将 `tls_root_der_file` 指向的 `ca.der` 或 `ca.pem` 复制到通讯器机器并在配置中引用）；
- 通讯器可达的 WSS 地址与制品地址；后端 manifest 中的制品 URL 也必须对通讯器机器可达，跨机前由管理员用可达地址重新发布/更新后端。

## 命令行约定

### 基本格式

~~~text
fh-console <命令> [参数...]
~~~

不带参数运行、使用未知命令或参数错误时，程序把使用说明写到标准错误并返回退出码 `2`。使用 `help`、`--help` 或 `-h` 时把帮助写到标准输出并返回 `0`。

### 标准输出与标准错误

- 标准输出：命令结果、查询文本或 `--json` 数据。
- 标准错误：运行日志、错误信息，以及缺少命令时打印的帮助用法。
- 所有命令都不会打印连接 apikey、模型 apikey 值、下载/上传票据或签名原文。

### 退出码

| 退出码 | 含义 |
|---|---|
| `0` | 成功 |
| `2` | 用法错误，或在不支持的场景下使用了需要交互终端的命令 |
| `3` | 配置、信任或状态尚未就绪：未配置调度器、未固定公钥、指纹不一致或信任不匹配、节点未运行、状态快照过期等 |
| `4` | 运行时错误：连接认证失败、运行目录被占用、无法构建异步运行时、节点异常停止等 |

### 节点运行状态对命令的影响

| 命令 | 节点未运行 | 节点运行中 |
|---|---|---|
| `init` | 可用（清旧配置、生成 `console.config.json`） | 拒绝（运行目录独占锁被占用） |
| `config set` | 可用 | 拒绝（运行目录独占锁被占用） |
| `config show` | 可用 | 可用（只读） |
| `trust` | 可用；交互模式需终端，传入 `--scheduler-fp`/`--task-fp` 可非交互 | 拒绝（运行目录独占锁被占用） |
| `run` / `run --config` | 启动节点（有 `console.config.json` 时无参数 `run` 自动进入配置模式） | 第二个实例会因锁失败 |
| `status`、`backends`、`executors`、`tasks`、`plans` | 通常返回快照缺失 | 可用（只读快照） |

不存在“提交任务”“取消任务”“创建沙箱”“删除后端”等直接操作命令。这些状态转移只接受来自调度器的已验签消息。

## 命令详解

### help

~~~powershell
fh-console help
fh-console --help
fh-console -h
fh-console help <命令>
fh-console <命令> --help
~~~

不带主题时打印全部命令总览；指定主题时打印对应命令的详细使用指南，包括用法、参数、行为、示例和退出码。支持的主题有：

~~~text
config、config set、config show、init、trust、run、status、backends、executors、tasks、plans、help
~~~

常用查询方式：

~~~powershell
fh-console help config set
fh-console help config show
fh-console help init
fh-console help trust
fh-console help run
fh-console help status
fh-console config set --help
fh-console trust -h
fh-console status --help
~~~

帮助命令不读取运行目录、不获取运行锁、不要求节点已配置，输出到标准输出并返回 `0`。未知或多余的帮助主题返回退出码 `2`。

### init

~~~text
fh-console init [--scheduler <wss-url>] [--tls-root-der <path>] [--node-id <id>]
                [--scheduler-fp <16hex> --task-fp <16hex>]
~~~

一步初始化运行目录并生成 `console.config.json`。

- 必须取得运行目录独占锁，节点运行中会拒绝执行。
- 清除旧配置信息：`trust/connection.json`、`trust/conn_apikey`、`trust/node.json` 及运行目录下的 `console.config.json`；证书文件与 `backend/`、`ledger/`、`sessions/`、`status.json` 等运行态/任务数据保留。
- 自动读取证书：优先在运行目录与 `certs/` 下依次查找 `worldtodo-ca.pem/.der/.crt/.cer`、`ca.pem/.der/.crt/.cer`；若都没有，则使用这两个目录中唯一的 `.pem/.der/.crt/.cer` 有效证书；若仍没有，则依次检查可执行文件所在目录与当前目录中的上述标准文件名，找到后复制到运行目录。存在多个有效证书会报错，需要 `--tls-root-der` 明确指定。
- `--scheduler <wss-url>` 在交互终端可省略（按提示输入）；非交互/管道输入时必须提供。连接 apikey 仍只从标准输入读取，交互终端提示并关闭回显，管道运行时读取全部内容，不回显或打印 key。
- `--node-id <id>` 可选；缺省时生成新的随机 `n_<hex>` 写入 `trust/node.json`，并记录到配置。
- 使用解析出的 CA、URL 与 apikey 完成一次 `hello`/`hello_ack` 握手。若同时提供 `--scheduler-fp` 与 `--task-fp`，本地计算的两枚指纹必须完全一致；未提供时按首次连接观察到的公钥固定（TOFU），并把计算出的指纹写入生成配置的 `expected` 字段，后续运行时继续校验。
- 成功后原子写入运行目录下的 `console.config.json`，示例：

~~~json
{
  "runtime_dir": ".",
  "scheduler_url": "wss://scheduler.example/ws",
  "node_id": "n_0123456789abcdef01234567",
  "apikey_file": "trust/conn_apikey",
  "tls_root_ca_file": "worldtodo-ca.pem",
  "expected": {
    "scheduler_fp": "0123456789abcdef",
    "task_fp": "fedcba9876543210"
  }
}
~~~

  `apikey` 明文只保存在 `trust/conn_apikey`，不写入 `console.config.json`。未发现 CA 时省略 `tls_root_ca_file`。
- 握手/指纹校验/写入失败会清理本次新建的配置和凭据文件（旧配置已被清除），返回非零退出码。

示例：

~~~powershell
fh-console init --scheduler wss://scheduler.example/ws
Get-Content -Raw .\conn-apikey.txt | fh-console init --scheduler wss://scheduler.example/ws
fh-console init --scheduler wss://scheduler.example/ws --tls-root-der .\worldtodo-ca.pem
fh-console run
~~~

退出码：参数错误或非交互终端缺少 `--scheduler` 返回 `2`；URL/apikey/node_id/证书无效、握手失败或指纹不一致返回 `3`；运行目录锁冲突或文件写入失败返回 `4`。

### config set

~~~text
fh-console config set --scheduler <wss-url>
~~~

保存调度器地址并读取连接 apikey。

- 仅支持 `wss://` 地址；URL 不允许包含用户名密码、查询字符串或片段。
- 连接 apikey 只从标准输入读取，不接受 `--api-key` 等命令行参数，也不读取同名环境变量。
- 交互终端下提示 `Connection apikey (input hidden): ` 并关闭回显；通过管道输入时读取标准输入的全部内容。
- 运行前必须取得运行目录独占锁，因此节点运行时会被拒绝。
- 修改调度器地址会清除已固定的公钥（因为公钥属于原调度器身份）；只更换连接 apikey 且调度器地址不变时保留固定公钥。
- 不会回显 apikey 的内容、长度或片段。

交互方式：

~~~powershell
fh-console config set --scheduler wss://scheduler.example/ws
# 按提示输入连接 apikey 后回车
~~~

管道方式（key 只经过标准输入，不进入命令行历史）：

~~~powershell
# 示例：由外部密钥管理工具或安全输入直接提供标准输入
Get-Content -Raw .\conn-apikey.txt | fh-console config set --scheduler wss://scheduler.example/ws
~~~

成功输出示例：

~~~text
scheduler configured: wss://scheduler.example/ws
next: run fh-console trust
~~~

如果调度器地址未变化且已有固定公钥，则不会提示 `next: run fh-console trust`。

### config show

~~~text
fh-console config show [--json]
~~~

显示非敏感的连接配置。未配置调度器时返回退出码 `3`。

普通输出示例：

~~~text
scheduler: wss://scheduler.example/ws
apikey: configured
trust: pinned (scheduler 0123456789abcdef, task fedcba9876543210)
~~~

尚未固定公钥时：

~~~text
scheduler: wss://scheduler.example/ws
apikey: configured
trust: not pinned (run fh-console trust)
~~~

`--json` 输出示例：

~~~json
{
  "scheduler_url": "wss://scheduler.example/ws",
  "apikey_configured": true,
  "trusted": {
    "scheduler_fp": "0123456789abcdef",
    "task_fp": "fedcba9876543210",
    "pinned_at": 1765000000000
  }
}
~~~

未固定公钥时 `trusted` 为 `null`。该命令只报告“是否已配置 apikey”，不会输出 key 本身。

### trust

~~~text
fh-console trust
fh-console trust --scheduler-fp <16hex> --task-fp <16hex> [--tls-root-der <path>]
~~~

首次固定调度器公钥和任务公钥。支持交互确认与非交互校验两种模式：

- 不带指纹参数时为交互模式：必须在交互终端中运行，打印本地计算的两个指纹后逐个输入确认。
- 同时提供 `--scheduler-fp` 与 `--task-fp` 时为非交互模式：不要求终端，握手后把本地计算的指纹（归一化为小写）与参数比较；一致则固定，不一致返回退出码 `3` 且不写入固定值；已固定且匹配时成功返回，但传入的预期指纹仍会核对。
- 只提供其中一个指纹参数、参数格式非法（必须 16 位十六进制）或出现未知参数返回退出码 `2`。
- `--tls-root-der <path>` 可配合两种模式使用，读取 PEM（首个 CERTIFICATE 块）或 DER 根证书，仅增加信任锚，不关闭证书链或主机名校验。

执行前置条件：

- 已通过 `config set` 配置调度器 URL 和连接 apikey；
- 节点未运行（会取得运行目录独占锁）；
- 交互模式要求标准输入是交互终端，非交互调用会返回退出码 `2`；非交互模式需同时提供两个指纹参数。

流程：

1. 使用 TLS 建立 WSS 连接，并在 Upgrade 请求头中携带连接 apikey。
2. 完成 `hello` / `hello_ack` 握手，收到调度器公钥和任务公钥。
3. 在本地计算两个公钥的 SHA-256 前 16 个十六进制字符，打印指纹。
4. 与调度器部署信息核对后，输入调度器指纹和任务指纹进行确认。
5. 两个指纹都输入正确后，原子写入固定公钥和指纹。

说明：

- `trust` 是只做握手的预检，不发送业务帧，不修改后端目录，不启动任务。
- 指纹由本地根据收到的公钥计算，不从帧内读取现成指纹。
- 任一指纹输入错误都不会写入固定值。
- 已存在固定公钥且与调度器一致时，只显示“已经固定且匹配”并成功退出。
- 已固定公钥与调度器不一致时返回信任错误，不提供强制覆盖选项。协议尚未定义公钥轮换流程，需要人工按部署流程处理。
- `trust` 本身不发送 `trust.pin`；之后运行 `run` 时，确认公钥与固定值一致后才发送 `trust.pin` 进入就绪态。

非交互固定示例（指纹来自服务端签发凭据或部署信息）：

~~~powershell
fh-console trust --scheduler-fp 10ba682c8ad13513 --task-fp 1325b850c2871916 --tls-root-der D:/run/certs/ca.der
~~~

### run

~~~text
fh-console run
fh-console run --tls-root-der <path>
fh-console run --config <file>
~~~

在前台运行通讯器节点。支持以下启动形式：

- `run`：若运行目录存在 `console.config.json`（通常由 `fh-console init` 生成），自动按配置模式完成引导与运行（等价于 `run --config <runtime_dir>/console.config.json`）；不存在时走手动流程，要求运行目录已配置连接并固定公钥。
- `run --tls-root-der <path>`：强制走手动流程并追加私有 CA 根证书（PEM 或 DER）；不关闭证书链或主机名校验。
- `run --config <file>`：显式按指定配置文件一次性完成引导与运行，详见上文“配置文件启动”；`--config` 与 `--tls-root-der` 互斥，配置无效、缺指纹或握手失败返回 `3`。
- `--no-self-update` 可与上述形式组合。

手动流程启动条件（无 `--config` 且运行目录未自动加载 `console.config.json`，或提供了 `--tls-root-der`）：

- 运行目录可取得独占锁；
- 已配置调度器 URL 和连接 apikey；
- 已通过 `trust` 固定公钥；
- 固定公钥与调度器握手返回的公钥一致。

启动后行为：

- 不会询问配置或指纹；缺少配置、未固定公钥时直接带原因退出。
- 与调度器建立 TLS/WSS 长连接，发送握手（`caps` 含 `load`、`scale`）、`trust.pin`、`backend.status` 和 `capacity.update`；运行期每 1 s 采样宿主机负载、每 5 s 发送 `load.update`，并接收验签后的 `scale.command` 调整目标槽位与上限后回 `scale.ack`。
- 断线后自动重连，指数退避并带抖动；`unauthorized`、`trust_mismatch` 等需要人工处理的状态不会无限重试。
- 后端工件下载支持 `.part` + HTTP Range 断点续传；重连后重复的 `download.grant` 不会并发启动同一工件的第二个写入任务。下载流或响应 60 s 无进展按临时失败处理，按 2 s→30 s 退避重新发送 `backend.accept` 申请新 grant 并续传；已存在且大小/摘要匹配的最终工件会直接复用，避免重下大镜像。完整性校验连续失败 3 次才回 `backend.reject` 并清理 staging。
- 启动时会校验 `active.json` 指向的后端 revision 安装文件（manifest 验签、三个工件是否存在且大小匹配）；若旧版本目录被删除/损坏，会清除 active 标记、移除残留执行槽并把该 revision 标记为 rejected，随后按新的 `backend.offer` 重新下载。容量上报只统计当前 active/installed 且仍有效的后端槽位，不再把残留槽位当成可用容量。
- 重连退避期间仍会处理正在运行任务的完成事件，将未确认终态持久化到 `ledger/unacked/`，重连后按原 `mid`、原 `ts`、原 body 重发，并标记 `resent:true`，直到收到 `task.ack` 或 `task.reject`。
- 维护运行目录下的 `status.json` 快照和心跳。
- 运行日志写入标准错误。

停止方式：

- 第一次 `Ctrl+C`：进入排空状态。不再接受新任务，关闭调度器连接，等待在跑任务结束并把终态写入 outbox；完成后退出。
- 第二次 `Ctrl+C`：强制结束等待。正在运行的子进程可能被中断，下次启动时会把未完成的任务恢复为中断失败并补发终态。

退出码：

- 正常排空结束返回 `0`；
- 未知参数、缺少参数值或 `--config` 与 `--tls-root-der` 同时使用返回 `2`；
- 配置无效/缺失、根证书读取失败、未固定公钥、握手失败、指纹不匹配或信任不匹配返回 `3`（配置模式不会覆盖已有固定公钥）；
- 认证后的运行时错误、运行目录锁冲突、运行时构建失败或其他异常返回 `4`。

### status

~~~text
fh-console status [--json]
~~~

读取节点写入的 `status.json` 状态快照。该命令不连接调度器、不获取运行锁、不修改节点状态。

普通输出示例：

~~~text
node: n_0123456789abcdef01234567 (pid 12345)
connection: connected (session sess_123)
active backend: gvx-win-amd64 revision 37 [active]
lease expires at: 1765000600000
slots: 2, tasks: 1, plans: 0, pending outbox: 0
load: cpu=35% memory=62% (used 1063 bytes / total 1718 bytes)
~~~

字段说明：

- `node`：节点 ID 和进程号；
- `connection`：连接状态及补充信息；常见状态包括 `connecting`、`connected`、`backoff`、`attention`、`disconnected`；
- `active backend`：当前 active 的 backend_id、revision 和租约状态；
- `lease expires at`：最近一次租约到期的毫秒时间戳；
- `slots/tasks/plans/pending outbox`：执行槽、任务记录、移除计划和待确认出站帧的数量；
- `load`：最近一次宿主机整体负载（CPU/内存百分比与已用/总内存字节数）；尚无采样（首次基线未建立、平台不支持或尚未 tick）时显示 `load: unavailable`；
- `last error`：最近一次错误（如果有）。

`--json` 输出完整状态快照，主要字段：

| 字段 | 说明 |
|---|---|
| `schema` | 快照格式版本，当前为 1 |
| `node_id`、`pid`、`started_at_ms`、`heartbeat_ms` | 节点标识、进程号、启动时间和心跳 |
| `draining` | 是否正在排空 |
| `connection` | `state`、`detail`、`connected_at_ms`、`retry_at_ms` |
| `lease_expires_at` | 租约到期时间，可为 `null` |
| `active` | 当前 active backend/revision、安装和退役状态、租约状态 |
| `revisions`、`slots`、`tasks`、`plans` | 各列表快照 |
| `load` | 宿主机整体负载快照 `{cpu_percent, memory_percent, memory_used_bytes, memory_total_bytes, sampled_at_ms}`，未采样为 `null` |
| `pending_outbox` | 未确认出站帧数量 |
| `last_error` | 最近错误信息，可为 `null` |

快照缺失或心跳超过 10 秒时，命令会向标准错误说明“节点未运行”或“快照过期”，并返回退出码 `3`，不会把空列表误报为健康状态。

### backends

~~~text
fh-console backends [--json]
~~~

列出快照中的后端 revision 状态。普通输出每行一条：

~~~text
gvx-win-amd64:37  state=active retired=false health=ok bytes=123456789
~~~

字段含义：

- `backend_id:revision`：型号和版本；
- `state`：`offered`、`staged`、`installed`、`active`、`rejected` 等；
- `retired`：是否已强制退役；
- `health`：健康状态，缺失时为 `-`；
- `bytes`：本地保存的字节数。

`--json` 输出：

~~~json
{
  "active": { "backend_id": "gvx-win-amd64", "revision": 37, "installed": true, "retired": false, "lease_state": "active", "reason": null },
  "revisions": []
}
~~~

### executors

~~~text
fh-console executors [--json]
~~~

列出 console 自管的逻辑执行槽。普通输出示例：

~~~text
slot-1  gvx-win-amd64:37  state=ready task=-
slot-2  gvx-win-amd64:37  state=busy task=t_123
~~~

`state` 可能包含 `ready`、`busy`、`draining` 等。`task=-` 表示当前没有绑定任务。

`--json` 输出：

~~~json
{
  "slots": [
    { "slot_id": "slot-1", "backend_id": "gvx-win-amd64", "revision": 37, "state": "ready", "task_id": null }
  ]
}
~~~

### tasks

~~~text
fh-console tasks [--json]
~~~

列出快照中的任务记录。普通输出示例：

~~~text
t_123  request=r_456  state=running slot=slot-2
t_124  request=r_457  state=finished slot=slot-1 detail=credential_leak: uploads disabled
~~~

常见状态包括 `accepted`、`running`、`finished`、`cancelled`、`interrupted`。`detail` 只在有附加信息时显示。

`--json` 输出：

~~~json
{
  "tasks": [
    {
      "task_id": "t_123",
      "request_id": "r_456",
      "state": "running",
      "slot_id": "slot-2",
      "started_at_ms": 1765000000000,
      "finished_at_ms": null,
      "detail": null
    }
  ]
}
~~~

快照不保存任务正文和进度正文。

### plans

~~~text
fh-console plans [--json]
~~~

列出后端移除计划。普通输出示例：

~~~text
m_plan_1  gvx-win-amd64:36  state=scheduled execute_at=1765086400000 bytes_estimate=98765432
~~~

常见状态包括 `planned`、`scheduled`、`cancelled`、`executing`、`done`。`execute_at=-` 表示尚未提交执行时间。

`--json` 输出：

~~~json
{
  "plans": [
    {
      "plan_id": "m_plan_1",
      "backend_id": "gvx-win-amd64",
      "revision": 36,
      "state": "scheduled",
      "execute_at_ms": 1765086400000,
      "bytes_estimate": 98765432
    }
  ]
}
~~~

## 运行目录

运行目录由环境变量 `FH_RUNTIME_DIR` 指定。未设置时使用：

- Windows：`%LOCALAPPDATA%\FreeHand\console`
- 其他系统：`~/.local/share/freehand-console`

节点启动和离线配置/信任命令都会在运行目录创建并锁定 `.lock`。目录结构如下：

~~~text
<runtime>/
  .lock                          单实例独占锁
  console.config.json            `init` 生成（或手动准备）的配置文件
  worldtodo-ca.pem              `init` 自动发现/复制到运行目录的私有 CA 证书（可选）
  trust/
    connection.json              调度器 URL、已固定公钥和指纹
    conn_apikey                  连接 apikey（单独文件）
    node.json                    节点 ID
  backend/
    active.json                  当前 active revision 和高水位
    index.json                   revision 状态和删除墓碑
    executors.json               受管逻辑执行槽
    remove-plans.json            移除计划
    revisions/<revision>/        已验证的清单、只读 artifacts/ 和派生的 effective/
    staging/<revision>/          在途下载（.part 可跨重启保留）
  ledger/
    unacked/                     未确认的终态帧
    tasks/                       任务状态和请求围栏
    fenced-request-ids.json      本机快速 request_id 围栏
    processed-inbound.json       入站消息去重结果
  sessions/                      任务会话目录
  status.json                    不含秘密的状态快照
~~~

设置自定义运行目录示例：

~~~powershell
$env:FH_RUNTIME_DIR = 'D:\freehand-runtime'
fh-console init --scheduler wss://scheduler.example/ws   # 可先把 worldtodo-ca.pem 放到该目录
fh-console run
~~~

也兼容原手动流程（`config set` → `trust` → `run`）。

所有手动流程命令、`init` 和查询命令都读取同一个 `FH_RUNTIME_DIR`；在 A 终端运行节点时，B 终端查询命令也需要使用相同的环境变量。使用 `run --config` 时，节点运行目录取自配置中的 `runtime_dir`（不使用 `FH_RUNTIME_DIR`），因此另开终端的 `status/backends/executors/tasks/plans` 查询仍需把 `FH_RUNTIME_DIR` 设为同一个目录；`init` 生成的配置位于运行目录且 `runtime_dir` 为 `"."`，所以查询命令与 `fh-console run` 使用同一个 `FH_RUNTIME_DIR` 即可。

运行期间没有热更新入口：修改调度器地址、连接 apikey 或重新确认信任时，先正常停止 `run`，再执行离线命令并重新启动。

## 安全边界

- 连接 apikey 只作为 WSS Upgrade 请求头中的 `Authorization: Bearer <conn_apikey>` 出现，不进入帧体、URL、日志或命令行参数。
- TLS 证书校验始终开启，不支持跳过证书校验；`--tls-root-der` 与配置中的 `tls_root_ca_file` 都只追加根证书信任锚。公钥通过 `trust` 人工/预期指纹确认或配置中的 `expected` 校验后固定，后续连接发现公钥变化立即拒绝。
- 配置文件中的 `apikey`/`apikey_file` 与凭据输出文件属于秘密，应限制文件权限且不入库；错误信息只报告路径、字段或不含密钥的握手错误，不回显 apikey。
- 模型凭据只通过 `model.credential` 进入内存，不写入运行目录、状态快照或日志；只有对应的任务子进程环境通过 `rungvx -e <NAME>` 获得该值。
- 子进程启动前会清空继承环境，只保留固定的无秘密系统变量白名单和本次请求显式传入的环境变量。
- 后端清单和制品在安装前进行 Ed25519 验签及 SHA-256/大小校验；只采集白名单内的 `result.md`、`meta.json` 和 `journal.jsonl`（兼容旧 `journal.log`）。
- 上传前扫描白名单制品是否包含当前连接或模型凭据，命中时不上传并在任务记录中标记。
- `status.json` 只包含 ID、状态、计数和非敏感描述，不包含任务正文、进度正文或任何凭据。

## 常见错误与排查

| 现象/信息 | 原因与处理 |
|---|---|
| `scheduler is not configured` | 尚未执行 `config set`，先配置调度器 URL 和连接 apikey |
| `multiple TLS root certificates found` | 运行目录或 `certs/` 中存在多个有效证书；删除多余证书或使用 `fh-console init --tls-root-der <path>` 指定 |
| `init requires --scheduler <wss-url> when stdin is not an interactive terminal` | 管道/非交互方式运行 `init` 时未传 `--scheduler`；补上调度器地址参数 |
| `scheduler keys are not pinned` | 已配置连接但未固定公钥，先执行 `fh-console trust`（或直接使用 `fh-console init` 重新初始化） |
| `trust requires an interactive terminal` | 交互模式 `trust` 必须在可交互的终端中执行；无人值守请同时传入 `--scheduler-fp` 与 `--task-fp` 使用非交互模式 |
| `scheduler fingerprint did not match; nothing was pinned` | 交互输入的调度器指纹与本地计算值不一致，重新核对部署信息后再执行 |
| `scheduler fingerprint mismatch` / `task fingerprint mismatch` | 配置中的 `expected` 或非交互 `trust` 参数与握手公钥计算值不一致；不会写入固定值，核对服务端 seed、`expected` 或节点凭据后重试 |
| `scheduler keys are not pinned ... config has no expected fingerprints` | 首次用该 `scheduler_url` 启动且运行目录尚未固定公钥；在配置中补充 `expected.scheduler_fp` 与 `expected.task_fp` |
| `runtime ... is already bound to node_id ...` | 运行目录的 `trust/node.json` 与配置 `node_id` 不一致；改用匹配的 `node_id`/运行目录，或在停止节点并备份后清理运行目录 |
| `invalid config ... unknown field` / `scheduler_url: ...` | 配置文件含未知字段、缺少必填字段或 URL/指纹格式非法；对照 `console.config.example.json` 与字段表修正 |
| `trust_mismatch` | 本次握手公钥与本地固定公钥不一致，节点会拒绝连接；确认调度器是否更换密钥，当前版本不提供强制覆盖 |
| `unauthorized` / HTTP 401/403 | 连接 apikey 无效或已吊销，停止节点后重新执行 `config set` 更新 key |
| `runtime ... is already locked` | 已有一个 `run` 节点或另一个 `config set`/`trust` 正在运行，先停止占用进程 |
| `node is not running (no status snapshot)` | 节点未启动，或使用了不同的 `FH_RUNTIME_DIR` |
| `status snapshot is stale` | `status.json` 心跳超过 10 秒未更新，节点可能已经异常退出或卡住 |
| `the connection apikey is not configured` | `trust` 或 `run` 前未通过 `config set` 输入连接 apikey |
| `unknown command` 或参数错误 | 使用 `fh-console help` 查看支持的子命令和参数格式 |

## 当前实现边界

协议文档中部分线上字段尚未完全冻结，当前实现没有为缺失字段发明私有变体：

- 分块兜底下载（`backend.chunk`）的确切字段和确认语义尚未定义；已实现 HTTPS 票据下载、Range 续传和摘要校验，未实现 wss 分块兜底。
- `backend.status` 的部分元素结构、移除取消的应答状态等仍按当前契约实现；取消计划时使用本地 `cancelled` 状态并等待调度器侧契约对齐。
- 规范化 JSON 目前支持排序键和整数，遇到浮点数会拒绝，等待跨语言签名测试向量后再扩展。
- 缺少或过期的模型凭据没有稳定的线上拒绝码，因此已接受的任务会在本地不启动进程而直接上报无终态失败。
- 内联 offer 使用本地 `{role,name,data}` Base64 对象列表，需要和调度器实现对齐。
- 受管执行器是绑定 revision 的逻辑槽，通过一次性 `rungvx run` 执行任务；本仓库不提供常驻热容器或向已有沙箱注入任务的接口。
- 公钥合法轮换流程尚未实现；固定公钥变化时会持续拒绝连接，直到按后续轮换协议处理。
- 负载检测仅覆盖宿主机整体 CPU/内存（Windows/Linux；其它平台静默不上报、不发送 `load.update`），不采集单进程指标，也没有历史负载时序。
- 调度器下发的 `target_slots`（空闲缩容保底）与 `max_slots`（本地自动扩容上限）只作用于当前 active revision 的内存状态，重启或激活新 revision 后恢复默认 1/6 并由调度器对账重新下发；高压时本地仅冻结自动扩容、不自动缩容，缩容只移除空闲槽或将超额 busy 槽标记 `draining` 等任务自然结束，不杀运行中任务。

## 开发与测试

~~~powershell
# 运行全部默认离线测试
cargo test --workspace

# 构建 CLI
cargo build -p fh-cli

# 查看 CLI 帮助
cargo run -p fh-cli -- help
~~~

默认测试不访问公网、不需要调度器或 `rungvx`。真实回环端到端测试默认标记为 ignored，需要本机具备以下文件和一个可用的模型 key：

- `FH_LOOPBACK_RUNGVX`：`rungvx.exe` 路径；
- `FH_LOOPBACK_IMAGE`：包含测试基础环境的 OCI 镜像 tar；
- `FH_LOOPBACK_WORKLOAD`：`freehand-mbt.exe` 路径；
- `TOKENPLUS_API_KEY`：仅通过测试进程环境变量传入的模型 key。

启用方式：

~~~powershell
$env:FH_LOOPBACK_REAL_E2E = '1'
$env:FH_LOOPBACK_RUNGVX = '<rungvx.exe 路径>'
$env:FH_LOOPBACK_IMAGE = '<镜像 tar 路径>'
$env:FH_LOOPBACK_WORKLOAD = '<freehand-mbt.exe 路径>'
$env:TOKENPLUS_API_KEY = '<模型 key>'
cargo test -p fh-node --test loopback_wss -- --ignored --nocapture
~~~

该用例启动本机 TLS WSS 调度器和 HTTPS 上传服务，使用真实 `rungvx` 和真实 `freehand-mbt` 完成签名信封校验、模型调用、结果采集、制品 HTTPS 上传、断线重连以及未确认终态按原 `mid`/`ts`/`body` 加 `resent:true` 重发。
