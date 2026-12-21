//! Built-in CLI help texts. Kept separate from command dispatch so the guide
//! can be tested without touching the runtime directory.

pub const OVERVIEW: &str = r#"fh-console - FreeHand 通讯器命令行

用法:
  fh-console <命令> [参数...]
  fh-console help [命令]
  fh-console <命令> --help

命令:
  config set --scheduler <wss-url>   配置调度器地址，并从标准输入读取连接 apikey
  config show [--json]               查看非敏感连接配置和公钥固定状态
  init [--scheduler <wss-url>] [--tls-root-der <path>] [--node-id <id>]
                                     清除旧配置、自动读取运行目录证书、输入 apikey 连接成功后
                                     在运行目录生成 console.config.json（之后直接 run 即可）
  trust                              交互确认并固定调度器和任务公钥
  trust --scheduler-fp <16hex> --task-fp <16hex> [--tls-root-der <path>]
                                     非交互校验并固定公钥（无需终端）
  run                                在前台运行通讯器节点（运行目录存在 console.config.json 时自动按配置模式启动）
  run --config <file>                按配置文件一次性完成引导并前台运行节点
  run --tls-root-der <path>          手动配置流程下追加私有 CA 根证书
  run --no-self-update               禁用自动更新协议、下载预检与交接（适合 systemd/服务托管）
  --version                          输出通讯器版本（fh-console <版本>）
  status [--json]                    查看节点连接、租约和汇总状态
  backends [--json]                  查看后端 revision 状态
  executors [--json]                 查看受管执行槽
  tasks [--json]                     查看任务状态
  plans [--json]                     查看后端移除计划
  help [命令]                        查看总览或指定命令的详细指南

常用流程（一键初始化，推荐）:
  1. 将 worldtodo-ca.pem 放到运行目录（或放在可执行文件/当前目录，init 会自动发现）
  2. fh-console init --scheduler wss://scheduler.example/ws
     按提示输入连接 apikey；握手成功后自动生成运行目录下的 console.config.json
  3. 以后直接 fh-console run（自动加载运行目录 console.config.json）
  4. 另开终端执行 fh-console status

常用流程（手动配置）:
  1. fh-console config set --scheduler wss://scheduler.example/ws
  2. fh-console trust（或提供 --scheduler-fp/--task-fp 非交互固定）
  3. fh-console run
  4. 另开终端执行 fh-console status
  5. 在 run 终端按 Ctrl+C 进入排空；再按一次强制退出

常用流程（配置文件）:
  1. 准备 console.config.json（模板见 console.config.example.json）
  2. fh-console run --config console.config.json
  3. 另开终端执行 fh-console status

退出码:
  0  成功
  2  用法错误
  3  配置、信任或状态尚未就绪
  4  运行时错误（锁冲突、认证失败、节点异常等）
  75 已启动更新辅助程序，当前进程退出等待替换重启

提示:
  使用 fh-console help <命令> 查看该命令的参数、行为和示例。
  查询类命令（status/backends/executors/tasks/plans）只读取状态快照，不修改节点。
  手动流程的连接 apikey 只从标准输入读取，不接受命令行参数或环境变量；
  配置文件流程仅从配置字段 apikey 或 apikey_file 读取，不在日志中输出。
"#;

pub const CONFIG: &str = r#"配置管理命令

用法:
  fh-console config set --scheduler <wss-url>
  fh-console config show [--json]

子命令:
  set    保存调度器地址并从 stdin 读取连接 apikey（节点必须未运行）
  show   显示调度器地址、apikey 是否已配置、公钥固定状态（只读）

使用 fh-console help config set 或 fh-console help config show 查看详情。
"#;

pub const CONFIG_SET: &str = r#"配置调度器地址和连接 apikey

用法:
  fh-console config set --scheduler <wss-url>

参数:
  --scheduler <wss-url>   调度器地址，必须使用 wss://，不能带用户名密码、查询串或片段

连接 apikey:
  - 只能从标准输入读取，不接受 --api-key 等参数，也不读取环境变量。
  - 在交互终端中提示输入并关闭回显；通过管道运行时读取 stdin 的全部内容。
  - 不会回显或打印 key 的内容、长度或片段。

行为与约束:
  - 命令运行前会取得运行目录独占锁，因此节点 run 正在运行时会被拒绝。
  - 修改调度器地址会清除已固定的公钥；只更换连接 apikey 且地址不变时保留固定公钥。
  - 保存后如尚未固定公钥，会提示继续执行 fh-console trust。

示例:
  fh-console config set --scheduler wss://scheduler.example/ws
  Get-Content -Raw .\conn-apikey.txt | fh-console config set --scheduler wss://scheduler.example/ws

退出码:
  0  配置保存成功
  2  参数错误或出现未知参数
  3  调度器 URL 无效、apikey 为空或 key 读取失败
  4  节点正在运行，运行目录被占用
"#;

pub const CONFIG_SHOW: &str = r#"查看非敏感连接配置

用法:
  fh-console config show [--json]

参数:
  --json  以 JSON 输出 scheduler_url、apikey_configured 和 trusted 字段

说明:
  - 只读命令，不连接调度器、不获取运行锁。
  - apikey 只显示 configured / not configured，不输出 key 本身。
  - trusted 为 null 表示尚未固定公钥，需要运行 fh-console trust。
  - 未配置调度器时返回退出码 3。

示例:
  fh-console config show
  fh-console config show --json

退出码:
  0  成功
  2  参数错误
  3  尚未配置调度器或本地配置无效
"#;

pub const INIT: &str = r#"一键初始化运行目录并在运行目录生成 console.config.json

用法:
  fh-console init [--scheduler <wss-url>] [--tls-root-der <path>] [--node-id <id>]
                  [--scheduler-fp <16hex> --task-fp <16hex>]

参数:
  --scheduler <wss-url>   调度器地址（必须 wss://）；交互终端未提供时会提示输入
  --tls-root-der <path>   显式指定私有 CA 根证书（PEM 或 DER）；未提供时自动发现
  --node-id <id>          可选节点标识（1–64 位字母、数字、点、下划线、短横线）；
                          缺省时生成新的随机 n_<hex> 并写入 trust/node.json
  --scheduler-fp <16hex>  可选预期调度器公钥指纹（必须与 --task-fp 同时提供）
  --task-fp <16hex>       可选预期任务公钥指纹（必须与 --scheduler-fp 同时提供）

连接 apikey:
  - 只能从标准输入读取，不接受 --api-key 等参数，也不读取环境变量。
  - 交互终端下提示输入并关闭回显；通过管道运行时读取 stdin 的全部内容。
  - 不会回显或打印 key 的内容、长度或片段。

执行流程:
  1. 取得运行目录独占锁（节点运行时拒绝执行）。
  2. 清除旧配置信息：trust/connection.json、trust/conn_apikey、trust/node.json
     以及运行目录下的 console.config.json。证书文件、backend/、ledger/、
     sessions/、status.json 等运行态与任务数据不会被删除。
  3. 自动读取运行目录中的证书：依次查找运行目录与 certs/ 下的
     worldtodo-ca.pem/.der/.crt/.cer、ca.pem/.der/.crt/.cer；若都没有，则在
     运行目录与 certs/ 中查找唯一的 .pem/.der/.crt/.cer 有效证书；若仍没有，
     则在可执行文件所在目录与当前目录查找上述标准文件名，找到后复制到运行目录。
     多个有效证书同时存在会报错并要求使用 --tls-root-der 指定。
  4. 提示输入调度器地址（若未传 --scheduler）和连接 apikey。
  5. 使用上述 URL、apikey、CA 完成一次 hello/hello_ack 握手。
  6. 若提供 --scheduler-fp/--task-fp，则比较本地计算的指纹，不一致失败且不写入；
     未提供时按首次连接观察到的公钥固定（TOFU），并把计算出的两枚指纹写入配置，
     后续每次启动都会核对。
  7. 原子写入运行目录下的 console.config.json：包含 runtime_dir "."、
     scheduler_url、node_id、apikey_file "trust/conn_apikey"、可选的相对证书路径
     tls_root_ca_file 与 expected 指纹。apikey 明文只保存在 trust/conn_apikey。
  8. 握手或任一写入失败时会清理本次新建的配置/凭据文件，旧配置已被清除。

生成后的使用:
  - 直接执行 fh-console run（无参数）：若运行目录存在 console.config.json，
    会自动按配置模式引导并后台运行；也可显式执行 fh-console run --config <file>。
  - 再次执行 init 会重新清除旧配置并生成新配置；只更换 apikey 也可直接重跑 init。
  - 运行后另开终端查询状态仍需把 FH_RUNTIME_DIR 指向同一运行目录。

示例:
  fh-console init --scheduler wss://scheduler.example/ws
  Get-Content -Raw .\conn-apikey.txt | fh-console init --scheduler wss://scheduler.example/ws
  fh-console init --scheduler wss://scheduler.example/ws --tls-root-der .\worldtodo-ca.pem
  fh-console run

退出码:
  0  初始化成功并已生成 console.config.json
  2  参数错误、重复参数或非交互终端缺少 --scheduler
  3  URL/apikey/node_id/证书无效、握手失败或指纹不一致（已清理新写入的配置文件）
  4  节点正在运行（运行目录锁被占用）或本地文件写入失败
"#;

pub const TRUST: &str = r#"确认并固定调度器公钥和任务公钥

用法:
  fh-console trust
  fh-console trust --scheduler-fp <16hex> --task-fp <16hex> [--tls-root-der <path>]

参数:
  --scheduler-fp <16hex>  预期调度器公钥指纹（16 位十六进制，比较时归一化为小写）
  --task-fp <16hex>       预期任务公钥指纹（16 位十六进制，比较时归一化为小写）
  --tls-root-der <path>   追加一个私有 CA 根证书（PEM 或 DER）；不关闭证书链或主机名校验

模式:
  - 交互模式（不带指纹参数）：必须在交互终端中运行，打印指纹后逐个输入确认。
  - 非交互模式（两个指纹参数同时提供）：不要求交互终端，握手后直接比较本地计算的
    指纹；一致则固定，不一致返回退出码 3 且不写入任何固定值。
  - 只提供其中一个指纹参数或出现未知参数属于用法错误（退出码 2）。

前置条件:
  - 已通过 fh-console config set 或 fh-console run --config 保存调度器 URL 和连接 apikey。
  - 节点未运行（会取得运行目录独占锁）。

流程:
  1. 使用 TLS 建立 WSS 连接并完成 hello / hello_ack 握手。
  2. 在本地分别计算调度器公钥和任务公钥的 SHA-256 前 16 个十六进制字符。
  3. 交互模式打印指纹并逐个输入确认；非交互模式将本地指纹与参数比较。
  4. 校验通过后才原子写入固定公钥和指纹。

说明:
  - 本命令只做握手预检，不发送业务帧、不写后端目录、不启动任务。
  - 任一指纹不匹配都不会写入固定值。
  - 已固定公钥与调度器不一致时拒绝连接，不提供强制覆盖选项。
  - 已固定且匹配时只提示匹配并成功返回；非交互模式仍会核对传入指纹。
  - 本命令不发送 trust.pin；随后运行 fh-console run 时才会发送。

退出码:
  0  固定成功或已固定且匹配
  2  非交互终端（交互模式）、参数不完整或带了未知参数
  3  未配置、根证书读取失败、握手失败、指纹不匹配或调度器公钥与已固定值不一致
  4  节点正在运行，运行目录被占用
"#;

pub const RUN: &str = r#"在前台运行通讯器节点

用法:
  fh-console run
  fh-console run --tls-root-der <path>
  fh-console run --config <file>
  fh-console run --no-self-update

参数:
  --config <file>         配置文件启动：按配置文件一次性完成运行目录引导、节点 ID 写入/核对、
                          连接配置保存、根证书加载、握手校验/公钥固定，然后在前台运行节点
  --tls-root-der <path>   手动流程下追加一个私有 CA 根证书（PEM 或 DER）；不关闭证书链或主机名校验；
                          提供本参数时强制走手动流程（即使运行目录已有 console.config.json）
  --no-self-update        不声明 update 能力，完全禁用更新协议、下载预检与交接；由 systemd 或 Windows
                          服务等会自动拉起进程的托管方式启动时应使用，避免辅助程序与服务管理器争抢进程
  --config 与 --tls-root-der 互斥（配置内已有 tls_root_ca_file 字段）。

自动加载配置（无参数 run）:
  - 若运行目录存在 console.config.json（由 fh-console init 生成或手动准备），自动按配置模式启动。
  - 该行为等价于 fh-console run --config <runtime_dir>/console.config.json。
  - 若不存在 console.config.json，则走下方的手动流程前置条件。
  - 提供 --tls-root-der 时不自动加载 console.config.json，强制走手动流程。

手动流程前置条件（无 --config 且未自动加载 console.config.json）:
  - 运行目录未被占用。
  - 已配置调度器 URL 和连接 apikey。
  - 已通过 fh-console trust 固定公钥，且与调度器握手返回的公钥一致。

配置文件字段（console.config.json，JSON，未知字段会被拒绝）:
  runtime_dir       必填，本机运行目录（绝对路径或相对配置文件所在目录）
  scheduler_url     必填，必须为 wss://，不能带用户信息、查询串或片段
  apikey / apikey_file
                    二选一（不能同时提供；空串视为未提供）；apikey_file 路径相对配置文件目录
  node_id           可选，服务端签发的节点标识；若运行目录已绑定不同 node_id 则报错
  tls_root_ca_file  可选，PEM 或 DER 根证书，仅增加信任锚
  expected          可选，{"scheduler_fp":"16位小写hex","task_fp":"16位小写hex"}；
                    首次运行且运行目录尚未固定公钥时必须提供，提供后必须与握手指纹一致

配置模式行为:
  - 全程持有运行目录独占锁，引导完成后直接进入节点运行，不再次自锁。
  - 握手失败、配置缺失/无效、指纹不一致返回退出码 3；锁冲突、认证或运行异常返回退出码 4。
  - 已固定公钥且地址未变时复用固定值；仅更换 apikey 保留固定公钥，修改调度器 URL 会清除旧固定值。
  - 不依赖 worldTodo 仓库或服务端文件，配置与凭据文件需由运营者限制权限且不入库。
  - 日志与错误不输出连接 apikey 的内容、长度或片段。

节点行为（两种启动方式一致）:
  - 不会询问配置或指纹；未就绪时直接输出原因并退出。
  - 连接 wss:// 调度器，接收已签名后端和任务，管理本机执行槽并驱动 rungvx。
  - 断线后自动退避重连；退避期间完成的在跑任务会先写入持久 outbox，
    重连后按原 mid/ts/body 加 resent:true 重发，直到收到 task.ack/task.reject。
  - 持续更新运行目录下的 status.json（供 status/backends/executors/tasks/plans 读取）。
  - 默认声明 update 能力：收到已验签的更新报价后下载、校验 SHA-256 并预检 --version；
    预检通过后排空当前任务，结束后交由更新辅助程序替换自身并重启，失败自动回滚并暂停该版本重试。
  - 日志和错误输出到标准错误。

停止:
  - 第一次 Ctrl+C：进入排空，不再接新任务，断开调度器并等待在跑任务结束。
  - 第二次 Ctrl+C：强制退出；未完成任务会在下次启动时按中断失败恢复并补发终态。

退出码:
  0  正常排空后退出
  2  未知参数、缺少参数值或 --config 与 --tls-root-der 同时使用
  3  配置无效/缺失、根证书读取失败、未固定公钥、握手失败或信任/指纹不匹配
  4  认证失败、运行目录被占用、节点异常停止等运行时错误
  75 已为更新交接启动辅助程序（原进程退出，由辅助程序替换并拉起新进程）
"#;

pub const STATUS: &str = r#"查看节点运行状态摘要

用法:
  fh-console status [--json]

参数:
  --json  输出完整的 status.json 快照（节点 ID、连接、租约、active 后端、宿主机负载、计数等）

说明:
  - 只读取运行目录中的 status.json，不连接调度器、不修改节点。
  - 普通输出包含节点 ID/进程号、连接状态、active 后端 revision、租约到期时间、
    执行槽/任务/计划/待确认 outbox 数量、宿主机负载（CPU/内存使用率，未采样时显示
    unavailable）、自动更新摘要（可用版本/状态/进度/失败码）以及最近错误。
  - 快照缺失或心跳超过 10 秒视为节点未运行或快照过期，返回退出码 3。

示例:
  fh-console status
  fh-console status --json

退出码:
  0  成功
  2  参数错误
  3  节点未运行、快照缺失或已过期
"#;

pub const BACKENDS: &str = r#"查看后端 revision 状态

用法:
  fh-console backends [--json]

参数:
  --json  输出 {"active": ..., "revisions": [...]} JSON

普通输出每行格式:
  <backend_id>:<revision>  state=<状态> retired=<true|false> health=<健康> bytes=<字节数>

常见状态:
  offered、staged、installed、active、rejected 等。

退出码:
  0  成功
  2  参数错误
  3  节点未运行、快照缺失或已过期
"#;

pub const EXECUTORS: &str = r#"查看受管执行槽

用法:
  fh-console executors [--json]

参数:
  --json  输出 {"slots": [...]} JSON

普通输出每行格式:
  <slot_id>  <backend_id>:<revision>  state=<状态> task=<task_id|->

说明:
  执行槽是 console 自管的逻辑槽，绑定创建时的 revision。常见状态包括 ready、busy、draining。
  task=- 表示当前没有任务占用该槽。

退出码:
  0  成功
  2  参数错误
  3  节点未运行、快照缺失或已过期
"#;

pub const TASKS: &str = r#"查看任务状态

用法:
  fh-console tasks [--json]

参数:
  --json  输出 {"tasks": [...]} JSON

普通输出每行格式:
  <task_id>  request=<request_id>  state=<状态> slot=<slot_id|-> [detail=...]

常见状态:
  accepted、running、finished、cancelled、interrupted。

说明:
  仅显示元数据，不含任务正文和进度正文。detail 仅在存在附加说明时显示。

退出码:
  0  成功
  2  参数错误
  3  节点未运行、快照缺失或已过期
"#;

pub const PLANS: &str = r#"查看后端移除计划

用法:
  fh-console plans [--json]

参数:
  --json  输出 {"plans": [...]} JSON

普通输出每行格式:
  <plan_id>  <backend_id>:<revision>  state=<状态> execute_at=<毫秒时间戳|-> bytes_estimate=<字节数>

常见状态:
  planned、scheduled、cancelled、executing、done。
  execute_at=- 表示计划尚未提交执行时间。

退出码:
  0  成功
  2  参数错误
  3  节点未运行、快照缺失或已过期
"#;

pub const HELP: &str = r#"查看命令行帮助

用法:
  fh-console help                 查看命令总览
  fh-console help <命令>          查看指定命令的详细指南
  fh-console help config set      查看 config set 的详细指南
  fh-console help config show     查看 config show 的详细指南
  fh-console help init            查看 init 的详细指南

其他等价写法:
  fh-console --help
  fh-console <命令> --help
  fh-console config <子命令> --help

可查询的主题:
  config、config set、config show、init、trust、run、status、backends、executors、tasks、plans、help

退出码:
  0  成功
  2  未知帮助主题或参数过多
"#;

pub fn topic(name: &str) -> Option<&'static str> {
    match name {
        "config" => Some(CONFIG),
        "config set" => Some(CONFIG_SET),
        "config show" => Some(CONFIG_SHOW),
        "init" => Some(INIT),
        "trust" => Some(TRUST),
        "run" => Some(RUN),
        "status" => Some(STATUS),
        "backends" => Some(BACKENDS),
        "executors" => Some(EXECUTORS),
        "tasks" => Some(TASKS),
        "plans" => Some(PLANS),
        "help" => Some(HELP),
        _ => None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn every_documented_command_has_a_guide() {
        for topic_name in [
            "config",
            "config set",
            "config show",
            "init",
            "trust",
            "run",
            "status",
            "backends",
            "executors",
            "tasks",
            "plans",
            "help",
        ] {
            let text = topic(topic_name).expect("missing help topic");
            assert!(text.contains("用法:"), "{topic_name} has no usage section");
        }
        assert!(topic("config set").unwrap().contains("--scheduler"));
        assert!(topic("init").unwrap().contains("--scheduler"));
        assert!(topic("init").unwrap().contains("worldtodo-ca.pem"));
        assert!(topic("init").unwrap().contains("console.config.json"));
        assert!(topic("init").unwrap().contains("TOFU"));
        assert!(topic("trust").unwrap().contains("交互终端"));
        assert!(topic("trust").unwrap().contains("--scheduler-fp"));
        assert!(topic("trust").unwrap().contains("--tls-root-der"));
        assert!(topic("run").unwrap().contains("Ctrl+C"));
        assert!(topic("run").unwrap().contains("--config <file>"));
        assert!(topic("run").unwrap().contains("tls_root_ca_file"));
        assert!(topic("nope").is_none());
    }
}
