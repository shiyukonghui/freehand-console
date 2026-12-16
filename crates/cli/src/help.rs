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
  trust                              交互确认并固定调度器和任务公钥
  run                                在前台运行通讯器节点
  status [--json]                    查看节点连接、租约和汇总状态
  backends [--json]                  查看后端 revision 状态
  executors [--json]                 查看受管执行槽
  tasks [--json]                     查看任务状态
  plans [--json]                     查看后端移除计划
  help [命令]                        查看总览或指定命令的详细指南

常用流程:
  1. fh-console config set --scheduler wss://scheduler.example/ws
  2. fh-console trust
  3. fh-console run
  4. 另开终端执行 fh-console status
  5. 在 run 终端按 Ctrl+C 进入排空；再按一次强制退出

退出码:
  0  成功
  2  用法错误
  3  配置、信任或状态尚未就绪
  4  运行时错误（锁冲突、认证失败、节点异常等）

提示:
  使用 fh-console help <命令> 查看该命令的参数、行为和示例。
  查询类命令（status/backends/executors/tasks/plans）只读取状态快照，不修改节点。
  连接 apikey 不接受命令行参数或环境变量，只从标准输入读取。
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

pub const TRUST: &str = r#"交互确认并固定调度器公钥和任务公钥

用法:
  fh-console trust

前置条件:
  - 已通过 fh-console config set 配置调度器 URL 和连接 apikey。
  - 节点未运行（会取得运行目录独占锁）。
  - 必须在交互终端中运行，非交互调用会被拒绝。

流程:
  1. 使用 TLS 建立 WSS 连接并完成 hello / hello_ack 握手。
  2. 在本地分别计算调度器公钥和任务公钥的 SHA-256 前 16 个十六进制字符。
  3. 打印两个指纹，与调度器部署信息核对后依次输入确认。
  4. 两个指纹都正确后才原子写入固定公钥和指纹。

说明:
  - 本命令只做握手预检，不发送业务帧、不写后端目录、不启动任务。
  - 任一指纹输入错误都不会写入固定值。
  - 已固定公钥与调度器不一致时拒绝连接，不提供强制覆盖选项。
  - 已固定且匹配时只提示匹配并成功返回。
  - 本命令不发送 trust.pin；随后运行 fh-console run 时才会发送。

退出码:
  0  固定成功或已固定且匹配
  2  非交互终端或带了多余参数
  3  未配置、握手失败、指纹不匹配或调度器公钥与已固定值不一致
  4  节点正在运行，运行目录被占用
"#;

pub const RUN: &str = r#"在前台运行通讯器节点

用法:
  fh-console run

前置条件:
  - 运行目录未被占用。
  - 已配置调度器 URL 和连接 apikey。
  - 已通过 fh-console trust 固定公钥，且与调度器握手返回的公钥一致。

行为:
  - 不会询问配置或指纹；未就绪时直接输出原因并退出。
  - 连接 wss:// 调度器，接收已签名后端和任务，管理本机执行槽并驱动 rungvx。
  - 断线后自动退避重连；退避期间完成的在跑任务会先写入持久 outbox，
    重连后按原 mid/ts/body 加 resent:true 重发，直到收到 task.ack/task.reject。
  - 持续更新运行目录下的 status.json（供 status/backends/executors/tasks/plans 读取）。
  - 日志和错误输出到标准错误。

停止:
  - 第一次 Ctrl+C：进入排空，不再接新任务，断开调度器并等待在跑任务结束。
  - 第二次 Ctrl+C：强制退出；未完成任务会在下次启动时按中断失败恢复并补发终态。

退出码:
  0  正常排空后退出
  2  带了多余参数
  3  缺少配置、未固定公钥或信任不匹配
  4  认证失败、运行目录被占用、节点异常停止等运行时错误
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
    unavailable）以及最近错误。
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

其他等价写法:
  fh-console --help
  fh-console <命令> --help
  fh-console config <子命令> --help

可查询的主题:
  config、config set、config show、trust、run、status、backends、executors、tasks、plans、help

退出码:
  0  成功
  2  未知帮助主题或参数过多
"#;

pub fn topic(name: &str) -> Option<&'static str> {
    match name {
        "config" => Some(CONFIG),
        "config set" => Some(CONFIG_SET),
        "config show" => Some(CONFIG_SHOW),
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
        assert!(topic("trust").unwrap().contains("交互终端"));
        assert!(topic("run").unwrap().contains("Ctrl+C"));
        assert!(topic("nope").is_none());
    }
}
