# 倒序排名查询、历史回归和不变量验收

基线为 `e753133`。本轮检查了本地所有引用可达的 147 次提交。标题以 `fix(` 开头的四次修复都有可执行属性测试。迁移前的缺陷只在能从提交或保留的回归样例追溯时列入。

## 排名查询性能

在 Windows x64、i9-14900HX、Go 1.25.8 上，给 10 万个成员设置互不相同的分数，通过本机标准库 TCP 入口执行 `ZREVRANGE rankings 0 9`。关闭 WAL、快照和持久化，固定 `GOMAXPROCS=1`。基准服务仅用 Go overlay 替换为基线的 `zset_ops.go`，其余代码和配置相同。每轮使用新进程，先确认集合大小，再逐条验证返回的 10 个成员与次序。

| 指标 | 基线 | 修改后 | 倍数 |
|---|---:|---:|---:|
| 每秒命令数，流水线深度 32 | 1,124 | 180,560 | 160.7× |
| 每秒命令数，逐条等待回复 | 969 | 40,062 | 41.3× |
| 逐条请求延迟 p50 | 734.05 µs | 21.70 µs | 33.8× |
| 逐条请求延迟 p99 | 2,521.80 µs | 79.70 µs | 31.6× |

表中取三轮各项指标的中位数。运行顺序为旧新、新旧、旧新。每个进程预热 250 次，随后逐条请求 2,000 次，再以 32 条一组请求 4,096 次。三轮流水线吞吐量（旧 → 新，命令/秒）分别为 1,097 → 180,560、1,131 → 140,252、1,124 → 191,400。

数据库方法原先先复制并反转所有成员。新实现把降序名次直接映射到升序索引，只遍历返回区间。五次方法基准的中位数如下。

| 集合大小 | 前 10 名耗时，旧 → 新 | 每次分配字节，旧 → 新 |
|---:|---:|---:|
| 16 | 323.5 → 124.5 ns | 704 → 320 |
| 10,000 | 63,442 → 164.6 ns | 246,080 → 320 |
| 100,000 | 1,413,205 → 212.3 ns | 2,400,576 → 320 |

10 万成员全量倒序查询的方法基准为 3.106 → 1.091 ms。上述测量范围为有序集合读取；同步写入、复制或混合负载需要各自的实测结果。

## 代码规模与兼容性

基线包含 339 个跟踪代码文件、78,252 个物理行，其中非测试代码 61,552 行，测试 16,700 行。统计 Go、Rust、Python、前端、平台脚本、原生接口、Makefile、启动器及 Go 诊断源码模板，包含空行和注释。文档、依赖锁、数据与本次工作之前的未跟踪文件均排除。非测试脚本包含工作台启动、发行打包和实验复现等入口。

生产代码由 61,552 行减到 61,058 行，净减 494 行（0.80%）。包括基准和证明脚本在内的测试代码净增 1,409 行；两项合计，代码由 78,252 行增至 79,167 行。主要变化为合并扫描、过期、列表和集合命令中的重复逻辑，移除无人读取的频率统计及未调用的内部函数。LRU 淘汰继续使用最近访问时间，并有针对同一分片的回归测试。没有识别出能在保留现有行为的前提下再删约三万行的代码。

使用真实服务在标准 TCP 和 gnet 上各比对 1,930 条请求，核对 RESP 类型、内容及命令错误；无序集合按成员比对，带时间流逝的结果按区间检查。初跑五条相对过期条件依赖同一毫秒的执行时机，拉开两个到期时刻后，3,860 对响应全部符合预期。下节的亚秒 TTL 缺陷另有逐毫秒的验证。

## 历史修复与可执行属性

| 提交或证据 | 核对的行为 | 测试位置 |
|---|---|---|
| `9aadbea` | 静态键空间在不同插入顺序、过滤条件和每页数量下完整枚举，键只出现一次 | [SCAN](../../internal/command/scan_property_test.go) |
| `b7d5bf6`、`bf6da5f`、`538be84` | 普通写入持有执行门锁时，INFO、SELECT、普通 PING 和订阅中的 PING 保持各自连接语义 | [连接命令](../../internal/server/observer_property_test.go) |
| `7c66281` | Windows PowerShell 管道中的多字节连接名可从输入写入配置，并在 UTF-8 输出中读回 | [工作台](../../scripts/test_workbench_persistence_properties.py) |
| `082dba7` 迁入的回归样例，`89a80f6`、`622e16d` 后的入口 | 回收请求缓冲区后，键值、重命名和 WATCH 版本仍与参考模型相符；重开后，各 Stream 消费者只能读取属于自己的未确认条目 | [键与消费组](../../internal/database/value_history_property_test.go) |
| `ddea143`、`b758427`、`461e028`、`ec5545f` | 3 个逻辑库、4 组历史、40 次打开：恢复状态与模型一致，快照期间删除的键不会因切回 WAL 而重现；主端发布的维护策略字节与开关一致 | [模式切换](../../internal/database/persistence_mode_property_test.go) |
| `f835472`、`787adf8`、`e9146ba` | 文件配置与环境变量共同决定两个开关，遍历 162 种组合；管理端局部编辑保持未指定的值，恢复过程可重复执行 | [服务端](../../config/config_test.go) · [工作台](../../scripts/test_workbench_persistence_properties.py) |
| `9f268c9`、`53ffbf4` | 30 对快照代次验证恢复选择；跨分片的 14 个分块边界验证活键、二进制值和绝对到期时间 | [代次](../../internal/database/snapshot_generation_property_test.go) · [分块](../../internal/database/snapshot_capture_history_test.go) |
| `e36cf19`、`fbe080e`、`0578708` | 缺失的数据根和失效的 WAL 权威记录必须被拒绝，已打开的复制源每次拉取都重新核对 | [Linux 复制源](../../internal/gologreplica/source_authority_property_linux_test.go) |
| `4655c70` | 5、19、48 行三种数据规模及三种旧编码，验证原生缓冲区释放后及离线重开后键和值仍完整 | [原生缓冲区所有权](../../internal/gologreplica/borrowed_recovery_linux_test.go) |
| `622e16d` | 18 种旧存储与新恢复来源的组合验证启动拒绝、权威数据优先级及旧文件保留 | [退役存储](../../internal/database/retired_storage_property_test.go) |
| `12e0aa7`、`f4db412`、`ae87864` | 用逐事件模型和排序样本核对速率、分位数；换行符变化保留数值但改变原始字节摘要；复用同一个 IRP 时保留时间窗内的候选磁盘事件 | [诊断数据](../../scripts/test_golog_history_properties.py) |

临时修改三个实现细节，分别去掉重命名键的复制、WATCH 键的复制、Stream 历史读取的消费者过滤。三次都触发了新测试。原生 ETL 解码、历史采集和异常断电的所有交错仍需单独证据。已退役的 LSM 和在线 Rust 内存后端只能在其历史版本上执行专用回归。

## 证明与反例

- **排序区间。** Z3 对 `normalizeRange` 和 `zRangeLocked` 的整数模型检查五项命题：名次集合与请求相等、每步访问正确元素且不越界、遍历恰好在区间长度处结束，以及 32 位与 64 位索引运算不会溢出。五项否定命题均不可满足。前提是分片读锁期间索引有序且长度稳定。实际 Go 方法另通过不同方向、同分成员、负名次和有无分数的参考序列比对。证明范围止于名次和索引运算。输出数组容量计算、内存分配与锁实现未纳入模型。[Z3 模型](../../tests/formal/zrange.py) · [实现对照](../../internal/database/zset_range_test.go)
- **配置提交与恢复。** 对 4 种持久化模式的 12 种有向切换穷举了 84 个可达模型状态。每个正常恢复终点的配置与 SQLite 登记一致；发布日志、替换配置、提交 SQLite 及恢复中再次中断均在模型内。前提是单编辑者、SQLite 提交和单文件替换各自原子，而且先前完成的发布在进程中断后仍按顺序可见。断电造成的写入重排、文件损坏和 I/O 错误超出这一模型。Windows 实现测试遍历 36 个日志存在的中断点，连续调用两次恢复。[状态模型](../../tests/formal/persistence_edit.py) · [磁盘恢复测试](../../scripts/test_workbench_persistence_properties.py)
- **过期时间。** 原实现在换算成秒后判定是否过期，导致一个还剩 999 ms 的活键返回 `-2`。现先以毫秒判断是否过期，再换算返回单位。虚拟时钟从剩余 1,000 ms 检查到 0，再前进 1 ms，区分活键、永不过期的键和已过期的键。[TTL 回归](../../internal/command/ttl_property_test.go)

## 运行结果

| 环境 | 结果 |
|---|---|
| Windows x64，Go 1.25.8 | 根模块全量竞态测试与 `go vet ./...` 通过。 |
| Windows x64，Rust 1.89 | 15 个原生单元测试全部通过。 |
| 本机隔离的 Linux x64 虚拟机 | 使用从当前源码构建的 Rust 动态库和维护器。15 个 Rust 测试通过。Go 复制包 33 项顶层测试通过，1 个子进程夹具按设计跳过独立入口，父测试已运行两个崩溃场景。WAL 短写回滚在 std 和 gnet 下均通过。Linux 执行范围为复制包和短写集成测试。 |
| Windows Python 3.12，含 Textual | 运行 56 项，55 项通过，1 项 Linux 符号链接用例跳过；Unix 专用的 Redis Cluster 夹具单独排除。 |
| 其他平台 | 本轮没有在 macOS 上运行。 |

## 复验

在已构建 Rust 恢复库与维护程序的仓库根目录，可运行以下 PowerShell 命令。方法基准可独立运行。TCP 原始六轮数据、方法基准文本和固定基准提交的复验脚本存在本机 `logs/zrange-verification-20261211/`。

~~~powershell
$env:KERNIVA_ENGINE_LIBRARY = (Resolve-Path bin/kerniva_engine.dll).Path
$env:KERNIVA_MAINTAINER = (Resolve-Path bin/kerniva-maintainer.exe).Path
go test -race ./... -count=1 -timeout=240s
go vet ./...
cargo test --locked --offline --manifest-path kerniva_engine/Cargo.toml
go test ./internal/database -run '^$' -bench BenchmarkZRangeRankWindow -benchmem -cpu 1 -count 5
python -B -m unittest discover -s scripts -p test_workbench_persistence_properties.py
python -B -m unittest discover -s scripts -p test_golog_history_properties.py
uv run --isolated --with z3-solver==5.5.0 python tests/formal/zrange.py
python -B tests/formal/persistence_edit.py
~~~

采集机另有本地复核脚本 `logs/zrange-verification-20261211/replay.py`，需要同批原始记录，不随仓库分发。
