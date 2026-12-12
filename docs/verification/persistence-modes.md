# 配置增量日志与全量快照

在 `config.yaml` 中按需设置 `go_log_enabled` 和 `snapshot_enabled`，重启主库生效。每个开关都可以单独设置。Go 主库默认开启 Go 增量日志、关闭独立的全量快照，因此要在默认日志基础上增加快照，只需写 `snapshot_enabled: true`。下面的例子关闭日志，每 60 秒保存一次全量快照。也可以用 `KERNIVA_GO_LOG_ENABLED`、`KERNIVA_SNAPSHOT_ENABLED` 和 `KERNIVA_SNAPSHOT_INTERVAL_SECONDS` 覆盖同名 YAML 字段。

```yaml
storage_backend: go-log
persistence_enabled: true
go_log_enabled: false
snapshot_enabled: true
snapshot_interval_seconds: 60
```

| 增量日志 | 全量快照 | 写成功和重启恢复的含义 |
|---|---|---|
| 关 | 关 | 只写内存。在新数据根目录上不会创建增量日志或快照。重启为空，期间的改动不会写回先前的持久化数据。 |
| 开 | 关 | 在 `persistence_durability: sync` 下，日志批次同步完成才确认写入。从原有恢复基线和后续日志重建。配套 Rust 维护器即使已启动，也会跳过创建新快照和回收日志。 |
| 关 | 开 | 写入先在内存中生效。主库按周期保存并在正常关闭时再保存一次。强杀后恢复最后完整发布的快照，其后确认的写入可能丢失。从空目录或已发布的独立快照启动无需 Rust 动态库。 |
| 开 | 开 | 每次写入沿用日志的确认规则，主库同时生成独立的内存快照。崩溃重启优先恢复日志，包含最新一次快照以后的已同步写入。 |

默认快照周期为 300 秒。`persistence_enabled: false` 关闭两个新路径。原有配置如省略两个新开关，仍使用 Go 日志，另起的 Rust 维护器仍能生成日志整理所需的快照。复制继续消费 `go-log-v1` 的封存段和 Rust `CURRENT`。只开内存快照的主库没有可供现有副本追赶的增量流。配置主库与外部维护器时应使用同一版本。

运行 `INFO` 可读取 `go_log_enabled`、`snapshot_enabled` 和 `log_maintenance_allowed`。开启独立快照时还会显示实际周期。独立快照放在 `data_dir/go-snapshot-v1`，一个文件覆盖所有逻辑库，包含数据类型和到期时间。写文件期间主库可以继续服务；在内存中捕获一致视图时需要短暂锁定数据库，锁持有时间随数据量变化。发布前同步文件并原子改名，保留最近两代。最新代校验失败会使启动报错，避免退回旧代复活已经删除的键。

## 在同一数据目录切换

- **日志转仅快照。** 可以直接关闭增量日志并开启全量快照。当 Go 增量日志仍是权威来源时，首次启动需要同版 Rust 动态库来只读恢复各逻辑库。主库在开始监听前发布一份全量快照，再切换权威记录。中断后仍可用同一配置重试。一旦快照成为权威，后续仅快照启动无需动态库。已有双开模式正常关闭产生的完整交接快照，也可直接用于无动态库启动。
- **仅快照转日志。** 对于单机部署，可直接打开增量日志。主库在开始监听前用权威快照为所有逻辑库建立恢复基线，同时保留已有单机增量日志历史。仅快照期间删除的键不会复活。中断后可用同一配置重试。如果该日志目录已用作复制源，需要先保存原日志目录并为源与副本重新建立一致基线。
- **仅日志与双开之间切换。** 两者都以日志为权威来源。关闭独立快照只停止后续发布，仍需保留恢复现有日志所依赖的 Rust 快照及 `CURRENT`。

原有复制源在主库仅靠快照保存数据期间会拒绝新的拉取。要从这份快照重新提供日志复制，先停主库、复制源及维护器，完整备份原数据，将旧 `go-log-v1` 保存到独立位置，保留原处的快照与权威记录。然后开启日志，让新源建立身份，按新历史为各副本重新建立基线。

## 复验

周期快照也在持续流量下做过开关对照。Go 增量日志使用同步确认，测试覆盖 50% 写、95% 读、负载内真实发布、逐窗强杀重启，以及只拿走一个周期快照文件后独立冷读。[八窗读写延迟与恢复证据](primary-snapshot-load.md)

Windows 标准 TCP、Windows gnet 和 WSL gnet 各跑四种配置，共 12 个组合。通过真实 TCP 写入、读取、强杀或正常关闭再启动。纯内存和常规仅快照启动特意指向不存在的动态库。直接从仅日志切为仅快照时，先验证缺少动态库会使首次导出失败且保留原权威，再用同版动态库完成导出。随后强杀进程并在没有动态库的情况下重启，从快照读回两个逻辑库的数据。反向切换时保留旧日志目录，验证仅快照期间新增和删除的键在开启增量日志及强杀重启后维持原状。只开日志时给同版 Rust 维护器发送强制整理请求，封存日志仍在；双开对照在相同命令下确实生成了 Rust 快照。专项单测另覆盖六种数据类型、TTL、删除、损坏的最新代、多逻辑库、建立日志基线时中断以及关闭时的并发写入。

下面以构建后的 Linux 二进制复跑。Windows 使用相同参数，更换为本平台的可执行文件和动态库，并可将 `--network` 改为 `std`。每次指定一个新的空目录名，原始请求、配置、回包和 SHA-256 均可在结果中核对。[真实 TCP 复验脚本](../../scripts/golog_persistence_modes_check.py)

```bash
python3 -B scripts/golog_persistence_modes_check.py \
  --server ./bin/kerniva-server --library ./bin/libkerniva_engine.so \
  --maintainer ./bin/kerniva-maintainer --network gnet \
  --root ./logs/persistence-modes-new
```

### 2026-11-26 默认入口与复制复验

Windows 在新目录直接运行服务端，`config.yaml` 只指定端口和数据目录。启动日志显示 gnet，`INFO` 显示同步 Go 增量日志已开启、独立快照已关闭。在收到 `SET` 的成功回包后强制结束进程，DB 0 的活跃日志为 129 字节。用相同参数重启，`GET` 读回原值。三个已退役的后端配置均在监听前报错退出。只含旧引擎数据的测试目录也被拒绝，原数据文件的哈希、大小和修改时间一致。

Windows 的 std、gnet 各跑了两个开关的全部组合，也验证了同目录切换及 Rust 维护行为。WSL ext4 的一主两从试验中，B 离线时 A 继续推进；B 上线后，DB 0 从快照序号 5 追至 6，DB 1 从 2 追至 3。主库重启后，两个副本又分别追到 DB 0 的 8 和 DB 1 的 3，逐键核对通过。Windows 和 WSL 均完成全量 Go 竞态测试及 15 项 Rust 单测。

同一 WSL 构建通过 gnet 运行了 4 个 10 秒短窗。每窗使用 10 万键、64 条连接和 `sync`，每次同步最多合并 8 个请求。延迟从计划发送计到收完回包。180,000 个请求最终全部成功，其中 18 个在测量窗口截止后返回。

| 负载 | 两窗各自的窗内回包数 | GET p99 范围 | SET p99 范围 |
| --- | --- | --- | --- |
| 50% 写，3,000 请求/s | 29,998、29,993，各投递 30,000 | 1.19–1.20 ms | 6.46–6.67 ms |
| 95% 读，6,000 请求/s | 59,993、59,998，各投递 60,000 | 1.26–1.38 ms | 5.55–6.00 ms |

随即用同一组二进制做了 4 个 65 秒窗，运行顺序为高写、高读、高读、高写。每轮先预热 2 秒，使用 4 MiB 或 30 秒封存、关闭独立快照，未启动外部维护器。表中延迟只统计成功请求。

| 65 秒窗 | 窗内成功 / 计划 | 排空后成功 | 失败 | GET p99 | SET p99 / p99.9 |
| --- | ---: | ---: | ---: | ---: | ---: |
| 50% 写 · 3,000/s · 第 1 轮 | 194,230 / 195,000 | 195,000 | 0 | 553.65 ms | 583.01 / 908.07 ms |
| 95% 读 · 6,000/s · 第 1 轮 | 389,998 / 390,000 | 390,000 | 0 | 1.32 ms | 12.52 / 22.81 ms |
| 95% 读 · 6,000/s · 第 2 轮 | 389,995 / 390,000 | 390,000 | 0 | 1.29 ms | 5.77 / 8.42 ms |
| 50% 写 · 3,000/s · 第 2 轮 | 190,307 / 195,000 | 193,365 | 1,635 | 1,690.31 ms | 1,715.47 / 1,925.19 ms |

高写未通过持续 3,000 请求/s 的验收。第二轮有 785 个 GET 和 815 个 SET 在客户端排队超时，另有 35 个 SET 发出后未及时收到回复。主库提交序号增加 96,478，和发出的 SET 数量相同。高读两轮共 780,000 个请求全部成功，成功请求均在 100 ms 内返回。未跟踪的窗口没有每次磁盘同步的时长。[此前长窗的延迟与排队记录](primary-journal-load.md)

本机 `logs/mainline-retirement-20261126/` 保存默认启动与强杀恢复回执、两种网络的持久化验证、WSL 复制状态，以及 `wsl-load/` 和 `wsl-load-65s/` 下的逐窗结果和复跑脚本。

在 WSL ext4 上的仓库根目录可以为同一组负载建立新现场。`--duration` 是每个测量窗的秒数，预热另计。

```bash
bash scripts/build.sh
run_dir=$(mktemp -d "$HOME/kerniva-accept.XXXXXXXX")
mkdir "$run_dir/bin"
cp bin/kerniva-server bin/libkerniva_engine.so "$run_dir/bin/"
go build -mod=readonly -trimpath -o "$run_dir/bin/kerniva-bench" ./scripts/bench
cat > "$run_dir/manifest.json" <<'JSON'
{
  "benchmark": "bin/kerniva-bench",
  "variants": [{
    "name": "go-log-grouped", "engine": "kerniva",
    "server": "bin/kerniva-server", "library": "bin/libkerniva_engine.so",
    "environment": {"KERNIVA_GO_LOG_GROUP_MAX": "8"}
  }]
}
JSON
python3 -B scripts/thesis-bench-linux.py --run-root "$run_dir" \
  --manifest "$run_dir/manifest.json" --suite acceptance --durability sync \
  --group gnet:50:3000 --group gnet:95:6000 --keys 100000 --clients 64 \
  --rounds 2 --duration 65 --warmup 2 --retries 0 --budget-seconds 600
```
