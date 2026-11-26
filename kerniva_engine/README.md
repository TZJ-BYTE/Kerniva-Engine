# Kerniva Engine

Rust 库回放 Go 持久化日志，服务启动时将恢复结果交还给 Go。独立的 `kerniva-maintainer` 进程为封存日志生成快照并回收快照覆盖的文件。

## 构建与测试

从项目根目录执行。最低需要 Rust 1.89，Windows 还需要与 Rust target 匹配的链接环境。

~~~sh
cargo build --release --manifest-path kerniva_engine/Cargo.toml
cargo test --manifest-path kerniva_engine/Cargo.toml
cargo clippy --manifest-path kerniva_engine/Cargo.toml --all-targets -- -D warnings
~~~

根目录的 `scripts/build.ps1` 和 `scripts/build.sh` 会将原生库、维护程序及 Go 服务放到 `bin`。Go 运行时可通过 `KERNIVA_ENGINE_LIBRARY` 指定原生库路径。各平台的动态库分别为 `kerniva_engine.dll`、`libkerniva_engine.so` 和 `libkerniva_engine.dylib`。

## 恢复接口

C ABI 声明见 [kerniva_engine.h](include/kerniva_engine.h)。

- `kerniva_golog_recover` 加载已发布的快照和后续日志，返回最后提交序列和活跃日志有效前缀的字节数。通过 `kerniva_golog_recovery_next` 逐项读取恢复的数据。
- `kerniva_golog_delta_open` 从指定的封存日志区间恢复增量，并返回是否需要在应用增量前清空已发布视图。通过 `kerniva_golog_delta_next` 分块读取增量。
- 读取结束后调用对应的 `*_close` 关闭句柄，并用 `kerniva_buf_free` 释放 Rust 返回的数据和错误缓冲区。

## 维护程序

将 `--data-dir` 设置为包含 `db_*` 子目录的 Go 日志根目录。`--once` 执行单轮维护。其他参数见 `kerniva-maintainer --help`。

维护程序将封存日志回放到快照，原子更新 `CURRENT` 后回收已覆盖的旧快照和日志段。可使用 `--retain-covered-segments` 为副本的增量恢复保留一段连续的封存日志。活跃日志由 Go 写入端管理。
