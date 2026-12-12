# 多字段 HSET 的提交隔离

2026 年 12 月 13 日，在 Windows x64、Go 1.25.8 下对比 `5d5e1f1` 和本次按键提交实现，检查一个哈希等待同步落盘时，其他键的读取能否继续。

## 延迟对照

使用本机回环 TCP 和两个逻辑库，配置为 `strong`、`sync`、`noeviction`，分组上限为 8。每种网络入口交替运行新旧版本两轮。测试构建通过 Go overlay 记录服务端事件，按预设序号在真实文件同步前暂停 150 毫秒。对照组照常同步，不暂停。生产代码没有注入开关。

每次写入已存在的哈希，用三对参数更新两个字段，首尾字段同名。收到服务端开始同步的信号后，独立连接在第 2 毫秒发同键 `HGET`，另两条连接分别在第 5 到 145 毫秒每隔 20 毫秒读同库同分片的另一键和另一库的键。逐条核对回复、重复字段末值、另一字段内容、提交序号和同步次数。另有普通 `SET` 对照。共核对 5,760 个计量请求，服务端记录 6,056 条请求，包含初始化和辅助检查。

下表仅统计多字段写入暂停期间的无关读取。每行每版 160 次，P99 为两轮合并后按最近秩计算的客户端收发耗时。

| 网络 | GET 位置 | 旧版 P99（毫秒） | 新版 P99（毫秒） | 旧版 ≥100 毫秒 | 新版 ≥100 毫秒 |
|---|---|---:|---:|---:|---:|
| std | 同库同分片异键 | 148.015 | 0.660 | 60 | 0 |
| std | 异库 | 148.039 | 0.670 | 60 | 0 |
| gnet | 同库同分片异键 | 152.441 | 2.650 | 61 | 0 |
| gnet | 异库 | 152.361 | 2.805 | 61 | 0 |

服务端时间戳显示，旧版 640 次无关读取均在同步返回后生成响应，新版 640 次均在返回前生成响应。两版各 40 次同键读取都等到了同步返回。去掉人为暂停后，同分片异键 GET 的 P99 在 std 下从 1.174 降至 0.911 毫秒，在 gnet 下从 1.507 升至 1.732 毫秒。这台机器同时运行独立的低频写入任务。结果说明慢写对其他键的影响缩小，不能推断磁盘同步变快或吞吐量提高。

## 正确性与复验

- [数据库提交测试](../../internal/database/persistent_hash_test.go)在写日志处暂停，检查无关键可读、同键等待、预算回收、失败回滚、写入顺序和重启读回。批量更新成功时只增加一个日志序号和一次 WATCH 版本。
- [服务层测试](../../internal/server/observer_gate_test.go)单独暂停命令处理，检查跨库 GET、WATCH 冲突和事务入队。
- [过期回归](../../internal/database/hash_deadline_test.go)用虚拟时钟让内存淘汰耗时 2 毫秒。剩余 TTL 为 1、2、3 毫秒时，重复写入已有字段的新增计数分别应为 1、0、0。实现沿用严格大于到期时间才判过期的规则。

按 [README](../../README.md) 构建并配置本机动态库后，可用以下命令验证相同的阻塞关系和数据约束。测试使用提交屏障，不依赖机器达到表中的延迟数值。

~~~sh
go test -race -count=10 -run '^(TestHashExpiryDuringEviction|TestPersistentHash.*|TestSlowHandlerAllowsIndependentGet|TestHashWatchAndQueue)$' ./internal/database ./internal/server
python -B -S -m unittest discover -s scripts -p 'test_golog_soak.py'
~~~

未加计时代码的服务器在 std 和 gnet 下分别运行 16 秒，每秒计划写入 10 次。两次各确认 160 条写入，其中各有 40 条多字段 HSET。强制结束测试进程后，两库分别恢复至序号 80，每种入口核对 70 个最新值。覆盖的是进程退出后的恢复，未模拟整机断电。

~~~powershell
python -B scripts/golog_soak.py --server bin/kerniva-server.exe --library bin/kerniva_engine.dll --network std --rate 10 --duration 16 --heartbeat 5 --crash-restart --out logs/hash-std
python -B scripts/golog_soak.py --server bin/kerniva-server.exe --library bin/kerniva_engine.dll --network gnet --rate 10 --duration 16 --heartbeat 5 --crash-restart --out logs/hash-gnet
~~~
