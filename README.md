# ConfigLoom

ConfigLoom 是用 Java 21 编写的单节点配置中心。应用按租户、环境和应用三个作用域读取已发布的有效配置。每个键携带获胜层、定义摘要和引用来源。订阅客户端可在断线后继续使用持久游标，撤销会把历史材料重新发布成一个新修订。

存储默认使用 v2 布局：每个作用域的层按内容摘要只存一次，修订帧引用层摘要，未改层不随发布次数重复占用字节。打开 v1 数据目录会自动就地升级，修订号、回执、文档摘要和待确认 offer 的身份保持不变；升级中断后重开会得到一套完整可用的数据。`storage.format=v1` 可保持旧布局写入。

## 运行

需要 Linux、JDK 21、Bash，以及支持文件和目录同步、同目录原子替换的文件系统。服务和客户端只用 JDK 标准库，默认在 `127.0.0.1:7490` 监听。启多个进程时，每个权威进程独占各自的数据目录。

```bash
bash scripts/build.sh
java -jar build/configloom.jar config/server.properties
```

在另一个终端读取状态。示例使用环回服务和默认配置的两个租户。

```bash
cli=(java -cp build/configloom.jar configloom.ClientMain http://127.0.0.1:7490)
"${cli[@]}" health
"${cli[@]}" head east
"${cli[@]}" draft east 0 samples/seed-edits.json
# 将命令输出的 draft 摘要传入后续操作
"${cli[@]}" preview east DRAFT
"${cli[@]}" activate east 0 first DRAFT
"${cli[@]}" get east prod api
"${cli[@]}" explain east prod api timeout
"${cli[@]}" watch-once east prod api local-api /tmp/configloom-applied.json
"${cli[@]}" revoke east 1 back-to-empty 0
```

发布用显式前驱修订。若提交成功后回执丢失，用完全相同的租户、请求标识、前驱和参数重放。每个租户独立编号，初始空材料为修订 0。草稿存在有界暂存区，重启或被淘汰后可用同一材料和前驱重新创建，摘要稳定。已提交命令有持久收据，能够在没有草稿时重放。

`storage.format` 取 `v2`（默认）或 `v1`。v2 进程打开 v1 目录时先校验再重写为层去重的 v2 日志，提交标志生效前 v1 仍是权威，中断后重开继续或完成升级，已发布修订不丢。v1 进程拒绝打开 v2 目录。

## 配置与订阅

- 作用域优先级为应用覆盖环境、环境覆盖租户。SET null 是可见的 JSON 值，MASK 有来源且隐藏低层值，DROP 会移除当前层定义。
- 模板只引用同一上下文的获胜键。整项 `{{key}}` 保留标量类型，混合文本按规范文本渲染。数组和对象允许作为字面值。模版图中的掩蔽、缺键、非标量、环及超预算会使候选被拒绝，仓中保留逐上下文的解释。
- 条件读取的 ETag 表示有效文档摘要。它包含类型、来源和掩蔽标志，激活号由独立响应头返回。来源从应用层改回环境层时，即使值相同，摘要也会变。
- 订阅绑定完整上下文。代理先持久化 offer，客户端收到内容并持久应用后才 ACK。重新连接时返还原目标修订与摘要。最新 ACK 可重放，过期令牌不会推回水位。无待确认时允许合并中间修订。两个观察客户端可按不同速度收敛。
- 同步失败后，相关发布目录或观察流会进入需恢复状态，客户端从旧地址或新入口重新连入同一权威进程时可按原身份重试。代理仅供同一机器的受信配置组件使用，数据采用自有的合成配置。
- `java -jar build/configloom.jar relay http://127.0.0.1:7490 7491` 启动独立的无状态 v1 入口。可启第二个入口并换连接，令牌和游标由同一权威服务保存。

## 第二轮可执行交付

```bash
bash scripts/test.sh
bash scripts/demo.sh
bash scripts/bench.sh 500 1000
```

测试覆盖图、来源、候选校验、幂等、断线、并发 CAS、等待竞态、真正子进程终止后的恢复、v1 存量、v1 到 v2 的升级与中断续跑、层去重的字节增长上界。演示实际启动一个权威进程和两个入口，展示两个租户各自观察、重连重放原 offer、撤销后的来源和新游标。基准测量兄弟上下文读取、单叶子发布复验、空闲观察持久写、唤醒和并发发布强制同步。各基准同时核验响应及实际状态。

使用 `StorageMain` 验证停止或隔离复制的存量，v1 与 v2 目录自动识别。它可报告不完整历史尾、忽略的观察临时文件、各租户 head 和已应用或待观察计数；v2 另报告层记录数与未被引用的孤儿层，并可脱机求值指定修订。

```bash
java -cp build/configloom.jar configloom.StorageMain verify config/server.properties samples/v1/normal
java -cp build/configloom.jar configloom.StorageMain verify config/server.properties samples/v1/interrupted
```

约定和文件布局见 [协议与磁盘契约](docs/v1.md) 与 [v2 存储格式与升级](docs/v2.md)。样本生成和回读办法见 [样本说明](samples/README.md)。

## 源码入口

| 职责 | 实际入口 |
| --- | --- |
| 目录和作用域 | `catalog.DraftNormalizer`、`catalog.LayerSet`、`catalog.ContextCatalog` |
| 优先级和有效文档 | `resolve.OverlayResolver`、`resolve.DocumentResolver` |
| 图绑定和求值 | `template.TemplateParser`、`template.ReferenceGraph`、`template.ReferenceEvaluator` |
| 发布、撤销和回执 | `release.ReleaseService`、`release.ReleaseValidator` |
| v1 磁盘读写 | `store.RevisionJournal`、`store.ObservationStore`、`store.DataRoot` |
| v2 层存储与升级 | `store.LayerLog`、`store.RevisionJournalV2`、`release.StoreUpgrade` |
| 观察、重放和 ACK | `observe.ObservationService`、`observe.WaitSignals` |
| 进程与 HTTP | `ServerMain`、`ClientMain`、`transport.ConfigHttpServer`、`transport.ConfigClient` |
| 离线核验 | `StorageMain`、`release.StorageAudit` |
