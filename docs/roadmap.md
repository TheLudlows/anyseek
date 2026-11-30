# 后续路线与验收证据

**简体中文** · [English](roadmap.en.md)

核对基线：2026-11-17 主干 `bb53b80`；本轮分支的 Catalog 持久化调整与验证见下表。本文集中维护剩余工作和证据入口；当前能力见[功能与边界](features.md)，实现见[架构](architecture.md)，接口与资源限制见[服务指南](../anyseek/src/server/README.md)。合入不等于发布或完成性能验收。

## Origence workspace 自动路由（2026-11-17）

租户命名空间独立校验为 `^[a-z0-9][a-z0-9_-]{0,62}$`，支持业务 UUID；集合名继续采用
原有小写字母开头规则。Catalog 目录、SQLite 严格重开、服务备份路径校验、HTTP、SDK 和
控制台使用一致的命名空间规则。Origence 直接传 tenant UUID，并将 workspace 映射为
`ws_<无连字符 UUID>`，由宿主首次使用时创建集合，不新增租户注册、租户 Key 或映射表。
`/api/v1/live` 保持公开；携带 `apikey` 时验证服务凭据，支持无预置集合的宿主启动检查。

Linux / Rust 1.99.1：Catalog 测试 21 项通过（另 1 项子进程 worker ignored）；正常
服务测试 27 项通过；无默认特性 all-targets check、正常服务构建、生产 lib/bin Clippy 通过，
Clippy 保留已有告警。控制台测试 38 项及 build、Rust/console 边界检查、Python SDK 编译通过。
使用本次正常生产二进制与 Origence 联调，8 项真实引擎契约和 HTTP/stdio MCP 验收通过，
包括首次建集合、数字开头 UUID、隔离、发布未知结果恢复和进程重开。
本轮未执行 Windows 本地构建或真实云 S3 验收；下节结果保留原批次范围。

## Catalog 与服务认证职责收敛（2026-11-17）

基于 master `bb53b80`。集合、备份归属和管理回执继续使用 SQLite；删除租户注册及
租户 Key 签发、持久化、撤销和认证。用户认证及权限由 Origence／网关完成，AnySeek
仅校验进程配置派生的服务凭据，保留可信租户命名空间。

- Catalog 7 只保留 `catalog_meta`、`catalog_collections`、`catalog_backups`、
  `catalog_operations` 四张表。集合变更与管理回执在同一短事务提交；备份归属、代次回收、
  历史管理 ID 隔离和完整服务恢复保留。不维护 Catalog 原生日志，也不保存 master 验证材料。
- 数据接口要求 `apikey` 服务凭据和 `X-AnySeek-Tenant`；租户不需要注册。删除
  `/api/v1/tenants`、`/api/v1/apikey`，集合列表统一为 `GET /api/v1/index`。管理回执查询
  有租户头时按命名空间查找，缺省用于服务级操作。错误凭据、缺失或重复租户头在 body 前拒绝。
- 控制台只选择租户，通过上游登录会话访问网关；服务凭据只在网关或本地 Vite 代理进程中。
  待确认操作的连接指纹按来源和命名空间隔离。
- S3 authority schema 3 与备份快照 2 保持原协议，和 Catalog 共用 `metadata.sqlite`。
  存储契约、严格已有库打开、减少重复上传预留/登记 SQL 及 IO 后退休复核继续保留。
- 目标恢复服务使用自己的 master 凭据配置。支持的持久化格式见[存储协议](storage.md)。

Linux / Rust 1.99.1 验证：

| 检查 | 结果 |
| --- | --- |
| 默认 core 精确清单 | PASS：212 项 |
| 无默认特性 Catalog / 服务层 | PASS：20 / 35 项；另有 1 项子进程 worker ignored，由父测试调用 |
| 无默认特性 all-targets check、生产 lib/bin Clippy | PASS，Clippy 保留既有告警 |
| 本地 HTTP 全部语义与显式故障 | PASS：启动、base、temporal、history、ingest、indexer、服务认证和命名空间 |
| 本地及 S3 fixture 集合回收 | PASS：备份保护、代次隔离、物理回收、迟到对象和重启 |
| POSIX SIGTERM 关闭 | PASS：断连后 owned 写入、消费者、root owner 和原 ID 重开；显式 info 日志核对完成 |
| S3 fixture 全套（fault-injection） | PASS：8 阶段，含六组冷缓存语义与检查点/备份/恢复 |
| 控制台 | PASS：38 单元测试、13 模拟网关浏览器测试、10 真实服务浏览器测试和生产构建 |
| 静态边界与 S3 runner UT | PASS：三个边界检查、语义套件入口 UT、Python 编译和新增 SQL 模块 rustfmt |

未执行 Windows、真实云端 S3、生产容量或断电验收，不据此推定吞吐或 P99 改善。
原有全目标 Clippy 的生命周期测试 `async_yields_async` 问题不计为通过。

## 检索配置与诊断切片（2026-11-17）

基于 master `6614bbf`，为 Origence 接入补齐 analysis 配置摘要与查询诊断。
保留已有版本、容量、embedding_space_id、消费进度及排名贡献；新增关联 ID、明确的
模式/时间边界和内容无关的错误标记，不修改检索排序、持久格式或授权规则。
服务端新回归验证请求/正文关联、错误响应、独立请求 ID 和自定义词表脱敏，并加入
core 服务检查。Linux / Rust 1.99.1 本地验证：

- `cargo check --locked --no-default-features --bin anyseek_server` 通过。
- `cargo test --locked --no-default-features --bin anyseek_server -- --test-threads=1`：34 项通过。
- 默认特性 `cargo test --locked --bin anyseek_server diagnostic_tests -- --test-threads=1`：2 项通过。
- 无默认特性服务构建通过；脚本 UT 1 项通过。新模块使用已安装的 Rust 1.98 rustfmt 格式化。
- 与 Origence `dcde761` 上的诊断切片真实联调：8 项合同、HTTP/stdio MCP、Run 关联/重试/重开通过。

以上为本地检查，既有编译告警保留；未执行 Windows、真实 S3、生产容量或断电验收，
不作为检索效果或吞吐改善证明。

## 当前优先项

### 检索诊断复核修复（2026-11-17）

基于 `88ab7c1`，查询诊断升为 v2，增加当前集合 embedding_space_id 的 SHA256，
未配置为空值。它独立于原生分析摘要，可由调用方在每次查询时核对同维度的空间变化；
原始标识不进入诊断，向量来源校验仍由调用方负责。
Linux / Rust 1.99.1：无默认特性服务测试 35 项、默认特性诊断测试 3 项及服务构建通过；
新用例用真实路由验证两种相同维度、相同分析配置但不同空间的摘要不同。
保留原生包格式与分析摘要定义，未改变排序或授权规则。

### 固定查询切点与本地写入确认

[#280](https://github.com/TheLudlows/anyseek/issues/280) 跟踪普通全文、向量和混排的固定切点，以及本地无归档集合的统一写入确认。当前接口以 [Record 契约](record-model.md) 为准。写入与检索的同快照对照、延迟变化及资源验收缺口记录在该 Issue。

在线 checkpoint 的并发追赶与短暂停写方案仍需在代表性设备上比较。优化后的原生批量提交也仍需与可查增量路径比较。较早的 W1–W5 决策和原始测量索引见[历史记录](https://github.com/TheLudlows/anyseek/blob/0d1ac406059e9fa4517934fe0fd9998fc0e1e415/docs/roadmap.md#写入流程简化2026-11-07)。

### 其余验收工作

| 顺序 | 工作 | 已有实现与下一步 |
| --- | --- | --- |
| 1 | 写入成本与轻量可见发布 | 普通写使用成功前缀增量规划，并可将多个独立写入合并持久化；#203 新增 WAL 支撑的可查全文增量、后台原生物化，以及 WAL 前全文/组件工作区预留。继续测真实持久盘、单条写、切段、维护与背压成本，旧测量不能直接描述当前写入路径 |
| 2 | 本地统一写入确认与索引追平 | 本地无归档集合在 WAL 持久化并发布可查提交后返回批量写入、导入和整组替换回执。验证真实混合负载、固定旧读者、更新和删除、补向量与过滤。原生 fallback、checkpoint 和切段可能等待 I/O |
| 3 | 查询辅助成本与锁范围 | 已有有界候选、部分纯全文路径释放组件锁及身份映射/计数优化；#203 将原生 I/O mutex 缩至同一物理目录。继续测语料统计、physical_versions、多集合进展及 Hybrid/字段排序锁范围，不以目录微基准代替服务吞吐或 P99 验收 |
| 4 | 持续运行与容量 | history trim、过期回执 GC、WAL/对象 GC、删除集合代次回收及 #184 文件库存修复已有实现。验证长保留窗口、大正文/高维向量、混合读写、冷恢复、删除重建和备份保护，不以提高上限代替验收 |
| 5 | 组合资源隔离 | 验证热点集合、冷恢复、慢 I/O/慢输出及 Busy 时其他集合与控制入口仍可服务；同时观测 State、派生索引、对象缓存和备份占用 |
| 6 | 发布验收 | 固定候选 SHA 跑 Linux/Windows 完整矩阵；真实 S3、系统/文件系统崩溃、断电及跨 AES 分别记录执行结果，快速 CI 不能替代 |

正文按查询选定的记录版本回读，并按请求字段复制。远端读取层重写与向量算法替换仍是独立工作。部署见[服务指南](../anyseek/src/server/README.md#构建与启动)和[控制台](../console/README.md#构建与部署)，关闭所有权见[架构](architecture.md#服务关闭)。

## 验收证据

| 主题 | 证据入口 | 适用范围与缺口 |
| --- | --- | --- |
| 全文有界候选 / #153 | [候选对照](../benchmarks/lexical-candidates/README.md) | #190 验收材料已合入，比较 #178 精确前后版本；历史语义测试、本次定向复核与性能证据分别记录。历史分配摘要缺起止计数器，不能完全还原当时原始计数，不代表当前主干整体性能 |
| 写入成本 / #191 | [复现](../benchmarks/write-cost/README.md)、[报告](../benchmarks/write-cost/REPORT.md) | #197 的 tmpfs 矩阵覆盖同步/异步、新增/补向量/替换/删除、切段、CPU/分配及重开回执；真实磁盘因共享空间耗尽中断。报告中“当前主干”仅指其固定测量 SHA，早于 #198/#200/#201，剩余瓶颈须重新核对 |
| 查询辅助工作 | [查询成本](../benchmarks/query-cost/README.zh-CN.md) | 保留 CPU/分配、退化样本与持续读写测量，未因此完成 #155 全部验收 |
| 查询并发发布 | [发布等待与尾延迟](../benchmarks/query-503/README.zh-CN.md)、[期限复核](../benchmarks/query-503/REVIEW.zh-CN.md) | #199 已合入发布交接等待与原请求期限保护；报告按版本、负载模式区分，服务响应头后超时可能表现为传输错误 |
| 原生目录 I/O / #203 | [目录隔离实验](../benchmarks/native-io/README.zh-CN.md) | 固定前后版本、真实 atomic write/sync 的诊断负载；支持消除无关目录间的 mutex 等待，不证明端到端吞吐、Busy 或 P99 改善。Windows、release 与代表性持久设备仍需独立验收 |
| 向量 Segment 所有权 | [前后对照](../benchmarks/vector-segments/README.md) | #111 的结构整理与行为证据，不宣称性能收益 |
| 单机性能和恢复 / #229 | [复跑入口及证据](../benchmarks/single-node/README.zh-CN.md#共享宿主机验收结果) | 共享宿主机三档限时装载、等量操作测量、同版本重开、备份复制件恢复及 Origence 自动归档切点重放。 |
| 同机在线维护隔离 / #237 | [复跑入口及证据](../benchmarks/maintenance-isolation/README.zh-CN.md) | 小型真实 HTTP 对照，按运行证据确认索引构建、派生缓存压实、回收与邻居读请求重叠。 |
| 容量及异步对比工具 | [容量探针](../benchmarks/capacity/README.zh-CN.md)、[异步协议](../benchmarks/capacity/ASYNC-PROTOCOL.zh-CN.md) | 证据范围限于固定语料和所测负载 |
| 文件库存 / #183 | [#184](https://github.com/TheLudlows/anyseek/pull/184)、[存储协议](storage.md#本地-segment-与共同视图) | 私有构建先有界合并、引用感知 GC 再收集库存，保留 1,024 文件上限。历史 4,000 条约 8 KiB 正文的 8 项回归及原故障库续写到 5,000 条不算当前提交重测，也不等于完整容量或真实 S3 验收 |

每份报告以自己的源码 SHA、二进制指纹、语料和环境为准，不汇总不同版本冒充当前性能。历史阶段计划、累计用例数和合入流水账通过 Git 历史、PR 与 CI 查阅。本地命令、真实 S3 与[完整矩阵](development.md#完整验收)统一见[开发与验证](development.md)。

尚需实际环境证据：真实云 S3 endpoint、系统/文件系统崩溃、硬断电、手工跨 AES 以及长期持续运行。fixture、进程 kill/exit、fsync 调用和编译通过均不能替代这些验收。

## 容量与架构边界

完整逻辑 State 仍驻内存，集合可承载的数据量受内存、检查点和日志字节等预算约束。有限准入和显式缓冲预算不是全进程 RSS 或全磁盘硬上限。默认服务共用 SQLite authority 及其校验对象缓存；多 authority、物化索引和独立备份仍需整体评估。

回执默认最早两日后具备回收资格，另受重试窗口、认证 history floor、epoch、读者与备份保护约束，不是固定清理期限。不能通过删除窗口内回执解除容量限制。S3 模式必须同时保留 metadata.sqlite、SQLite WAL 与 owner 锁文件，不能只凭 bucket 重建权威；SQLite 首版不提供跨主机 HA 或权威卷丢失零 RPO。

超大 collection 分片、自动 split/merge、跨主机 HA、直接远端 Directory、预取与自动调度按实际容量需求后置。#107 的 Catalog/Generation 研究 PR #110 已关闭，只有实际负载证明确有瓶颈时再启动测量。不预设统一内部水位、UUID 替换 Operation ID 或重建执行框架。来源、关系和记忆策略在应用层；模型推理、解析切块、Embedding/Reflect、SQL/JOIN、完整图语言和旧格式迁移不进入本轮。
