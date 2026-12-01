# 四路召回质量和开销

**简体中文** · [English](README.md)

本基准通过正式 HTTP API 比较事件时间、全文、精确向量和一跳关系召回。默认夹具沿用 #224 先导试验的 200 条合成记录、8 个运维问题和 32 条作者分级标注，向量、时间和图关系均为人工设计。它用于核对接口、候选证据和评测脚本。真实用户相关性使用另行独立评审的业务语料评估。

## 运行

```sh
python3 -B benchmarks/four-channel-recall/measure.py --validate-only
python3 -B benchmarks/four-channel-recall/test_measure.py
cargo build --locked --release -p anyseek --bin anyseek_server
python3 -B benchmarks/four-channel-recall/measure.py \
  --binary target/release/anyseek_server --binary-revision "$(git rev-parse HEAD)" \
  --out target/four-channel-paired
```

正式运行需要 Linux 和 `taskset`。提供构建二进制所用的完整源码 SHA。脚本另记录二进制、运行器及传输脚本哈希。运行器启动独立的本地回环服务，向新库分段写入，等提交、全文和向量水位追平后构建两个认证投影。用 `--data-dir` 在被测文件系统指定新数据路径。`--rounds 0` 只做质量评估。默认 64 轮串行计时，固定合成集每个入口测 512 次。

要测目标并发，可加入 `--load-rounds 64 --load-repeats 2 --clients 8`。用 `--cpus`、`--tokio-workers` 和 `--rayon-workers` 匹配目标部署，默认使用两个可用的服务 CPU 和每个运行时两个工作线程。`--client-cpus` 可将客户端放在独立 CPU 上。闭环负载每个客户端同时最多一个请求。每条路由分别暖机和测量，成对轮次反转顺序。报告 p50/p95/p99、成功吞吐、状态和错误码分布、服务进程 CPU 和 RSS 采样。CPU 增量按每次尝试计，RSS 增量比较同一热进程内的窗口采样峰值，包含进程保留内存。资源测量的粒度受 CPU 系统计时和 RSS 采样影响。

## 阅读证据

- `metadata.json` 保存输入、请求配置、CPU、二进制身份及数据路径。`queries.jsonl.gz` 保存每次状态、延迟、切点、候选 ID 和通道证据。结果目录也保留冻结语料与 qrels。
- `summary.json` 保存逐题状态和错误码，以及指定截断位置的宏平均 Recall、nDCG 和 MRR。失败请求按空排序计入。逐题报告未评审命中数。合成夹具中未列出的结果是干扰项。外部标注输入的未评审命中得分为零，Recall 分母为已评审正例。
- 串行配对比较同题同轮的实际执行入口，包括为时间加全文或向量、两路增加到三路、三路加关系。普通全文/向量到三路的差值包含路由和混排差异。独立关系 API 返回路径，质量对照在客户端以公共范围筛选种子、声明与成员，再排序成员 ID。
- 四路的质量消融逐路将 RRF 权重置零。服务仍执行零权重通道。资源阶段比较实际执行入口。失败计入全体尝试延迟，也与成功延迟和可用配对分开计数。

## 真实相关性和目标负载

冻结一套在授权范围内、能够代表目标部署的真实语料。保留原始事件时间和独立核验的关系事实。在评审前固定共同的向量模型和单个正向分析词抽取规则。合并各路候选后随机排序，隐藏通道和排名，通过至少两名评审独立给出 0–3 分。保留分歧、裁决和覆盖率。未评审项保留未评审状态。

`--dataset dataset.json` 接受 `anyseek-224-recall-external-v1` 格式，其中包含 `provenance`、`embedding_space_id`、`cutoff`、`records` 和 `queries`。行结构可参照合成试验输出的 `corpus.jsonl.gz` 和 `queries-qrels.json`。记录的范围值为 `["live"]` 或 `["foreign"]`。查询含半开时间窗、一跳选择器、单个正向分析词和查询向量。使用 `--validate-only` 检查输入结构。

要先收集盲评候选，再填写 qrels，请在上述命令中加入 `--dataset dataset.json --pool-only` 并使用新的输出目录。此模式实际执行与评分阶段相同的各路质量查询，不运行计时阶段，允许查询没有 qrels。只有全部请求成功才会输出去重且可复现乱序的 `review-pool.json`。只将这个评审文件交给评审者；保留实际通道与排名的 `queries.jsonl.gz` 用于审计，不提供给评审者。裁决后填入 `qrels`，每题至少一条正标签，去掉 `--pool-only` 再跑一次。0 分表示已经评审的干扰项。比较得分前，核对 `corpus_sha256`、`query_inputs_sha256` 和 `request_manifest_sha256` 都与评审文件一致。

[MIRACL 质量数据](../capacity/README.zh-CN.md)提供文本标注。[Origence 配套夹具](../single-node/README.zh-CN.md)覆盖合成归档与应用流程。真实业务正文、原始事件/关系事实及独立标注齐备的授权语料仍需另行提供。按部署选择数据量、流量偏斜、并发度和存储介质。当前测量为热态、只读的本地集合和精确向量召回。含并发写入或指定到达率的生产负载需单独测量。
