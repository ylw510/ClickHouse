# PromQL 原生优化器与执行引擎设计

本文是设计提案。下文的目录、规则和执行算子是建议的实现边界。文档中的计划是示意图，尚未接入 `EXPLAIN`。

目标是让 PromQL 自己决定读取方式、窗口计算、向量匹配和聚合策略。执行层实现专用算子，通过 ClickHouse 的 `QueryPipeline` 调度。第一阶段重点降低高基数范围查询的峰值内存，减少中间数组复制和外部溢写。

设计参考 [PR #121216](https://github.com/ClickHouse/ClickHouse/pull/121216) 和 [RFC #136742](https://github.com/ClickHouse/ClickHouse/issues/136742)。原型在 ClockBench D06 的特定外层表达式中融合了两个 `rate` 和加法，外层聚合与 `ceil` 仍可由 SQL 执行。本方案希望同一组算子也能独立执行 `rate(a[5m]) + rate(b[5m])`。

## 架构与职责

```text
PromQL
  → PrometheusQueryTree
  → PromQL 逻辑优化
  → 绑定存储并按需预选序列
  → PromQL 物理计划生成与优化
  → PromQL PipelineBuilder
  → PromQL Processors
  → ClickHouse QueryPipeline / PipelineExecutor
```

| 模块 | 输入与输出 | 职责 |
| --- | --- | --- |
| 逻辑优化器 | `PrometheusQueryTree` → 改写后的查询树 | 校验表达式，推导求值范围和标签语义，安全地下推标签过滤条件 |
| 读取规划器 | Selector → `TimeSeriesReadSpec` | 绑定读取目标、权限、快照和限制，提供读取能力与序列统计 |
| 物理优化器 | 查询树与统计信息 → `PromQLPhysicalPlan` | 选择算法、排序、分区、并行度和融合边界 |
| 执行层 | 物理计划 → `IProcessor` 图 | 创建每个并行流的计算状态，连接端口，处理输入结束与背压 |
| ClickHouse 运行时 | `QueryPipeline` → 结果 | 调度、取消、查询生命周期、进度统计和内存跟踪 |

复用 [`PrometheusQueryTree`](../Parsers/Prometheus/PrometheusQueryTree.h) 作为逻辑表示。保留一份独立的物理计划来表达同一逻辑算子的不同执行算法。构建 Pipeline 时直接组合 Kernel，无需额外的 `FusionProgram`、指令解释器或按表达式组合注册的构建函数。

表函数从 [`StoragePrometheusQuery::readImpl`](../Storages/StoragePrometheusQuery.cpp) 接入。用薄适配层 `PromQLExecutionStep` 把存储子计划的输出接入 PromQL 的 Pipeline，并向外层 `QueryPlan` 提供稳定的结果列。HTTP 查询与表函数共享优化器和执行层，保留各自的结果格式及查询上下文。

## 优化器

### 逻辑改写与读取绑定

1. 复用 [`NodeEvaluationRangeGetter`](../Storages/TimeSeries/PrometheusQueryToSQL/NodeEvaluationRangeGetter.h) 推导每个节点的求值时间、步长和窗口。分别记录输出网格和原始样本读取范围。两侧输出网格相同，并不保证读取范围相同。
2. 复用 [`pushDownLabelMatchers`](../Storages/TimeSeries/PrometheusQueryToSQL/pushDownLabelMatchers.cpp) 的安全条件。保留 `on`、`ignoring`、指标名删除和重复序列异常语义。共享子表达式时还要比较求值范围、`offset`、`@`、标签行为和读取来源。
3. 从 [`StorageTimeSeriesSelector`](../Storages/StorageTimeSeriesSelector.cpp) 提取共享的读取绑定逻辑。由 `TimeSeriesReadSpec` 显式携带目标表、锁和元数据快照、时间边界、所需列、标签条件、权限和读取限制。按表版本处理 `tags`、`time_ranges`、`samples` 和 `recent_samples`，包括 TTL 路由和时间桶边界。
4. 通过存储读取接口生成真实的读取子计划，保留索引裁剪和精确行过滤。原生路径必须执行所有适用的访问检查、行策略和附加过滤。绑定时无法表达某项约束，就在规划阶段排除该候选。权限拒绝和真实执行异常直接向调用方返回。
5. 需要精确基数时，先运行一次 Tags 预选。把选中的 ID 集合、ID 到标签的映射及 Selector 路由一起保存在查询上下文中，Samples 阶段复用同一结果。只命中 ID 集合缓存会漏掉 `timeSeriesStoreTags` 的副作用。短查询先做成本初筛，避免无收益的预选。

### 物理属性和规则

每个算子声明输入要求和输出保证，包括数据布局、求值网格、标签变化、排序键、分区键、状态范围和是否支持部分合并。先检查语义和资源约束，再比较候选计划的成本。第一版按固定顺序应用规则，保留被拒绝的原因供计划诊断。

| 规则 | 成立条件 | 产生的计划变化 |
| --- | --- | --- |
| `SelectOrderedRead` | 存储可以提供所需顺序，或有序归并的代价可接受 | 请求按 `(id, bucket)` 读取，必要时归并多个有序流 |
| `PartitionBySeriesID` | 能按主键的 `id` 前缀划分互不重叠的范围 | 同一 ID 的全部 Part 和 Bucket 交给同一并行分区 |
| `SelectStreamingRange` | 同一序列的数据有序且完整，窗口函数支持增量输入 | 每个分区只保留当前序列的窗口计算状态 |
| `FuseOrderedMergeRange` | 归并输出只供兼容的窗口算子消费 | 直接传递原始样本列区间，省去合并后的 Samples 数组 |
| `MergeCompatibleScans` | 读取目标、快照、过滤和时间范围兼容，能够恢复各自的输入身份 | 合并读取并保留一对多的 Selector 路由 |
| `FuseRangeAggregate` | 聚合能逐条消费完整序列的结果 | 窗口结果直接更新分组状态，复用临时网格 |
| `SplitAggregation` | 状态可合并且归约顺序符合数值要求 | 每个分区计算部分状态，统一合并后再输出 |
| `FuseRangeBinary` | 时间网格对齐，匹配语义受支持，等待区可控 | 将完整的窗口结果送入匹配器，配对后立即执行二元运算 |

排序与分区需要分别验证。按 `id` 分区可以让 `rate` 在本地完成，但左右指标的 ID 不同，无法保证向量匹配也在本地完成。优化器要在共享匹配状态、按匹配键重分区和独立匹配阶段之间选择。

## 执行层

### 数据交换与生命周期

- 存储输入采用 `id`、`bucket` 和 `samples`。先支持本地有序的浮点样本路径，按实际列类型和排序能力判断可用性。分桶版本定义见 [`TimeSeriesVersion.h`](../Parsers/Prometheus/TimeSeriesVersion.h)。
- Processor 内部用只读列视图传递一段时间戳和值。跨 Processor 使用符合端口 Header 的 `Chunk`。初版的完整网格采用 `group UInt64` 和 `values Array(Nullable(Float64))`。缺失值与普通 `NaN` 必须可区分。
- 区分物理序列 ID、向量匹配键和输出标签组。匹配器必须保留左右身份，减法、除法的参数顺序不能由数据到达顺序决定。
- 物理计划保存不可变配置。构建 Pipeline 时为每个分区创建窗口状态和临时 Buffer，仅在确有需要时共享匹配表与查询级预算。跨调用保留的网格和聚合状态必须持有底层列或 Arena 的所有权。
- 遵循 [`IProcessor`](../Processors/IProcessor.h) 的端口协议。`prepare` 检查输入和输出能力，`work` 进行有界计算。下游阻塞时暂停并保留游标。取消时释放等待中的网格、聚合状态和读取资源。

### 有序归并与窗口计算

通过 [`IMergingTransform`](../Processors/Merges/IMergingTransform.h) 归并多个有序输入。对原始时间戳列做二分查找，裁剪到精确时间区间，再把连续样本区间交给 `IStreamingRangeKernel`。复用 [`timeSeriesRateToGrid` 的窗口算法](../AggregateFunctions/TimeSeries/AggregateFunctionTimeseriesExtrapolatedValue.h)，统一计数器重置和窗口外推行为。

```text
同一 (id, bucket) 的多行 → addSamples，过滤 stale marker 后处理重复时间戳
同一 id 的 bucket 变化   → finishBucket，保留跨桶窗口状态
id 变化或全部输入结束    → finishSeries，输出网格并释放当前序列状态
```

不能把 `Chunk` 结束当成序列结束。多个 Part 可以包含相同的 `(id, bucket)`。处理完一个物理存储桶也不代表一个 PromQL 窗口结束。单序列样本上限需要跨桶、跨块累计。

### 两阶段聚合

对于 `sum by(job) (rate(a[5m]))`，每个分区把单序列网格直接送入 `GridAggregateKernel`。按 `job` 保留部分状态，最后由 `FinalAggregateTransform` 合并。多个分区出现相同的 `job` 时，必须合并全部贡献。

```text
有序分区 0 → rate → 按 job 累加部分状态 ─┐
有序分区 1 → rate → 按 job 累加部分状态 ─┴→ 合并状态 → finalize → ceil（如有）
```

`avg` 必须合并总和与计数。外层 `ceil` 只能作用于最终结果。并行浮点求和的舍入差异可能改变 `topk` 排名或比较结果。归约顺序尚无兼容性保证时，整条敏感查询保留现有 SQL 路径。后续再评估精确累加的语义、内存和 CPU 成本。

## 示例：两个窗口结果相加

```promql
rate(a[5m]) + rate(b[5m])
```

假设 UTC 求值区间为 `2026-01-01 10:00:00` 至 `2026-01-01 10:02:00`，步长为 60 秒。每个时间点使用 `(t - 5m, t]`，因此读取范围为当天的 `(09:55:00, 10:02:00]`。毫秒精度下首个可接受的时间戳是 `09:55:00.001`。

初始计划包含两个独立的读取和窗口节点。若两侧是不同的单指标，具有相同的非指标名匹配条件、窗口和输出网格，且能验证默认一对一匹配的唯一性，则尝试合并读取。

```text
初始计划                              共享读取候选

Binary(+)                             Tags 预选 → ID 集合与路由
├── Range(rate)                                   ↓
│   └── Scan(a)                       按 id 分区的有序 Samples 读取
└── Range(rate)                                   ↓
    └── Scan(b)                       各分区执行有序归并和 rate
                                                   ↓
                                      按匹配键配对 → 加法 → 输出
```

下表使用简化的 ID 和示意网格。三个时间点依次对应 `10:00`、`10:01` 和 `10:02`。

| ID | 指标 | 删除 `__name__` 后的标签 | `rate` 结果 |
| --- | --- | --- | --- |
| 101 | `a` | `{job="api", instance="i1"}` | `[1, 1, 1]` |
| 102 | `a` | `{job="api", instance="i2"}` | `[1, NULL, 1]` |
| 201 | `b` | `{job="api", instance="i1"}` | `[2, NULL, 2]` |

匹配器按删除指标名后的完整标签匹配。101 和 201 得到 `[3, NULL, 3]`，最终只输出两个有效时间点。102 没有对应的右侧序列，不产生结果。Tags 只能证明潜在的标签匹配关系，无法证明每个时间点都有有效样本。

初版使用查询级共享匹配表。各分区完成一条序列后才访问共享状态。取出对侧网格后在锁外计算，释放等待区的网格并保留重复输入检查所需的信息。所有输入结束后清理未配对的网格。后续可以在不隐藏重复序列异常的前提下，提前剔除确定无匹配的 ID。

## 资源预算与选路

先按支持范围、网格长度和读取能力筛选，再利用 Tags 预选结果修正成本。令 `N` 为选中序列数，`T` 为求值点数，`L` 为并行分区数，`S` 为单序列窗口状态预算，`P` 为等待配对的序列数，`G_i` 为分区内的聚合组数，`G` 为最终聚合组数。

| 状态 | 主要内存项 |
| --- | --- |
| 流式窗口 | `L × S`，另计输入块和归并游标 |
| 等待匹配 | `P × T × 每个网格点的字节数`，另计匹配表和已出现的键 |
| 两阶段聚合 | `(Σ G_i + G) × T × 每点聚合状态大小`，另计尚未释放的 Arena |

按 ID 有序读取可能先读完所有 `a` 再读 `b`。此时 `P` 可接近一整侧的序列数。按匹配键做 Hash Exchange 可以降低锁竞争，无法保证降低这个峰值。初版用经过溢出检查的 `N × T` 做保守工作量筛选，另行估算同时存活的字节数。

`ResourceTracker` 对所有分区和最终合并阶段统一记账，分别限制选中序列、每条序列的累计样本、匹配键、输出组、存活网格和输出块。执行期间仍遵守 ClickHouse 的 `MemoryTracker` 和存储限制。规划阶段可以排除不合适的候选。原生执行开始后，资源异常、取消和计算错误直接返回，不重放 SQL。

## 建议的源码布局

以下文件按职责列出，可以随实现规模合并。规则名称描述优化行为，具体函数通过 Kernel 注册和属性推导接入。

```text
src/PromQL/
├── Optimizer/
│   ├── Rules/
│   │   ├── SelectOrderedRead.cpp
│   │   ├── SelectStreamingRange.cpp
│   │   ├── MergeCompatibleScans.cpp
│   │   ├── FuseRangeAggregate.cpp
│   │   ├── FuseRangeBinary.cpp
│   │   ├── FuseOrderedMergeRange.cpp
│   │   ├── SplitAggregation.cpp
│   │   └── PartitionBySeriesID.cpp
│   ├── Statistics/
│   │   ├── SeriesStatistics.cpp
│   │   └── GridStatistics.cpp
│   └── Cost/
│       ├── MemoryCost.cpp
│       ├── ExecutionCost.cpp
│       └── ParallelismCost.cpp
├── Plan/
│   ├── PhysicalPlanBuilder.cpp
│   ├── PhysicalProperties.h
│   └── TimeSeriesReadPlanner.cpp
└── Execution/
    ├── PipelineBuilder.cpp
    ├── Processors/
    │   ├── OrderedSeriesMergeTransform.cpp
    │   ├── StreamingRangeTransform.cpp
    │   ├── VectorMatchTransform.cpp
    │   ├── PartialAggregateTransform.cpp
    │   └── FinalAggregateTransform.cpp
    ├── Kernels/
    │   ├── StreamingRangeKernel.cpp
    │   ├── BinaryKernel.cpp
    │   └── GridAggregateKernel.cpp
    ├── Storage/
    │   ├── RawSampleReader.cpp
    │   └── SeriesRoutingTable.cpp
    └── Runtime/
        ├── ExecutionContext.cpp
        ├── ResourceTracker.cpp
        └── GridBufferPool.cpp
```

## 从原型迁移

以下映射基于 [PR #121216 的提交 `4eccb6b5d151`](https://github.com/ClickHouse/ClickHouse/commit/4eccb6b5d151e33f58c4c224a142a0a4695c1c73)。复用原型的算法和测试，避免依赖整个查询的固定形状，或从已生成的 SQL `ActionsDAG` 反推存储能力。

| 原型实现 | 建议的通用组件 | 保留的行为 |
| --- | --- | --- |
| `ITimeSeriesRateToGridStreaming` | `IStreamingRangeKernel` | 原始样本区间、物理桶结束和序列结束 |
| `PromQLRangeRateMergingAlgorithm` | `OrderedSeriesMergeAlgorithm` | 归并时直接消费输入列 |
| `PromQLRangeRateTransform` | `StreamingRangeTransform` | 跨块维护单序列状态 |
| `PromQLRangeSumByTransform` | Range 与 Aggregate Kernel 组合 | 每完成一条序列立即更新分组 |
| `PromQLTwoRangeRatesTransform` | Range、Matcher 与 Binary Kernel 组合 | 两侧共享读取，保留输入身份和缺失值语义 |
| `PromQLTwoRangeRatesGroupState` | `HashVectorMatcher` | 跨分区匹配、重复检测和等待区预算 |
| `PromQLPartialGroupMergeTransform` | `FinalAggregateTransform` | 合并部分状态并管理其生命周期 |
| `PromQLGroupLimit` | `ResourceTracker` | 查询级限制，独立统计匹配键和输出组 |
| `PromQLNativeAdmission` | 成本模型与准入检查 | 溢出检查和拒绝原因 |
| `optimizePromQLRangeSumByShards` | `PartitionBySeriesIDRule` | 按主键前缀划分有序分区 |
| `PromQLNativePlanBuilder` | `PhysicalPlanBuilder` 与 `TimeSeriesReadPlanner` | 分离读取绑定和物理算子选择 |

## 落地顺序与验证

| 阶段 | 交付范围 | 验证目标 |
| --- | --- | --- |
| P0 | 有序读取与流式窗口 | 单流 `rate` 对齐现有结果，跨块、跨 Part 和最后一条序列不丢样本 |
| P0 | 原始样本与有序归并融合 | 验证左右时间边界、重置、重复时间戳、stale marker 和普通 `NaN`，避免构造合并样本数组 |
| P0 | 资源限制与正确性测试 | 覆盖权限、行策略、快照、取消、溢出和异常释放 |
| P1 | 窗口与聚合融合 | 单序列网格直接进入聚合状态，验证空时间点与指标名删除 |
| P1 | ID 范围分片与部分合并 | 改变并行度和 Part 分布，验证状态所有权、分区完整性和数值约束 |
| P1 | 共享读取与向量匹配 | 覆盖左右反序到达、跨流配对、孤立序列、重复输入和极端等待内存 |
| P2 | Tags 统计与成本模型 | 复用预选结果，比较短查询开销与高基数收益 |
| P2 | 标签预匹配与 Exchange | 分别测量样本读取量、锁竞争和待匹配网格峰值 |
| P3 | 精确聚合与复杂融合 | 验证舍入边界、排名、比较结果和额外状态成本 |

每个阶段保留可独立关闭的优化路径。用同一数据快照、查询范围和线程预算对比现有 SQL、原生未融合和原生融合计划。按标签集和时间戳核对值、缺失位置和异常行为，单独验证排名结果。记录规划耗时、读取行数与字节数、CPU 时间、延迟分位数、峰值内存和溢写量。用 ClockBench C02、D06 检查大查询，用 S08、S17 检查短查询开销。原型的基准结果仅作为对照，不能代替新实现的测量。
