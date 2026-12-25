# RootX · RootCause Agent

一个只读的故障诊断 Agent，被诊断的系统是短视频后端 [StreamHub](https://github.com/cqftx001/StreamHub)。

输入一个业务问题，例如「我关注的作者发了视频，我刷新后看不到」，系统查询业务状态、指标、日志、数据库和消息队列，给出四种结论之一：**故障**、**正常**、**仍在观察窗口内**、**证据不足**。每条结论都能追溯到一次具体查询。系统只给处置建议，不执行任何修改。

> **状态：开发中。** 已经能在录制的事故上诊断关注流的 4 类故障：缺少索引、worker 宕机、发布突增、拉取关系缺失，也能分辨其中两个同时发生。用命令行输入一次投诉就能得到报告，在实验环境里注入真实故障验证过，见 [T1.7](docs/execution/T1.7.md)。报告附有事故时间线，写明异常从什么时候开始、误差多大、每次变更在它之前还是之后，见 [T1.3](docs/execution/T1.3.md)；缺索引时还会指出变慢的语句、所在的表和缺少的列，同负载、无故障的对照没有误报，见 [T1.4](docs/execution/T1.4.md)。worker 停止同时影响关注流和点赞时，只报 1 条根因、列出两处症状；突增前刚好有一次例行重启时，用证据排除重启，见 [T1.8](docs/execution/T1.8.md)。得出结论之后还会查日志，把新出现或明显增多的告警列给人看，但不拿它确认根因；日志没有收齐时会写明，不会说成「没有告警」，见 [T1.9](docs/execution/T1.9.md)。在 18 个当时规则解决不了的样本上，每个样本回放 3 次、多数答对才算解出，不用模型的程序搜索和通义模型都解出 18 个（解出指通过该场景的判分：数据库不可用时如实回答「判定不了」算对，8 次查询的双故障确认一个、把另一个列为待查也算对）；按次数算分别是 54/54 和 52/54。模型没有带来收益，所以诊断由规则和程序搜索完成。这些是 30 份开发用录制上的成绩，不能当作准确率，见 [T1.0 续](docs/execution/T1.0b.md)。

## 核心思路

- **规则优先。** 已知的单一故障和正常情况由业务规则直接判定，不调用模型。
- **规则判定不了才升级（关注流）。** 点赞的规则判定不了时直接说明原因，不再搜索。 设计了 6 类原因，已实现 5 类：多组件同时异常（目前只能认出「缺索引同时还有另一个故障」）、数据源不可用、初始假设被推翻、查询预算不足、没有匹配的规则；第 6 类「无关变更干扰」目前用不上，规则自己就能用证据排除无关的重启。每类样本应走哪条路是写死的，可以检查，见 [T3.9](docs/execution/T3.9.md)。
- **升级后由程序搜索决定怎么查。** 每次选最能区分剩余原因的检查。模型规划作为对照保留，它提出的检查和根因同样要通过程序校验。
- **用注入的故障做评测。** 在隔离环境注入故障并录制，所有策略在同一份回放上比较。Agent 代码接触不到标准答案。

设计细节见 [docs/design.md](docs/design.md)。

## 一次用数据做的取舍：模型要不要参与排查

最初的设计是规则解决不了就交给模型规划下一步。为了确认模型真的有用，比较前先定下门槛：模型要比最强的非模型方案多答对至少 2 个事件，否则就收缩。

1. **第一次比较。** 不用模型的程序搜索解出了全部 6 个升级事件，模型没有胜出的余地。这也可能只是题目太简单。
2. **先加难，再下结论。** 补录 12 个更难的事件：两个故障先后发生、同样的故障但只给 8 次查询、关键数据源不可用、规则表里没有的原因。样本参数和门槛先提交，再录制和比较。
3. **结果。** 程序搜索和模型都解出 12 个，按中位数，模型每次还多用约 20 秒和约 5400 token，查询也更多。
4. **决定。** 按事先的门槛收缩：由程序搜索选择检查，模型不参与。候选原因只有 4 种，每种都有确定的证据，程序按顺序排查就够了。

后来又补了一个更简单的对照：不看中间结果，按固定顺序查完所有检查。在每次 20 次查询的预算下，它同样解出全部样本，只是平均多查几次。预算降到 12 次时，3 份双故障录制里它每份只确认一个根因，程序搜索仍确认两个，见 [T1.7](docs/execution/T1.7.md)。

这个结论只对目前的规模成立。候选原因明显变多，或证据变成日志这类非结构化文本时，需要重新比较。数据和局限见 [T1.0 续](docs/execution/T1.0b.md)。

## 进度

| 阶段 | 内容 | 状态 |
|---|---|---|
| 0 | 工程、数据契约、资源清单 | 完成，见 [T0.1](docs/execution/T0.1.md)、[T0.2](docs/execution/T0.2.md) |
| 1 | 最小观测、故障注入、录制回放、独立判定 | 完成，见 [T0.3](docs/execution/T0.3.md)、[T0.4](docs/execution/T0.4.md)、[T0.6](docs/execution/T0.6.md)、[T0.7](docs/execution/T0.7.md) |
| 2 | 原型：规则与模型在升级事件上的可行性比较 | 完成，结论是收缩：模型不参与选择检查，见 [T1.0](docs/execution/T1.0.md)、[T1.0 续](docs/execution/T1.0b.md) |
| 3 | 只读工具、诊断技能、规则基线 | 完成：关注流和点赞两条链路都能诊断，有独立运行的命令，能确认投诉的作品是否还在消息队列里，报告附有事故时间线，慢查询能定位到表和缺少的列，一个根因造成的两处症状会写在一起，无关的重启会被排除，新出现的告警日志会列在报告里，见 [T0.4b](docs/execution/T0.4b.md)、[T1.5](docs/execution/T1.5.md)、[T1.7](docs/execution/T1.7.md)、[T1.1](docs/execution/T1.1.md)、[T1.3](docs/execution/T1.3.md)、[T1.4](docs/execution/T1.4.md)、[T1.8](docs/execution/T1.8.md)、[T1.9](docs/execution/T1.9.md)；链路追踪没有做 |
| 4 | MCP Server、规则优先路由、规划与重规划、报告 | 进行中：路由、只读的 MCP 服务、投诉和告警的接入完成，见 [T3.9](docs/execution/T3.9.md)、[T2.1](docs/execution/T2.1.md)、[T3.1](docs/execution/T3.1.md) |
| 5 | 恢复测试、冻结测试集评测、演示 | 未开始 |

## 本地运行

需要 [uv](https://docs.astral.sh/uv/)；Python 3.13 由 uv 自动准备。

```bash
uv sync --locked
uv run pytest
uv run ruff check .
uv run lint-imports
```

启动实验环境（需要 Docker、JDK 21、Maven）。它使用独立的端口和数据卷，不影响 StreamHub 的开发环境：

```bash
uv run python -m lab up
uv run pytest -m lab
uv run python -m lab experiment missing_index   # 注入一次故障，测量影响，再恢复
uv run python -m lab experiment missing_index record=true   # 同时录下现场，供离线回放
uv run python -m lab experiment like_dispatch_pending path=likes   # 点赞链路上的故障
uv run python -m lab runs                       # 统计所有实验的结果
uv run python -m lab down
uv run python -m eval                           # 检查样本是否齐全、判分是否可靠，不需要实验环境
uv run python -m eval compare                   # 在样本上比较各种诊断策略，需要本机的录制
uv run python -m eval queries                   # 检查慢查询、表和缺少的列找得对不对
uv run python -m eval routes                    # 检查每份样本由规则处理还是转给程序搜索，以及原因
uv run python -m eval compare model             # 加上通义模型，需要 DASHSCOPE_API_KEY，会产生费用
```

诊断一次投诉。三个 ID 都是 StreamHub 里的，`--since` 是问题开始的时间或多久以前：

```bash
eval "$(uv run python -m lab env)"              # 只读账号的连接配置
uv run python -m rootcause watch                # 在另一个终端里一直运行，缺索引要靠它采样才能确认
uv run python -m rootcause diagnose feed_missing --viewer <粉丝> --author <作者> --video <作品> --since 2m
uv run python -m rootcause diagnose like_gap --video <作品> --viewer <点赞的人> --since 2m
uv run python -m rootcause replay .lab/snapshots/<录制>   # 诊断一份录制，不需要实验环境
uv run python -m rootcause rules                # 规则表和它的哈希
```

`diagnose` 和 `replay` 加上 `--mcp`，就不输出报告，而是作为 stdio 服务，把这次事故的只读查询工具开放给 MCP 客户端。能看的对象和查询次数在启动时定下，客户端改不了，见 [T2.1](docs/execution/T2.1.md)。

把投诉和告警记成事故的常驻服务，同一件事只记一次。目前只接收和记录，还不会自动诊断。`serve` 要先设置数据库地址和调用者名单，用法和接口见 [T3.1](docs/execution/T3.1.md)：

```bash
uv run python -m lab db                         # RootX 自己的 PostgreSQL，lab up 也会启动它
uv run pytest -m db                             # 需要这个数据库的测试
uv run python -m rootcause token oncall         # 生成一个调用者的令牌
uv run python -m rootcause serve
```

核对资源清单与 StreamHub 源码是否一致（需要 JDK，StreamHub 切到清单里锁定的提交）：

```bash
uv run python scripts/verify_streamhub.py ../StreamHub
```

## 目录

| 路径 | 内容 |
|---|---|
| `rootcause/contracts/` | 事件、证据、假设、升级原因、报告的数据契约 |
| `rootcause/resources/` | Agent 允许提到的 StreamHub 资源，以及 Redis key 规则 |
| `rootcause/tools/` | 只读查询工具，统一检查范围、预算和参数；可查真实环境，也可查录制 |
| `rootcause/diagnosis/` | 规则表 `rules.toml`、程序搜索、固定顺序的对照、模型规划，以及它们共用的证据核验 |
| `rootcause/cli.py` | 命令行入口 |
| `rootcause/mcp_server.py` | 把一次事故的只读工具开放给 MCP 客户端 |
| `rootcause/api.py`、`alerts.py`、`store.py` | 接收投诉、读取告警、保存事故，接触不到 StreamHub 的数据 |
| `lab/` | 实验环境、故障注入与录制，`rootcause` 不允许导入 |
| `eval/` | 样本清单、判分程序、参考报告和策略比较，`rootcause` 不允许导入 |
| `docs/schemas/` | 导出的 JSON Schema |
| `docs/execution/` | 每个任务的实现说明、实测结果和验收记录 |

## English summary

A read-only, rules-first diagnosis agent for the StreamHub short-video backend. Business rules resolve known faults and normal behaviour without a model; cases the rules cannot settle go to a model-free search over read-only checks. Work in progress: the project foundation, data contracts, read-only queries for the following feed and likes, judged fault-injection experiments in an isolated lab, recording incidents for offline replay as of a fixed cutoff, an oracle that scores reports against the ground truth, a first diagnosis by rules and a model-free search, a command line that turns one complaint into a report (checked against real injected faults), rules that tell a stuck like from one that is merely on its way, a check of whether the very event behind a complaint is still in the Kafka queue, an incident timeline that states how exactly each onset is known and which changes came before or after it, the slow statement with its table and the columns that lack an index (nothing reported under the same load without a fault), one cause for the two symptoms of a stopped worker, the ruling out of a harmless restart shortly before a surge, warnings in the logs that are new during the incident (shown to a person, never used as proof, and never called absent unless their collection is proven), a comparison with a model planner (Qwen), the read-only tools over MCP for one incident at a time, and a service that files complaints and Prometheus alerts as incidents, each once, are done. On 18 escalated development recordings the search and the model both passed all 18 by majority of three replays (54/54 and 52/54 single runs), so the model does not choose the checks.
