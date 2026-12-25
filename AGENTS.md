# AGENTS.md

所有 agent（Claude Code、Codex 等）开工前先读本文件。设计见 `docs/design.md`。完整计划和任务板在本地的 `private/plan.md`（第 13 节），不入库。

## 分工

- **Claude Code 开发**：写代码、测试和执行记录 `docs/execution/<任务编号>.md`。
- **Codex 验收**：只读检查，不改代码。逐条对照任务的「验收」，给出 `文件:行号`、问题、触发条件和建议。
- 开发者把验收意见和处理结果写进执行记录的「验收记录」。不同意的意见也要写明理由。
- 一次只做一个任务，分支名 `task/<任务编号>-<英文短名>`。Kevin 合并，agent 不合并。
- 计划和 `docs/design.md` 里的设计由 Kevin 批准后才能改。实现与设计不一致时，写进执行记录的「偏差」。
- `private/` 里的内容不能提交，也不能抄进公开文件。

## 硬性约束

- Agent 对 StreamHub 只读。`rootcause` 不能导入 `lab` 和 `eval`，由 `lint-imports` 检查。
- 证据只能由工具产生。查询失败、数据缺失与「确认不存在」必须分开表示，不能把缺失填成 0。
- 时间一律是带时区的 UTC；StreamHub 的 ID 一律用字符串。
- 绝不编造测试结果、准确率或耗时。没跑过就写「未运行」。

## 命令

```bash
uv sync --locked
uv run ruff check .
uv run ruff format --check .
uv run lint-imports
uv run pytest
uv run python -m lab db        # 只启动 Agent 自己的数据库；然后 uv run pytest -m db
uv run python -m lab up        # 启动隔离的实验环境，down 停止，destroy 连同数据卷删除
uv run pytest -m lab           # 需要实验环境的测试
uv run python -m lab experiment <场景>   # 注入、测量、恢复一次；runs 统计所有实验
uv run python scripts/verify_streamhub.py <StreamHub 源码目录>
uv run python -m rootcause.contracts.schemas   # 契约变化后重新生成 docs/schemas
```
