# AIHT2027 课题 5.1 · 低并发模型下的事件驱动 Personal Agent 框架与高频信号处理

魔搭 AI 公开赛 2027（AI Hackathon Tour 2027）参赛仓库，官网：https://modelscope.cn/active/AIHT2027

- 方向：方向五 · Personal Agent
- 课题代码：5.1
- Mentor：张博（Simplex AI founder，前Deepseek算法科学家，微软研究院主管研究员）、邢哲宁（Simplex AI / Linger 核心研发工程师，长期负责 Agent 运行时与本地/云端模型混合调度相关架构）

## 当前状态（2026-12-15 立项）

- [x] 本仓已按课题建立，官网课题信息已核对（见文末来源）。
- [x] 本地标准库环境探针和单元测试可跑，只报告缺件，不冒充完成。
- [ ] 核心原型、真实数据、真实硬件验证均未开始，具体阻塞见下方和 `RESEARCH.md`。
- [x] 事件回放评测原型已跑通（2026-12-16）：合成流生成器 + 应提醒真值规则 + S0/S1/S2 三档策略，实测表与限制见 `RESEARCH.md` 末节「本轮实测」，原始数字见 `results/demo.json`。仅规则仿真，未测真实模型推理延迟/Token。

## 快速开始

只依赖 Python 标准库，不需要虚拟环境。先跑探针看本机缺什么：

```bash
# 单元测试（预期输出: Ran 3 tests ... OK）
python3 -m unittest discover -s tests -v

# 环境探针：逐项报告包、命令、数据路径和 GPU 工具的缺件情况
python3 src/env_probe.py

# 把探针报告存盘
python3 src/env_probe.py --output results/env_probe.json

# 事件回放评测 demo（合成流 + S0/S1/S2 三档 + 窗口扫，结果写 results/demo.json）
# 纯规则仿真：不调用真实模型 API，「调用模型」仅计数；耗时为规则处理墙钟，非推理延迟
python3 scripts/run_demo.py
```

## 课题要点（官网摘要）

在低并发本地模型上接入多源异步事件，用回放评测验证提醒质量、响应延迟和 Token 开销。

## 计划方法

要回答的问题：

- 高频事件下提醒质量、延迟和 Token 开销的权衡如何？
- 事件优先级和合并策略对漏报/误报的影响如何？
- 本地小模型与云端混合调度的收益边界在哪？

第一步（不依赖大算力也能先做的）：

- 先定事件 schema 和回放评测集（可本地跑）
- 基线策略测提醒质量/延迟/开销三项
- 再测合并与优先级策略，不先接真实多源事件流

## 验收判据

- [x] `python3 -m unittest discover -s tests -v` 输出 `OK`。
- [x] `python3 src/env_probe.py --output results/env_probe.json` 能生成报告（缺件如实列出）。
- [ ] 核心原型在真实数据或真实硬件上跑通，并有同口径对照数字。
- [ ] 全部结论能由仓库里的命令和原始结果复跑得到。

## 阻塞与所需资源

- 本地模型运行环境待选；事件源先用回放数据代替实时接入

探针会按 `topic_config.json` 逐项检查所需 Python 包、系统命令和本地数据路径，缺什么看探针输出，不凭印象判断。

## 赛程时间（官网公布）

- 报名截止：2027 年 1 月 10 日 18:00（北京时间），滚动初筛。
- 立项实战：初筛通过后至 2027 年 3 月上旬，期间与 Mentor 推进，并在魔搭社区与 GitHub 提交最终代码、模型/数据集、demo、复现说明、实验结果。
- 格造社合作专区课题因算力支持安排不同而单设专区，仍按赛事统一标准参评（见官网说明）。

## 来源说明

- 课题、Mentor、赛程来自赛事主页 https://modelscope.cn/active/AIHT2027（2026-12-14 读取）。
- 本仓为原创标准库探针实现，没有复制外部代码；后续引用上游实现会在此登记并固定版本。

## 许可证

MIT，见 `LICENSE`。
