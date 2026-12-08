# 盈盈核心开发约定

本文件适用于盈盈核心插件目录及其子目录。该目录是 AstrBot 插件，兼容基线见[插件元数据](<metadata.yaml>)。代码和可复现结果用于说明当前能力。设计任务从[优化改造升级总方案](<../../02_设计文档/02_盈盈核心完整版优化改造升级总方案.md>)定位对应波次（W1–W6）与验收基准（历史分批方案已归档至 `../../02_设计文档/90_历史归档/20261201_分批实施方案归档/`），现行能力查阅[当前功能全面分析](<../../02_设计文档/01_当前功能全面分析.md>)。单独检出插件时，以当前源码和测试为入口。

## 开工顺序

1. 确认当前请求对应哪一批、哪几个决策和验收场景。沿消息入口找到发布配置下的实际调用路径，再去看实现和测试。按当前任务交付，其他批次留在规划中。
2. 优先复用现有入口、状态和测试夹具。增加设置前检查老配置的默认行为，增加数据字段前检查历史记录、重启和撤销处理。各项能力的降级应当独立，对已启用流程保留兼容路径。
3. 实现完成后运行受影响的离线契约测试，记录实际运行结果与仍需真实适配器验证的内容。代码行为变动后同步现行功能说明的对应小节。根据当前任务与环境执行试点或发布，沿用项目现有部署与启用方式。
4. 更新已有运行实例时，默认在发布配置中开启本次新增、依赖已具备的功能，并核对实际生效状态。保留用户此前对已有功能的显式选择与已有授权范围。缺少模型、能力或会话授权时，记录具体缺项及当前状态，并在发布结果中说明。

## 配置、宿主复用与参考代码

- **为可视化配置做好适配。** 涉及用户可调行为时，从实现之初就明确配置键、中文名称和说明、类型、默认值、可选范围、适用会话或账号、校验及生效时机。按用途复用现有[插件配置声明](<_conf_schema.json>)、[发布配置](<mvp0.py>)和[设置接口](<settings_view.py>)，让运行时与界面共用校验和默认值。设置接口应能区分已保存值与当前生效值，并给出可理解的校验错误。旧配置缺少新字段时保持兼容。界面可后续接入，权限与投递边界由运行时继续校验。
- **优先调用 AstrBot 已有能力。** 实现前检查兼容版本下的公开接口和现有插件适配。模型与人设、知识库、消息收发、媒体和设置等能力已有合适入口时优先复用，并沿用盈盈的作用域、预算与回执约定。宿主能力缺失或语义不匹配时，再在现有适配层补足。
- **先读相关参考实现。** 有适用的参考代码时，沿实际入口核对默认开关、调用链和失败处理，再把适合的机制接入盈盈现有契约。本轮以 MaiBot 1.4.8 的固定提交为参考，重点对照场景提示、群聊查看与等待、滚动摘要和行动诊断。复用源码时遵循上游许可，并在涉及的实施记录里注明主要参考位置。[源码对比与许可](<../../03_分析报告/盈盈核心与MaiBot源码深度对比.md>) · [MaiBot 固定提交](https://github.com/Mai-with-u/MaiBot/commit/edf42446f123149c57fc79765dd5a8b004b8524c)

## 子 agent 协作

简单或紧耦合的工作由主 agent 直接处理。确有相互独立的审读、实现或复核工作时再分派，通常最多用 2 个，单项开发任务最多用 3 个，子任务中的再委派也计入。分派时明确各自负责的范围、文件和交付结果，由主 agent 负责整合和最终验证。

## 从哪里查代码

| 要改的行为 | 先追的入口 |
| --- | --- |
| AstrBot 生命周期、插件配置和装配 | [main.py](<main.py>)、[assembly_plugin.py](<assembly_plugin.py>)、[mvp0.py](<mvp0.py>)。区分纯插件发布路径与测试、兼容装配。 |
| QQ 入站、账号与平台能力 | [adapters/qq_accounts.py](<adapters/qq_accounts.py>)、[adapters/qq_official_inbound.py](<adapters/qq_official_inbound.py>)、[ingress.py](<ingress.py>)、[contracts.py](<contracts.py>)。 |
| 回复组包、M4、模型和预算 | [runtime.py](<runtime.py>)、[context.py](<context.py>)、[m4.py](<m4.py>)、[attention.py](<attention.py>)、[model_gateway.py](<model_gateway.py>)。 |
| 作业、回执和 QQ 发言 | [scheduler.py](<scheduler.py>)、[delivery.py](<delivery.py>)、[adapters/qq_event_transport.py](<adapters/qq_event_transport.py>)。 |
| 记忆、撤销、内省和创作 | [memory/audience.py](<memory/audience.py>)、[memory/evidence.py](<memory/evidence.py>)、[memory/claims.py](<memory/claims.py>)、[persona.py](<persona.py>)、[works.py](<works.py>)。 |
| 意愿、提醒、阅读与分享 | [life.py](<life.py>)、[reminders.py](<reminders.py>)、[platform_visit.py](<platform_visit.py>)、[social.py](<social.py>)。 |
| 设置、人物与行动诊断 | [settings_view.py](<settings_view.py>)、[people_view.py](<people_view.py>)、[activity_view.py](<activity_view.py>)。 |

## 维护运行时契约

- 以真实适配器事件、`Actor` 与 `ScopeKey` 确定发言者、实例、机器人账号、会话和投递目标。昵称用于显示，身份绑定和跨会话读取遵守现有授权。普通宿主命令与盈盈接管事件保留各自归属。
- 所有会影响可见输出的记忆、摘要、看法、作品和引用都要能定位来源、版本和受众。组包时校验用途和访问资格，送出前复查失效与撤权。删除后的数据沿证据链失效，待发记录和派生视图一起更新。诊断优先用原因码、标识、次数、耗时和状态。
- 模型候选只能选择已受支持的动作，继续通过 `ModelGateway` 和现有预算、结构校验、任务与发言入口。模板可编辑的部分只承载场景措辞。群聊可沉默或短接，私聊自然续聊，明确长答保留所需内容。日常用现有单模型路径，发言优先保持真实、完整和连贯。
- 调度、重试和多段交付用稳定键及事务保证幂等。保持生成、待发、已提交、已确认和结果不明的区分。涉及外部 I/O 时，使用已有的执行和送达前校验；未知结果按适配器契约处理，避免对外重复动作。
- 新数据库变更使用 [migrations/](<migrations/>) 的下一编号，已应用 SQL 受校验和保护。通过 [Repository](<store.py#L54-L129>) 管理事务和迁移，覆盖新库、旧库升级、迁移失败和重启。先检查新增迁移对旧版本回退的兼容性，通过关闭能力回退时处理其排队作业。真实数据库、凭据、切换清单与运行配置与源码分开，测试用临时资源。

## 离线验证

在包含插件目录的父目录运行，例如资料库的 `09_插件源码`。使用隔离的 Python 3.12 环境，安装[运行依赖](<requirements.txt>)与测试依赖 `pytest`、`httpx`。在缺少 IANA 时区数据库的系统中为该环境提供 `tzdata`，以支持 `Asia/Shanghai`。下列命令从该父目录执行。

```powershell
python -m pytest -q astrbot_plugin_yingying_core/tests
python -m pytest -q astrbot_plugin_yingying_core/tests/test_m4_runtime.py astrbot_plugin_yingying_core/tests/test_m4_followup.py astrbot_plugin_yingying_core/tests/test_attention.py
```

- [conftest.py](<tests/conftest.py>) 会将 SQLite 限于临时目录或内存，并阻断实际 HTTP。复用 fixture、假时钟、假模型、假事件和假回执，测试不要依赖 AstrBot 实例、QQ 或 B 站实际响应。
- 改组包和口吻要走正常入口，含同名、引用、长答、工具历史和无效模板。改记忆要测证据撤销、跨会话与旧数据。改调度或送达要包含重复事件、超时、失效、重启及部分结果。
- 模型口吻效果依靠同一批对照样本。平台能力依靠对应适配器的回执和可见结果。离线通过、模型盲评通过和试点通过分别记录。
