# astrbot_plugin_yingying_core

盈盈统一核心：证据、编排与投递的 AstrBot 插件实现。当前为开发态（`v0.1.0`），**默认禁用**；加载时不做任何写入，只有在显式提供发布配置并通过启动校验后才会启动运行时。

## 兼容性

- AstrBot `>= 4.22.0`（见 `metadata.yaml`）
- Python 3.12
- 依赖：`aiohttp>=3.9,<4`、`pydantic>=2,<3`、`pillow>=11.2.1`（见 `requirements.txt`）

## 安装

1. 将本目录放入 AstrBot 的插件目录（`data/plugins/astrbot_plugin_yingying_core`）。
2. 在 AstrBot 面板中启用插件并按提示填写配置。
3. 未提供有效发布配置时，插件只记录禁用状态，不注册运行时、不写入数据。

## 配置

插件配置声明见 `_conf_schema.json`：

| 配置键 | 类型 | 默认值 | 说明 |
| --- | --- | --- | --- |
| `enabled` | bool | `false` | 仅在完成运行时装配与切换授权后开启 |
| `mvp0_profile_path` | string | `""` | 已审阅的 MVP0 发布配置绝对路径；`enabled` 为真时必填 |

发布配置的真实文件（数据库路径、平台绑定、模型连接等）**不入库**，仓库仅提供 `mvp0_connection.template.json` 作为字段模板。

## 模块导览

| 要改的行为 | 入口 |
| --- | --- |
| AstrBot 生命周期、插件配置与装配 | `main.py`、`assembly_plugin.py`、`mvp0.py` |
| QQ 入站、账号与平台能力 | `adapters/`、`ingress.py`、`contracts.py` |
| 回复组包、M4、模型与预算 | `runtime.py`、`context.py`、`m4.py`、`attention.py`、`model_gateway.py` |
| 作业、回执与平台发言 | `scheduler.py`、`delivery.py`、`adapters/` |
| 记忆、撤销、内省与创作 | `memory/`、`persona.py`、`works.py` |
| 意愿、提醒、阅读与分享 | `life.py`、`reminders.py`、`platform_visit.py`、`social.py` |
| 设置、人物与行动诊断 | `settings_view.py`、`people_view.py`、`activity_view.py` |
| 面板前端 | `views/盈盈面板/` |
| 数据库结构与迁移 | `migrations/`、`store.py` |

开发约定、运行时契约与验收要求见 `AGENTS.md`。

## 离线测试

在包含本目录的父目录执行（使用隔离的 Python 3.12 环境，并安装运行依赖与 `pytest`、`httpx`；缺少 IANA 时区库的系统另装 `tzdata`）：

```powershell
python -m pytest -q astrbot_plugin_yingying_core/tests
```

测试使用临时 SQLite、假时钟、假模型与假回执，不依赖 AstrBot 实例、QQ 或 B 站实际响应。模型口吻效果与平台能力需另行按同一批对照样本、对应适配器回执验证；离线通过、模型盲评通过、试点通过分别记录。

## 数据与凭据

真实数据库、凭据、宿主配置副本与运行日志均不随源码发布，`.gitignore` 已排除 `/data/`、`cmd_config*.json`、`mvp0_connection.json` 等路径。
