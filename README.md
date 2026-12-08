# KivaStep

StepFun API 网关：一个入口、成员制、按请求记账。支持 Linux / WSL，使用 Python 3.11+ 和用于 Key 加密的 `cryptography`，无需 Docker。

- 统一入口 `https://api.kivaspace.com/step_plan/v1`，含 OpenAI Chat Completions 和 Anthropic Messages
- 成员账号 + 密码登录面板，Key 只能调接口、不能登录面板
- 成员可自建 Key，管理员同步可见；建成员时定月度预算与并发上限
- 每笔请求记 tokens、耗时、Credits；超预算网关侧直接 429，不发上游
- 断流、待核对的预留可以释放；并发争额度只一笔过
- 上游官方 Key 只存在服务器文件里，可在面板里换、测连通性（只调额度接口）

## 文件

- `gateway.py` — 网关 + 面板（管理视图 / 成员视图）
- `ledger.py` — 账本：成员、Key、预算、调用记录
- `stepfun_adapter.py` — StepFun 真实上游适配器与计费
- `mock.py` — 模拟上游（假的 StepFun，聊天接口免费、零消耗）
- `test_stepfun_adapter.py` — 适配器测试
- `test_messages_terminal_usage.py`、`test_budget_reservation.py` — 本地模拟上游的网关测试
- `面板功能说明-供改版设计.md` — 面板全部功能说明
- `README-本地开发.md` — 本地开发指南

## 本地跑起来

见 [本地开发指南](README-本地开发.md)：安装依赖、离线跑测试，或用临时账本启动面板。

## 部署

本仓库只放代码，不放任何密钥、密码、数据库。线上部署时上游 Key、管理员密码、Key 加密密钥和成员数据都留在服务器上，不进仓库。

## License

MIT
