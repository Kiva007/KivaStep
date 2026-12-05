# KivaStep

StepFun API 网关：一个入口、成员制、按请求记账。Python 标准库写成，不用装任何依赖，不用 Docker。

- 统一入口 `https://api.kivaspace.com/step_plan/v1`，OpenAI 兼容格式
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
- `test_stepfun_adapter.py` — 适配器自带测试
- `面板功能说明-供改版设计.md` — 面板全部功能说明
- `README-本地开发.md` — 本地开发指南

## 本地跑起来

见 [README-本地开发.md](README-本地开发.md)：装 Python 3.11+，解压，建管理员密码和 Key 文件，先跑模拟上游、再跑网关，浏览器打开 `http://127.0.0.1:8775/admin`。

## 部署

本仓库只放代码，不放任何密钥、密码、数据库。线上部署时上游 Key、管理员密码、成员数据都留在服务器上，不进仓库。

## License

MIT

### Step Plan 输出限额与发布检查

按官方 **Step Plan API** 上限配置 `KIVASTEP_OUTPUT_LIMITS`，类型为 JSON 对象，
键是实际模型 ID，值是获核实的正整数输出 token 上限。不要填总上下文、
第三方托管上限或模型权重的自托管上限。已配置的模型：客户端不传输出上限时，
网关以该配置值预留并显式转发给 StepFun；超配置范围返回 400。
未配置的模型：请求必须传 `max_tokens` 或 `max_completion_tokens`，不传返回
`400 output_limit_required`。显式指定的值会原样用于预留及转发，由 StepFun
检查未配置模型的实际参数范围。不自动截断、不自动重试。
发布前须为现有依赖省略上限的客户端核实并配置模型数值，或先验证客户端已发送上限。

上线前确认 Nginx 仅正式聊天入口 `/step_plan/v1/chat/completions` 的请求体上限为
`16m`，原路径改写仍到网关的 `/v1/chat/completions`；面板 64 KiB 不变。
模型上限配置不改变非流式超时；长输出优先用流式。
