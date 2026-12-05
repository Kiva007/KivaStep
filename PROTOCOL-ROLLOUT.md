# KivaStep 协议接入清单

范围：现有 Chat Completions 继续运行，不修改 Nginx 现有聊天路由或生产上游 Key。
每个阶段先跑 mock，再用测试成员和测试 Key 做最小真实用量核对。通过后仅开放对应路由，保留独立回滚。面板对未上线接口显示“未接入”，不提供可复制的客户端配置。

- [ ] 1. Messages：Step Plan 原生 `/step_plan/v1/messages`，首批 step-5、step-3.7-flash。
  - 复用成员 Key、月预算与并发；支持 Bearer 或 x-api-key，同时传入冲突凭据时拒绝。只转发部署端配置的上游 Key，不转发成员凭据或任意请求头。
  - required max_tokens 按原值预留和转发；支持普通响应、原生 SSE、工具结果回传和图像。实跑 Claude Code 首次请求及一次工具往返；如实测客户端依赖 count_tokens，只在官方上游支持且计量规则明确时接入，不伪造计数。
  - 测试对账：普通、流式、冷缓存、命中缓存，采集脱敏 usage 与隔离桶差；确认 input、cache read、cache creation 的含义和写缓存计价。合并累计值，不求和；未收到 message_stop 不结算，收到后先入账再转发。无法解释的字段待核对，不伪造 0，不重复扣费。
  - 负向验收：错误或停用 Key 401、预算或并发超限 429 且零上游；模型/输出上限校验；断流重启仍待核对；终止帧下游写失败仅全额结算一次；原聊天接口与面板回归。
- [ ] 2. 媒体前置校验：先按已核实的逐模型限制验图片数量、声明类型、可判定的内联体积；保持 16 MiB 和现有媒体预留。网关不主动取访问者给的 URL 来猜视频大小、格式或时长，不能本地判断的交官方上游。
- [ ] 3. Responses：独立路由，先只做无状态的文本、流式与工具调用；独立校验模型、输出上限、结束事件和用量。对照测试桶后再开放。持久化资源、续接 ID 暂不开放，先做归属和删除策略。
- [ ] 4. Router：先明确上游实际命中模型、最贵候选预留、费率和无模型回执时的处理。能把账结到实际模型才开放。
- [ ] 5. 音频：先核 Step Plan 覆盖、官方扣费单位，再按接口分开做 TTS、ASR、语音对话、实时语音；不复用文本 token 的预留规则。按时长或字符计费的协议必须有独立限额和结算；实时最后。

当前：Messages usage 观察器已完成单测；尚未接 HTTP 路由，缓存口径待正式 Step Plan 测试环境核对。参考 [StepFun Messages](https://platform.stepfun.ai/docs/en/api-reference/chat/messages-create) 与 [Claude Code 接入](https://platform.stepfun.ai/docs/en/guides/developer/integrations/claude-code)。

## Messages 适配器接线

先完成成员鉴权与预算预留，再创建 `MessagesObservation(request["model"])`。
`with StepPlan(official_key).messages(request, observation) as payload:`
非流式返回已观察的字典；流式返回 `(event_name, raw_frame)` 迭代器。
原始 SSE 帧（含换行）直接写出，不追加 Chat Completions 的 `[DONE]`。
在 `message_stop` 帧写出前落账；没有终止或无可信用量保留 unknown。
收到 `error` 帧或上游读失败也不假定零扣费。不要重试已转发的请求。

`observation.result()` 暴露四项计数。`for_chat_price_table()` 只在缓存读明确且
缓存写明确为 0 时生成三档用量，并假定三类输入互斥。先用测试桶验证该语义，
再将它交给生产结算；缺字段或者正数 cache creation 仍不可直接套用此价目表。
