# 模型目录改版（仅展示）
在当前生产版 `gateway.py` 导入 `from model_catalog_view import render_model_catalog`。
在 `panel_connection()` 保留现有接入地址、状态和复制按钮，只把“可用模型目录”
块替换为 `render_model_catalog(MODEL_CATALOG, MODELS, icon=panel_icon("layers"), hold_cap=100_000)`。
如预留上限已有常量，由生产配置传入，别另改计费。确认当前 MODEL_CATALOG 行结构仍是
(model_id, kind)，不要覆盖服务器已更新的 gateway.py。复用 ks-table-scroll 等现有样式，
无新 JS、外部资源或 CSP 例外。

文本价格为每 token 的 Credits，表头一次列出输入、缓存命中、输出。
Step 5 系列只显示低谷价，峰时倍率合并成一条注释。音频单列计费单位，按量参考价不代表
已在本网关接入。Step 3.5 Flash 原版未核实可调档位，不用 2603 的档位补上。
先在隔离副本验证管理员与成员视图、1280/320px 滚动、五启用五未接入、现有地址卡和预算提示未丢失。
