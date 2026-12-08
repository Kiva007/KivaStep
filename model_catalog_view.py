"""Render-only catalog; never used by request admission or accounting."""
from html import escape


PRICE_SOURCE = "https://platform.stepfun.com/docs/zh/guides/pricing/details"
EFFORT_SOURCE = "https://platform.stepfun.ai/docs/en/api-reference/chat/chat-completion-create"
# Exact API values documented for reasoning_effort, not display guesses.
EFFORT = {
    "step-5": ("low", "medium", "high", "xhigh", "max"),
    "step-5-preview": ("low", "medium", "high"),
    "step-3.7-flash": ("low", "medium", "high"),
    "step-3.5-flash-2603": ("low", "high"),
}
TEXT = {
    "step-5": (("7", "0.70", "20"), "1M · 最大输出 64K · 文本 / 图 / 视频"),
    "step-5-preview": (("7", "0.70", "20"), "1M · 最大输出 64K · 文本 / 图 / 视频"),
    "step-3.7-flash": (("1.35", "0.27", "8.1"), "256K · 文本 / 图 / 视频"),
    "step-3.5-flash-2603": (("0.70", "0.14", "2.10"), "256K · 文本"),
    "step-3.5-flash": (("0.70", "0.14", "2.10"), "256K · 文本"),
    "step-router-v1": (None, "1M / 256K · 随命中引擎"),
}
TEXT_ORDER = {model: i for i, model in enumerate(TEXT)}
AUDIO = {
    "stepaudio-2.5-chat": ("13 / 3 / 32", "每百万 tokens"),
    "stepaudio-2.5-tts": ("580", "每百万计费字符"),
    "stepaudio-2.5-asr": ("0.45", "每小时"),
    "stepaudio-2.5-realtime": ("13 / 3 / 90", "每百万 tokens"),
}
PEAK = {"step-5", "step-5-preview"}


def badge(active):
    if active:
        return '<span class="ks-status">网关已实现</span>'
    return '<span class="ks-status pending">网关未接入</span>'


def render_model_catalog(model_catalog, active_models, *, icon="", hold_cap=None):
    """Use existing panel table styles. icon must come from panel_icon()."""
    entries = list(model_catalog)
    active = set(active_models)
    text_rows, audio_rows = [], []
    for model, kind in sorted(entries, key=lambda entry: TEXT_ORDER.get(entry[0], len(TEXT_ORDER))):
        model_name, kind_name = escape(model), escape(kind)
        state = badge(model in active)
        if model in AUDIO:
            number, unit = AUDIO[model]
            audio_rows.append(
                f'<tr><th scope="row"><code>{model_name}</code></th><td>{kind_name}</td>'
                f'<td>{state}</td><td><strong>{number}</strong></td><td>{unit}</td>'
                '<td>—</td></tr>')
            continue
        prices, capability = TEXT.get(model, (None, "未核实"))
        prefix = f'<th scope="row"><code>{model_name}</code></th><td>{state}</td>'
        if prices:
            uncached, cached, output = prices
            marker = '<sup aria-label="峰时说明">†</sup>' if model in PEAK else ""
            rate = f"<td>{uncached}</td><td>{cached}</td><td>{output}{marker}</td>"
        else:
            rate = '<td colspan="3">按命中引擎计费</td>' if model == "step-router-v1" else '<td colspan="3">未核实</td>'
        effort = " / ".join(f'<code>{v}</code>' for v in EFFORT.get(model, ()))
        effort = effort or ("随引擎，未核实" if model == "step-router-v1" else "未公布可调档位")
        text_rows.append(f'<tr>{prefix}{rate}<td>{capability}</td><td>{effort}</td></tr>')
    hold = ""
    if type(hold_cap) is int and hold_cap > 0:
        hold = (f'<p>单笔预留上限 {hold_cap:,} Credits。'
                '实际消费可能超过预留和剩余预算，按实际结算。</p>')
    return f"""
<section><div class="ks-section-head"><h2>{icon}可用模型目录</h2></div>
<p>接入状态指本站网关。模型档位为上游规格，不代表其他 API 协议已接入。</p>
<h3>文本与多模态</h3>
<div class="ks-table-scroll ks-model-catalog" tabindex="0" role="region" aria-label="文本与多模态模型目录（可横向滚动）">
<table><thead><tr><th scope="col" rowspan="2">模型 ID</th><th scope="col" rowspan="2">接入状态</th>
<th scope="colgroup" colspan="3">定价 · 元/百万 tokens</th><th scope="col" rowspan="2">上下文 / 能力</th>
<th scope="col" rowspan="2">思考档位</th></tr>
<tr><th scope="col">输入</th><th scope="col">缓存命中</th><th scope="col">输出</th></tr></thead>
<tbody>{''.join(text_rows)}</tbody></table></div>
<p>† Step 5 / Preview 表中为谷价；官方峰时（北京时间周一至周五 09:00–12:00、14:00–18:00）按 2 倍计，订阅账号不受峰时限制，按谷价计费。
<a href="{EFFORT_SOURCE}">官方档位说明</a></p>
<h3>音频</h3>
<div class="ks-table-scroll ks-model-catalog" tabindex="0" role="region" aria-label="音频模型目录（可横向滚动）">
<table><thead><tr><th scope="col">模型 ID</th><th scope="col">类型</th><th scope="col">接入状态</th>
<th scope="col">参考价 · 元</th><th scope="col">计费单位</th><th scope="col">思考档位</th></tr></thead>
<tbody>{''.join(audio_rows)}</tbody></table></div>
<p>音频的 token 费率顺序为输入 / 缓存命中 / 输出；「—」表示没有公布可调档位。
<a href="{PRICE_SOURCE}">官方价目表</a> · 1 元 = 1,000,000 Credits。</p>
{hold}</section>"""
