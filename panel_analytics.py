"""Server-rendered model usage charts shared by both panels."""

from collections import Counter, defaultdict
from datetime import datetime, timedelta, timezone
from statistics import median
from zoneinfo import ZoneInfo
from html import escape
from itertools import cycle


MODEL_COLORS = ("#2565c7", "#087e70", "#b66915", "#8d51a6", "#ba4f66", "#4f738a")
VIEWS = (
    ("spend", "消耗分布"),
    ("trend", "消耗趋势"),
    ("share", "调用次数分布"),
    ("rank", "调用次数排行"),
)


def _axis_label(value):
    """Display compact Credits values in millions without rounding a spend to zero."""
    if value == 0:
        return "0"
    if value < 10_000:
        return "<0.01M"
    precision = 2 if value < 1_000_000 else 1
    return f"{value / 1_000_000:.{precision}f}".rstrip("0").rstrip(".") + "M"


def _time_chart(days, totals, colors, series=None):
    ceiling = max(4, 4 * ((max(totals) + 3) // 4))
    grid = "".join(f'<line class="ks-chart-gridline" x1="0" x2="700" y1="{y}" y2="{y}"/>'
                   for y in range(0, 201, 50))
    ticks = "".join(f"<span>{escape(_axis_label(ceiling * level // 4))}</span>" for level in range(4, -1, -1))
    dates = "".join(f'<time datetime="{escape(day)}">{escape(day[5:])}</time>' for day in days)

    marks = []
    labels = []
    mobile_totals = []
    exact_totals = []
    if series is None:
        points = [(index * 100 + 50, 200 * (1 - value / ceiling)) for index, value in enumerate(totals)]
        coords = " ".join(f"{x},{y:.2f}" for x, y in points)
        marks.append(f'<polygon class="ks-chart-area" points="50,200 {coords} 650,200"/>')
        marks.append(f'<polyline class="ks-chart-line" points="{coords}"/>')
    else:
        for index, day in enumerate(days):
            bottom = 200
            for model, values in series.items():
                value = values[index]
                if not value:
                    continue
                height = value / ceiling * 200
                bottom -= height
                title = f"{day} · {model} · {value:,} Credits"
                marks.append(f'<rect x="{index * 100 + 28}" y="{bottom:.2f}" width="44" height="{height:.2f}" '
                             f'fill="{colors[model]}"><title>{escape(title)}</title></rect>')

    for index, (day, value) in enumerate(zip(days, totals)):
        label = escape(_axis_label(value))
        exact = escape(f"{day} · {value:,} Credits")
        y = 200 * (1 - value / ceiling) - 5
        labels.append(f'<text class="ks-day-total" x="{index * 100 + 50}" y="{y:.2f}" text-anchor="middle">'
                      f'<title>{exact}</title>{label}</text>')
        mobile_totals.append(f'<span title="{exact}">{label}</span>')
        exact_totals.append(f"<li>{exact}</li>")
    legend = ""
    if series is not None:
        legend = _legend({model: sum(values) for model, values in series.items()}, colors, sum(totals), "Credits")
    return f"""<div class="ks-chart-time" aria-hidden="true">
<div class="ks-chart-axis">{ticks}</div>
<svg class="ks-chart-plot" viewBox="0 0 700 200" preserveAspectRatio="none">{grid}{''.join(marks)}{''.join(labels)}</svg>
<div class="ks-chart-mobile-totals">{''.join(mobile_totals)}</div>
<div class="ks-chart-dates">{dates}</div></div>{legend}
<ul class="ks-chart-sr" aria-label="每日消耗 Credits（图表单位为百万）">{''.join(exact_totals)}</ul>"""


def _legend(values, colors, total, unit=""):
    items = []
    for model, value in values.items():
        if value:
            detail = f"{value:,} {unit}".rstrip()
            items.append(f"""<li><svg class="ks-chart-dot" viewBox="0 0 12 12" aria-hidden="true">
<circle cx="6" cy="6" r="5" fill="{colors[model]}"/></svg><span>{escape(model)}</span>
<strong>{detail}</strong><span class="ks-chart-percent">{value / total:.1%}</span></li>""")
    return f'<ul class="ks-chart-legend">{"".join(items)}</ul>'


def _call_share(calls, colors, total):
    position = 0.0
    segments = []
    for model, count in calls.items():
        fraction = count / total * 100
        segments.append(f'<circle cx="60" cy="60" r="47" pathLength="100" stroke="{colors[model]}" '
                        f'stroke-dasharray="{fraction:.6f} 100" stroke-dashoffset="{-position:.6f}"/>')
        position += fraction
    return f"""<div class="ks-chart-split"><svg class="ks-chart-donut" viewBox="0 0 120 120" aria-hidden="true">
<g transform="rotate(-90 60 60)" fill="none" stroke-width="15">{''.join(segments)}</g></svg>
{_legend(calls, colors, total)}</div>"""


def _call_rank(calls):
    largest = max(calls.values())
    items = []
    for rank, (model, count) in enumerate(calls.items(), 1):
        items.append(f"""<li><span class="ks-chart-rank-number">{rank}</span><span>{escape(model)}</span>
<strong>{count:,} 次</strong><meter min="0" max="{largest}" value="{count}" aria-hidden="true"></meter></li>""")
    return f'<ol class="ks-chart-ranking">{"".join(items)}</ol>'


def render_model_analytics(usage):
    if usage is None:
        return ""
    days = usage["days"]
    credit_days = defaultdict(Counter)
    call_counts = Counter()
    for row in usage["rows"]:
        call_counts[row["model"]] += row["calls"]
        credit_days[row["model"]][row["day"]] += row["credits"]
    calls = dict(sorted(call_counts.items(), key=lambda pair: (-pair[1], pair[0])))
    colors = dict(zip(calls, cycle(MODEL_COLORS)))
    series = {model: [credit_days[model][day] for day in days] for model in calls}
    daily_totals = [sum(values[index] for values in series.values()) for index in range(len(days))]
    credits = sum(daily_totals)
    call_total = sum(calls.values())

    no_calls = '<p class="ks-chart-empty">最近 7 天暂无调用记录。</p>'
    no_credits = '<p class="ks-chart-empty">最近 7 天暂无已结算消耗。</p>' if call_total else no_calls
    spend = _time_chart(days, daily_totals, colors, series) if credits else no_credits
    trend = _time_chart(days, daily_totals, colors) if credits else no_credits
    share = _call_share(calls, colors, call_total) if call_total else no_calls
    rank = _call_rank(calls) if call_total else no_calls
    panels = (
        ("spend", "模型消耗分布", None, spend),
        ("trend", "每日消耗趋势", f"已结算 {credits:,} Credits", trend),
        ("share", "模型调用次数分布", f"账本记录 {call_total:,} 次调用", share),
        ("rank", "模型调用次数排行", f"账本记录 {call_total:,} 次调用", rank),
    )
    inputs = "".join(f'<input class="ks-chart-radio" type="radio" name="model-view" id="ks-model-{key}"'
                     f'{" checked" if key == "spend" else ""}>' for key, _ in VIEWS)
    labels = "".join(f'<label for="ks-model-{key}">{title}</label>' for key, title in VIEWS)
    def subtitle(stat):
        return f'<p class="ks-chart-stat">{stat}</p>' if stat else ""

    sections = "".join(f"""<div class="ks-chart-panel ks-chart-{key}" role="region" aria-labelledby="ks-chart-{key}-title">
<h3 id="ks-chart-{key}-title">{title}</h3>{subtitle(stat)}{content}</div>"""
                       for key, title, stat, content in panels)
    return f"""<section class="ks-analytics" id="analytics">
<div class="ks-analytics-grid" role="group" aria-labelledby="ks-analytics-title">
<div class="ks-analytics-title"><h2 id="ks-analytics-title">模型数据分析</h2></div>
{inputs}<div class="ks-chart-switch">{labels}</div>{sections}</div></section>"""


def overview_metrics(db, clock=None, *, member_id=None):
    """Read-only metrics, restricted to one member unless called by the admin view."""
    clock = clock or datetime.now(timezone.utc)
    period = clock.astimezone(ZoneInfo("Asia/Shanghai")).strftime("%Y-%m")
    floor = (clock - timedelta(hours=24)).astimezone(timezone.utc).strftime("%Y-%m-%d %H:%M:%S")
    ceiling = clock.astimezone(timezone.utc).strftime("%Y-%m-%d %H:%M:%S")
    member_filter = " AND r.member_id=?" if member_id is not None else ""
    scope = (member_id,) if member_id is not None else ()
    monthly = db.execute("""SELECT SUM(r.consumed) AS credits,
        SUM(r.prompt_tokens) AS input, SUM(r.completion_tokens) AS output,
        SUM(c.cached_input_tokens) AS cached
        FROM requests r LEFT JOIN request_cache c ON c.request_id=r.id
        WHERE r.period=? AND r.status='settled'""" + member_filter, (period, *scope)).fetchone()
    requests = db.execute("""SELECT model,status,settle_reason,prompt_tokens,completion_tokens,
        ttft_ms,latency_ms,inbound_ms,outbound_ms FROM requests r
        WHERE status IN ('settled','unknown') AND datetime(at)>=? AND datetime(at)<=?""" + member_filter,
        (floor, ceiling, *scope)).fetchall()
    successful = [r for r in requests if r["status"] == "settled"]
    token_samples = [r["prompt_tokens"] + r["completion_tokens"] for r in successful
                     if r["prompt_tokens"] is not None and r["completion_tokens"] is not None]
    def p90(samples):
        values = sorted(samples)
        return values[(9 * len(values) - 1) // 10] if values else None
    streams = defaultdict(list)
    for r in successful:
        t, latency, output = r["ttft_ms"], r["latency_ms"], r["completion_tokens"]
        if (r["settle_reason"] in {"stream_done_usage", "message_stop_usage"}
                and t is not None and latency is not None and 0 <= t < latency and output):
            streams[r["model"]].append((t, output * 1000 / (latency - t)))
    performance = sorted(
        ((model, p90([t for t, _ in obs]), median(speed for _, speed in obs), len(obs))
         for model, obs in streams.items()), key=lambda entry: (-entry[3], entry[0]))[:6]
    return {
        "credits": monthly["credits"] or 0, "input": monthly["input"], "output": monthly["output"],
        "cached": monthly["cached"],
        "rpm": len(successful) / 1440, "successful_24h": len(successful),
        "tpm": sum(token_samples) / 1440 if token_samples else (0 if not successful else None),
        "input_p90": p90([r["inbound_ms"] for r in successful if r["inbound_ms"] is not None]),
        "output_p90": p90([r["outbound_ms"] for r in successful if r["outbound_ms"] is not None]),
        "unknown": len(requests) - len(successful), "performance": performance,
    }
