"""Render a disposable KivaStep panel preview with synthetic data only."""
import argparse
import base64
from datetime import datetime, timedelta, timezone
from pathlib import Path
import re
import secrets
import socket
import tempfile
import threading

import gateway

parser = argparse.ArgumentParser(description=__doc__)
parser.add_argument("--output-dir", type=Path, required=True)
OUT = parser.parse_args().output_dir
OUT.mkdir(parents=True, exist_ok=True)
password = "offline-preview-only-admin"
member_pw = "offline-member-only"
first_key = "demo-key-old-ending-6a2f"
new_key = "demo-key-new-ending-721c"
state = {"fail": False, "amount": 7536000000, "calls": []}
def fake_quota(key):
    state["calls"].append(key)
    if state["fail"]:
        return {"ok":False, "status":503, "reason":"模拟服务暂不可用", "latency_ms":640}
    remaining = state["amount"]
    return {"ok":True, "status":200, "reason":"", "latency_ms":118, "plan":"Pro Plan",
            "buckets":[{"name":"subscription", "limit":8000000000,
                        "used":8000000000-remaining, "remaining":remaining}],
            "expires":"2027-01-03 03:34:48（北京时间）"}

gateway.test_upstream = fake_quota
connect = socket.socket.connect

def only_loopback(sock, address):
    if not isinstance(address, tuple) or address[0] != "127.0.0.1":
        raise RuntimeError("preview attempted a non-loopback connection")
    return connect(sock, address)

socket.socket.connect = only_loopback
now = datetime.now(timezone.utc)
with tempfile.TemporaryDirectory() as tmp:
    tmp = Path(tmp)
    enc = tmp / "temp.key"
    enc.write_bytes(secrets.token_bytes(32))
    key_path = tmp / "upstream.key"
    key_path.write_text(first_key)
    with gateway.App(0, str(tmp / "preview.sqlite"), password, key_path, key_encryption_file=enc) as app:
        mids = [app.ledger.create(f"演示成员 {i+1}", 900_000_000, f"demo{i}", member_pw, concurrency_limit=5)
                for i in range(3)]
        for days, series in ((4,[("step-5",11_200_000)]),
                              (3,[("step-5",114_100_000),("step-3.7-flash",800_000)]),
                              (2,[("step-5",28_000_000),("step-3.7-flash",3_700_000)]),
                              (1,[("step-5",149_400_000),("step-3.7-flash",8_200_000),("step-5-preview",7_500_000)]),
                              (0,[("step-5",12_100_000),("step-3.5-flash",10_100),("stepaudio-2.5-chat",3_235),("stepaudio-2.5-tts",2_900)])):
            for ix,(model,cost) in enumerate(series):
                mid, token = mids[ix % len(mids)]
                rid = app.ledger.reserve(mid, token, model, 200000)
                app.ledger.finish(rid, "settled", cost, prompt_tokens=52000, completion_tokens=830,
                                  cached_input_tokens=18200, ttft_ms=2700, latency_ms=11400,
                                  settle_reason="stream_done_usage")
                app.ledger.record_io_timing(rid, inbound_ms=94, outbound_ms=38)
                with app.ledger.connection(write=True) as db:
                    db.execute("UPDATE requests SET at=? WHERE id=?", ((now-timedelta(days=days, seconds=5 if days else 0)).isoformat(timespec="seconds"),rid))
        server = threading.Thread(target=app.serve_forever,daemon=True)
        server.start()
        address = f"http://127.0.0.1:{app.server_port}"
        try:
            from urllib.request import Request, urlopen
            from urllib.parse import urlencode
            from urllib.error import HTTPError
            import html
            def request(path, user="admin", pw=password, fields=None):
                auth=base64.b64encode(f"{user}:{pw}".encode()).decode()
                headers={"Authorization":"Basic "+auth}
                if fields is not None:
                    headers.update({"Content-Type":"application/x-www-form-urlencoded","Origin":address})
                req=Request(address+path, headers=headers,
                            data=urlencode(fields).encode() if fields is not None else None)
                with urlopen(req,timeout=3) as response:
                    return response.read().decode(), response.geturl()
            markup,_=request("/admin")
            assert first_key not in markup and "…6a2f" in markup
            assert markup.count('class="ks-kpi-label"')==4
            assert "本月 Credits" in markup and "待核对 0<br>在途预留 0 / 200,000" in markup
            assert markup.index("模型数据分析")<markup.index("<h2",markup.index('class="ks-overview-aside"'))
            side=markup.split('class="ks-overview-aside"',1)[1]
            assert side.index("API 信息")<side.index("上游额度")
            assert 'data-copy-url="https://api.kivaspace.com/step_plan/v1"' in side
            assert 'data-copy-url="https://api.kivaspace.com/step_plan"' in side
            assert side.index("OpenAI SDK Base URL") < side.index("Anthropic SDK Base URL") < side.index("上游额度")
            assert ">上游设置</a>" not in markup and "94.2%" in markup
            assert "<dt>总额</dt><dd>8,000,000,000 Credits</dd>" in markup
            for view, title in (("overview", "数据看板"), ("members", "成员与预算"), ("keys", "API Key"),
                                ("connection", "接入与模型"), ("logs", "使用日志")):
                page,_=request(f"/admin?view={view}")
                assert '<header class="ks-page-head' not in page and '额度查询正常' not in page
                assert f'<h1 id="ks-page-name" class="ks-page-name">{title}</h1>' in page
                assert f'<title>{title} · KivaStep</title>' in page
            assert "最近成功检查" in side and "查询耗时" in side
            old,url=request("/admin?view=upstream")
            assert "view=overview&upstream=1" in url and 'data-auto-open="1"' in old
            csrf=app.issue_csrf("admin")
            changed,url=request("/admin/members",fields={"csrf":csrf,"action":"save_upstream_key","upstream_key":new_key})
            assert key_path.read_text()==new_key and new_key not in changed and "…721c" in changed
            assert 'data-auto-open="1"' in changed
            tested,_=request("/admin/members",fields={"csrf":csrf,"action":"test_upstream"})
            assert "连通成功" in tested and 'data-auto-open="1"' in tested
            state["fail"]=True
            failed,_=request("/admin")
            assert "上次成功快照（非实时）" in failed and "94.2%" in failed
            state["fail"]=False
            state["amount"]=7512000000
            recovered,_=request("/admin")
            assert "93.9%" in recovered and "上次成功快照（非实时）" not in recovered
            cleared,_=request("/admin/members",fields={"csrf":csrf,"action":"clear_upstream_key"})
            assert not key_path.exists() and "设置上游密钥后可查看套餐额度" in cleared and 'data-auto-open="1"' in cleared
            calls=len(state["calls"])
            my_id, other_id = mids[0][0], mids[1][0]
            assert app.limiter.try_acquire(my_id, 5)
            assert app.limiter.try_acquire(other_id, 5)
            assert app.limiter.counts()["global"] == 2
            for view, title in (("overview", "我的用量"), ("keys", "我的 API Key"),
                                ("connection", "接入与模型"), ("logs", "使用日志")):
                page,_=request(f"/admin?view={view}","demo0",member_pw)
                assert '<header class="ks-page-head' not in page, view
                assert f'<h1 id="ks-page-name" class="ks-page-name">{title}</h1>' in page, view
                assert f'<title>KivaStep · {title}</title>' in page, view
                assert 'aria-labelledby="ks-page-name"' in page, view
                assert "全局" not in page, view
                if view == "overview":
                    assert "我的调用" in page and "1 / 5" in page and "2 / 8" not in page
                    assert "入站 P90 0.09 s · 出站 P90 0.04 s<br>近 24 小时已结算 2 笔" in page
                    assert "我的模型性能" in page and "Anthropic SDK Base URL" in page
                    assert "服务连通性" not in page
                    assert "step-3.5-flash" not in page and "上游额度" not in page
            admin_live,_=request("/admin")
            assert "2 / 8" in admin_live
            app.limiter.release(my_id)
            app.limiter.release(other_id)
            print("Member titles: 4/4; member and admin concurrency isolation passed.")
            member,_=request("/admin?view=upstream","demo0",member_pw)
            assert '<header class="ks-page-head' not in member
            assert 'id="quota"' not in member and 'id="ks-manage-upstream"' not in member and len(state["calls"])==calls
            try:
                request("/admin/members","demo0",member_pw,{"csrf":csrf,"action":"clear_upstream_key"})
            except HTTPError as exc:
                assert exc.code in (401,403)
            else:
                raise AssertionError("member upstream mutation unexpectedly accepted")
            print("PASS: actual HTML layout, legacy URL, masked save/test/clear, stale/recovery and member isolation.")
            # Export the actual rendered admin page with only demo behavior
            # attached to server actions. Same markup/style as the screenshots.
            markup = re.sub(r'<script nonce="[^"]+">\(function\(\)\{var box=document.getElementById\(\x27ks-logs\x27\);.*?</script>', '', markup, flags=re.S)
            markup = markup.replace('<link rel="icon" href="/favicon.ico">','')
            markup = markup.replace('aria-labelledby="ks-page-name">', 'aria-labelledby="ks-page-name">'
                                    '<p><span class="ks-status released">本地预览 · 模拟数据</span></p>', 1)
            markup = re.sub(r'data-logout-url="[^"]+"', 'data-demo-logout', markup)
            markup = markup.replace('class="ks-logout"', 'class="ks-demo-logout"')
            demo = """<script>
document.querySelectorAll("[data-demo-logout]").forEach(button => {
  button.addEventListener("click", () => alert("模拟退出，不会变更登录状态。"));
});
document.addEventListener('submit', event => {
  if (event.target.getAttribute('method') === 'dialog') return;
  event.preventDefault();
  const form = event.target, action = event.submitter?.value;
  const drawer = form.closest('#ks-manage-upstream');
  if (!drawer || !action) return;
  if (action === 'clear_upstream_key' && event.defaultPrevented && form.dataset.skipDemo === '1') return;
  if (action === 'save_upstream_key') {
const input=form.querySelector('input[name=upstream_key]');
if (!input.value.startsWith('demo-')) { input.value=''; alert('这里只接受 demo- 开头的模拟密钥。'); return; }
input.value=''; alert('已演示保存；未存储输入，也没有发送请求。');
  } else if (action === 'test_upstream') {
alert('模拟连通成功 · 118 ms；未访问上游。');
  } else if (action === 'clear_upstream_key') {
alert('这是本地演示；未清除任何实际密钥。');
  }
}, true);
document.addEventListener('click', event => {
  const link=event.target.closest('a[href^="/"]');
  if (!link) return;
  event.preventDefault();
  if (link.closest('#quota')) {
const label = document.createElement('p');
label.className='ks-upstream-stale';
label.textContent = '模拟刷新成功 · 未访问上游';
link.parentElement.after(label);
setTimeout(()=>label.remove(),2200);
  }
});
</script>"""
            # The production listener runs confirmation first; the demo listener
            # at window acts only after the form-level handler, without any POST.
            demo=demo.replace("document.addEventListener('submit', event => {","window.addEventListener('submit', event => {\n  if (event.defaultPrevented) return;").replace("}, true);","});",1)
            demo=demo.replace("  if (action === 'clear_upstream_key' && event.defaultPrevented && form.dataset.skipDemo === '1') return;\n","")
            (OUT/"index.html").write_text(markup.replace("<meta charset=\"utf-8\">", "<meta charset=\"utf-8\">"
                "<meta http-equiv=\"Content-Security-Policy\" content=\"default-src 'none'; "
                "style-src 'unsafe-inline'; script-src 'unsafe-inline'; form-action 'none'; base-uri 'none'\">",
                1).replace("</html>",demo+"</html>"),encoding="utf-8")
        finally:
            app.shutdown()
            server.join(3)
