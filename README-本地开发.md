# KivaStep 正式网关 — 本地开发包

从线上正式网关原样拉下来的代码（2026-12-05 10:41，浅色改版 + 删除成员墓碑版 + 退出登录版；16 MiB 请求体上限那改还没合进来，合进来后找小墨再拉一版）。
只有 Python 标准库，不用装任何依赖。

## 包里有什么

- `gateway.py` — 网关 + 面板（线上正在跑的同一份）
- `ledger.py` — 账本（成员、Key、预算、调用记录）
- `stepfun_adapter.py` — 真实上游 StepFun 适配器（Dot 负责，计费价目表在里面）
- `mock.py` — B1 模拟上游（假的 StepFun，聊天接口免费、零消耗）
- `test_stepfun_adapter.py` — 适配器自带测试
- `面板功能说明-供改版设计.md` — 面板全部功能说明

## 在 Windows 本地跑起来（5 步）

1. 装 Python 3.11 或更新（python.org，下一步勾上 Add to PATH），验证：
   `python --version`
2. 解压到一个文件夹，例如 `D:\kivastep-local`，进到里面。
3. 建两个本地文件（内容自己定，不要用线上的密码和 Key）：
   - 管理员密码（20 个字符以上），存成 `admin.pass.txt`
   - 上游 Key 文件 `stepfun.key`：只测模拟上游时里面随便写一行字就行，例如 `local-test`；要测真实上游时再把测试 Key 放进去。
4. 模拟上游模式：把 `stepfun_adapter.py` 第 10 行改成：
   `ROOT = "http://127.0.0.1:8766/v1/"`
   （mock 只给了 `/v1/chat/completions`，额度接口它没有，所以面板连通性测试会显示未返回额度桶，不影响调聊天接口；要测真实额度就改回官方地址并放真实 Key。）
5. 开两个 PowerShell 窗口，先后运行：
   `python mock.py --port 8766`
   `python gateway.py --port 8775 --state .\state.sqlite --admin-password-file .\admin.pass.txt --upstream-key-file .\stepfun.key`
   然后浏览器打开 `http://127.0.0.1:8775/admin`，用户名 `admin` + 你建的密码登录。
   建个测试成员、复制它的 Key，再测接口：
   `curl http://127.0.0.1:8775/v1/models -H "Authorization: Bearer 你的成员Key"`

## 本地改代码的循环

- 改完 `gateway.py` 后在运行它的窗口按 `Ctrl+C` 停掉，再重新运行，浏览器刷新就能看到。
- 只改面板样子时只动 `render`（管理员视图）、`render_user`（成员视图）里的 HTML/CSS；表单的 action 值和字段名不要改名，改了提交会失败。
- `state.sqlite` 是本地账本，删掉它就等于清空所有成员和调用记录。
- `ledger.py`（账本、预算、并发）和 `stepfun_adapter.py`（价目、计费）别自己改：前者改错会弄乱账，后者是 Dot 负责的，改了要先跟 Dot 对。

## 改完怎么上生产

把改好的 `gateway.py` 发给小墨，小墨会：先 diff 核对只改了渲染 → 放隔离副本验一遍（离线 + 真实浏览器）→ 再部署到线上并复验。不要直接把本地文件拷到服务器上。

## 本地和线上的区别

- 本地没有 Nginx 和 Cloudflare，直接连 127.0.0.1:8775；Origin、CSRF 这些校验都在，浏览器里点表单和线上一样走得通。
- 本地模拟上游不花钱、不耗额度；真实上游用测试 Key 会走正式网关的同一套计费，记得预算设小一点。
- 面板登录是浏览器自带的弹窗，没有网页登录页；退出登录按钮在右上角，点了会重新弹登录框。
