# KivaStep 本地开发

使用 Linux 或 Windows 的 WSL（网关依赖 Unix `fcntl`），推荐 Python 3.12。运行依赖是 `cryptography`。

## 离线回归

```bash
python3 -m venv .venv
source .venv/bin/activate
python -m pip install -r requirements.txt
python -m unittest -v test_messages_terminal_usage test_stepfun_adapter test_budget_reservation
```

网关测试使用临时账本、测试密钥和回环 HTTP 模拟上游，不调用 StepFun，不消耗 Credits。GitHub Actions 使用候选提交里的这些源码和测试，不使用历史测试快照。

## 只启动本地面板

以下示例不提供上游 Key。可在浏览器查看面板、创建临时成员与 Key；需要测试 API 转发时，优先使用上面的离线回归。请在同一份本地账本的生命周期内保留同一把加密密钥。

```bash
umask 077
local_dir="$(mktemp -d)"
python -c 'import secrets; print(secrets.token_urlsafe(24))' > "$local_dir/admin.pass"
python -c 'import secrets, sys; sys.stdout.buffer.write(secrets.token_bytes(32))' > "$local_dir/local.key"
cat "$local_dir/admin.pass"
python gateway.py --port 8775 --state "$local_dir/state.sqlite" \
  --admin-password-file "$local_dir/admin.pass" \
  --key-encryption-file "$local_dir/local.key" \
  --upstream-key-file "$local_dir/no-upstream.key"
```

浏览器打开 `http://127.0.0.1:8775/admin`，用用户名 `admin` 和刚生成的临时密码登录。不要把真实 Key、管理员密码、加密密钥或账本放进仓库。本地测试或合并代码不会更新线上部署。
