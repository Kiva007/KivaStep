# 初始 Key 重启复活修复（Dot 18:22 定另开修复）

## 改动（只改 ledger.py 启动迁移一处）
- 文件：`/opt/kivastep-prod/ledger.py`，`Ledger.__init__` 内 legacy 回填
  （原 137–140 行，现 137–145 行，含注释）
- 改前：
  `SELECT 'legacy-' || id, id, key_hash, '初始 Key', enabled, ? FROM members`
- 改后：
  `SELECT 'legacy-' || id, id, key_hash, '初始 Key', enabled, ? FROM members WHERE deleted=0`
- SHA：部署前 `2a6d7515…` → 部署后 `d5a5acf2…`；gateway.py 未动（`234530df…`）
- 备份：`/var/backups/kivastep-prod/20261205-legacy-fix/`（gateway.py + ledger.py，部署前版本）

## 隔离验证（test_legacy_fix.py，零付费、零上游）
- 原版代码：T1 FAIL（已删成员重启后 legacy 行复活，enabled=0）—— bug 复现
- 修复版：T1/T2/T3 全过
  - T1 已删成员不再复活（重启后 legacy 行 0 条）
  - T2 旧成员（仅 members 行）重启后恰好 1 条 legacy 行、再重启仍 1 条、旧 token 可鉴权
  - T3 删非初始 Key 后重启，live Key 列表不变
- 网关启动冒烟（boot_test.py）：healthz prod-real、管理 401/200、无 Key chat 401，全过

## 活着成员删初始 Key 的情形（只核实、不改，等 Dot 定）
- 复现确认：活着的成员删掉初始 Key 后重启，legacy 行以 enabled=1 复活，
  旧 token 仍可鉴权——是同机制的另一处缺口，不在本修复范围内。
  原因：create() 建成员时 members.key_hash 与初始 Key 同哈希；删掉初始 Key
  行后 key_hash 空出，启动迁移 INSERT OR IGNORE 就会插回 legacy 行。
  修它需要另定口径（例如删初始 Key 时清 members.key_hash，或迁移跳过
  已有过初始 Key 的成员），等 Dot 定。

## 部署验证（2026-12-05，生产重启一次）
- 服务 active，新 PID 624311（原 620535）；healthz prod-real；管理 401/200；无 Key chat 401
- 重启后账本计数与部署前完全一致，证明修复版迁移没有再插回任何行：
  member_keys 101、legacy 行 16、已删成员 Key 76、已删成员 legacy 行 15、
  live Key 7、test-copy-100206 仍 1 条（禁用的 legacy 行）
- 遗留：生产已有 15 条已删成员的 legacy 行（全 disabled、不可鉴权、无害），
  本次未清理——清理需 Dot 另定。

## 文件
- 修复版：`~/workspace/kivastep-legacy-fix/isolated/ledger.py`（SHA d5a5acf2…）
- 原版对照：`~/workspace/kivastep-legacy-fix/isolated_orig/ledger.py`
- 测试：`~/workspace/kivastep-legacy-fix/test_legacy_fix.py`、`boot_test.py`
