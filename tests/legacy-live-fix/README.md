# 活着成员初始 Key 复活修复（2026-12-05，Dot 18:32 定优先修）

## 问题
活着的成员删掉初始 Key 后重启，启动迁移按 `members.key_hash` 又把
`legacy-<member_id>` 行插回来（enabled=1，旧 token 仍可鉴权）。已删成员那半
已修（回填加 `WHERE deleted=0`），这一半治不了——只改 WHERE 没用。

## 为什么不能“删 Key 时清 key_hash”
简报里的建议行不通：`members.key_hash TEXT NOT NULL UNIQUE`，清 NULL 要重建表。
改用一个独立标记列，不动现有字段的可空性。

## 方案（只改 ledger.py，gateway.py / adapter 未动）
1. **新列 `members.initial_key_deleted INT NOT NULL DEFAULT 0`**
   （`ALTER TABLE ADD COLUMN`，与 login/password_hash 同一套写法）。
   删 Key 时若删的是初始 Key（该行 `key_hash == members.key_hash`），
   同一事务里把该成员的 flag 置 1。以后启动回填跳过 flag=1 的成员。
   这就是区分两类成员的办法：从没迁过的成员 flag=0 → 回填；删过初始 Key
   的成员 flag=1 → 不回填。只靠现有字段分不出来，flag 就是那个区分位。
2. **一次性迁移 `initial_key_resurrection_cleanup_20261205`**
   标记存在 `applied_migrations(name, applied_at)` 表里，只跑一次；
   与回填同一次 `Ledger.__init__` 写事务里，先跑清理、再跑回填。
   清理分两支（都只针对活着的成员）：
   - (i) 已复活的 legacy 行：`id='legacy-'||member_id` 且
     `key_hash=members.key_hash` 且 `created_at` 在该成员某条 `delete_key`
     审计之后 → 删行 + 置 flag。legacy-id 过滤把轮换出的活 Key
     （随机 id）排除在外，不会误删。
   - (ii) 已无初始 Key 行且有 `delete_key` 审计的活着成员 → 置 flag，
     防止同次启动的回填立刻把它复活。
3. **回填加条件**：`WHERE deleted=0 AND initial_key_deleted=0`。
4. **15 条已删成员 legacy 行：不清理。** 14 条是 2026-12-04 原始回填行
   （不是复活的），1 条是复活的；全部 disabled、不可鉴权、无害；
   删掉会丢掉这些成员历史调用记录在日志里查 Key 名的来源。
   `WHERE deleted=0` 已保证以后不再复活。

## 边界情形（已核对）
- 轮换：新 Key 是随机 id + 新哈希；删旧初始行时哈希已对不上，不置 flag；
  回填撞上新哈希的 UNIQUE 约束会被 IGNORE，不会复活旧 Key。
- 作废（revoke）：只改 enabled，行还在，不触发 flag。
- 删成员：行只改 disabled，不删；回填本来就排除已删成员。
- 成员删了初始 Key 后又新建 Key：flag 保持 1，回填跳过，正确
  （已有 Key，不需要把初始 Key 找回来）。

## 验证（零付费请求，无上游调用）
- 隔离 mock `test_legacy_live_fix.py`：22/22 全过。含 T0（旧版复现 bug，
  证明测试能抓到问题）、T1（删后重启旧 token 401、无 legacy 行、flag=1、
  二次重启仍无）、T2（从没迁过的成员重启后恰好 1 条 legacy 行、可鉴权）、
  T3（已删成员重启后仍 0 行）、T4（一次性迁移跑两次、第二次 0 行改动、
  标记恰好 1 行）、T5（删非初始 Key 后重启 live 列表不变、flag 保持 0）、
  T6（PubVerify3 复现：已复活行被一次性迁移删掉 + 置 flag；(ii) 情形
  flag 置 1 且不插行）、T7（轮换后删旧初始行，新 token 仍通、flag 保持 0、
  无 legacy 行插回）。
- 生产库拷贝测试（TP）：在真实库的拷贝上跑新版 Ledger，
  只删了 PubVerify3 那 1 行，其余计数全不变，第二次启动 0 行改动。

## 部署（2026-12-05 19:02）
- 部署前重新拉取生产最新文件核对：gateway.py 382c0a87…、ledger.py d31312c3…、
  adapter 30e3ca41…，与简报一致；只换了 ledger.py。
- 备份：`/var/backups/kivastep-prod/20261205-legacy-live-fix/`
  （ledger.py、gateway.py、state.sqlite.before）。
- 生产 ledger.py：d31312c3… → c0a1a185…；gateway.py 382c0a87… 未动，
  adapter 30e3ca41… 未动。服务重启成功，healthz `prod-real`。
- 部署后账本：member_keys 101 → 100，legacy 行 16 → 15，
  已删成员 legacy 行 15 条未动，requests 53、unknown 7 未变；
  PubVerify3 的 legacy 行已删、flag=1；标记行 1 条；
  仅有的 1 个“活着成员无初始 Key 行”就是 PubVerify3 本人（符合预期，
  回填正确跳过它）。
- 冒烟：无凭证管理页 401、无 Key 聊天 401、管理页 Key 表 200、
  复制按钮（data-copy-mask）在位；frame_observations 表在、0 行，
  帧级观测未受影响。

## Dot 19:14 补验收：事务原子性隔离断点（2026-12-05 19:26，**有缺口，已修代码、已部署**）
- 要求：隔离库内中途抛异常，验证清理、回填、标记行三者都回滚。
- **探针发现真缺口**：三处断点（标记 INSERT / 清理 DELETE / 回填 INSERT 各挂 `RAISE(ABORT)` 触发器）都抛出了异常，但**回滚没有发生**——清理的删除、flag 置位、列添加、标记行全都留在了库里。根因已用最小用例确认：`Ledger.__init__` 先开 `BEGIN IMMEDIATE`，随即调 `db.executescript()` 做建表——`executescript()` 在 `isolation_level=None`（Python 3.12.3 / SQLite 3.45.1）下会隐式提交，事务就此结束，之后的所有语句都在自动提交模式下逐条提交；`connection()` 的 rollback 因无进行中事务成了空操作。清理、回填、标记行三者之前并不原子。
- 修复（只改 ledger.py 一处）：`executescript("""...""")` 改成逐条 `db.execute()`（脚本可干净拆成 8 条单语句），并加注释说明原因，防止以后被“简化”回去。整个 `__init__` 从此确实在单一事务里。生产 ledger.py c0a1a185… → 7673aa90…，gateway.py 382c0a87…、adapter 30e3ca41… 未动；备份 `/var/backups/kivastep-prod/20261205-atomicity/`（ledger/gateway/adapter/state.sqlite.before）。
- 断点测试 `test_atomicity_breakpoint.py`：45/45 全过。BP0 对照（未修版 c0a1a185…）在同一断点下状态不一致、清理已持久化——证明测试能抓到缺陷；BP1（标记行失败）/BP2（清理失败）/BP3（回填失败）三处：异常都向上传播、异常后全库快照（全部表 + sqlite_master，时间戳掩码）与断点前逐行一致——已复活 legacy 行还在、flag 列根本不存在（ALTER TABLE 也回滚了）、C 成员 0 行、标记行 0 条、inflight 请求仍是 inflight；去掉触发器重跑后迁移正常完成、结果符合预期。
- 全部 mock 用修复版重跑、零付费：原 22/22 + 轮换删除 65/65 + 回滚 21/21 + 原子性 45/45 = 153 项全过（本地与高配机 Python 3.12.3 双边）；RB7 固定版重放也过（备份拷贝上跑修复版迁移，members/member_keys/applied_migrations 与线上逐行一致，requests 53 也一致）。
- 部署后验证：服务重启成功、healthz `prod-real`；冒烟管理页 401/200、无 Key 聊天 401、根路径 404；账本计数与部署前完全一致（member_keys 100、legacy 15、已删成员 legacy 15、requests 53、unknown 7、标记 1、PubVerify3 flag=1、frame_observations 0 行、live Key 7）；journal 近 5 分钟 0 条 traceback/error。

## Dot 19:05 补验收（2026-12-05 19:12，零付费、无缺口、生产未动）
- ①轮换后删除 `test_rotation_delete.py`：R1–R12 共 65/65 全过。
  系统矩阵：轮换后删旧初始行 / 删当前轮换 Key / 两次轮换后删第一把 /
  删当前把 / 删初始后轮换 / 删初始→轮换→删轮换把→新建 Key /
  轮换后新建 Key / 只作废不删 / 两把都删 / 删初始后删成员 / 禁用再启用。
  每种都验：被删 token 401、剩下的 token 仍通、flag 值正确、重启后无
  legacy 行复活。关键结论：删当前轮换 Key 时 flag=1 是**必需的**——
  该 Key 的哈希就是 members.key_hash，删行后哈希空出，没有 flag 的话
  回填会在重启时把它当 legacy 行插回来（旧版对照 R2-CTRL 已复现：
  旧代码下被删的轮换 Key 重启后复活且可鉴权）。作废（revoke）不置 flag，
  只删行才置。
- ②迁移回滚 `test_migration_rollback.py`：RB1–RB6 共 21/21 全过。
  Mock：从快照回滚（删标记表、按快照恢复各表行、flag 全清 0）后数据与
  迁移前逐行一致；重跑迁移复现同一结果（时间戳字段除外）；回滚后用旧
  代码启动，复活 bug 如期回来（证明回滚确实恢复了迁移前状态，也证明
  “保持回滚”只能靠钉住旧版代码——新版代码只要启动、标记缺失就会重跑
  迁移）；删 flag 列后新版启动会重新加列、重跑迁移、结果一致。
  真实备份回放（RB7）：备份 state.sqlite.before 的拷贝上重跑迁移，
  与线上库全表逐行一致（时间戳字段除外），member_keys 100、legacy 15、
  仅 PubVerify3 flag=1、标记 1 条、requests 53。备份与线上 requests
  完全相同，部署后无新流量，全量恢复不丢数据。
- 回滚操作步骤（生产）：停服务 → 把
  `/var/backups/kivastep-prod/20261205-legacy-live-fix/state.sqlite.before`
  恢复为 `/var/lib/kivastep-prod/state.sqlite` → 启动服务，迁移重跑，
  得到与现在线上逐行一致的结果。限制：①回滚只能恢复到部署前状态，
  不能“撤销迁移但继续用新版代码跑”——新版启动时标记缺失即重跑迁移；
  要停留在回滚状态必须同时钉住旧版 ledger.py（d31312c3…），且复活 bug
  会回来。②flag 列（ALTER TABLE ADD COLUMN）不随数据回滚消除，留着
  无害（DEFAULT 0，新版启动时缺失会重建）。③精确回滚依赖该备份文件；
  若备份丢失，只能按快照逐行手术恢复（删标记、按备份值插回被删行、
  flag 清 0），无法凭空重建被删行的 created_at 等原始值。
- 结论：两项验收均无缺口，未改代码、未动生产。生产 SHA 验收后仍为
  gateway.py 382c0a87…、ledger.py c0a1a185…、adapter 30e3ca41…，
  服务 active。
