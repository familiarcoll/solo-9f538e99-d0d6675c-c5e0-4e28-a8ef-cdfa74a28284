# PostgreSQL WAL 保留边界演练 API

用 FastAPI + SQLite 模拟 PostgreSQL 的 WAL 段回收决策：给定当前 WAL 段、物理备库回放
位置、备份任务固定起点和复制槽状态，计算**可安全回收的最高完整 WAL 段**，并以乐观
并发控制把边界持久化（边界只能前进）。

## 领域规则

一个 WAL 段是固定大小（默认 16 MiB）的连续 LSN 区间。只有**整段**都低于所有保护点
的段才能回收。保护点：

| 保护点 | 含义 |
| --- | --- |
| 当前正在写的段 | 截止 LSN 不得超过 `current_segment_start_lsn` |
| 物理备库 `replayed_lsn` | 取所有备库中**最小**（最慢/滞后备库决定上限） |
| 备份任务 `backup_start_lsn` | 备份固定 pin，回放到该点之前的 WAL 都要保留 |
| 活跃复制槽 `restart_lsn` | 槽保留 WAL 的最老位置（NULL 表示不 pin） |
| **失效（`active=false`）槽** | 列为 `blockers`，整份快照不可回收，**不能忽略** |

截止 LSN = 所有保护点 LSN 的最小值；最高可回收完整段 =
`(cutoff // segment_size - 1) * segment_size`（截止点恰好落在段边界时，该段仍被
占用，需再退一段；没有完整段时返回 `reclaimable=false`）。

### 同名对象与记录顺序（重要）

两份采集结果合并后可能出现**同类同名**的多条记录（如同一备库出现两次、同一复制槽
既有活跃记录又有失效记录）。规则如下，且与记录顺序无关：

- **每条记录都参与判定**，不是"后者覆盖前者"。
- 同类同名对象取其中**最小的有效 LSN** 作为保护点：备库取最小 `replayed_lsn`；
  活跃槽取最小非 NULL `restart_lsn`（NULL 不构成 pin）。
- **只要同名槽有任意一条记录 `active=false`，该槽即失效并阻塞整份快照回收**，
  即使另一条同名记录是活跃的。
- 快照哈希按上述合并后的语义计算（含规则版本号），因此同名记录换序、或重复提交
  同一快照，都会得到**同一个 plan**，不会放宽回收范围。

## 并发与持久化语义

- 同一快照（规范化后做 SHA-256，元素顺序无关、整数与 `X/Y` 文本 LSN 等价）重试
  始终返回**同一个 plan**，`snapshot_hash` 上有 UNIQUE 约束兜底。
- 提交带 `expected_version`：与当前版本不符返回 `409 stale_version`，状态不变。
- 边界**只能前进**：过期/回退计划提交时为 no-op，版本号不增加。
- 版本检查、单调性检查与更新在单个 `BEGIN IMMEDIATE` 事务内原子完成；写入失败
  一律 ROLLBACK，旧边界保留。
- 计划、当前边界、边界推进日志全部落在 SQLite；进程重启后原样恢复（已自测）。

### 旧 SQLite 卷与待提交计划

- 启动时自动迁移旧卷（`plans` 表补 `rules_version` 列），旧记录标记为
  `rules_version=1`，其 `plan_id`、截止 LSN、回收上限等**原始数值不变**，仍可按
  原编号 `GET /plans/{id}` 查到当时算出的结果。
- 旧计划在提交前会按**其自身快照**以新规则复算：
  - 复算出的安全上限**低于**旧计划上限 ⇒ 拒绝提交，返回
    `409 plan_requires_recompute`（附 `stored_` / `safe_` 两个上限和
    `next_action`），**不改动当前边界、版本和提交历史**；调用方应把同一快照重新
    `POST /reclaim` 得到修正计划后再提交。
  - 旧计划仍在新规则安全范围内 ⇒ 走正常的 `expected_version` 与单调边界规则。
  - 已提交的旧计划属于既有历史，重复提交按普通 no-op 处理。
- 响应中的 `rules_version` / `requires_recompute` 字段标明计划是否由旧规则生成。

## API

| 方法 | 路径 | 说明 |
| --- | --- | --- |
| POST | `/reclaim` | 提交保护点快照，返回计划（201；相同快照幂等返回同一计划） |
| POST | `/plans/{plan_id}/commit` | 带 `expected_version` 提交；409=`stale_version` 或 `plan_requires_recompute` |
| GET | `/plans` | 查询历史计划（含是否已提交、提交版本） |
| GET | `/plans/{plan_id}` | 查询单个计划 |
| GET | `/boundary` | 当前已提交边界与版本 |
| GET | `/health` | 健康检查 |

LSN 可传 uint64 整数或 PostgreSQL 风格十六进制字符串（如 `"0/03000000"`），响应中
两种形式都会给出，并附段文件名（如 `000000010000000000000002`）。

### 请求示例

```json
POST /reclaim
{
  "current_segment_start_lsn": 50331648,
  "current_segment_end_lsn": 67108864,
  "backup_start_lsn": 67108864,
  "segment_size": 16777216,
  "standbys": [
    {"name": "fast", "replayed_lsn": 83886080},
    {"name": "laggard", "replayed_lsn": 16781312}
  ],
  "slots": [
    {"name": "slot_a", "active": true, "restart_lsn": 50331648},
    {"name": "dead_slot", "active": false, "restart_lsn": 16777216}
  ]
}
```

存在失效槽时响应：

```json
{
  "reclaimable": false,
  "highest_reclaimable_segment_start_lsn": null,
  "blockers": [
    {"type": "invalid_slot", "name": "dead_slot", "detail": "..."}
  ]
}
```

提交：`POST /plans/{id}/commit`，body `{"expected_version": 0}`。

## 本地运行

```bash
pip install -r requirements.txt
WAL_REHEARSAL_DB=./data/wal_retention.db uvicorn app.main:app --reload
# 自测（无需运行服务，使用 FastAPI TestClient + 临时库）
python -m pytest tests/ -q
# 对已运行服务的端到端冒烟（仅用标准库）
python scripts/smoke_test.py http://127.0.0.1:8000
# 旧卷（legacy schema）待提交计划的拒绝/重做自测：自动启停服务、临时库
python scripts/legacy_volume_check.py
```

## Docker Compose

```bash
docker compose up --build -d
curl http://127.0.0.1:8000/health
docker compose logs -f
```

SQLite 数据保存在命名卷 `wal_retention_data`（容器内 `/data`），`docker compose
down` 不会删除卷；如需清空：`docker compose down -v`。沿用旧卷升级镜像时，启动会
自动迁移 schema，旧计划保留原编号与原始数值（见上文"旧 SQLite 卷与待提交计划"）。

## 目录结构

```
app/
  lsn.py         # LSN 解析/格式化、段对齐与最高完整段计算（纯函数）
  retention.py   # 保护点汇总、失效槽阻塞、快照规范化哈希（纯函数）
  schemas.py     # Pydantic 请求/响应模型
  storage.py     # SQLite：plans 表、边界 meta、boundary_log、原子提交
  main.py        # FastAPI 路由
tests/           # pytest 用例（纯逻辑 + API + 换序/同名 + 旧卷迁移/拒绝提交）
scripts/smoke_test.py  # 对真实 HTTP 服务的标准库冒烟脚本
```
