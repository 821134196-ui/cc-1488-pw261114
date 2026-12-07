# objectcatalog — 本地磁盘热层 + 冷层合并的对象目录

一个只用 Python 标准库实现的两级对象目录：**热层**是追加写、CRC 校验的 WAL 段文件；
旧记录由整理（compaction）事务合并成**不可变冷层文件**。点查跨两层、按全局 seq
决定版本顺序；删除墓碑在旧值仍存活于合并集合之外时**绝不丢弃**；空间不足时整理
决策受容量与重启保留区约束，且任何中断都能靠 manifest + `CURRENT` 原子提交点
恢复到可重启、数据正确的状态。

仓库同时提供：

- **点查 / 整理 / 保留区决策**三类能力的库 API 与 CLI；
- 两种整理调度策略的可重跑对比：**按访问热度推进（heat）** 与
  **优先清理删除密集区（delete-density）**；
- 固定种子 `1488` 的确定性构造数据、固定 6000 次点查 trace 与期望状态；
- 5 个中断/ENOSPC 场景（真实子进程 `os._exit(97)` 杀在 4 个提交窗口 +
  注入 ENOSPC）和 3 个空间决策场景；
- 输出**冷层命中数**与**确切回收字节数**（物理删除量、新文件写入量、净回收量
  三方对账，并有 ledger 与数据盘字节差交叉验证）。

最近一次干净运行（`seed=1488`，Python 3.11，WSL2 / 9p 挂载，全套约 43 s）：

```
22 tests OK（scripts/run_tests.sh）
python3 -I run_demo.py  -> EXIT=0
ALL SCENARIOS RESTARTABLE AND DATA-CORRECT: True
```

---

## 1. 快速开始

```bash
# 1) 全部单元/集成测试（22 个，stdlib unittest，无需第三方依赖）
bash scripts/run_tests.sh

# 2) 重建全部构造数据 + 跑完整场景矩阵，产物写入 ./runs/ 并打印 report.txt
bash scripts/run_demo.sh                 # 等价于 python3 -I run_demo.py
bash scripts/run_demo.sh --out /tmp/oc   # 自定义输出目录
bash scripts/run_demo.sh --seed 1488     # 换种子（默认 1488；数字随之改变但可复现）
```

> 约定：读取不可信数据的 Python 一律用 `python3 -I`（隔离模式）。本项目自身代码
> 与 `run_demo.py` 都按 `python3 -I` 运行；`scripts/` 下的包装脚本已内置。

CLI 手工体验（`--root` 默认取 `$OCAT_ROOT`，否则 `/tmp/objectcatalog`）：

```bash
OC="python3 -I /workspace/objectcatalog/cli.py --root /tmp/demo-cat"
$OC init
$OC put --key user:42 --value '{"name":"ada"}'
$OC get --key user:42 --json          # 输出 status/tier/seq/value
$OC delete --key user:42
$OC roll
$OC stats
$OC compact --policy heat --rounds 4
$OC compact --files h-000002.log? ... # --files 接受 file_id 逗号列表（h-000002 / c-000001）
$OC recover
$OC verify --expected runs/expected.json
```

`compact` 的故障/空间开关（场景脚本就是用它们做真实中断）：

```
--policy {heat,delete-density} --rounds N
--files c-000001,h-000002,h-000003
--capacity-bytes B --reserve-bytes B      # 虚拟容量 + 重启保留区
--crash-at {before_stage_write,after_stage,after_rename,
            after_manifest,after_commit,after_delete_one}
--enospc-after-bytes B                    # 写到该字节数后抛 DiskSpaceError
```

退出码：`get` 未找到 key=4；`verify` 不一致=3；`compact` 注入崩溃=97（子进程
`os._exit`，模拟真杀进程）；其他错误=2；`recover` 报告异常=5。

---

## 2. 目录结构与产物

```
objectcatalog/
  model.py      常量/异常/数据类（帧格式、报告、RecoveryReport…）
  framing.py    CRC32 帧编解码、WAL 扫描（TornTail 定位）、冷文件构建与索引
  space.py      SpaceBudget（容量/保留区/effective_free/can_fit）、FaultInjector、fsync/原子写
  manifest.py   目录初始化、代次 manifest、原子 CURRENT、flock、recover_catalog
  catalog.py    Catalog：put/delete/get、热段滚动、读句柄缓存、reload 索引、verify
  compact.py    plan_compaction（安全谓词+精确记账）/ execute_plan（事务协议）/ organize
  policies.py   候选生成（单文件 + 共享 key 并查集区域）与两种排序键
  build.py      seed=1488 确定性构造计划、value/trace 生成、materialize、artifacts
  cli.py        命令行
tests/          22 个测试：framing / engine / 墓碑安全与策略 / 崩溃窗口与空间决策
run_demo.py     场景套件主程序（构造→双策略→墓碑陷阱→中断→空间决策→report）
scripts/        run_tests.sh、run_demo.sh
runs/           运行产物（.gitignore 忽略，可随时整体删除后重跑）
```

`runs/` 关键产物：

| 文件/目录 | 内容 |
|---|---|
| `construction-plan.json` | 确定性构造步骤（put/delete/roll/compact 的完整顺序与参数） |
| `expected.json` | 每个 key 的最终期望状态：`key -> hex(value)` 或 `null`（已删除/不存在），约 6400 key |
| `traces.json` | `warmup`（2000 次，建立热度）与 `measurement`（6000 次固定点查序列） |
| `base/` | 构造出的基准目录（1 个冷文件 + 7 个热段，含 meta/ledger/heat） |
| `policy-heat/`、`policy-delete_density/` | 两个策略各自 4 轮整理后的克隆 |
| `trap/` | 墓碑保留两移动 + 重启证据目录 |
| `crash-*`、`enospc-write/` | 5 个中断场景目录（子进程崩溃/ENOSPC 后已 recover+verify） |
| `space-tight/`、`space-decision/`、`space-all-blocked-mini/` | 三个保留区决策场景 |
| `report.json` / `report.txt` | 全部结构化结果与人类可读报告（冷层命中、确切回收量、决策链） |

每个 catalog 根的布局：

```
<hot>/h-000001.log ...        热层 WAL，帧序列；最大编号且非空(或空)的是 active 段
<cold>/c-000001.cold ...      冷层不可变文件：数据帧 + 索引块 + 28B CRC footer
<meta>/CURRENT                纯文本指向当前 manifest 文件名（唯一提交点，temp+replace 原子切换）
<meta>/manifests/m-000001.json ...  代次清单：cold 列表、obsolete 待删列表、compaction_id
<meta>/catalog.lock           fcntl.flock 互斥锁
<meta>/heat.json              每 key 读取计数（可容忍损坏，原子写）
<meta>/reclaim-ledger.jsonl   每次已提交整理的精确回收台账（含逐条安全决策）
<meta>/recovery-ledger.jsonl  每次恢复的对账记录
```

---

## 3. 存储格式与跨两层点查

### 3.1 热层帧（`framing.py`）

```
MAGIC "OCAT"(4) | version B | flags B | seq Q | key_len I | value_len Q | op B | key UTF-8 | value | CRC32(4)
```

- 头部 27 B + CRC 4 B，**帧开销 `FRAME_OVERHEAD = 31 + len(key)`**；
- `seq` 是全局单调递增序号，跨热/冷两层唯一且有序，版本顺序只认 seq；
- `op = 1 PUT / 2 DEL`；DEL 帧的值强制为空；
- 扫描时：完整帧 CRC 错 → `CorruptFrame`；尾部截断/半帧 → `TornTail(valid_end)`，
  恢复时把 active 段截断到 `valid_end`（崩溃在 append 中途不会污染索引）。

### 3.2 冷层文件（`build_cold_file` / `read_cold_index`）

```
[有序数据帧 …] [索引项 …] [footer: data_bytes Q | index_bytes Q | index_crc I | MAGIC "OCOLD001"(8)]
索引项 = seq Q | offset Q | op B | key_len I | key UTF-8 | frame_crc I     （定长 25 + key 长度）
```

- 数据帧按 `(key, seq)` 排序重写，**保留原始 seq/op/value**（整理不改变版本身份）；
- footer 几何校验 `index_offset + index_len + 28 == filesize` 与索引 CRC；
- 点查通过索引项的 `offset` 用缓存的文件句柄 `read_frame_at_handle` 随机读回整帧
  并复核 seq/key/op（在 9p 挂载上句柄缓存把全套件从 3m26s 降到 ~43 s）。

### 3.3 点查语义（`Catalog.get`）

1. 查内存版本索引 `versions[key]`（reload 时由全部热段扫描 + 全部冷索引建立），
   取 `seq` 最大的 `Loc`（可能在热或冷）；
2. 无 Loc → `absent`；最新为 DEL → `deleted`（并标注 `tier=hot/cold`，
   **冷层墓碑也计入 cold hit**）；最新为 PUT → 读帧校验后返回 value 与 `tier`；
3. 指标分别累计 `hot_value_hits / cold_value_hits / hot_tombstone_hits /
   cold_tombstone_hits`；trace 测量用 `track_heat=False`，避免测量本身污染热度。

---

## 4. 核心安全不变量

### 4.1 墓碑不能在旧值尚存时被丢弃（任务硬性要求）

一次整理选择文件集合 `S`（候选的 `file_ids`）。对每个涉及 key，取全局最新版本
`newest = max(versions[key])`，按下面的**精确谓词**决策（`plan_compaction`）：

| 条件 | 动作 | 报告计数 |
|---|---|---|
| `newest.file_id ∉ S`（权威状态在未选中的文件里） | 选中文件中该 key 的旧记录全部丢弃，不输出 | — |
| `newest` 是 PUT 且在 `S` 内 | 重写该 PUT 到冷输出 | `records_out` |
| `newest` 是 DEL 且在 `S` 内，且存在更旧版本 `v` 满足 `v.seq < newest.seq 且 v.file_id ∉ S` | **把墓碑原样写入冷输出**，并记安全说明（列出仍持有旧值的文件） | `tombstones_kept += 1` |
| `newest` 是 DEL 且所有更旧版本都在 `S` 内 | 该 key 整条链在同一事务内消失，输出中不含该 key | `keys_purged += 1` |

关键在于第三种情况：如果把墓碑 GC 掉，而 `c-000001`/`h-000002` 里的旧 PUT 还在，
重启后旧值就会"复活"。本实现把墓碑传播进新冷文件，直到**同一次合并**把所有旧版本
原子地纳入集合后才允许彻底 purge。

**实测证据（`runs/trap/`，报告 `[tombstone-retention rule]`，`RULE HELD = True`）：**

基准中 `legacy-0000..0399` 共 400 个 key 的版本链分布在三个文件：
`c-000001`（1200 条 v1 PUT）、`h-000002`（1200 条 v2 PUT，其中前 400 个 key 已有 v2）、
`h-000003`（400 条 DEL，seq 2401…）。

- **移动 1**：只整理 `h-000003` → 生成 `c-000002.cold`（31,228 B）。
  `tombstones_kept=400`、`keys_purged=0`、`records_out=400`，每条安全说明都写明
  `older value(s) still in ['c-000001', 'h-000002']`；`c-000001`、`h-000002` 原样保留。
- **关闭后全新进程重开**：`legacy-0000` 读到 `status=deleted, tier=cold, seq=2401`
  （墓碑从新冷文件服务，旧值未复活）；`legacy-0400`（未删除 key）仍在热层
  `ok/hot seq=1601 value_len=160`；`verify --expected` 6400 key 零不一致。
- **移动 2**：把整条链 `[c-000002, c-000001, h-000002]` 一起整理 →
  输出 190,428 B（800 条存活 v2），`keys_purged=400`、`tombstones_kept=0`；
  物理删除 31,228+208,828+242,400 = **482,456 B**，净回收 **292,028 B**。
- **再次重启后**：`legacy-0000 -> absent`（链已全灭），`legacy-0400 -> ok/cold`
  且值与 `expected.json` 完全一致（160 B 确定性值）。

单元测试 `tests/test_safety_compaction.py::test_tombstone_retained_while_old_value_survives`
在迷你孪生目录上把同一证据固化为断言（含重启与值比对）。

### 4.2 崩溃安全的整理事务协议

`execute_plan` 的提交序列与故障检查点：

```
1. (checkpoint before_stage_write)
2. 在 cold/ 下写 c-NNNNNN.cold.staging：数据帧 → fsync → 索引块 → CRC footer → fsync
   （FaultInjector 可在每帧写入时计费，超阈值抛 DiskSpaceError 模拟 ENOSPC）
   校验实际文件大小 == plan 精确预算，否则 CatalogAccountingError
3. checkpoint after_stage
4. os.replace(staging -> c-NNNNNN.cold)（同目录原子改名）+ fsync(cold/)
   checkpoint after_rename
5. 写新代次 meta/manifests/m-(gen+1).json（temp+replace+fsync dir），
   其中 cold=新冷清单，obsolete=本次待删输入文件（含登记 size/reason）
   checkpoint after_manifest
6. 原子写 meta/CURRENT 指向新 manifest（temp+replace+fsync meta/）   ← 唯一提交点
   checkpoint after_commit
7. 按 obsolete 顺序 unlink 输入文件，逐个 stat 累计 physical_freed_bytes
   checkpoint after_delete_one（第 0 个删除后）
8. fsync hot/ 与 cold/；追加 reclaim-ledger.jsonl（含全部精确数字与安全决策）
9. catalog.reload() 重建内存索引
```

- 注入崩溃（`InjectedCrash`）**故意保留现场**，由 `recover_catalog`（在
  `Catalog.open(recover=True)` 与 CLI `recover` 中执行，持同一把 flock）对账：
  1. 清空 `tmp/`、`*.staging`、`*.tmp`、`m-*.json.tmp`（统计 orphan 字节/文件）；
  2. 读取 **CURRENT 指向的已提交 manifest**，把 `obsolete` 中仍存在的文件删掉，
     分别累计 `obsolete_bytes`（manifest 登记尺寸）、`deleted_now_bytes`（本次实删
     stat）、`already_absent_bytes`（崩溃进程已删）；
  3. 删除 cold/ 中不在已提交 manifest `cold` 清单内的 `c-*.cold`（未提交输出孤儿）；
  4. 若已提交的冷文件缺失 → `CatalogCorrupt`（绝不静默继续）；
  5. 找最大编号热段作为 active，遇 `TornTail` 截断到 `valid_end` 并记
     `truncated_torn_bytes`；
  6. fsync 目录并追加 `meta/recovery-ledger.jsonl`。
- 普通异常（含注入 ENOSPC、记账不符）的 abort 路径会立即删掉自己的 `.staging`
  再抛出；manifest/CURRENT 未动，目录停在旧代次。

**实测中断矩阵（`runs/report.txt [interrupted ...]`，全部真实子进程）：**

| 场景 | 注入点 | 子进程 RC | 恢复后重启 | verify 6400 key | 对账结果 |
|---|---|---:|:---:|:---:|---|
| crash-stage | `after_stage`（staging 已写完未改名） | 97 | True | True | 回滚：recovery 删除 190,428 B `.staging` 孤儿；三个输入文件都在 |
| crash-manifest | `after_manifest`（新 manifest 已写、CURRENT 未切） | 97 | True | True | 回滚：未提交的 `c-000002.cold`（190,428 B）作孤儿清除；CURRENT 仍 gen-2 |
| crash-commit | `after_commit`（CURRENT 已切、尚未删输入） | 97 | True | True | 提交：`obsolete_bytes=468,028` 全部本次删除，**与计划目标字节精确相等** |
| crash-delete-one | 删完第 1 个 obsolete 项后 | 97 | True | True | `deleted_now=259,200`（h-000002+h-000003）+ `already_absent=208,828`（c-000001 被崩溃进程删掉）= **468,028** |
| enospc-write | 冷文件写到 40,000 B 注入 ENOSPC | 2 | True | True | abort 自清 staging；recovery orphan=0；旧 manifest 不变；三输入完好 |

其中中断事务的目标集合是 `c-000001 + h-000002 + h-000003`，精确尺寸之和
`208,828 + 242,400 + 16,800 = 468,028 B`，由 `base-stats.json` 的真实 stat 生成，
场景脚本断言 `accounting_matches_plan=True`。回滚场景 recovery 行里的
`obsolete_bytes=165,600 already_absent=165,600` 是基准构造时 baseline 整理遗留的
`h-000001`  obsolete 标记（1200 × 138 B 的 legacy v1 帧），恢复时幂等对账，
同样是正确行为。

单元测试 `tests/test_crash_space.py::CrashWindowTests` 对五个窗口逐一在进程内
断言了同样的性质（含 `after_delete_one` 的两项之和、ENOSPC 后无 staging 残留）。

### 4.3 空间压力与保留区决策（任务要求"空间不足更不能把目录压缩到无法重启"）

`SpaceBudget`（`space.py`）：

```
used          = 整个 catalog 根的文件表观字节和（含 meta/ledger/manifest）
effective_free = capacity 模式: max(0, capacity - used - reserve_bytes)
                 真实磁盘模式(capacity=None): max(0, shutil.disk_usage(root).free - MIN_RESTART_RESERVE)
can_fit(need) = need <= effective_free；否则返回带完整算式的 reason
restart_reserve(...) = max(reserve, 32KiB 下限, manifest+64KiB, ledger+16KiB)
```

决策循环（`organize`）每轮：重新生成候选与精确计划 → 策略排序 → **按排序顺序逐个
过空间闸门**，第一个 `plan.output_file_bytes <= effective_free` 的候选被执行；
未通过的候选全部记入 `score_detail.blocked_alternatives`（含 need/free/reason）；
若一个都放不下，产出 `approved=False` 的 blocked 报告并停止，**不触碰目录**。
注意 `output_file_bytes` 对零输出的纯 purge 计划为 **0**（不写冷文件），所以
即使 free=0，"只删除、不产出"的清理事务仍可执行——它只释放空间，是压力下的安全
逃生阀；任何带正输出的迁移在 free=0 时一律被拒。

**实测三个空间场景（报告 `[space / retention-zone decisions]`）：**

1. `tight-capacity-refuses-outputs`：克隆基准，`capacity = used-4096`
   （1,527,865 → cap 1,523,769），`reserve=32768`，初始 `free_init=0`。
   第 1 轮 heat 排序先试 `single:h-000007`（需 332,028，free=0，拒）与
   `single:h-000003`（需 31,228，free=0，拒，且它本就要保留 400 墓碑），
   最终选中唯一零输出的 `single:h-000004`（dd 删除链整段在文件内，purge 1200
   key，释放 187,200 B）。`output_bearing_commits=0`、`invariant_held=True`，
   事后 verify 6400 key 通过、全新进程重启 verify 通过
   （`free_final=39,636` 是 purge 后含 ledger/manifest 增长的实测值，账可逐字节复算）。
2. `moderate-capacity-fallback-decisions`：`cap = used+200,000`，reserve 32768，
   `free_init=167,232`。3 轮真实决策链：
   - r1：`h-000007` 需 332,028 > 闸门时 free 167,035 → 跳过；选 `h-000003`
     （31,228，保留 400 墓碑）；
   - r2：free 降到 110,515，`h-000007` 仍不够 → 选零输出 `h-000004` purge
     （+187,200）；
   - r3：free=187,225，依次拒绝 `h-000007`(332,028)、`h-000005`(460,028)、
     区域 `c-000001+c-000002+h-000002` 与 `h-000002`（各需 190,428，**仅差 3,203 B**）
     等 6 个候选，最终选 `h-000006`（需 108,028）。
   三轮后 verify + 重启均 OK。这组"差一点点也不硬写"的记录就是保留区决策的直接证据。
3. `all-blocked-mini-nothing-fits`：20 个 100 B 值的小目录 roll 出一个密封热段，
   `capacity=used=3,156`、`reserve=10^9` → free=0；唯一候选需 3,388 B，
   organizer 返回恰好 1 条 `approved=False` 报告，reason 含 `virtual capacity ...`；
   热目录文件列表前后不变，verify 与重启均 OK。

对应单元测试：`SpaceDecisionTests`（紧预算无正输出提交、全阻塞报告、中等预算回退、
`can_fit` 算式）。

---

## 5. 两种整理策略的对比（同一构造、同一 trace、各 4 轮）

### 5.1 候选与排序

- **候选生成**（`policies.py`）：每个密封热段（active 段排除）与每个冷文件各一个
  `single:<file_id>` 候选；再用并查集把**共享过 key** 的文件合并成
  `region:<id>+<id>...` 区域候选（跨热/冷的整条版本链可以一次原子合并，这是
  delete-density 能把 legacy 链一次性 purge 的原因）；无 key 候选丢弃。
- **heat 排序键**（且 heat 策略只考虑含热文件的候选）：
  `(是否存在存活 PUT 胜者[0/1], 候选内胜者平均读取热度 asc, 最大热度 asc,
   −其中零热度 PUT 胜者的帧字节数, candidate_id)`。
  直觉：先搬"最久没被读、又占大字节"的冷数据；热度来自 `meta/heat.json`
  （构造后先跑 2000 次 warmup trace 落盘）。
- **delete-density 排序键**：
  `(−purge_ratio, −purged_record_bytes, −delete_records_in, candidate_id)`，
  其中 `purge_ratio = 可消除记录帧字节 / 输入帧字节`——优先清理删除占比最高、
  能整体 purge 的区域。

### 5.2 确定性构造数据（seed=1488）

`build.py` 用 `random.Random(f"{seed}:{zone}:{i}:v{version}").randbytes(size)`
生成每个值，trace 种子用 `zlib.crc32(tag)` 混入（避免 Python 带盐 `hash` 导致
不可复现）。基准共 **6,400 key、数据面 1,496,728 B**，步骤顺序固定：

| 阶段 | 内容 | 落盘文件 |
|---|---|---|
| legacy | 1200 key × v1(96 B) PUT | h-000001（165,600 B） |
| baseline 整理 | `compact [h-000001]` | c-000001.cold（208,828 B，含索引/页脚）；h1 删除，gen-2 manifest |
| legacy v2 | 1200 key × v2(160 B) PUT | h-000002（242,400 B） |
| legacy 删除 | `legacy-0000..0399` 共 **400** 条 DEL | h-000003（16,800 B，400×42 B 帧） |
| dd | 1200 key 各 PUT(80 B)+DEL（删除密集区） | h-000004（187,200 B，2400 帧） |
| obj v1 | 3000 key × 112 B | h-000005（453,000 B） |
| obj v2 | 其中 500 key 覆盖为 144 B | h-000006（91,500 B） |
| batch | 1000 key × 256 B | h-000007（297,000 B） |
| roll | 空 active 段 | h-000008（0 B） |

warmup trace 2000 次，权重 `obj_hot .65 / obj_mid .22 / legacy_live .13`；
measurement trace 6000 次，权重
`obj_hot .28 / obj_mid .22 / legacy_live .10 / legacy_deleted .06 / dd .12 / batch .22`
（两个策略克隆跑的是**同一个** `traces.json` 序列）。构造结束 `verify_expected`
对 6400 key 逐值比对，mismatch=0。

### 5.3 实测对比结果（本次干净运行，字节数跨运行逐字节复现）

| 策略 | 冷层值命中 | 冷层墓碑命中 | 热层值命中 | deleted | absent | 物理删除 freed | 新冷输出 | **净回收 net** | 保留墓碑 |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| **heat** | **2,604** | 406 | 2,279 | 406 | 711 | 954,000 B | 823,284 B | **+130,716 B** | **400** |
| **delete-density** | 1,884 | 0 | 2,999 | 0 | 1,117 | 1,108,228 B | 650,456 B | **+457,772 B** | 0 |

冷层解决请求总数（值+墓碑）：heat **3,010/6,000（50.2%）**，
delete-density **1,884/6,000（31.4%）**。两条策略整理后均 `verify ok=True
mismatches=0`，且各自克隆在全新进程重开后 verify 仍 ok。

**heat 的 4 轮路径与命中来源：**

1. r1 `single:h-000007`（batch，热度 0、最大字节）→ batch 池
   **1282/1282 次读全部落到冷层**；输出 332,028 > 输入 297,000（冷索引
   1000×35 B + footer 带来 +35,028 B 写放大，净 −35,028）。
2. r2 `single:h-000003` → 安全规则触发，**保留 400 墓碑**到 c-000002；
   `legacy_deleted` 池 406 次读全部由冷层墓碑应答（coldTomb=406）。
3. r3 `single:h-000004` → dd 链全在集内，purge 1200 key，零输出，净回收
   187,200 B；此后 dd 池 711 次读全部 `absent`。
4. r4 `single:h-000005`（mean_heat=0.1792）→ 重写 2500 个存活 obj 版本、
   消除被 h-000006 遮蔽的 75,500 B 旧 v1 帧；`obj_mid` 池 **1322/1322 冷命中**。
   `obj_hot` 1717 次与 `legacy_live` 562 次仍在热层（h-000006 / h-000002
   未被 4 轮选中），构成 2,279 次热值命中。

**delete-density 的 4 轮路径：**

1. r1 `single:h-000004` purge_ratio=1.0 → 净回收 187,200 B，dd 711 次读变 absent；
2. r2 `single:c-000001`（冷文件也可作为清理候选）→ 其中 165,600 B 是已被
   h-000002/h-000003 取代的 legacy v1 帧，整文件 purge，回收 208,828 B；
3. r3 区域 `h-000002+h-000003`（并查集把共享 legacy key 的两文件合并）→
   400 个删除 key 整条链（含 c-000001 旧值，已在 r2 删除）同事务 purge，
   800 个存活 v2 重写为 190,428 B；`legacy_live` **562/562 转冷**，
   `legacy_deleted` 406 次读全部 absent（所以 coldTomb=0、deleted=0）；
4. r4 `single:h-000005` → obj_mid 1322/1322 转冷。batch 段因删除密度为 0
   始终未被选中，1282 次 batch 读全部留在热层（计入 2,999 热值命中）。

**对比结论（正是任务要求的两种推进方式的取舍）：**

- **heat 优先把"低热度、大体积"的活数据迁到冷层**，冷层命中率更高
  （值命中 2604 vs 1884，冷层总解决 3010 vs 1884），但它会单独碰到
  `h-000003` 这种"墓碑+外部旧值"文件，必须带着 400 个墓碑重写（小文件冷索引
  开销使该轮净 −14,428 B），且 4 轮内没来得及合并 legacy 全链，净回收较小
  （**130,716 B**），并保留 400 个墓碑。
- **delete-density 优先消灭删除密集区与被遮蔽旧版本**，回收量是 heat 的
  **3.5 倍**（**净 457,772 B** vs 130,716 B；物理删除 1,108,228 vs 954,000），
  且通过区域候选把跨文件版本链一次性合并，**零墓碑遗留**；代价是不碰低删除
  密度的 batch 热数据，冷层值命中更低，更多点查留在热层。
- 两种策略下数据正确性与重启可恢复性都由同一套安全协议保证；策略只改变
  "先整理谁"，不改变墓碑谓词与崩溃协议。

---

## 6. 确切回收量如何记账

每轮 `CompactionRoundReport` 与 `reclaim-ledger.jsonl` 同时给出：

- `input_bytes`：选中文件 registry 尺寸之和（stat）；
- `input_frame_bytes`：扫描得到的帧长之和（= `31+keylen+valuelen` 逐帧）；
- `output_bytes`：新冷文件实际大小（数据帧 + 索引项 `25+keylen` 每条 + 28 B
  footer），执行时断言 `== plan.output_file_bytes`；
- `purged_record_bytes = input_frame_bytes − output_data_bytes`（逻辑上被消除的
  记录帧字节）；
- `physical_freed_bytes`：删除 obsolete 时**逐个 `os.path.getsize` 后 unlink**
  累计的真实物理释放；
- `net_reclaimed_bytes = physical_freed_bytes − output_bytes`；
- 套件与测试还交叉验证不变量：
  `data_dir_bytes_before − data_dir_bytes_after == net_reclaimed_bytes`
  （`test_exact_reclaim_ledger_and_data_plane_delta` 对 h-000004 逐字节断言；
  demo 报告中 trap move2 的 482,456 − 190,428 = 292,028 同理）。

中断事务的"确切回收量"取自恢复后已提交 manifest 的 `obsolete_bytes`
（commit 窗口）或 0（回滚窗口，事务未提交），并与构造时从 `base-stats.json`
算出的目标字节 468,028 比对。

---

## 7. 作为库使用

```python
from objectcatalog.catalog import Catalog
from objectcatalog.compact import organize, compact_files
from objectcatalog.policies import POLICIES
from objectcatalog.space import SpaceBudget
from objectcatalog.space import FaultInjector

cat = Catalog.open("/tmp/my-catalog", create=True, hot_segment_bytes=256 * 1024)
cat.put("obj/1", b"...")
cat.get("obj/1")                 # GetResult(status="ok", tier="hot"|"cold", seq, value)
cat.delete("obj/1")
cat.save_heat()                  # 可选：持久化读取热度
reports = organize(cat, "heat", rounds=4,
                   budget=SpaceBudget("/tmp/my-catalog",
                                      capacity_bytes=10**9,
                                      reserve_bytes=64 * 1024))
# 显式整理指定文件（同样走完整事务协议）：
compact_files(cat, ["h-000002"], label="manual")
cat.close()
```

崩溃恢复也可单独调用：`from objectcatalog.manifest import recover_catalog;
RecoveryReport = recover_catalog("/tmp/my-catalog")`。

测试与场景全部基于 stdlib（`unittest`、`fcntl`、`zlib`、`struct`、`random`、
`subprocess`），无网络、无第三方依赖；所有"随机"数据均由固定种子确定性生成。

---

## 8. 已验证的边界与已知取舍

- 冷文件索引/footer 有固定开销（每条索引 `25+key_len`、footer 28 B），因此把
  很小的段迁到冷层可能出现 `output_bytes > input_bytes`（报告中各轮 `net` 为负
  即此原因）；这是格式的真实成本，记账如实呈现，策略排序用 `purged_record_bytes`
  与 purge_ratio 区分"真回收"和"搬家"。
- `reclaim-ledger.jsonl` 会逐条保存安全决策（如 1200 条 purge 说明），因此纯
  purge 轮的台账可能约 110 KB；它计入 `SpaceBudget.used_bytes()`，使后续轮的
  闸门更保守（这是刻意的：账本书写本身也消耗保留区之外的空间）。
- `SpaceBudget(capacity_bytes=None)` 时改用 `shutil.disk_usage` 真实剩余空间并
  保留 `MIN_RESTART_RESERVE=32 KiB`；demo 为可复现始终使用虚拟容量。
- 热度目前是每 key 累计读取计数（`heat.json`），未做时间衰减；trace 测量以
  `track_heat=False` 进行，策略对比只受 warmup 与构造路径影响，保证可复现。
- 锁是单机 `flock`；本项目定位为**本地磁盘热层**的单进程/单机目录，不涉及多机
  一致性。
