# dyno-calib-api — 测功机扭矩标定供参 API

测功机断电后，须重新取得**加载 / 卸载两条扭矩校准曲线**才能开工。本服务是单机
供参 API：标定员按机位提交两条曲线的测点，整套写入本地 WAL 并 `fsync` 落盘后
才回执版号；重启后按机位恢复出"最后完整落盘"的两条曲线及版号，半写记录无效。

更换扭矩传感器后，控制器须等重新标定才能取参。维修员在供参 API 上**登记换件**
（机位 + 工单号），登记记录落盘后才回执；登记确认后该机位查参只显示
**待标定**，且只接受当前工单的曲线提交，直到当前工单的加载/卸载曲线成套落盘。

## 设计

### WAL（每机位一个文件）

```
<data_dir>/wal/<机位>.wal

记录格式（大端）：
  magic       4 B   "TWAL"
  version     8 B   uint64，机位内单调递增（曲线与换件登记共用同一序列）
  ts_ns       8 B   uint64，提交时间
  payload_len 4 B   uint32
  payload     N B   JSON（见下）
  crc32       4 B   对 version|ts_ns|payload_len|payload 校验
```

payload 两类（无 `type` 字段的旧记录按无工单曲线兼容）：

```json
{"type":"curves","work_order":"WO-2001"|null,"curves":{"loading":[...],"unloading":[...]},"committed_at":...}
{"type":"replacement","work_order":"WO-2001","receipt":"...","registered_at":...,"supersedes":"WO-1000"|null}
```

- **提交路径**：校验 → 版号 +1 → 追加整条记录 → `fsync` 文件 → `fsync` 目录 →
  更新内存 → 回执版号。回执前记录已完整落盘。
- **半写记录无效**：记录只有完整存在且 CRC 匹配才有效；文件尾部的半写记录
  （torn tail）在恢复时被识别、统计并**截断**，后续追加不会落在垃圾字节之后。
  换件登记同理：**写到一半的登记在挂原卷重启后无效**，机位保持登记前状态，
  该工单号不会被"烧掉"，可重新登记。

### 换件登记与工单作用域

- 登记入口 `POST /stations/{机位}/part-replacements`，维修员填机位（路径）与
  工单号；登记记录 `fsync` 落盘后**才**返回回执（`receipt`、`registered_at`、
  `record_version`）。
- **重报当前工单幂等**：同一机位重报当前工单不再写盘，直接取回原登记回执
  （重启后同样成立，回执从 WAL 恢复）。
- **过往工单不能重新启用**：机位记住全部已确认工单（`history`），登记一个
  曾被取代的工单返回 409 `work_order_already_used`。
- 登记确认后，该机位**查参只显示待标定**（409 `pending_calibration`），直到
  当前工单的加载+卸载曲线**成套**落盘（一对曲线本就是一条 WAL 记录原子提交）。
- 换过件的机位**只收当前工单的曲线**：提交须带当前工单号，否则 409
  （`work_order_required` / `work_order_mismatch`）；未登记换件的机位仍按原
  接口提交与查参（带工单号反而 409 `no_active_replacement`），同机位曲线版号
  继续递增——登记记录与曲线共用同一单调版号序列，换件后版号不复位。

### 并发：慢盘上的旧提交 vs 换件登记

每机位两把锁：`lock` 护状态与版号，`append_lock` 串行 WAL 追加（登记与曲线
共用同一文件，追加必须串行）。登记被**接受**时即 bump 机位纪元（`epoch`）：

- 旧提交在登记确认前已开始写盘：其记录完整落盘后做纪元检查，发现纪元已变 →
  **不发布、不回滚**，向提交方返回 409 `superseded_by_replacement`
  （`record_durable: true`）。该记录留在 WAL 中，但回放时因工单号不匹配被
  永久跳过——旧曲线即使已完整写盘，也不会在换件确认后重新生效。
- 登记的回执可能排在慢写之后（同一追加锁），演示中可看到双方各自的回执与
  耗时。
- 内存中登记的激活与 WAL 追加在同一 `append_lock` 临界区内完成，保证内存
  生效顺序与盘上记录顺序一致，重启回放结果与进程内状态一致。

### 启动恢复（两阶段）

1. **扫描**（同步、快速）：逐条校验 WAL，统计**实际读取的字节数**
   （含被丢弃的半写尾部），截断 torn tail，记录 WAL 内最大版号；同时把换件
   登记记录**同步**应用为最终换件状态（当前工单、回执、历史）。因此在回放
   开始前，已确认换件的机位就只对当前工单供参。
2. **回放**（异步、按机位、**可暂停**）：把扫描出的曲线记录逐条应用到内存。
   应用条件是 `记录版号 > 当前可见版号` **且** `记录工单号 == 当前工单号`，
   因此：

   - 恢复中的机位仍接收新曲线（新曲线走正常提交路径，版号取自
     `max(WAL 最大版号, 已分配版号) + 1`）；
   - 新曲线一经确认即可查到；
   - 回放结束后**不会**被旧记录回滚（旧记录全部跳过，见 `records_skipped`）；
   - 已确认换件的机位在**回放期间也供不出旧曲线**：旧工单（含无工单）的
     曲线记录全部按 `records_skipped_superseded` 跳过，当前工单已确认的最新
     曲线照常恢复。

   暂停门闩按机位隔离：某机位暂停回放时，其他机位照常查参、提交。

### 配置（环境变量）

| 变量 | 默认 | 说明 |
|---|---|---|
| `DYNO_DATA_DIR` | `/data` | 数据目录 |
| `DYNO_REPLAY_START_DELAY_MS` | 0 | 演示钩子：回放开始前延时 |
| `DYNO_REPLAY_RECORD_DELAY_MS` | 0 | 演示钩子：每条回放记录延时 |
| `DYNO_WAL_WRITE_CHUNK_BYTES` | 0 | 演示钩子：WAL 分块写字节数 |
| `DYNO_WAL_WRITE_CHUNK_DELAY_MS` | 0 | 演示钩子：每块写延时（慢盘注入） |
| `DYNO_TEST_HOOKS` | 0 | 置 1 开启 `/admin/debug/*` |

生产环境把演示钩子全部置 0。服务必须**单 worker** 运行（WAL 与内存状态为进程内状态）。

## API

| 方法/路径 | 说明 |
|---|---|
| `POST /stations/{机位}/curves` | 提交加载+卸载曲线对；落盘后回执 `{version, work_order, wal_record_bytes, committed_at, state}`。已换件机位须带当前 `work_order` |
| `POST /stations/{机位}/part-replacements` | 换件登记 `{work_order}`；落盘后回执 `{receipt, registered_at, record_version, supersedes}`（201）。重报当前工单返回原回执（200，`deduplicated: true`） |
| `GET /stations/{机位}/curves` | 查询最新完整落盘的曲线对及版号；恢复中返回 `state=recovering`；已换件待标定返回 409 `pending_calibration` |
| `GET /stations/{机位}/status` | 机位状态、换件状态（当前工单/回执/历史/是否已标定）与恢复进度（含 `bytes_read`） |
| `GET /admin/recovery` | 各机位启动恢复报告：实际读取字节数、半写字节数、应用/跳过/被取代记录数 |
| `POST /admin/stations/{机位}/replay/pause` | 暂停该机位回放 |
| `POST /admin/stations/{机位}/replay/resume` | 恢复该机位回放 |
| `POST /admin/debug/torn-write` | 测试钩子：写入半条曲线记录（需 `DYNO_TEST_HOOKS=1`） |
| `POST /admin/debug/torn-replacement` | 测试钩子：写入半条换件登记记录（模拟登记中断） |
| `GET /health` | 健康检查 |

测点模型：`{"setpoint_nm": float, "indicated_nm": float}`；每条曲线 2–5000 点，
加载曲线设定点单调不减、卸载曲线单调不增，非法提交返回 422。工单号须匹配
`^[A-Za-z0-9][A-Za-z0-9._-]{0,63}$`。

409 错误均带机器可判的 `detail.error`：`pending_calibration`（待标定）、
`work_order_required` / `work_order_mismatch`（工单缺失或不符）、
`no_active_replacement`（未换件却带工单）、`superseded_by_replacement`
（写盘期间被换件取代，记录已落盘但永不生效）、`work_order_already_used`
（过往工单不能重新启用）。

## 运行

```bash
docker compose up -d --build          # http://127.0.0.1:8000 （/docs 有 Swagger UI）
```

数据保存在命名卷 `dyno_data`。`docker compose restart api` 即"带原卷重启"。

无 Docker 时也可直接运行（演示脚本同）：

```bash
pip install -r requirements.txt
DYNO_DATA_DIR=/tmp/dyno-data uvicorn app.main:app --port 8000
```

## 演示

`samples/` 含双机位多版曲线样例（st-1 v1–v4、st-2 v1–v2、st-3 v1）。
`scripts/demo.sh` 覆盖五个场景，可整跑也可分阶段：

```bash
./scripts/demo.sh all        # 或分别 load / restart / pause / kill / replace
MODE=local ./scripts/demo.sh all   # 无 docker 时用本地 uvicorn 跑同一套 API 断言
```

1. **load**：双机位提交多版曲线，确认后立即可查；
2. **restart**：带原卷重启，版号与曲线不变，报告各机位恢复时实际读取字节数；
3. **pause**：暂停 st-1 回放 → st-2 照常查参；st-1 恢复中仍接受并立即查到
   v4；恢复回放后不回退旧版；
4. **kill**：大曲线提交中途 `kill -9`（compose 模式为 `docker compose kill -s SIGKILL`）
   → 重启后半写记录无效、最后一版完好、半写字节被统计并截断、WAL 继续接受新提交；
5. **replace**：换件全流程——
   - st-4 登记 WO-2001 → 查参 409 待标定；无工单/错工单提交 409；当前工单
     曲线 v4 落盘后即可查（版号在登记记录 v3 之后继续递增）；
   - 重报 WO-2001 取回原回执；登记 WO-2002 取代后再次待标定；过往工单
     WO-2001 重新启用被拒（409）；
   - 带原卷重启：回放期间旧曲线仍不可见（409 待标定），当前工单最新曲线
     v6 恢复，回执跨重启幂等；
   - st-6 未换件：原接口提交、查参、版号递增不受影响；
   - st-7 登记中断（测试钩子写半条登记记录）→ 重启后登记无效、旧曲线照常
     供出、工单号 WO-7001 可重新登记；
   - st-5 慢盘并发：78794 字节旧提交写盘期间登记 WO-3001 → 登记回执
     2.57s（排在慢写之后）、旧提交 3.57s 后收到 409
     `superseded_by_replacement`；重启后旧记录被回放跳过
     （`records_skipped_superseded=2`），当前工单曲线 v4 落盘并恢复。

## 实测结果（本环境无 Docker，以 MODE=local 全量实测；compose 文件已做语法校验）

`./scripts/demo.sh all` 退出码 0，关键输出：

```
load:    st-1 v1..v3, st-2 v1..v2 提交即查，版号 3 / 2
restart: 带原数据重启后 st-1==v3, st-2==v2
         st-1 bytes_read=2444 records=3 applied=3 torn=0
         st-2 bytes_read=1155 records=2 applied=2 torn=0
pause:   st-1 暂停回放 {state:recovering, paused:true}；st-2 照常返回 v2
         st-1 恢复中提交 v4 成功，GET 立即返回 {version:4, state:recovering}
         恢复回放后 st-1 仍为 v4（applied=0, skipped=3，旧记录全部跳过）
kill:    301818 字节大提交写入约 2s 时 kill -9，客户端收到 Empty reply
         重启后 st-3==v1（最后一版完好），torn_tail_bytes=40960 被识别并截断
         st-3 bytes_read=41530（570 有效 + 40960 半写，实际读取全量）
         截断后新提交 v2 成功，再次重启仍为 v2
replace: st-4 登记 WO-2001 -> 201 receipt=b6c21961… record_version=3（0.004s）
         查参 409 pending_calibration(work_order=WO-2001)
         无工单提交 409 work_order_required；错工单 409 work_order_mismatch
         当前工单曲线 -> v4（版号接续登记记录）；重报 WO-2001 -> 200 原回执
         登记 WO-2002 取代（record_version=5）-> 再次待标定；
         重新启用 WO-2001 -> 409 work_order_already_used；WO-2002 曲线 -> v6
         重启：回放中查 st-4 仍 409 待标定；ready 后 v6/WO-2002 恢复；
         重报 WO-2002 -> 200 原回执（receipt=c1fb194e… 跨重启不变）
         st-6 未换件：v1/v2 原接口递增，replacement.active=false
         st-7 半写登记（70/140 字节）重启后无效：仍供 v1，active=false，
         torn_tail_bytes=70 被截断；WO-7001 重新登记 -> 201
         st-5 并发：78794 字节旧提交写盘中登记 WO-3001
         -> 登记 201 回执 bc1e02e3… 耗时 2.573s
         -> 旧提交 3.572s 后 409 superseded_by_replacement
            {version:2, record_durable:true, current_work_order:WO-3001}
         重启后仍 409 待标定，回放跳过旧工单记录 records_skipped_superseded=2
         当前工单曲线 -> v4，再次重启仍 v4
```

边界行为实测：未知机位 404、非法机位名 400、非法工单号 422、非单调曲线 422、
回放结束后暂停 409、测试钩子注入的半写曲线/半写登记重启后均被丢弃、
v1.0 旧格式 WAL（无 type/work_order 字段）升级后照常恢复并可继续登记换件。

## 遗留事项

- **WAL 无压实/快照**：文件只增不减，长期运行后恢复耗时与磁盘占用线性增长；
  后续可加 snapshot + compaction。
- **启动扫描为同步**：超大 WAL 会拖慢启动（回放本身是异步的）；可改为异步
  扫描 + 提交路径等待扫描完成。
- **暂停状态不落盘**：暂停仅是内存门闩，进程重启后回放自动继续。
- **单机单写者**：版号单调性依赖单进程写入；多副本/主备未覆盖。
- **登记回执排在慢写之后**：换件登记与曲线提交共用机位追加锁，慢盘大提交
  会推迟登记回执（演示可见双方耗时）；如需登记优先，可加优先级队列。
- **登记写盘失败（非掉电）**：纪元已 bump 的机位会让当时在写的提交收到一次
  409，重试即可；登记方可安全重报同一工单。
- **无认证授权**：`/admin/*`、换件登记与测试钩子无访问控制，上线前务必关
  `DYNO_TEST_HOOKS` 并加鉴权。
- **fsync 语义依赖存储**：命名卷/local fs 上为真 fsync；网络卷或
  写缓存策略不同的存储需另行确认。
- 本环境无 Docker，`docker compose` 路径未实际构建运行；镜像构建与
  compose 编排请在有 Docker 的环境复核（`./scripts/demo.sh all` 默认即
  compose 模式）。
