# dyno-calib-api — 测功机扭矩标定供参 API

测功机断电后，须重新取得**加载 / 卸载两条扭矩校准曲线**才能开工。本服务是单机
供参 API：标定员按机位提交两条曲线的测点，整套写入本地 WAL 并 `fsync` 落盘后
才回执版号；重启后按机位恢复出"最后完整落盘"的两条曲线及版号，半写记录无效。

## 设计

### WAL（每机位一个文件）

```
<data_dir>/wal/<机位>.wal

记录格式（大端）：
  magic       4 B   "TWAL"
  version     8 B   uint64，机位内单调递增
  ts_ns       8 B   uint64，提交时间
  payload_len 4 B   uint32
  payload     N B   JSON：{"curves": {"loading": [...], "unloading": [...]}, "committed_at": ...}
  crc32       4 B   对 version|ts_ns|payload_len|payload 校验
```

- **提交路径**：校验 → 版号 +1 → 追加整条记录 → `fsync` 文件 → `fsync` 目录 →
  更新内存 → 回执版号。回执前记录已完整落盘。
- **半写记录无效**：记录只有完整存在且 CRC 匹配才有效；文件尾部的半写记录
  （torn tail）在恢复时被识别、统计并**截断**，后续追加不会落在垃圾字节之后。

### 启动恢复（两阶段）

1. **扫描**（同步、快速）：逐条校验 WAL，统计**实际读取的字节数**
   （含被丢弃的半写尾部），截断 torn tail，记录 WAL 内最大版号。
2. **回放**（异步、按机位、**可暂停**）：把扫描出的记录逐条应用到内存。
   应用条件是 `记录版号 > 当前可见版号`，因此：

   - 恢复中的机位仍接收新曲线（新曲线走正常提交路径，版号取自
     `max(WAL 最大版号, 已分配版号) + 1`）；
   - 新曲线一经确认即可查到；
   - 回放结束后**不会**被旧记录回滚（旧记录全部跳过，见 `records_skipped`）。

   暂停门闩按机位隔离：某机位暂停回放时，其他机位照常查参、提交。

### 配置（环境变量）

| 变量 | 默认 | 说明 |
|---|---|---|
| `DYNO_DATA_DIR` | `/data` | 数据目录 |
| `DYNO_REPLAY_START_DELAY_MS` | 0 | 演示钩子：回放开始前延时 |
| `DYNO_REPLAY_RECORD_DELAY_MS` | 0 | 演示钩子：每条回放记录延时 |
| `DYNO_WAL_WRITE_CHUNK_BYTES` | 0 | 演示钩子：WAL 分块写字节数 |
| `DYNO_WAL_WRITE_CHUNK_DELAY_MS` | 0 | 演示钩子：每块写延时（配合 kill -9 演示） |
| `DYNO_TEST_HOOKS` | 0 | 置 1 开启 `/admin/debug/torn-write` |

生产环境把演示钩子全部置 0。服务必须**单 worker** 运行（WAL 与内存状态为进程内状态）。

## API

| 方法/路径 | 说明 |
|---|---|
| `POST /stations/{机位}/curves` | 提交加载+卸载曲线对；落盘后回执 `{version, wal_record_bytes, committed_at, state}` |
| `GET /stations/{机位}/curves` | 查询最新完整落盘的曲线对及版号；恢复中返回 `state=recovering` |
| `GET /stations/{机位}/status` | 机位状态与恢复进度（含 `bytes_read`） |
| `GET /admin/recovery` | 各机位启动恢复报告：实际读取字节数、半写字节数、应用/跳过记录数 |
| `POST /admin/stations/{机位}/replay/pause` | 暂停该机位回放 |
| `POST /admin/stations/{机位}/replay/resume` | 恢复该机位回放 |
| `POST /admin/debug/torn-write` | 测试钩子：写入半条记录（需 `DYNO_TEST_HOOKS=1`） |
| `GET /health` | 健康检查 |

测点模型：`{"setpoint_nm": float, "indicated_nm": float}`；每条曲线 2–5000 点，
加载曲线设定点单调不减、卸载曲线单调不增，非法提交返回 422。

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
`scripts/demo.sh` 覆盖四个场景，可整跑也可分阶段：

```bash
./scripts/demo.sh all        # 或分别 load / restart / pause / kill
MODE=local ./scripts/demo.sh all   # 无 docker 时用本地 uvicorn 跑同一套 API 断言
```

1. **load**：双机位提交多版曲线，确认后立即可查；
2. **restart**：带原卷重启，版号与曲线不变，报告各机位恢复时实际读取字节数；
3. **pause**：暂停 st-1 回放 → st-2 照常查参；st-1 恢复中仍接受并立即查到
   v4；恢复回放后不回退旧版；
4. **kill**：大曲线提交中途 `kill -9`（compose 模式为 `docker compose kill -s SIGKILL`）
   → 重启后半写记录无效、最后一版完好、半写字节被统计并截断、WAL 继续接受新提交。

## 实测结果（本环境无 Docker，以 MODE=local 全量实测；compose 文件已做语法校验）

`./scripts/demo.sh all` 退出码 0，关键输出：

```
load:    st-1 v1..v3, st-2 v1..v2 提交即查，版号 3 / 2
restart: 带原数据重启后 st-1==v3, st-2==v2
         st-1 bytes_read=2342 records=3 applied=3 torn=0
         st-2 bytes_read=1087 records=2 applied=2 torn=0
pause:   st-1 暂停回放 {state:recovering, paused:true}；st-2 照常返回 v2
         st-1 恢复中提交 v4 成功，GET 立即返回 {version:4, state:recovering}
         恢复回放后 st-1 仍为 v4（applied=0, skipped=3，旧记录全部跳过）
kill:    301818 字节大提交写入约 2s 时 kill -9，客户端收到 Empty reply
         重启后 st-3==v1（最后一版完好），torn_tail_bytes=40960 被识别并截断
         st-3 bytes_read=41496（536 有效 + 40960 半写，实际读取全量）
         截断后新提交 v2 成功，再次重启仍为 v2
```

边界行为实测：未知机位 404、非法机位名 400、非单调曲线 422、
回放结束后暂停 409、测试钩子注入的半写记录重启后被丢弃。

## 遗留事项

- **WAL 无压实/快照**：文件只增不减，长期运行后恢复耗时与磁盘占用线性增长；
  后续可加 snapshot + compaction。
- **启动扫描为同步**：超大 WAL 会拖慢启动（回放本身是异步的）；可改为异步
  扫描 + 提交路径等待扫描完成。
- **暂停状态不落盘**：暂停仅是内存门闩，进程重启后回放自动继续。
- **单机单写者**：版号单调性依赖单进程写入；多副本/主备未覆盖。
- **无认证授权**：`/admin/*` 与测试钩子无访问控制，上线前务必关
  `DYNO_TEST_HOOKS` 并加鉴权。
- **fsync 语义依赖存储**：命名卷/local fs 上为真 fsync；网络卷或
  写缓存策略不同的存储需另行确认。
- 本环境无 Docker，`docker compose` 路径未实际构建运行；镜像构建与
  compose 编排请在有 Docker 的环境复核（`./scripts/demo.sh all` 默认即
  compose 模式）。
