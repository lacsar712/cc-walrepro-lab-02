# 预写重放台（cc-walrepro-lab）

系统与存储 · 预写日志崩溃重放。主链是库实例、WAL 段、检查点、撕裂页、崩溃重放、复原校验、升正放行。

## 登录

- 地址：http://127.0.0.1:15200/login
- 值班写口：admin / admin123
- 只读观察：observer / admin123

## 页面

库实例册 → WAL段装载 → 检查点钉 → 撕裂页探测 → 崩溃重放 → 复原校验 → 升正放行

右侧琥珀抽屉切换七个页面，不是左侧轨，也不是底栏。

## 试档

`backend/fixtures` 里有一致段、撕裂页、截断段、校验坏、日志号缺口、检查点越界和错误段头标记。段标记是 `WAL1`。

## 越界锁

重做起点越出段内最大日志号时，检查点钉、崩溃重放、WAL段装载三处一起挂越界锁，开跑即整段退回：

- 检查点钉详情只挂越界灯；崩溃重放队列显示同一条拒因，开跑钮冻住；段装载策略的下一次重放槽冻结，不预亮可开跑。
- 起点拉回段内后只挂可开跑灯，越界灯与可重放灯禁并写，只能有一种现行结局。
- 守护写口按检查点互斥，左右两席抢同一张检查点只有一席能进，重放主行不会互相覆盖。
- 大批量重放先过值班内存红线（`WALREPRO_MEM_BUDGET` 字节，默认 8 MiB），超限或任一越界则整批回滚，部分完成不收工。

守护接口（dispatcher 写口）：

- `GET /api/redo-guard/view`：三页统一对账、重放槽策略与内存水位。
- `POST /api/redo-guard/start`：`{replay_no, ckpt_no}` 守护开跑。
- `POST /api/redo-guard/start-batch`：`{pairs: [{replay_no, ckpt_no}, ...]}` 整批开跑。
- `POST /api/redo-guard/recover`：`{ckpt_no, redo_lsn}` 把越界起点拉回段内。

## 本地

```powershell
cd backend
$env:PYTHONPATH = (Get-Location).Path
$env:WALREPRO_DATA = "$pwd\..\data"
python -m pytest ..\tests -q
```

## 容器

```powershell
docker compose up -d --build
```

端口 15200。技术栈是 Starlette + Uvicorn，多 HTML 真翻页，SQLite。
