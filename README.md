# CI 回环端口领用服务

并行集成测试场景下，CI 作业先向本服务**领用一个回环端口**写入客户端配置，
再通过本服务**启动测试 HTTP 进程**；服务只有在**从领用端口收到本次启动进程
本人的应答**后才向 CI 确认就绪。作业结束后端口被**归还**，归还在旧进程退出、
端口可重新绑定并被重新占住后才确认。

- 控制面：FastAPI（单进程 uvicorn，内存态端口池 + 作业状态机）
- 测试进程：`app/test_worker.py`，纯标准库 HTTP 服务，支持慢启动、故意启动
  失败、忽略 SIGTERM、SIGTERM 宽限等行为开关
- 部署：Docker Compose，默认一切绑定在容器内 `127.0.0.1` 回环地址

## 目录结构

```
app/
  config.py          环境变量配置（端口段、超时、轮询间隔）
  port_pool.py       端口池：领用即真实占用，归还时重新绑定确认（探测不持全局锁）
  manager.py         作业状态机 + 子进程监督（轮询 /health、身份核对、回收、
                     归还任务合并与失败重试）
  http_client.py     标准库实现的最小 HTTP/1.1 健康检查客户端
  test_worker.py     可慢启动/可失败的测试 HTTP 进程
  port_blocker.py    故障注入工具：临时占住端口，模拟“进程已退出但端口暂不可绑”
  main.py            FastAPI 路由
scripts/
  api-examples.sh          可执行的 API 请求走读（curl/jq）
  release-timeout-demo.sh   归还超时 + 并发重复请求合并 + 重试 + 旧作业幂等演示
tests/
  test_integration.py      端到端 HTTP 套件 + 进程内状态机/套接字语义套件（43 项）
  test_release_fix.py      归还流程修复的回归套件（进程内 + 真实 HTTP 故障注入，54 项）
Dockerfile
docker-compose.yml                  默认部署（仅控制面发布到宿主回环）
docker-compose.release-demo.yml     归还超时演示的短超时覆盖配置
docker-compose.hostports.yml        可选叠加：把测试端口也发布到宿主回环
```

## 快速开始（Docker Compose）

```bash
docker compose up -d --build
docker compose ps
# 在容器网络内执行可执行请求脚本（推荐，回环语义最纯粹）
docker compose exec allocator /srv/scripts/api-examples.sh
# 或从宿主直接调用控制面（控制面已发布到 127.0.0.1:8000）
curl -s http://127.0.0.1:8000/ports | jq
```

CI 客户端若运行在宿主上、需要直连测试端口，叠加发布端口的 compose 文件：

```bash
docker compose -f docker-compose.yml -f docker-compose.hostports.yml up -d --build
```

此时宿主可通过 `127.0.0.1:19000-19003` 访问容器内回环上的测试进程
（docker-proxy 转发；容器内部这些端口仍然只绑定在 `127.0.0.1`）。

### 本地无 Docker 运行

```bash
pip install -r requirements.txt
PORT_RANGE=19000-19003 BIND_HOST=127.0.0.1 \
  uvicorn app.main:app --host 127.0.0.1 --port 8000
BASE_URL=http://127.0.0.1:8000 ./scripts/api-examples.sh
python3 tests/test_integration.py            # 自启服务并跑全部测试
python3 tests/test_release_fix.py            # 归还修复回归（自启服务 + 故障注入）
```

## 归还超时与重试演示（Docker Compose）

`scripts/release-timeout-demo.sh` 用真实 API 请求完整复现并验证本次修复的
场景。默认 `MODE=docker`：脚本自动用基础 compose 与演示覆盖文件构建并启动
服务（演示覆盖把 `RELEASE_TIMEOUT` 缩到 3s），然后通过
`docker compose exec allocator python -I /srv/app/port_blocker.py` 在容器内
启动一个临时占住目标端口的故障注入进程，模拟“CI 收尾时测试进程已退出、
端口却暂时绑不上”。

```bash
# 在仓库根目录执行（宿主需要 docker compose、curl、jq）
./scripts/release-timeout-demo.sh
# 结束后自动 docker compose down：
TEARDOWN=1 ./scripts/release-timeout-demo.sh
```

演示依次断言并打印：

1. 分配作业 J1（端口 19000），启动 `fail_before_listen` worker → 502、
   作业 FAILED（旧测试进程已退出、从未监听）。
2. `port_blocker.py` 在 19000 上持有一个监听 socket（SO_REUSEADDR 也无法
   与池的重绑探测共存），持续 10s。
3. **同时发出 3 个 `POST /jobs/{J1}/release`**：三者被合并到同一个归还任务，
   约 3.0s 后**全部收到相同的 HTTP 500 与同一条
   `port 19000 still not re-bindable after 3.0s (61 probes)`**（修复前
   首个请求 3s 报错、其余请求各自空等约 40s 才超时）。
4. 超时后 `GET /ports` 中 19000 仍为 `leased`（重新绑定前不可领用）；
   另一个端口 19001 照常 allocate → start READY → release RELEASED。
5. blocker 到期退出、端口恢复可绑定后，**CI 重试**
   `POST /jobs/{J1}/release` → 200 `RELEASED`（0.01s），`/ports` 中
   19000 恢复 `free` 且被新持有者重新占住。
6. 轮转发分配直到 19000 分给**新作业 JNEW** 并启动到 READY（容器内
   `urllib` 直连 `/health` 确认应答的是新 instance/pid）。
7. 此时再对**旧作业 J1** 调 release → 立即返回 200 `RELEASED`（约 0.01s，
   状态短路、不触碰端口池），新作业仍为 READY；最后清理新作业，端口池复原。

无 Docker 时可用本机 uvicorn 跑同一脚本的等价流程（故障注入进程在本机
网络命名空间运行）：

```bash
PORT_RANGE=19000-19003 RELEASE_TIMEOUT=3 RELEASE_SIGTERM_GRACE=0.5 \
  python3 -m uvicorn app.main:app --host 127.0.0.1 --port 8000 &
MODE=local ./scripts/release-timeout-demo.sh
```

## 配置项（环境变量）

| 变量 | 默认值 | 说明 |
| --- | --- | --- |
| `PORT_RANGE` | `19000-19003` | 一小段可领用端口，支持 `a-b` 与逗号枚举 |
| `BIND_HOST` | `127.0.0.1` | 端口绑定地址，默认严格回环 |
| `POLL_INTERVAL` | `0.1` | 就绪轮询间隔（秒） |
| `HEALTH_TIMEOUT` | `1.0` | 单次 `/health` 连接/读取超时 |
| `STARTUP_TIMEOUT` | `30` | 启动就绪总超时，超时置 FAILED |
| `RELEASE_TIMEOUT` | `10` | 归还时等待端口可重新绑定的上限 |
| `RELEASE_SIGTERM_GRACE` | `1.5` | SIGTERM 后等多久升级 SIGKILL |

## API

| 方法/路径 | 作用 |
| --- | --- |
| `GET  /healthz` | 控制面存活 |
| `GET  /ports` | 端口池快照（free/leased） |
| `POST /jobs/allocate` | 领用一个空闲且被真实占住的端口，返回 `job_id`/`port` |
| `POST /jobs/{id}/start` | 在领用端口上启动测试进程，默认阻塞到 READY/FAILED |
| `GET  /jobs/{id}` | 查询作业状态 |
| `GET  /jobs/{id}/wait?states=READY,FAILED,RELEASED&timeout=30` | 长轮询等待状态 |
| `POST /jobs/{id}/release` | 停进程 → 等端口可重新绑定 → 重新占住 → RELEASED；并发重复请求合并为同一结果；重绑超时返回 500 且端口保持不可领用，再次调用即重试；RELEASED 后幂等返回 |
| `GET  /jobs` | 全部作业 |

`/start` 请求体字段（全部可选）：

```json
{
  "startup_delay": 2.0,          // 慢启动：绑定前睡眠秒数
  "fail_before_listen": false,   // 故意在监听前以非零码退出
  "ignore_sigterm": false,       // 忽略 SIGTERM（验证 SIGKILL 升级）
  "sigterm_grace": 0.0,          // 收到 SIGTERM 后逗留秒数
  "no_reuseaddr": false,         // 测试进程监听 socket 不设 SO_REUSEADDR
  "wait": true,                  // false 时立即返回 STARTING，配合 /wait 使用
  "wait_timeout": 30.0
}
```

典型 CI 序列：

```bash
JOB=$(curl -s -X POST $BASE/jobs/allocate)
PORT=$(echo "$JOB" | jq -r .port); JID=$(echo "$JOB" | jq -r .job_id)
# 1. 先把端口写进客户端配置；此时客户端可以提前试连（会被快速拒绝/丢弃）
# 2. 启动测试服务，仅当本次进程在领用端口应答且身份匹配才返回 READY
curl -s -X POST $BASE/jobs/$JID/start -H 'Content-Type: application/json' \
  -d '{"startup_delay": 2.0}'
# 3. 跑测试 ...
# 4. 归还：进程退出且端口重新占住后才确认
curl -s -X POST $BASE/jobs/$JID/release
```

## 关键设计与需求对应

1. **端口领到即实际占住**：服务启动时为端口段每个端口创建 `bind + listen`
   的持有者 socket；`allocate` 时才关闭该持有者并把端口交给作业，端口仍标记
   leased，其他作业拿不到。Linux 上两个监听 socket 即使都带 `SO_REUSEADDR`
   也不能同端口共存（已实测），占用保证不被削弱。
2. **启动失败后原端口重试**：FAILED 不回收端口，对同一 `job_id` 再次
   `start` 即在原端口启动新实例；每次启动生成新的 `instance_id`。
3. **客户端可提前试连**：ALLOCATED/STARTING 期间端口上没有监听者，连接被
   拒绝；端口空闲持有时由持有者接受并立刻丢弃，避免客户端挂死。
4. **就绪确认带身份核对**：监督协程轮询 `GET /health`，只有 HTTP 200 且响应体
   `job_id` 与 `instance_id` 同时匹配**本次 start 的实例**才置 READY；来自
   其他进程的应答一律忽略。
5. **慢启动不阻塞其他作业**：轮询在独立 asyncio 任务中进行，端口池与作业
   互不影响；一个作业慢启动时其他作业照常领用空闲端口（已并发实测）。
6. **归还受理后迟到应答无效**：`release` 第一步就把状态切到 RELEASING 并
   取消监督任务；所有 READY 写入都有状态守卫（仅 STARTING 且实例匹配才生效）。
   已实测：对 8 秒慢启动作业启动后立刻归还，9 秒后作业仍为 RELEASED。
7. **等旧进程退出、端口可重新绑定后才确认归还**：先 SIGTERM（宽限后
   SIGKILL 升级）回收进程组，再循环重新 `bind+listen` 探测；成功（新持有者
   重新占住端口）后才置 RELEASED。`SO_REUSEADDR` 让探测无需等待健康检查
   残留连接的 TIME_WAIT（约 60 秒），但仍会被存活监听者以 EADDRINUSE 拒绝。
8. **归还流程的并发合并、超时与重试（本次修复）**：
   - 每个作业同一时刻只有一个归还任务（`JobManager._release_tasks`）。
     归还进行中到达的重复 `POST /release` 全部 `await` 同一个任务，因此与
     首次请求得到**完全相同的结果**——同一成功 `Job` 或同一个
     `PortRebindError`（HTTP 500，响应体含超时信息与重试提示），不再出现
     “首个请求超时、重复请求空等 `release_timeout+30` 秒”的分叉。
   - 重绑超时后作业停留在 `RELEASING`、`release_error` 记录原因，端口既不在
     `_free` 也不在 `_holders`，**重新绑定前不会被任何作业领用**；
     `PortPool.rebind_and_return` 的探测循环不再持有池锁，只有提交新持有者
     时才短暂加锁，因此一个端口卡在归还等待时，其他端口的领用/启动/归还
     不受阻塞（回归测试实测另一端口 allocate 耗时 < 1s）。
   - 失败的归还任务落定后句柄即清除；CI 再次调用 `/release` 会发起**全新
     尝试**：已回收的 worker 走 `proc.returncode` 快路径，重绑探测以完整
     超时重新开始，端口恢复可绑定后即可确认 RELEASED。
   - `RELEASED` 是终态且幂等：对已归还作业的重复/迟到 release 直接返回
     当前作业，**完全不触碰端口池**。因此端口已分给新作业后再归还旧作业，
     旧作业返回 `RELEASED`，新作业的进程与状态不受影响。
   - 首次确认归还（HTTP 200 RELEASED）严格发生在 `_stop_process` 回收旧进程
     之后、且 `rebind_and_return` 成功 `bind+listen` 出新持有者之后。

## 实测结果

`python3 tests/test_integration.py`（自启本地 uvicorn，标准库零第三方测试
依赖），当前 **43 项检查全部通过**，覆盖：

- 启动即全部端口真实占用；领用端口互异；池耗尽返回 503（10 并发领用 3 端口
  时恰为 3 成功 / 7 拒绝，端口互不重复）
- 提前试连被拒绝；慢启动作业不阻塞其他端口领用与就绪
- `/health` 应答的 job/instance/pid 身份核对；强制失败返回 502、保留同端口、
  重试成功且实例号更新
- 忽略 SIGTERM 的进程被 SIGKILL 回收；SIGTERM 宽限进程按宽限时长回收
- 归还后旧 HTTP 服务消失、端口被重新占住且可再次领用
- 慢启动期间归还，迟到应答无法翻回 READY；重复归还幂等；未知作业 404
- 进程内套接字语义：持有者存活时第二个监听者（同样带 SO_REUSEADDR）绑定失败

`scripts/api-examples.sh` 全流程走读通过（含慢启动、强制失败、同端口重试、
归还后端口池复原）。

归还流程修复的专项回归 `python3 tests/test_release_fix.py`（自启本地
uvicorn + 标准库故障注入，**54 项检查全部通过**），覆盖本次需求的每条契约：

- 4 个并发 `mgr.release` 在端口被外部监听者卡住、超过 1s 重绑超时后，
  **全部抛出同一个 `PortRebindError`（消息一致、均在截止点 ~1s 返回）**，
  不再有调用方空等 31s；5 个并发健康作业归还全部返回同一个 RELEASED 作业。
- 阻塞窗口内对**另一端口**的 `allocate` 实测 < 1s（池锁不再被探测循环持有），
  该端口上 worker READY 与 release RELEASED 均正常；被卡端口快照始终为
  `leased`，不会被领用。
- 外部 blocker 关闭后，新的 release 重试立即 RELEASED；确认时旧 worker
  进程 `returncode` 已非 None、端口上已有池持有者（第二个监听 bind 失败）。
- 回收端口分给新作业并 READY 后，旧作业 release 在 < 0.5s 内返回 RELEASED，
  新作业状态与 `/health` 身份不受影响。
- 真实 HTTP 链路（自启 uvicorn + `app/port_blocker.py` 子进程 + 线程并发）：
  3 个并发 release 均为 HTTP 500 且 `detail.message` 完全相同、耗时落在
  2s 超时附近；超时后端口仍 leased、其他端口作业正常；blocker 退出后重试
  200 RELEASED；端口重新分配给新作业后旧作业 release 200 且新作业保持
  READY；套件结束时所有端口 free。

`scripts/release-timeout-demo.sh` 在本机以 `MODE=local` 对
`RELEASE_TIMEOUT=3` 的 uvicorn 完整跑通（日志见交付说明）：3 个并发 release
均在 3.05s 返回相同 500（61 次探测）；19000 超时后保持 leased，19001
正常领用/就绪/归还；blocker 到期后重试 0.01s 返回 RELEASED；19000 轮换给
新作业后，旧作业 release 0.012s 返回 RELEASED，新作业 `/health` 应答为
新 instance/pid；最终 4 个端口全部 free。同一脚本的 `MODE=docker` 路径
使用 `docker compose -f docker-compose.yml -f
docker-compose.release-demo.yml up -d --build` 并经 `docker compose exec`
运行同一个 `app/port_blocker.py`，逻辑与 local 模式一致。

> 本次修复的开发/自测环境是无 Docker 守护进程的任务容器（无 `docker`
> 二进制、无 `/var/run/docker.sock`、非 root），因此**未能在该环境内实际
> 执行 `docker compose up`**；三份 compose 文件已用 YAML 解析与合并语义
> 静态校验（演示覆盖正确把 `RELEASE_TIMEOUT` 合并为 3），Dockerfile 已
> 改为安装 curl/jq 并 `COPY scripts`。Docker 路径的端到端行为由本机
> uvicorn + 同一演示脚本的 local 模式与 `tests/test_release_fix.py` 的
> 真实 HTTP 故障注入套件等价覆盖；在有 Docker 的 CI/宿主上执行
> `./scripts/release-timeout-demo.sh` 即可复现完整容器流程。

## 待完成 / 已知限制

- 作业状态与端口占用为单进程内存态：uvicorn 必须单 worker 运行；服务重启
  后状态丢失（重启时会尽力回收仍存活的子进程）。多实例/持久化需要引入
  外部状态存储。
- 未内置鉴权，默认只监听宿主回环；跨网络暴露控制面前需自行加认证。
- 测试进程通过 `sys.executable -I app/test_worker.py` 拉起，要求容器内 Python
  可用（镜像已满足）；若要换成任意二进制服务，可在 `StartSpec` 中扩展命令模板。
- 未提供 Prometheus 指标与结构化日志接入（当前为可读行日志）。
