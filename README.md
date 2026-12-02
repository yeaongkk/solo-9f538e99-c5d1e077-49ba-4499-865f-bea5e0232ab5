# VLAN PVID 迁移本地演练（FastAPI + UDP 802.1Q）

机房两台交换机互联口默认 VLAN（PVID）从 **10 改到 20** 的本地演练环境。
两个 FastAPI 实例各模拟一台交换机（A/B），数据面走 **本地 UDP 双向实发以太网帧**
（UDP payload 即不含 FCS 的原始以太网帧，支持 802.1Q 单标签与无标签帧），
控制面提供两阶段改配、在途帧暂扣与失败恢复；所有操作都能从 `/docs` 完成。

## 演练规则（与需求逐条对应）

| 规则 | 实现 |
| --- | --- |
| 两端接收 VLAN 10/20/30 的 802.1Q 带标签帧 | 放行列表恒为 `[10, 20, 30]`，带标签帧按标签 VID 交付，与 PVID 无关 |
| 无标签帧按收端默认 VLAN 交付 | 入端口无标签帧按收端当前 `default_vlan`(PVID) 归类 |
| 改配时已受理帧仍须送到对端相同 VLAN | 暂扣帧记录**受理时 VLAN**，放行时按该 VLAN 交付，不按新 PVID 重新归类 |
| 旧无标签帧可暂扣 | `/hold` 开启后，无标签帧入端口即暂扣（带标签帧默认照常通行） |
| VLAN 30 也要照常通行 | 暂扣窗口只拦无标签帧；带标签帧（含 30）全程即时交付，测试已覆盖 |
| 成功后两端用无标签帧收发 VLAN 20 | 改配提交后新无标签帧 `delivered_vlan=20`，测试已覆盖 |
| 可让一端拒绝改配 | `/reconfigure` 支持 `reject_at: "A"|"B"` 故障注入 |
| 失败时两端恢复默认 VLAN 10 | prepare/commit 任一失败触发两端 rollback，PVID 强制回 10，暂扣帧仍可放行 |
| 两端并发改配同一对互联口：每次只处理一笔 | 两端共享一把跨进程锁（Docker 共享卷 / 本地锁文件），锁覆盖整个 prepare→commit/rollback |
| 竞争请求可以等，也可以明确返回忙 | `/reconfigure` 的 `wait`（默认 true）+ `wait_timeout_s`；等不到或 `wait=false` 返回 **409**，响应 `busy=true`，期间不动配置、不回滚 |
| 排队期间不改待提交配置、不触发回滚 | 锁在内存状态机之外，未获准的请求不会调用 prepare/abort/restore 中的任何一个 |
| 两笔正常改配同时到达，至少一笔成功 | 串行化后按到达顺序执行，测试覆盖两笔均成功 |
| 每笔成功响应给出该笔完成时两端实际生效 VLAN | `ReconfigureResult.final_default_vlans` + `target_pvid`，均为提交后实时回读两端 `/config` |
| 获准改配被拒后两端回 10，随后任一端可再次改配 | 拒绝→两端 rollback；事务 token 只撤销本笔 prepare，不误清他笔 |
| Docker Compose 启动 | 见下文；`docker compose up --build` 即可 |
| 从 /docs 查两端配置和每帧实收 VLAN | `/config`、`/config/peer`、`/frames`、`/frames/peer` |

## 目录结构

```
app/
  frames.py    # 802.1Q 以太网帧 build/parse（TPID 0x8100、TCI/VID、EtherType 0x88B5）
  switch.py    # SwitchEngine：PVID/暂扣/两阶段改配原语、UDP endpoint、帧日志（线程安全）
  models.py    # Pydantic 请求/响应模型
  main.py      # FastAPI 路由 + 两交换机协调器（共享锁、prepare/commit/rollback）
scripts/
  run_local.sh / stop_local.sh   # 无 Docker 时的双 uvicorn 进程启停
  drill.py                       # 端到端自动演练（77 条断言）
  concurrency_drill.py           # 并发改配/竞争拒绝演练（33 条断言）
Dockerfile / docker-compose.yml
```

## 快速开始

### 方式一：Docker Compose（交付目标环境）

```bash
docker compose up --build
# 交换机 A 的 Swagger:  http://localhost:18000/docs
# 交换机 B 的 Swagger:  http://localhost:18001/docs
```

容器内：HTTP 8000（API）、UDP 9000（以太网帧），两容器接入同一 bridge 网络，
通过服务名 `switch-a`/`switch-b` 互访。

### 方式二：本地双进程（本仓库实测所用，无 Docker 环境）

```bash
bash scripts/run_local.sh          # A: HTTP 18000/UDP 19000，B: HTTP 18001/UDP 19001
python3 -I scripts/drill.py        # 基础演练 + 断言（77）
python3 -I scripts/concurrency_drill.py   # 并发改配/竞争拒绝演练（33）
bash scripts/stop_local.sh
```

两端通过 `RECONFIGURE_LOCK_FILE`（默认 `/tmp/vlan-pvid-reconfigure.lock`）共享改配锁；
`run_local.sh` 会把同一个值传给两个 uvicorn 进程。

## 并发改配 / 竞争请求（本次新增）

同一对互联口同一时刻只处理一笔 `/reconfigure`：

- **串行化**：两端共享一把原子文件锁。Docker 里由 compose 的 named volume
  `reconfigure-lock` 挂到两端 `/var/lock/vlan`；本地用同一路径的锁文件。锁覆盖
  prepare → commit/rollback 的整个事务。
- **竞争请求可以等**：`wait=true`（默认）按 20–50ms 退避轮询，最长 `wait_timeout_s`
  （默认 5s，上限 30s）。
- **也可以明确返回忙**：`wait=false` 立即返回；等待超时同样返回。两者都是
  **HTTP 409**，响应体 `phase="busy"`、`busy=true`，并给出两端当时的 VLAN。
  未获准的请求不调用 prepare/abort/restore，**不改动任何待提交配置、不触发回滚**。
- **拒绝只回滚本笔**：每笔事务有 `transaction_id` token，prepare/commit/abort 都带
  token；一笔被拒绝时不会清掉另一笔已准备的配置。对端切分 409 的 `kind`
  （`rejected` / `busy` / `commit`），不再把"忙"误判成"拒绝"。
- **提交后校验**：commit 完成后实时回读两端 `/config`，成功响应里的
  `final_default_vlans` 必须两端都等于本笔 `target_pvid`，否则
  `success=false, phase="verify_failed"`。

`/docs` 上直接调用示例：

```json
// 正常改配（默认排队等待）
{"new_pvid": 20}
// 不等，占用时立即 409 忙
{"new_pvid": 20, "wait": false}
// 最多等 0.5 秒
{"new_pvid": 20, "wait": true, "wait_timeout_s": 0.5}
```

## /docs 操作手册（成功路径）

1. `POST /reset`：两端恢复 PVID=10、清空日志与暂扣队列。
2. `POST /send-frame`：`sender` 选 A/B，`vlan` 选 10/20/30 发带标签帧；
   `vlan` 留空（null）发无标签帧。
3. `POST /hold` + `POST /hold/peer`：两端开启无标签帧暂扣（改配窗口）。
4. 再发若干无标签帧 → `GET /held`、`GET /held/peer` 可见暂扣队列及每帧受理 VLAN。
5. 期间发 VLAN 10/20/30 带标签帧，`GET /frames*` 可见它们照常即时交付。
6. `POST /reconfigure`，body `{"new_pvid": 20}`：两阶段 prepare→commit。
7. `POST /held/release` 与 `/held/release/peer`（`{"discard": false}`）：
   旧帧按受理时 VLAN 10 交付；日志 note 明确写"不重新归类"。
8. `POST /hold/off`、`/hold/off/peer` 关暂扣，再发无标签帧 → 实收 VLAN 20。
9. 失败演练：`POST /reconfigure` body `{"new_pvid": 30, "reject_at": "B"}`，
   响应与两端 `/config` 均显示 PVID 回到 10。
10. 并发演练：同时从 A (`:18000`) 和 B (`:18001`) 的 `/docs` 各发起一笔
    `/reconfigure`（如 A→20、B→30），观察两笔响应 `transaction_id` 不同、依次完成；
    每笔成功响应里的 `final_default_vlans` 都等于该笔的 `target_pvid`。再用
    `{"new_pvid": 20, "wait": false}` 在另一笔执行中重发，可看到 409 忙。

## 帧日志字段（`GET /frames`）

`direction`(tx/rx)、`tagged`、`wire_vlan`(链路上的标签 VID)、
`delivered_vlan`(**实际交付 VLAN**)、`held`、`note`、`raw_len`、`raw_hex`
（完整原始帧十六进制，可直接核对 0x8100 标签位置）、时间戳。

## 实测结果

`python3 -I scripts/drill.py` → **77/77 断言通过**，覆盖：

- 基线：VLAN 10/20/30 带标签帧按标签交付；无标签帧按 PVID=10 交付；
  `raw_hex` 校验带标签帧含 `8100`、无标签帧无 802.1Q 头。
- 成功路径：暂扣旧无标签帧（受理 VLAN=10）→ 改配 PVID 10→20 →
  放行后旧帧仍交付 VLAN 10（不重新归类）；新无标签帧交付 VLAN 20；
  VLAN 10 与 VLAN 30 带标签帧全程通行；暂扣窗口内 VLAN 30 即时交付。
- 失败恢复：B（及 A）拒绝注入均可触发 prepare 阶段中止，两端 PVID 回 10、
  无悬挂事务；在途暂扣帧按受理 VLAN 继续交付；回滚后新无标签帧重新按 VLAN 10 交付。
- 健壮性：UDP 双向收发计数正确；畸形/空 UDP 数据报被丢弃并记日志，服务不中断。

`python3 -I scripts/concurrency_drill.py` → **33/33 断言通过**（连跑 3 次稳定），覆盖：

- 两笔正常改配同时到达（A→20、B→30）：串行执行、两笔都成功；每笔成功响应的
  `final_default_vlans` 两端都等于该笔自己的目标；结束后无悬挂 prepared。
- 正常笔 + 注入拒绝笔同时到达（重复 3 轮覆盖两种执行顺序）：正常笔成功且两端为其
  目标 20；拒绝笔停在 prepare、其完成时两端为 10；拒绝笔不会清掉正常笔的配置。
- 忙语义：外部占用共享锁时 `wait=false` 立即 409 忙；`wait=true` 在期限内等到锁后成功；
  超过 `wait_timeout_s` 返回 409 忙；两种情况前后两端配置逐字段不变。
- 拒绝恢复：A 拒绝→两端 10；随后 B/A 依次改配成功；成功后再次拒绝仍回 10；
  之后仍能再次改配成功。
- 数据面：未开启带标签帧暂扣时，排队窗口与提交前后共 32 帧 VLAN 30 双向带标签帧
  全部按 VLAN 30 交付。
- 另做 8 并发压力（A/B 交替、含一笔拒绝）：两轮均 7 成功 1 拒绝、无错误生效值、
  最终两端一致且无悬挂事务。

## 待补项 / 简化说明

1. **未在真实 Docker 守护进程中验证**：当前环境无 root、无 Docker、用户命名空间被禁，
   仅完成 compose 文件静态检查（含新增的共享锁卷）；等价行为用本地双 uvicorn 进程实测。
   首次在真实 Docker 上启动时，建议先跑一遍两份 drill。
2. **共享锁依赖两端挂到同一文件系统**：compose 已用 named volume 保证；若改成两端各自
   本地盘（或跨主机部署），锁不会生效，需要换成外部协调服务（Redis/etcd）或真正的
   分布式锁。锁租期默认 30s（`RECONFIGURE_LOCK_STALE_S`），进程被 SIGKILL 时最长
   30s 内不可改配。
3. **未获准的请求返回的是响应体而非 HTTP 409 之外的错误码**：忙返回 409 + `busy=true`；
   目前未提供排队序号/预计等待时间，也不支持取消排队。
4. 以太网帧为**模拟封装**：EtherType 0x88B5 是演练自定义值，payload 是 JSON 元数据；
   未接真实 AF_PACKET/网卡，不含 FCS，不模拟 STP/VTP/LLDP 等控制平面协议。
5. 放行 VLAN 列表固定 [10,20,30]，未做动态 allowed-VLAN 增删与 tag 剥离/重打（egress untag）。
6. 两阶段改配是应用层协调，没有 Raft/Paxos 等共识；commit 阶段对端宕机的极端脑裂场景
   仅做尽力回滚并在响应中提示手动 `/restore`，没有租约/fencing。对端 commit 成功、
   本端 commit 失败时仍会调用两端 restore 回 10，符合"失败回 10"约定但会丢弃对端已生效值。
7. 状态仅在内存，重启即丢；帧日志环形缓冲上限 500 条，无持久化与鉴权（仅本地演练用途）。
8. 暂扣为按端口全量暂扣（默认只拦无标签帧），未实现按 ACL/流表的选择性暂扣与限流。
9. `/restore` 与 `/reset` 目前不参与改配锁，与进行中的改配并发调用属于演练外操作；
   建议只在无改配时使用。
