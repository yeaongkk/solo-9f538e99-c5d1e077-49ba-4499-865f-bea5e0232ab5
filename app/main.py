"""FastAPI 应用：/docs 操作面板 + 两交换机改配协调器。

每个容器运行本应用的一个实例（A 或 B，由环境变量 SWITCH_NAME 决定）。
对 /docs 的用户来说两端接口完全一致：选择 sender=A|B 即可指定由哪一端发帧，
非本端的请求由协调器 HTTP 转发到对端，对端再通过 UDP 把真实以太网帧发回来。
"""

from __future__ import annotations

import asyncio
import os
import random
import time
import uuid
from contextlib import asynccontextmanager

import httpx
from fastapi import FastAPI, HTTPException
from fastapi.responses import JSONResponse

from .models import (
    FrameLogEntry,
    HeldFrameInfo,
    HoldRequest,
    ReconfigureRequest,
    ReconfigureResult,
    ReleaseRequest,
    SendFrameRequest,
    SwitchConfig,
)
from .switch import (
    DEFAULT_PVID,
    ReconfigureBusy,
    ReconfigureRejected,
    SwitchEngine,
)

NAME = os.environ.get("SWITCH_NAME", "A").upper()
HTTP_PORT = int(os.environ.get("HTTP_PORT", "8000"))
UDP_HOST = os.environ.get("UDP_HOST", "0.0.0.0")
UDP_PORT = int(os.environ.get("UDP_PORT", "9000"))
PEER_HTTP_URL = os.environ.get("PEER_HTTP_URL", "http://switch-b:8000")
PEER_UDP_HOST = os.environ.get("PEER_UDP_HOST", "switch-b")
PEER_UDP_PORT = int(os.environ.get("PEER_UDP_PORT", "9000"))

engine = SwitchEngine(
    name=NAME,
    udp_host=UDP_HOST,
    udp_port=UDP_PORT,
    peer_udp_host=PEER_UDP_HOST,
    peer_udp_port=PEER_UDP_PORT,
)
client: httpx.AsyncClient | None = None
HTTP_TIMEOUT = httpx.Timeout(8.0)

# ---------------------------------------------------------------------------
# 跨实例改配互斥
# ---------------------------------------------------------------------------
# 两台交换机是独立进程（Docker 中是两个容器），同一对互联口的改配必须在
# 两端之间串行化，否则 A 发起的 "A:20/B:20" 与 B 发起的 "A:30/B:30" 会互相
# 覆盖 prepare 状态，commit 时双双 409、两端一起回滚。
#
# 做法：一个共享的原子文件锁（O_CREAT|O_EXCL 创建，同一文件系统内原子；
# 超过租期未释放视为持有者崩溃，可被安全摘除）：
#   * Docker：compose 把同一个 named volume 挂到两端 /var/lock/vlan
#   * 本地：默认 /tmp/vlan-pvid-reconfigure.lock
# 锁覆盖整个 prepare→commit/rollback 事务；拿不到锁的请求可以排队等待
# （wait=true，默认）或立即返回 409 忙（wait=false）。等待期间不碰任何
# 待提交配置、不触发回滚。
RECONFIGURE_LOCK_FILE = os.environ.get(
    "RECONFIGURE_LOCK_FILE", "/tmp/vlan-pvid-reconfigure.lock"
)
LOCK_STALE_S = float(os.environ.get("RECONFIGURE_LOCK_STALE_S", "30"))
INSTANCE_ID = f"{NAME}:{os.getpid()}:{uuid.uuid4().hex[:8]}"


class _ReconfigureLock:
    """基于 O_CREAT|O_EXCL 的跨进程互斥锁（同一主机/共享卷内有效）。"""

    def __init__(self, path: str):
        self.path = path
        self.dir = os.path.dirname(path) or "."
        os.makedirs(self.dir, exist_ok=True)

    def _is_stale(self) -> bool:
        try:
            age = time.time() - os.stat(self.path).st_mtime
        except FileNotFoundError:
            return False
        return age > LOCK_STALE_S

    def _steal_stale(self) -> None:
        """把过期的锁文件原子地改名摘除；并发摘除时只有一个进程成功。"""
        stolen = f"{self.path}.stale.{uuid.uuid4().hex[:8]}"
        try:
            os.rename(self.path, stolen)
        except FileNotFoundError:
            return
        try:
            os.unlink(stolen)
        except FileNotFoundError:
            pass

    def try_acquire(self) -> bool:
        try:
            fd = os.open(self.path, os.O_CREAT | os.O_EXCL | os.O_WRONLY, 0o644)
        except FileExistsError:
            if self._is_stale():
                self._steal_stale()
            return False
        try:
            os.write(fd, INSTANCE_ID.encode("utf-8"))
        finally:
            os.close(fd)
        return True

    def release(self) -> None:
        try:
            with open(self.path, "r", encoding="utf-8") as f:
                owner = f.read().strip()
        except FileNotFoundError:
            return
        if owner == INSTANCE_ID:
            try:
                os.unlink(self.path)
            except FileNotFoundError:
                pass

    async def acquire(self, wait: bool, timeout_s: float) -> bool:
        deadline = time.monotonic() + max(0.0, timeout_s)
        while True:
            if self.try_acquire():
                return True
            if not wait or time.monotonic() >= deadline:
                return False
            # 退避轮询，避免多请求占满事件循环
            await asyncio.sleep(0.02 + random.random() * 0.03)


reconfigure_lock = _ReconfigureLock(RECONFIGURE_LOCK_FILE)


@asynccontextmanager
async def lifespan(app: FastAPI):
    global client
    await engine.start_udp()
    client = httpx.AsyncClient(base_url=PEER_HTTP_URL, timeout=HTTP_TIMEOUT)
    yield
    if client:
        await client.aclose()
    await engine.stop_udp()


app = FastAPI(
    title=f"VLAN PVID 迁移演练 — 交换机 {NAME}",
    description=(
        "机房互联口默认 VLAN 10 → 20 的本地演练。两端各跑一个实例，"
        "通过 UDP 互发真实 802.1Q/无标签以太网帧，支持在途帧暂扣与两阶段改配。"
    ),
    version="1.0.0",
    lifespan=lifespan,
)


def _peer(path: str) -> str:
    return f"{PEER_HTTP_URL.rstrip('/')}{path}"


# ---------------------------------------------------------------- 概览

@app.get("/", tags=["0-概览"])
async def overview() -> dict:
    return {
        "switch": NAME,
        "docs": f"http://localhost:{HTTP_PORT}/docs",
        "endpoints": [
            "POST /send-frame        选择发送端 A/B 与 VLAN(10/20/30/无标签)",
            "POST /hold              开启在途帧暂扣（默认仅无标签帧）",
            "POST /held/release      放行/丢弃暂扣帧",
            "GET  /held              查看暂扣队列",
            "POST /reconfigure       两阶段修改两端默认 VLAN（可注入拒绝；可排队或返回 409 忙）",
            "POST /restore           失败恢复：两端 PVID 强制回到 10",
            "GET  /config            查本端配置",
            "GET  /config/peer       查对端配置",
            "GET  /frames            查本端每帧日志（含实收 VLAN）",
            "GET  /frames/peer       查对端每帧日志",
            "POST /reset             演练重置（两端恢复初始状态）",
        ],
    }


# ---------------------------------------------------------------- 发帧

@app.post("/send-frame", tags=["1-数据面-发帧"], response_model=FrameLogEntry)
async def send_frame(req: SendFrameRequest) -> dict:
    """选择发送端和 VLAN 发送一帧。vlan 留空 = 无标签帧。"""
    if req.sender != NAME:
        # 转发给对端，由对端的 UDP socket 实发
        try:
            payload = req.model_dump(mode="json")
            r = await client.post(_peer("/internal/send"), json=payload)
            r.raise_for_status()
            return r.json()
        except httpx.HTTPError as exc:
            raise HTTPException(502, f"转发对端 {req.sender} 失败: {exc}") from exc
    return engine.send_frame(
        vid=None if req.vlan is None else int(req.vlan),
        text=req.text,
    )


# ---------------------------------------------------------------- 暂扣

@app.post("/hold", tags=["2-数据面-暂扣"], response_model=SwitchConfig)
async def hold(req: HoldRequest) -> dict:
    """开启本端暂扣（对端的暂扣由对端自己的 /hold 控制；可通过 /hold/peer）。"""
    return engine.set_hold(req.tagged_too)


@app.post("/hold/peer", tags=["2-数据面-暂扣"])
async def hold_peer(req: HoldRequest) -> dict:
    try:
        r = await client.post(_peer("/hold"), json=req.model_dump())
        r.raise_for_status()
        return r.json()
    except httpx.HTTPError as exc:
        raise HTTPException(502, f"对端暂扣设置失败: {exc}") from exc


@app.post("/hold/off", tags=["2-数据面-暂扣"], response_model=SwitchConfig)
async def hold_off() -> dict:
    return engine.clear_hold()


@app.post("/hold/off/peer", tags=["2-数据面-暂扣"])
async def hold_off_peer() -> dict:
    try:
        r = await client.post(_peer("/hold/off"))
        r.raise_for_status()
        return r.json()
    except httpx.HTTPError as exc:
        raise HTTPException(502, f"对端关闭暂扣失败: {exc}") from exc


@app.get("/held", tags=["2-数据面-暂扣"], response_model=list[HeldFrameInfo])
async def held_list() -> list[dict]:
    return engine.list_held()


@app.get("/held/peer", tags=["2-数据面-暂扣"], response_model=list[HeldFrameInfo])
async def held_list_peer() -> list[dict]:
    try:
        r = await client.get(_peer("/held"))
        r.raise_for_status()
        return r.json()
    except httpx.HTTPError as exc:
        raise HTTPException(502, f"查询对端暂扣队列失败: {exc}") from exc


@app.post("/held/release", tags=["2-数据面-暂扣"])
async def held_release(req: ReleaseRequest) -> dict:
    released = engine.release_held(discard=req.discard)
    return {
        "switch": NAME,
        "action": "discard" if req.discard else "deliver",
        "count": len(released),
        "entries": released,
    }


@app.post("/held/release/peer", tags=["2-数据面-暂扣"])
async def held_release_peer(req: ReleaseRequest) -> dict:
    try:
        r = await client.post(_peer("/held/release"), json=req.model_dump())
        r.raise_for_status()
        return r.json()
    except httpx.HTTPError as exc:
        raise HTTPException(502, f"对端放行暂扣帧失败: {exc}") from exc


# ---------------------------------------------------------------- 改配

@app.post("/reconfigure", tags=["3-控制面-改配"], response_model=ReconfigureResult,
          responses={409: {"model": ReconfigureResult,
                           "description": "另一笔改配正在执行（忙），本轮未改动任何配置"}})
async def reconfigure(req: ReconfigureRequest) -> ReconfigureResult:
    """两阶段把两端默认 VLAN 改为 new_pvid；任一端拒绝则整体回滚。

    对同一对互联口，同一时刻只允许一笔改配事务（两端共享锁）。拿不到锁时：
    wait=true（默认）排队到 wait_timeout_s，仍拿不到返回 **409 忙**；
    wait=false 立即返回 409，不触碰任何待提交配置、不触发回滚。
    """
    target = int(req.new_pvid)
    txid = uuid.uuid4().hex[:12]

    got = await reconfigure_lock.acquire(req.wait, req.wait_timeout_s)
    if not got:
        result = ReconfigureResult(
            success=False, phase="busy", prepared={},
            final_default_vlans=await _both_pvids(),
            detail=(f"另一笔改配正在执行，本轮 {'已等待超时' if req.wait else '按 wait=false 立即返回'}，"
                    f"未改动两端配置；请稍后重试"),
            logs=[f"[busy] 事务 {txid} 未获准执行：互联口改配锁被占用"],
            transaction_id=txid, target_pvid=target, busy=True,
        )
        return JSONResponse(status_code=409, content=result.model_dump())

    logs: list[str] = [f"[begin] 事务 {txid} 已获准执行，目标 PVID={target}"]
    prepared: dict[str, int] = {}
    committed = False
    try:
        try:
            local_prep = engine.prepare(
                target, reject=(req.reject_at == NAME), token=txid
            )
            prepared[NAME] = local_prep["prepared_pvid"]
            logs.append(f"[prepare] 交换机 {NAME} 预备 PVID -> {target}")
        except ReconfigureRejected as exc:
            logs.append(f"[prepare] {exc}")
            await _abort_quietly(txid, logs)
            await _rollback(logs)
            return await _failure_result(
                "prepare", prepared, logs, txid, target,
                f"本端 {NAME} 拒绝改配，已回滚，两端恢复 PVID={DEFAULT_PVID}")
        except ReconfigureBusy as exc:
            logs.append(f"[prepare] {exc}")
            return JSONResponse(
                status_code=409,
                content=(await _busy_result(prepared, logs, txid, target, exc)).model_dump(),
            )

        try:
            remote_prep = await _peer_call(
                "prepare", {"new_pvid": target,
                            "reject": req.reject_at == engine.peer_name,
                            "token": txid}
            )
            prepared[engine.peer_name] = remote_prep["prepared_pvid"]
            logs.append(f"[prepare] 交换机 {engine.peer_name} 预备 PVID -> {target}")
        except _PeerRejected as exc:
            logs.append(f"[prepare] {exc}")
            await _abort_quietly(txid, logs)
            await _rollback(logs)
            return await _failure_result(
                "prepare", prepared, logs, txid, target,
                f"对端 {engine.peer_name} 拒绝改配，已回滚，两端恢复 PVID={DEFAULT_PVID}")
        except _PeerBusy as exc:
            logs.append(f"[prepare] {exc}")
            await _abort_quietly(txid, logs)
            return JSONResponse(
                status_code=409,
                content=(await _busy_result(prepared, logs, txid, target, exc)).model_dump(),
            )
        except httpx.HTTPError as exc:
            logs.append(f"[prepare] 对端不可达: {exc}")
            await _abort_quietly(txid, logs)
            await _rollback(logs)
            return await _failure_result(
                "prepare", prepared, logs, txid, target,
                "对端不可达，本端取消事务并恢复 PVID=10")

        # ---- 阶段 2：commit 两端（对端先提交，本端最后提交，
        #      这样对端提交失败时本端仍可干净回滚）----
        try:
            await _peer_call("commit", {"token": txid})
            logs.append(f"[commit] 交换机 {engine.peer_name} PVID 已提交为 {target}")
            engine.commit(token=txid)
            committed = True
            logs.append(f"[commit] 交换机 {NAME} PVID 已提交为 {target}")
        except httpx.HTTPError as exc:
            logs.append(f"[commit] 对端提交失败: {exc}；触发恢复")
            await _rollback(logs)
            return await _failure_result(
                "commit", prepared, logs, txid, target,
                "提交阶段异常，两端恢复 PVID=10")
        except RuntimeError as exc:
            # prepare 后本端事务被外部（如 /restore）清掉
            logs.append(f"[commit] 本端提交失败: {exc}；触发恢复")
            await _rollback(logs)
            return await _failure_result(
                "commit", prepared, logs, txid, target,
                "本端事务丢失，两端恢复 PVID=10")

        effective = await _both_pvids()
        ok = effective.get(NAME) == target and effective.get(engine.peer_name) == target
        if not ok:
            # 理论上不应发生：提交后两端必须都是本笔目标值
            logs.append(f"[verify] 提交后两端实际生效 VLAN 与本笔目标不符: {effective}")
        return ReconfigureResult(
            success=ok, phase="committed" if ok else "verify_failed",
            prepared=prepared, final_default_vlans=effective,
            detail=(f"两端默认 VLAN 已切换为 {target}；生效 VLAN={effective}；"
                    f"VLAN 10/20/30 带标签帧继续放行"),
            logs=logs, transaction_id=txid, target_pvid=target,
        )
    finally:
        if not committed:
            await _abort_quietly(txid, logs)
        reconfigure_lock.release()


async def _busy_result(prepared: dict, logs: list[str], txid: str, target: int,
                       exc: Exception) -> ReconfigureResult:
    return ReconfigureResult(
        success=False, phase="busy", prepared=prepared,
        final_default_vlans=await _both_pvids(),
        detail=f"互联口另一笔改配正在进行：{exc}",
        logs=logs, transaction_id=txid, target_pvid=target, busy=True,
    )


async def _abort_quietly(txid: str, logs: list[str]) -> None:
    """撤销本事务两端可能残留的 prepare，不影响其他事务。"""
    try:
        engine.abort(token=txid)
    except Exception as exc:  # pragma: no cover - 防御性
        logs.append(f"[abort] 本端撤销异常: {exc}")
    try:
        await _peer_call("abort", {"token": txid})
    except httpx.HTTPError as exc:  # pragma: no cover - 防御性
        logs.append(f"[abort] 对端撤销失败: {exc}")


class _PeerRejected(Exception):
    """对端注入拒绝。"""


class _PeerBusy(Exception):
    """对端已有其他待提交事务。"""


async def _peer_call(op: str, payload: dict) -> dict:
    """调用对端内部端点，把 409 区分成"拒绝"、"忙"与提交冲突三类。"""
    r = await client.post(_peer(f"/internal/{op}"), json=payload)
    if r.status_code == 409:
        body = r.json() if r.headers.get("content-type", "").startswith(
            "application/json") else {}
        detail = body.get("detail", r.text) if isinstance(body, dict) else r.text
        kind = body.get("kind") if isinstance(body, dict) else None
        if isinstance(detail, dict):  # FastAPI 把 detail 再包一层
            kind = detail.get("kind", kind)
            reason = detail.get("detail", str(detail))
        else:
            reason = str(detail)
        if kind == "rejected":
            raise _PeerRejected(reason)
        if kind == "busy":
            raise _PeerBusy(reason)
        raise httpx.HTTPStatusError(reason, request=r.request, response=r)
    r.raise_for_status()
    return r.json()


async def _failure_result(phase: str, prepared: dict, logs: list[str], txid: str,
                          target: int, detail: str) -> ReconfigureResult:
    return ReconfigureResult(
        success=False, phase=phase, prepared=prepared,
        final_default_vlans=await _both_pvids(),
        detail=detail, logs=logs, transaction_id=txid, target_pvid=target,
    )


async def _rollback(logs: list[str]) -> None:
    """两端都恢复默认 VLAN 10。"""
    engine.restore_pvid_10()
    logs.append(f"[rollback] 交换机 {NAME} 恢复 PVID={DEFAULT_PVID}")
    try:
        r = await client.post(_peer("/internal/restore"))
        r.raise_for_status()
        logs.append(f"[rollback] 交换机 {engine.peer_name} 恢复 PVID={DEFAULT_PVID}")
    except httpx.HTTPError as exc:
        logs.append(f"[rollback] 对端恢复失败: {exc}（请手动 POST /restore）")


async def _both_pvids() -> dict[str, int]:
    pvids = {NAME: engine.snapshot()["default_vlan"]}
    try:
        r = await client.get(_peer("/config"))
        r.raise_for_status()
        pvids[engine.peer_name] = r.json()["default_vlan"]
    except httpx.HTTPError:
        pvids[engine.peer_name] = -1
    return pvids


@app.post("/restore", tags=["3-控制面-改配"])
async def restore() -> dict:
    """显式失败恢复：两端 PVID 强制回到 10。"""
    local = engine.restore_pvid_10()
    peer = None
    error = None
    try:
        r = await client.post(_peer("/internal/restore"))
        r.raise_for_status()
        peer = r.json()
    except httpx.HTTPError as exc:
        error = str(exc)
    return {"local": local, "peer": peer, "peer_error": error}


# ---------------------------------------------------------------- 查询

@app.get("/config", tags=["4-查询"], response_model=SwitchConfig)
async def config() -> dict:
    return engine.snapshot()


@app.get("/config/peer", tags=["4-查询"], response_model=SwitchConfig)
async def config_peer() -> dict:
    try:
        r = await client.get(_peer("/config"))
        r.raise_for_status()
        return r.json()
    except httpx.HTTPError as exc:
        raise HTTPException(502, f"查询对端配置失败: {exc}") from exc


@app.get("/frames", tags=["4-查询"], response_model=list[FrameLogEntry])
async def frames_log() -> list[dict]:
    return engine.get_logs()


@app.get("/frames/peer", tags=["4-查询"], response_model=list[FrameLogEntry])
async def frames_log_peer() -> list[dict]:
    try:
        r = await client.get(_peer("/frames"))
        r.raise_for_status()
        return r.json()
    except httpx.HTTPError as exc:
        raise HTTPException(502, f"查询对端日志失败: {exc}") from exc


# ---------------------------------------------------------------- 重置

@app.post("/reset", tags=["5-演练控制"])
async def reset(clear_logs: bool = True) -> dict:
    local = engine.reset(clear_logs=clear_logs, release_held=True)
    peer = None
    error = None
    try:
        r = await client.post(
            _peer("/internal/reset"), params={"clear_logs": clear_logs}
        )
        r.raise_for_status()
        peer = r.json()
    except httpx.HTTPError as exc:
        error = str(exc)
    return {"local": local, "peer": peer, "peer_error": error}


# ---------------------------------------------------------------- 内部端点（供对端协调器调用）

@app.post("/internal/send", include_in_schema=False, response_model=FrameLogEntry)
async def internal_send(req: SendFrameRequest) -> dict:
    if req.sender != NAME:
        raise HTTPException(400, f"本端是 {NAME}，不能以 {req.sender} 身份发帧")
    return engine.send_frame(
        vid=None if req.vlan is None else int(req.vlan),
        text=req.text,
    )


@app.post("/internal/prepare", include_in_schema=False)
async def internal_prepare(payload: dict) -> dict:
    try:
        return engine.prepare(
            int(payload["new_pvid"]),
            reject=bool(payload.get("reject")),
            token=payload.get("token"),
        )
    except ReconfigureRejected as exc:
        raise HTTPException(409, detail={"kind": "rejected", "detail": str(exc)}) from exc
    except ReconfigureBusy as exc:
        raise HTTPException(409, detail={"kind": "busy", "detail": str(exc)}) from exc


@app.post("/internal/commit", include_in_schema=False)
async def internal_commit(payload: dict | None = None) -> dict:
    token = (payload or {}).get("token")
    try:
        return engine.commit(token=token)
    except RuntimeError as exc:
        raise HTTPException(409, detail={"kind": "commit", "detail": str(exc)}) from exc


@app.post("/internal/abort", include_in_schema=False)
async def internal_abort(payload: dict | None = None) -> dict:
    token = (payload or {}).get("token")
    return engine.abort(token=token)


@app.post("/internal/restore", include_in_schema=False)
async def internal_restore() -> dict:
    return engine.restore_pvid_10()


@app.post("/internal/reset", include_in_schema=False)
async def internal_reset(clear_logs: bool = True) -> dict:
    return engine.reset(clear_logs=clear_logs, release_held=True)
