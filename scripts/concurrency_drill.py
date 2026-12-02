#!/usr/bin/env python3 -I
"""并发改配与竞争拒绝演练（端到端，仅依赖 httpx）。

覆盖需求中的并发条款：
  1. A、B 两端同时发起正常改配（A→20、B→30）：
     * 两笔串行执行，至少一笔成功；
     * 每笔成功响应的 `final_default_vlans` 两端都等于该笔自己的目标值；
     * 结束后两端无悬挂 prepared 事务。
  2. 一笔正常改配与一笔"某端拒绝"的改配同时到达：
     * 拒绝笔不得清掉正常笔已准备的配置；
     * 正常笔成功且两端为其目标值；拒绝笔之后两端恢复 VLAN 10。
  3. 忙碌语义：
     * 互联口锁被占用时 wait=false 立即 409 忙，且两端配置不变、无回滚；
     * wait=true 在等待期内获得锁后正常执行；
     * 超过 wait_timeout_s 返回 409 忙。
  4. 拒绝恢复：获准执行的改配被拒绝后两端仍回 VLAN 10，随后任一端都能再次改配。
  5. 未开启带标签帧暂扣时，改配期间（含排队等待窗口）VLAN 30 带标签帧双向照常交付。

用法:
  python3 -I scripts/concurrency_drill.py
  BASE=http://127.0.0.1:18000 python3 -I scripts/concurrency_drill.py

注意：本脚本通过共享锁文件模拟/观察"另一笔改配正在执行"。服务端与脚本必须
使用同一个 RECONFIGURE_LOCK_FILE（本地默认 /tmp/vlan-pvid-reconfigure.lock）。
"""

from __future__ import annotations

import os
import site
import sys
import threading
import time

for _p in site.getsitepackages() + [site.getusersitepackages()]:
    if os.path.isdir(_p) and _p not in sys.path:
        sys.path.append(_p)

import httpx

BASE = os.environ.get("BASE", "http://127.0.0.1:18000").rstrip("/")
PEER_BASE = os.environ.get("PEER_BASE", BASE.replace(":18000", ":18001")).rstrip("/")
LOCK_FILE = os.environ.get(
    "RECONFIGURE_LOCK_FILE", "/tmp/vlan-pvid-reconfigure.lock"
)
TIMEOUT = 40.0

PASS = "\033[32mPASS\033[0m"
FAIL = "\033[31mFAIL\033[0m"

results: list[tuple[bool, str]] = []


def check(cond: bool, msg: str, detail: str = "") -> None:
    results.append((bool(cond), msg))
    print(f"[{PASS if cond else FAIL}] {msg}" + (f"  -- {detail}" if detail and not cond else ""))


def wait_ready(c: httpx.Client) -> None:
    for _ in range(40):
        try:
            if c.get("/config").status_code == 200 and c.get("/config/peer").status_code == 200:
                return
        except httpx.HTTPError:
            pass
        time.sleep(0.5)
    raise SystemExit("服务未就绪，请先启动 A/B 两端")


def reset(c: httpx.Client) -> None:
    c.post("/reset", params={"clear_logs": "true"}).raise_for_status()


def pvids(c: httpx.Client) -> tuple[int, int, int | None, int | None]:
    a = c.get("/config").json()
    b = c.get("/config/peer").json()
    return a["default_vlan"], b["default_vlan"], a["prepared_pvid"], b["prepared_pvid"]


def race(c: httpx.Client, specs: list[tuple[str, str, dict]]) -> dict:
    """同时发起多笔 /reconfigure。specs: (标签, base_url, payload)。"""
    out: dict[str, tuple[int, dict, float]] = {}
    barrier = threading.Barrier(len(specs))

    def go(tag: str, base: str, payload: dict) -> None:
        cl = httpx.Client(timeout=TIMEOUT)
        barrier.wait()
        t0 = time.time()
        try:
            r = cl.post(base + "/reconfigure", json=payload)
            try:
                body = r.json()
            except ValueError:
                body = {"raw": r.text}
            out[tag] = (r.status_code, body, round(time.time() - t0, 3))
        except Exception as exc:  # noqa: BLE001 - 演练脚本，失败也要汇总
            out[tag] = (-1, {"error": repr(exc)}, 0.0)
        finally:
            cl.close()

    threads = [threading.Thread(target=go, args=s) for s in specs]
    for t in threads:
        t.start()
    for t in threads:
        t.join()
    return out


def hold_external_lock(seconds: float) -> threading.Thread:
    """模拟"另一笔改配正在执行"：直接占用两端共享锁。"""

    def _hold() -> None:
        fd = os.open(LOCK_FILE, os.O_CREAT | os.O_EXCL | os.O_WRONLY, 0o644)
        try:
            os.write(fd, b"concurrency-drill-external")
        finally:
            os.close(fd)
        time.sleep(seconds)
        try:
            os.unlink(LOCK_FILE)
        except FileNotFoundError:
            pass

    t = threading.Thread(target=_hold)
    t.start()
    # 等锁真正落下再继续
    for _ in range(100):
        if os.path.exists(LOCK_FILE):
            return t
        time.sleep(0.01)
    raise RuntimeError("外部锁未能建立")


def section(title: str) -> None:
    print(f"\n===== {title} =====")


def main() -> int:
    with httpx.Client(base_url=BASE, timeout=TIMEOUT) as c:
        wait_ready(c)

        # ------------------------------------------------ 1. 两笔正常同时到达
        section("1. 两端同时改配：A→20，B→30（均为正常请求）")
        reset(c)
        out = race(c, [("A", BASE, {"new_pvid": 20}), ("B", PEER_BASE, {"new_pvid": 30})])
        for tag, (code, body, elapsed) in out.items():
            print(f"  {tag}: http={code} success={body.get('success')} "
                  f"phase={body.get('phase')} target={body.get('target_pvid')} "
                  f"final={body.get('final_default_vlans')} {elapsed}s")
        ok_reqs = [(tag, body) for tag, (code, body, _) in out.items() if body.get("success")]
        check(len(ok_reqs) >= 1, "两笔正常改配同时到达，至少一笔成功",
              detail=str({k: v[1].get("success") for k, v in out.items()}))
        for tag, body in ok_reqs:
            target = body.get("target_pvid")
            check(body.get("final_default_vlans") == {"A": target, "B": target},
                  f"成功笔 {tag} 的响应显示两端实际生效 VLAN 均为其目标值 {target}",
                  detail=str(body.get("final_default_vlans")))
        a, b, pa, pb = pvids(c)
        check(a == b and a in (20, 30), "结束后两端 PVID 一致（最后成功那笔的目标）",
              detail=f"A={a} B={b}")
        check(pa is None and pb is None, "结束后两端无悬挂 prepared 事务",
              detail=f"prepared A={pa} B={pb}")

        # ------------------------------------------------ 2. 正常 + 拒绝竞争
        section("2. 竞争：一笔正常改配 + 一笔注入 B 拒绝，同时到达")
        # 执行顺序由锁决定，可能"拒绝先"或"正常先"，两种顺序都必须满足：
        #   * 正常笔始终成功（拒绝笔不得清掉它的 prepared 事务）；
        #   * 拒绝笔始终在 prepare 失败，且它完成时两端为 10；
        #   * 正常笔完成时两端为其目标值 20；
        #   * 最终两端一致，等于最后执行那笔完成时的值。
        for attempt in range(3):
            reset(c)
            out = race(c, [
                ("reject", BASE, {"new_pvid": 30, "reject_at": "B"}),
                ("normal", PEER_BASE, {"new_pvid": 20}),
            ])
            rej = out["reject"][1]
            ok = out["normal"][1]
            tag = f"(第 {attempt + 1} 轮)"
            for name, (code, body, elapsed) in out.items():
                print(f"  {tag} {name}: http={code} success={body.get('success')} "
                      f"phase={body.get('phase')} final={body.get('final_default_vlans')} {elapsed}s")
            check(not rej.get("success") and rej.get("phase") == "prepare",
                  f"{tag} 拒绝笔整体失败且停在 prepare 阶段", detail=str(rej.get("logs")))
            check(rej.get("final_default_vlans") == {"A": 10, "B": 10},
                  f"{tag} 拒绝笔完成时两端均为 VLAN 10",
                  detail=str(rej.get("final_default_vlans")))
            check(ok.get("success") and ok.get("final_default_vlans") == {"A": 20, "B": 20},
                  f"{tag} 正常笔成功，且完成时两端均为其目标值 20",
                  detail=str(ok.get("final_default_vlans")))
            a, b, pa, pb = pvids(c)
            check(a == b and a in (10, 20),
                  f"{tag} 最终两端仍一致，等于最后执行那笔的完成值", detail=f"A={a} B={b}")
            check(pa is None and pb is None, f"{tag} 竞争结束后无悬挂 prepared 事务",
                  detail=f"prepared A={pa} B={pb}")

        # ------------------------------------------------ 3. 等待 / 忙语义
        section("3. 竞争请求：可以等，也可以明确返回忙（409 busy）")
        reset(c)
        holder = hold_external_lock(2.0)
        before = pvids(c)
        r = c.post("/reconfigure", json={"new_pvid": 20, "wait": False})
        check(r.status_code == 409 and r.json().get("busy") is True,
              "wait=false 遇到占用立即返回 409 忙",
              detail=f"http={r.status_code} body={r.text[:200]}")
        check(pvids(c) == before, "忙返回前未改动待提交配置", detail=str(pvids(c)))
        holder.join()

        holder = hold_external_lock(0.8)
        r = c.post("/reconfigure", json={"new_pvid": 20, "wait": True, "wait_timeout_s": 5})
        holder.join()
        check(r.status_code == 200 and r.json().get("success") is True,
              "wait=true 在等待期内拿到锁并完成改配",
              detail=f"http={r.status_code} body={r.text[:200]}")
        check(r.json().get("final_default_vlans") == {"A": 20, "B": 20},
              "等待后成功响应两端生效 VLAN 均为目标值 20",
              detail=str(r.json().get("final_default_vlans")))

        reset(c)
        holder = hold_external_lock(1.5)
        before = pvids(c)
        r = c.post("/reconfigure", json={"new_pvid": 30, "wait": True, "wait_timeout_s": 0.3})
        holder.join()
        check(r.status_code == 409 and r.json().get("busy") is True,
              "等待超时返回 409 忙",
              detail=f"http={r.status_code} body={r.text[:200]}")
        check(pvids(c) == before, "等待超时期间未改动配置、未触发回滚",
              detail=str(pvids(c)))

        # ------------------------------------------------ 4. 拒绝后恢复
        section("4. 获准执行的改配被拒绝：两端回 10，随后任一端可再次改配")
        reset(c)
        r = c.post("/reconfigure", json={"new_pvid": 30, "reject_at": "A"}).json()
        check(not r["success"] and r["final_default_vlans"] == {"A": 10, "B": 10},
              "A 拒绝后两端均恢复 VLAN 10",
              detail=str(r.get("final_default_vlans")))
        check(pvids(c)[2:] == (None, None), "拒绝后无悬挂事务", detail=str(pvids(c)))
        r2 = c.post(PEER_BASE + "/reconfigure", json={"new_pvid": 20}).json()
        check(r2["success"] and r2["final_default_vlans"] == {"A": 20, "B": 20},
              "随后由 B 发起改配成功，两端均为 20",
              detail=str(r2.get("final_default_vlans")))
        r3 = c.post("/reconfigure", json={"new_pvid": 30, "reject_at": "A"}).json()
        check(not r3["success"] and r3["final_default_vlans"] == {"A": 10, "B": 10},
              "成功后再次注入拒绝，仍回滚到 10",
              detail=str(r3.get("final_default_vlans")))
        r4 = c.post("/reconfigure", json={"new_pvid": 20}).json()
        check(r4["success"] and r4["final_default_vlans"] == {"A": 20, "B": 20},
              "再之后任一端仍能改配成功",
              detail=str(r4.get("final_default_vlans")))

        # ------------------------------------------------ 5. 改配期间 VLAN30
        section("5. 未开启带标签帧暂扣：改配期间 VLAN30 带标签帧双向照常交付")
        reset(c)
        c.post("/hold", json={"tagged_too": False}).raise_for_status()
        c.post("/hold/peer", json={"tagged_too": False}).raise_for_status()

        # 用外部锁把改配"挡在"排队窗口，同时持续双向发 VLAN30 带标签帧；
        # 释放后改配真正执行，再发一轮，全部帧都必须在两端按 VLAN30 交付。
        holder = hold_external_lock(1.0)
        sent: list[tuple[str, str, str]] = []  # (frame_id, receiver, text)

        def blast(sender: str, n: int, tag: str) -> None:
            cl = httpx.Client(base_url=BASE, timeout=TIMEOUT)
            for i in range(n):
                r = cl.post("/send-frame", json={
                    "sender": sender, "vlan": 30,
                    "text": f"{tag}-{i} VLAN30 改配期间必须照常通行",
                })
                r.raise_for_status()
                body = r.json()
                sent.append((body["frame_id"], "B" if sender == "A" else "A", body["text"]))
            cl.close()

        ths = [threading.Thread(target=blast, args=("A", 8, "during-wait")),
               threading.Thread(target=blast, args=("B", 8, "during-wait"))]
        [t.start() for t in ths]
        [t.join() for t in ths]
        holder.join()

        r = c.post("/reconfigure", json={"new_pvid": 20, "wait": True, "wait_timeout_s": 5}).json()
        check(r["success"], "在 VLAN30 流量进行中完成改配", detail=str(r.get("logs")))
        blast("A", 8, "after-commit")
        blast("B", 8, "after-commit")
        time.sleep(0.3)

        logs_a = c.get("/frames").json()
        logs_b = c.get("/frames/peer").json()
        pool = {"A": logs_a, "B": logs_b}
        bad = []
        for fid, receiver, text in sent:
            matches = [f for f in pool[receiver]
                       if f["frame_id"] == fid and f["delivered_vlan"] is not None]
            if not matches or matches[-1]["delivered_vlan"] != 30:
                bad.append((text, matches[-1] if matches else None))
        check(len(bad) == 0,
              f"改配期间及之后共 {len(sent)} 帧 VLAN30 带标签帧全部双向按 VLAN30 交付",
              detail=str(bad[:3]))
        c.post("/hold/off").raise_for_status()
        c.post("/hold/off/peer").raise_for_status()

        # ------------------------------------------------ 汇总
        section("汇总")
        total = len(results)
        passed = sum(1 for ok, _ in results if ok)
        print(f"{passed}/{total} 项断言通过")
        for ok, msg in results:
            if not ok:
                print(f"  未通过: {msg}")
        return 0 if passed == total else 1


if __name__ == "__main__":
    sys.exit(main())
