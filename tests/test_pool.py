"""连接池/健康分单元测试（mock服务器，不连真实网络）"""
from __future__ import annotations

import asyncio
import sys
import unittest.mock as mock

import pytest

from pytdxdata.pool.health import HealthEngine
from pytdxdata.pool.pool import DynamicPool, PoolTimeoutError


# ---------- HealthEngine ----------

def test_health_default_score():
    h = HealthEngine()
    assert h.score("server1") == 1.0


def test_health_failure_penalty():
    h = HealthEngine()
    h.record_failure("s1")
    assert h.score("s1") == 0.5
    h.record_failure("s1")
    h.record_failure("s1")
    assert h.in_cooldown("s1")  # 连续3次失败进入冷却


def test_health_success_recovery():
    h = HealthEngine()
    h.record_failure("s1")
    h.record_success("s1")
    assert h.score("s1") == pytest.approx(0.7)
    assert not h.in_cooldown("s1")


def test_health_rank():
    h = HealthEngine()
    h.record_success("fast", latency=0.05)
    h.record_success("slow", latency=0.5)
    ranked = h.rank(["slow", "fast"])
    assert ranked[0] == "fast"


# ---------- DynamicPool ----------

class FakeConn:
    def __init__(self, host):
        self.host = host
        self.alive_flag = True

    @property
    def alive(self):
        return self.alive_flag

    async def connect(self):
        pass

    async def ping(self):
        return 0.01

    async def close(self):
        self.alive_flag = False

    async def execute(self, cmd):
        return "ok"


@pytest.fixture
def fake_pool():
    with mock.patch("pytdxdata.pool.pool.TdxConnection", side_effect=lambda h, p=7709, t=10.0: FakeConn(h)):
        pool = DynamicPool(["s1", "s2"], min_size=1, max_size=3, per_server_cap=2,
                           idle_ttl=0.2, scale_down_grace=0, reaper_interval=0.05)
        yield pool


@pytest.mark.asyncio
async def test_pool_acquire_release(fake_pool):
    await fake_pool.start()
    pc = await fake_pool.acquire()
    assert pc.server in ("s1", "s2")
    assert fake_pool.stats.borrowed == 1
    await fake_pool.release(pc)
    assert fake_pool.stats.borrowed == 0
    await fake_pool.close()


@pytest.mark.asyncio
async def test_pool_acquire_many(fake_pool):
    await fake_pool.start()
    conns = await fake_pool.acquire_many(2)
    assert len(conns) == 2
    servers = {c.server for c in conns}
    for c in conns:
        await fake_pool.release(c)
    await fake_pool.close()


@pytest.mark.asyncio
async def test_pool_broken_release(fake_pool):
    await fake_pool.start()
    pc = await fake_pool.acquire()
    await fake_pool.release(pc, broken=True)
    assert fake_pool.stats.total <= fake_pool.min_size
    await fake_pool.close()


@pytest.mark.asyncio
async def test_pool_scale_down(fake_pool):
    """空闲连接超时后缩容到 min_size。"""
    await fake_pool.start()
    pc1 = await fake_pool.acquire()
    await fake_pool.release(pc1)
    pc2 = await fake_pool.acquire()
    await fake_pool.release(pc2)
    total_before = fake_pool.stats.total
    await asyncio.sleep(0.3)  # 等 reaper 缩容
    assert fake_pool.stats.total <= total_before
    await fake_pool.close()


@pytest.mark.asyncio
async def test_pool_start_records_failure_for_unreachable_host(monkeypatch):
    """start() 初始建连失败时立即写入 health 冷却，避免后续并发 acquire 重复打死节点。"""
    import time

    from pytdxdata.pool import pool as pool_mod

    connect_attempts: list[str] = []

    class _HalfDeadConn:
        def __init__(self, host, port, timeout):
            self.host = host
            self.alive = True
            self.last_used = time.monotonic()

        async def connect(self):
            connect_attempts.append(self.host)
            if self.host == "dead":
                raise ConnectionRefusedError("dead port")

        async def execute(self, cmd):
            return b""

        async def close(self):
            self.alive = False

    monkeypatch.setattr(pool_mod, "TdxConnection", _HalfDeadConn)
    pool = DynamicPool(["dead", "live"], min_size=2, max_size=2, per_server_cap=2, auto_probe=False)
    await pool.start()
    assert pool.health.in_cooldown("dead")
    pc = await pool.acquire()
    assert pc.host == "live"
    assert connect_attempts.count("dead") == 1
    await pool.release(pc)
    await pool.close()


@pytest.mark.asyncio
async def test_pool_excess_borrower_waits_for_live_server_instead_of_hitting_cooled_dead_host(monkeypatch):
    """活跃节点已满 cap 时，超额协程应排队等待 release，而不是顶着冷却惊群打死节点。"""
    import time

    from pytdxdata.pool import pool as pool_mod

    dead_attempts = 0

    class _MixedConn:
        def __init__(self, host, port, timeout):
            self.host = host
            self.alive = True
            self.last_used = time.monotonic()

        async def connect(self):
            nonlocal dead_attempts
            if self.host == "dead":
                dead_attempts += 1
                raise ConnectionRefusedError("dead port")

        async def execute(self, cmd):
            return b""

        async def close(self):
            self.alive = False

    monkeypatch.setattr(pool_mod, "TdxConnection", _MixedConn)
    pool = DynamicPool(["live", "dead"], min_size=1, max_size=1, per_server_cap=1, auto_probe=False)
    await pool.start()
    # 先把 dead 送进冷却，再占用 live 到满池，随后尝试在 max_size 还有余量但仅有 dead 冷却时也不惊群打死节点
    pool.health.record_failure("dead")
    held = await pool.acquire()
    assert held.host == "live"
    # 模拟 max_size > 1 且 live 已短暂冷却、但仍有活跃持连接可等待 release 的场景
    pool.max_size = 2
    pool.health.record_failure("live")

    async def _release_soon():
        await asyncio.sleep(0.05)
        await pool.release(held)

    releaser = asyncio.create_task(_release_soon())
    second = await pool.acquire(timeout=1.0)
    await releaser
    assert second.host == "live"
    assert dead_attempts == 0
    await pool.release(second)
    await pool.close()


def test_load_ok_hosts_respects_per_proto(monkeypatch):
    """servers.json 若含 _per_proto，仅 EX 可达的主机不应混入 standard/mac 列表。"""
    from pytdxdata import config as cfg_mod

    fake_json = {
        "servers": [
            {
                "ip": "103.221.142.82",
                "protocols": ["standard", "mac", "ex"],
                "status": "ok",
                "fast_pool": True,
                "_per_proto": {"ex": 0.224},
            },
            {
                "ip": "103.251.85.94",
                "protocols": ["standard", "mac"],
                "status": "ok",
                "fast_pool": True,
                "_per_proto": {"standard": 1.7, "mac": 0.8},
            },
        ]
    }
    monkeypatch.setattr(cfg_mod, "_read_servers_json", lambda: fake_json)
    assert cfg_mod._load_ok_hosts("standard", fast_only=True) == ["103.251.85.94"]
    assert cfg_mod._load_ok_hosts("mac", fast_only=True) == ["103.251.85.94"]
    assert cfg_mod._load_ok_hosts("ex") == ["103.221.142.82"]


@pytest.mark.asyncio
async def test_pool_unverified_dead_host_probed_once_under_concurrency(monkeypatch):
    """per_server_cap=4 且并发借连时，未验证的坏主机只应被尝试建连 1 次而非并发打 4 次。"""
    import time

    from pytdxdata.pool import pool as pool_mod

    connect_counts: dict[str, int] = {"dead1": 0, "live1": 0}

    class _Conn:
        def __init__(self, host, port, timeout):
            self.host = host
            self.alive = True
            self.last_used = time.monotonic()

        async def connect(self):
            connect_counts[self.host] += 1
            await asyncio.sleep(0.02)
            if self.host == "dead1":
                raise ConnectionRefusedError("closed")

        async def execute(self, cmd):
            return b""

        async def close(self):
            self.alive = False

    monkeypatch.setattr(pool_mod, "TdxConnection", _Conn)
    pool = DynamicPool(["dead1", "live1"], min_size=1, max_size=8, per_server_cap=4, auto_probe=False)
    # 模拟 start() 仅连 live1 后再新增 dead1，并发借 4 个连接
    pool.servers = ["live1"]
    await pool.start()
    pool.servers = ["dead1", "live1"]
    pcs = await asyncio.gather(*(pool.acquire() for _ in range(4)))
    assert all(pc.host == "live1" for pc in pcs)
    assert connect_counts["dead1"] <= 1
    for pc in pcs:
        await pool.release(pc)
    await pool.close()


@pytest.mark.asyncio
async def test_pool_acquire_many_single_server_does_not_deadlock_waiting_self(monkeypatch):
    """单台主机 per_server_cap=4 而 acquire_many(8) 时，应立刻返回 4 条，而非持有前 4 条并自等 30 秒。"""
    import time

    from pytdxdata.pool import pool as pool_mod

    class _FastConn:
        def __init__(self, host, port, timeout):
            self.host = host
            self.alive = True
            self.last_used = time.monotonic()

        async def connect(self):
            return None

        async def execute(self, cmd):
            return b""

        async def close(self):
            self.alive = False

    monkeypatch.setattr(pool_mod, "TdxConnection", _FastConn)
    pool = DynamicPool(["only1"], min_size=1, max_size=24, per_server_cap=4, auto_probe=False)
    await pool.start()
    t0 = time.monotonic()
    pcs = await pool.acquire_many(8)
    elapsed = time.monotonic() - t0
    assert len(pcs) == 4
    assert elapsed < 0.5, f"acquire_many 发生了持锁自等 ({elapsed:.2f}s)"
    for pc in pcs:
        await pool.release(pc)
    await pool.close()


@pytest.mark.asyncio
async def test_pool_reuses_cooled_idle_when_no_inflight_borrowers(monkeypatch):
    """单主机在途失效进入冷却且另有一条空闲连接躺在 _idle 时，新借连不应误判为有在途连接而死等 30 秒。"""
    import time

    from pytdxdata.pool import pool as pool_mod

    class _FastConn:
        def __init__(self, host, port, timeout):
            self.host = host
            self.alive = True
            self.last_used = time.monotonic()

        async def connect(self):
            return None

        async def execute(self, cmd):
            return b""

        async def close(self):
            self.alive = False

    monkeypatch.setattr(pool_mod, "TdxConnection", _FastConn)
    pool = DynamicPool(["only1"], min_size=2, max_size=4, per_server_cap=4, auto_probe=False)
    await pool.start()
    # 借出一条并标记 broken=True 归还，使 only1 进入冷却，此时还剩 1 条空闲连接在 _idle 且 borrowed==0
    bad = await pool.acquire()
    await pool.release(bad, broken=True)
    assert pool.health.in_cooldown("only1")
    assert pool.idle_count == 1 and pool.stats.borrowed == 0

    t0 = time.monotonic()
    pc = await pool.acquire(timeout=1.0)
    assert time.monotonic() - t0 < 0.2
    assert pc.host == "only1"
    await pool.release(pc)
    await pool.close()
