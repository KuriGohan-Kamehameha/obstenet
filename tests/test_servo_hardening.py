#!/usr/bin/env python3
"""Hardware-free tests for the 5 servo hardenings ported back to pan's obstenet.

Stubs `pantilthat` + `smbus2` in *this process only* (the live obstenet.service
is a separate process and is never touched), loads the candidate obstenet file
as a module, and drives `_servo_child` in a thread with plain queues.

Usage: python3 test_servo_hardening.py /path/to/obstenet.py
Exit 0 = all pass.
"""
import importlib.util
import math
import os
import queue
import sys
import threading
import time
import types

PATH = sys.argv[1]

# ---- hardware stubs -----------------------------------------------------------
_pt = types.ModuleType("pantilthat")
_pt.calls = []
_pt.frequency = lambda hz: _pt.calls.append(("freq", hz))
_pt.servo_enable = lambda ch, on: _pt.calls.append(("enable", ch, on))
_pt.pan = lambda v: _pt.calls.append(("pan", v))
_pt.tilt = lambda v: _pt.calls.append(("tilt", v))
sys.modules["pantilthat"] = _pt

class _FakeBus:
    def __init__(self, n): pass
    def __enter__(self): return self
    def __exit__(self, *a): return False
    def write_quick(self, addr): return True
    def read_byte(self, addr): return 0
    def i2c_rdwr(self, *a): return None
_sm = types.ModuleType("smbus2")
_sm.SMBus = _FakeBus
class _msg:
    @staticmethod
    def write(addr, data): return (addr, data)
_sm.i2c_msg = _msg
sys.modules["smbus2"] = _sm

os.environ.setdefault("POWER_MGMT_ENABLED", "0")

spec = importlib.util.spec_from_file_location("obstenet_candidate", PATH)
M = importlib.util.module_from_spec(spec)
sys.modules["obstenet_candidate"] = M
spec.loader.exec_module(M)

FAILS = []
def check(name, cond, detail=""):
    print(("PASS  " if cond else "FAIL  ") + name + (("  -- " + str(detail)) if detail else ""))
    if not cond:
        FAILS.append(name)

# ---- helpers ------------------------------------------------------------------
def run_child():
    cq, rq, ev = queue.Queue(), queue.Queue(), threading.Event()
    th = threading.Thread(target=M._servo_child, args=(cq, rq, ev), daemon=True)
    th.start()
    return cq, rq, ev, th

def drain(rq, want_rids, timeout=8.0):
    """Collect responses (ignoring heartbeats) until every wanted rid is seen."""
    got = {}
    end = time.monotonic() + timeout
    while time.monotonic() < end and not want_rids.issubset(set(got)):
        try:
            r = rq.get(timeout=0.2)
        except Exception:
            continue
        if getattr(r, "kind", "response") == "heartbeat":
            continue
        got[r.rid] = r
    return got

Cmd = None
for _n in ("_Cmd",):
    Cmd = getattr(M, _n)

# ---- 1. coalescing answers every drained caller -------------------------------
def t_coalescing():
    cq, rq, ev, th = run_child()
    time.sleep(0.3)
    rids = [("m%d" % i) for i in range(5)]
    for r in rids:
        cq.put(Cmd(rid=r, op="move", dp=1.0, dt=0.0))
    cq.put(Cmd(rid="s1", op="state"))
    want = set(rids) | {"s1"}
    got = drain(rq, want)
    missing = sorted(want - set(got))
    check("1 coalescing: every drained move/set rid gets a reply",
          not missing, "missing=%s got=%d" % (missing, len(got)))
    check("1 coalescing: all replies ok",
          all(got[r].ok for r in got if r in want), "")
    ev.set(); cq.put(Cmd(rid="z", op="shutdown"))
    th.join(timeout=3)

# ---- 5. NaN handling ----------------------------------------------------------
def t_nan():
    check("5a _clamp rejects NaN instead of crashing int(round())",
          _raises(lambda: M._clamp(float("nan"), -90, 90), ValueError))
    check("5a _clamp rejects +inf", _raises(lambda: M._clamp(float("inf"), -90, 90), ValueError))
    check("5a _clamp unchanged for finite values",
          (M._clamp(5.4, -90, 90), M._clamp(-999, -90, 90), M._clamp(999, -90, 90)) == (5, -90, 90))
    # Route-level guard: NaN must be a 400, never reach the servo.
    M.app.config["TESTING"] = True
    c = M.app.test_client()
    r = c.post("/api/move", json={"dp": float("nan"), "dt": 0})
    check("5b /api/move rejects NaN dp with 400", r.status_code == 400, "got %d" % r.status_code)
    r = c.post("/api/set", json={"pan": float("nan")})
    check("5b /api/set rejects NaN pan with 400", r.status_code == 400, "got %d" % r.status_code)
    time.sleep(float(getattr(M, "MOVE_MIN_INTERVAL_S", 0.2)) + 0.1)  # clear the per-client rate limit
    r = c.post("/api/move", json={"dp": 999, "dt": 0})
    check("5b /api/move still rejects oversize dp with 400", r.status_code == 400, "got %d" % r.status_code)

def _raises(fn, exc):
    try:
        fn()
    except exc:
        return True
    except Exception:
        return False
    return False

# ---- 2/3/4. manager latch, watchdog delegation, backoff/cap -------------------
def t_manager():
    mgr = M.ServoManager()
    started = []
    mgr.start = lambda: started.append(1)          # never spawn a real child
    M._bus_recover = lambda: None                  # never touch a real bus

    # 2. stop() latches; start() must not resurrect.
    mgr.stop()
    check("2 stop() latches _stopping", mgr._stopping.is_set())
    mgr2 = M.ServoManager()
    mgr2._stopping.set()
    mgr2.start()
    check("2 start() is a no-op while _stopping is latched", mgr2._proc is None)

    # 3. watchdog delegates to the locked restart path (source-level contract:
    #    _wd_loop must not open-code terminate/respawn any more).
    import inspect
    src = inspect.getsource(M.ServoManager._wd_loop)
    check("3 _wd_loop delegates to _restart_now",
          "_restart_now(" in src and "self.start()" not in src and "_bus_recover" not in src)
    check("3 _wd_loop honours the stop latch", "_stopping.is_set()" in src)

    # 4. backoff + per-hour cap -> park
    mgr3 = M.ServoManager()
    mgr3.start = lambda: None
    n = 0
    while not mgr3._parked and n < M.SERVO_RESTART_MAX_PER_HOUR + 5:
        mgr3._next_restart_ok = 0.0        # skip the backoff wait, keep the cap
        mgr3._restart_now("test_fault")
        n += 1
    check("4 manager PARKS after the per-hour restart cap",
          mgr3._parked, "restarts=%d cap=%d" % (n, M.SERVO_RESTART_MAX_PER_HOUR))
    check("4 parked manager reports unhealthy", not mgr3.healthy())
    mgr4 = M.ServoManager()
    mgr4.start = lambda: None
    mgr4._restart_now("a")
    b1 = mgr4._backoff_s
    mgr4._next_restart_ok = 0.0
    mgr4._restart_now("b")
    b2 = mgr4._backoff_s
    check("4 backoff grows exponentially", b2 > b1 > 0, "b1=%s b2=%s" % (b1, b2))
    before = mgr4._restart_count
    mgr4._restart_now("c")   # inside backoff window -> suppressed
    check("4 restart inside the backoff window is suppressed",
          mgr4._restart_count == before, "count %s -> %s" % (before, mgr4._restart_count))

t_coalescing()
t_nan()
t_manager()

print("\n%d failure(s)" % len(FAILS))
sys.exit(1 if FAILS else 0)
