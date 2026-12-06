"""零三方依赖的终端 / Notebook 进度条与耗时格式化工具。"""
from __future__ import annotations

import sys
import time
from typing import TextIO


def format_duration(seconds: float) -> str:
    """将秒数格式化为可读时长字符串。"""
    sec = max(0.0, float(seconds))
    if sec < 60.0:
        return f"{sec:.2f}s"
    if sec < 3600.0:
        mins = int(sec // 60)
        rem = sec - mins * 60
        return f"{mins}m {rem:.1f}s"
    hours = int(sec // 3600)
    rem_s = sec - hours * 3600
    mins = int(rem_s // 60)
    secs = int(rem_s - mins * 60)
    return f"{hours}h {mins:02d}m {secs:02d}s"


def _is_interactive_stream(stream: TextIO) -> bool:
    isatty = getattr(stream, "isatty", None)
    if callable(isatty) and isatty():
        return True
    return "ipykernel" in sys.modules


class ProgressBar:
    """轻量进度条：交互终端/Jupyter 原地刷新，非交互环境按阶段换行输出。"""

    def __init__(
        self,
        label: str,
        total: int,
        *,
        enabled: bool = True,
        unit: str = "行",
        width: int = 24,
        stream: TextIO | None = None,
    ) -> None:
        self.label = label
        self.total = max(0, int(total))
        self.enabled = enabled
        self.unit = unit
        self.width = max(10, width)
        self.stream = stream or sys.stderr
        self._interactive = _is_interactive_stream(self.stream)
        self._t0 = time.perf_counter()
        self._last_draw = 0.0
        self._last_pct_step = -1
        self._completed = 0
        self._rows = 0
        self._failed = 0
        self._finished = False

    @property
    def elapsed(self) -> float:
        return time.perf_counter() - self._t0

    def advance(
        self,
        delta: int = 1,
        *,
        rows: int = 0,
        failed: int = 0,
    ) -> None:
        """增加已完成步数与累计写入行数/失败数。"""
        self._completed = min(self.total, self._completed + max(0, int(delta)))
        self._rows += max(0, int(rows))
        self._failed += max(0, int(failed))
        self._maybe_render(force=False)

    def add_rows(self, rows: int) -> None:
        """补充写库行数并刷新显示（不推进标的计数）。"""
        if rows <= 0:
            return
        self._rows += int(rows)
        self._maybe_render(force=False)

    def finish(self) -> float:
        """结束进度条并换行输出最终结果，返回总耗时（秒）。"""
        elapsed = self.elapsed
        if self._finished:
            return elapsed
        self._finished = True
        if self.total > 0 and self._completed < self.total:
            self._completed = self.total
        self._maybe_render(force=True, end="\n")
        return elapsed

    def _render_text(self, elapsed: float) -> str:
        total = max(1, self.total)
        done = min(self._completed, self.total) if self.total > 0 else 0
        ratio = (done / total) if self.total > 0 else 1.0
        filled = round(ratio * self.width)
        bar = "█" * filled + "░" * (self.width - filled)
        pct = ratio * 100.0

        eta_str = "--"
        if done > 0 and done < self.total and elapsed > 0.0:
            eta_sec = elapsed * (self.total - done) / done
            eta_str = format_duration(eta_sec)
        elif done >= self.total:
            eta_str = "0.00s"

        parts = [
            f"[{self.label}] [{bar}] {done}/{self.total} ({pct:5.1f}%)",
            f"+{self._rows:,}{self.unit}",
            f"已用 {format_duration(elapsed)}",
        ]
        if done < self.total:
            parts.append(f"ETA {eta_str}")
        if self._failed > 0:
            parts.append(f"失败 {self._failed}")
        return " | ".join(parts)

    def _maybe_render(self, *, force: bool, end: str = "") -> None:
        if not self.enabled or self.total <= 0:
            return
        now = time.perf_counter()
        elapsed = now - self._t0
        if self._interactive:
            if not force and (now - self._last_draw) < 0.1:
                return
            self._last_draw = now
            text = self._render_text(elapsed)
            self.stream.write(f"\r\033[K{text}{end}")
            self.stream.flush()
            return

        # 非交互流：每推进 >= 10% 或完成时打一行，避免刷屏
        pct_step = int((self._completed * 10) // max(1, self.total))
        if not force and pct_step <= self._last_pct_step:
            return
        self._last_pct_step = pct_step
        text = self._render_text(elapsed)
        self.stream.write(f"{text}\n")
        self.stream.flush()
