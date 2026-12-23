import logging
import time
from collections import defaultdict
from queue import Queue

# Stats are logged once per this many seconds (if any messages were seen).
STATS_LOG_INTERVAL_S = 60


class ProcessingStats:
    """Accumulates per-message processing times on a tracker's processing
    thread and logs a one-line summary every ``STATS_LOG_INTERVAL_S``, so CPU
    use can be attributed to a feed (and to stages within it). Only used from
    a single thread, so no locking."""

    def __init__(self, logger: logging.Logger, name: str, queue: Queue):
        self._logger = logger
        self._name = name
        self._queue = queue
        self._reset(time.time())

    def _reset(self, now: float):
        self._since = now
        self._count = 0
        self._total = 0.0
        self._max = 0.0
        self._stages = defaultdict(float)

    def record(self, seconds: float, **stages: float):
        """Records one message's total time, plus optional named sub-stages."""
        self._count += 1
        self._total += seconds
        self._max = max(self._max, seconds)
        for stage, stage_secs in stages.items():
            self._stages[stage] += stage_secs

    def maybe_log(self):
        now = time.time()
        if now - self._since < STATS_LOG_INTERVAL_S:
            return
        if self._count:
            stages = "".join(
                f" | {stage} {secs:.2f}s" for stage, secs in self._stages.items()
            )
            self._logger.info(
                f"[Stats {self._name}] {self._count} msgs in {now - self._since:.0f}s"
                f" | busy {self._total:.2f}s ({100 * self._total / (now - self._since):.0f}%)"
                f" | max {self._max * 1000:.0f}ms{stages}"
                f" | queue {self._queue.qsize()}"
            )
        self._reset(now)
