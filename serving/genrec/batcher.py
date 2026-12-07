"""Dynamic batching for the generative engine (design: Q18).

One worker thread owns the engine (the session cache and the GPU are not shared between
threads). Callers submit a request and get a Future. The worker blocks for the first
request, then keeps collecting until the batch has `max_batch` requests or `max_wait_ms`
has passed since that first request, whichever comes first, and runs the batch.
    small max_wait_ms: lower latency at low traffic, smaller batches at high traffic
    large max_wait_ms: bigger batches (more throughput), every request waits longer
The gRPC service (12/8) calls submit() from its handlers and applies the gateway timeout.
"""

from __future__ import annotations

import queue
import threading
import time
from concurrent.futures import Future

from serving.genrec.engine import GenEngine


class DynamicBatcher:
    def __init__(self, engine: GenEngine, max_batch: int = 16, max_wait_ms: float = 2.0):
        self.engine, self.max_batch, self.max_wait = engine, max_batch, max_wait_ms / 1000
        self.q: queue.Queue = queue.Queue()
        self.batch_sizes: list[int] = []
        self._stop = threading.Event()
        self._worker = threading.Thread(target=self._run, daemon=True)
        self._worker.start()

    def submit(self, session_id: int, aids: list[int], types: list[int], now_ms: int) -> Future:
        f: Future = Future()
        self.q.put(((session_id, aids, types, now_ms), f, time.perf_counter()))
        return f

    def close(self) -> None:
        self._stop.set()
        self._worker.join()

    def _collect(self) -> list:
        try:
            first = self.q.get(timeout=0.05)  # wake up now and then to notice close()
        except queue.Empty:
            return []
        batch, deadline = [first], time.perf_counter() + self.max_wait
        while len(batch) < self.max_batch:
            left = deadline - time.perf_counter()
            if left <= 0:
                break
            try:
                batch.append(self.q.get(timeout=left))
            except queue.Empty:
                break
        return batch

    def _run(self) -> None:
        while not self._stop.is_set():
            batch = self._collect()
            if not batch:
                continue
            self.batch_sizes.append(len(batch))
            try:
                results = self.engine.recommend_batch([r for r, _, _ in batch])
            except Exception as err:  # noqa: BLE001 - every waiting caller must hear about it
                for _, f, _ in batch:
                    f.set_exception(err)
                continue
            done = time.perf_counter()
            for (_, f, t_in), res in zip(batch, results):
                res["queue_and_run_ms"] = 1000 * (done - t_in)  # what the caller waited in total
                f.set_result(res)
