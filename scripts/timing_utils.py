import time
import csv
from pathlib import Path
from typing import List, Tuple
from datetime import datetime


class Timer:
    def __init__(self, label: str = None):
        self.label = label

    def __enter__(self):
        self.start = time.perf_counter()
        return self

    def __exit__(self, exc_type, exc, tb):
        self.end = time.perf_counter()
        self.elapsed = self.end - self.start
        if self.label:
            print(f"[TIMER] {self.label}: {self.elapsed:.4f}s")


def timeit(func):
    from functools import wraps

    @wraps(func)
    def wrapper(*args, **kwargs):
        start = time.perf_counter()
        result = func(*args, **kwargs)
        elapsed = time.perf_counter() - start
        print(f"[TIMEIT] {func.__name__}: {elapsed:.4f}s")
        return result

    return wrapper


def append_timings(script_name: str, timings: List[Tuple[str, float]]):
    """Append timings to a root-level timings.csv file.

    Each row: script, task, duration_s, timestamp_utc
    """
    out = Path(__file__).resolve().parent.parent / "timings.csv"
    exists = out.exists()
    with out.open("a", newline="", encoding="utf-8") as f:
        writer = csv.writer(f)
        if not exists:
            writer.writerow(["script", "task", "duration_s", "ts_utc"])
        for task, dur in timings:
            writer.writerow([script_name, task, f"{dur:.6f}", datetime.utcnow().isoformat()])
