"""Time one policy in an isolated Python process on Spark-delivered batches."""
import json
import os
import pickle
import sys
from itertools import chain
from pathlib import Path
from time import perf_counter

import psutil
from pipeline.windows import digest
from pipeline.fixed_htk import FixedHTK, scratch_htk


def peak_bytes():
    if sys.platform == "win32":
        return psutil.Process().memory_info().peak_wset
    import resource
    peak = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss
    return peak if sys.platform == "darwin" else peak * 1024


def run(folder, policy, k, capacity):
    active = {}
    state = FixedHTK(k, capacity)
    if policy == "receipts":
        state.certificate = "receipts"
    rows = []
    for path in sorted(folder.glob("batch-*.pkl")):
        with path.open("rb") as stream:
            end, expired, incoming, delivered = pickle.load(stream)
        start = perf_counter()
        tracking = rebuild = certificate = 0.0
        margin = None
        if policy == "scratch":
            for bucket in expired:
                active.pop(bucket, None)
            active.update(incoming)
            rankings = scratch_htk(list(chain.from_iterable(active.values())), k)
            mining = perf_counter()-start
            decision = "refresh"
        else:
            outcome = state.apply(end, incoming, expired)
            rankings = state.published
            tracking, rebuild = outcome.tracking_seconds, outcome.rebuild_seconds
            mining, certificate = outcome.mining_seconds, outcome.certificate_seconds
            margin, decision = outcome.margin, outcome.decision
        local = perf_counter()-start
        rows.append(dict(batch=end, decision=decision, margin=margin, mining=mining, tracking=tracking,
                         rebuild=rebuild, certificate=certificate, local=local, delivery=delivered,
                         seconds=local+delivered, rss_peak_bytes=peak_bytes(), ranking=digest(rankings),
                         patterns=len(rankings)))
        if "HTK_PROGRESS" in os.environ:
            with Path(os.environ["HTK_PROGRESS"]).open("a",encoding="utf8") as log:
                log.write(json.dumps(rows[-1])+"\n")
        if policy != "scratch":
            assert state.apply(end, incoming, expired).decision == "retry"
            assert state.published == rankings
    return rows


if __name__ == "__main__":
    folder, policy, k, capacity, output = sys.argv[1:]
    rows = run(Path(folder), policy, int(k), int(capacity))
    Path(output).write_text(json.dumps(rows), encoding="utf8")
