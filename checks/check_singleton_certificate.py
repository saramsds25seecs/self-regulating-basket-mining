"""Enumerate short streams and compare each decision with independent counts."""
from collections import Counter
from itertools import product
from checks.check_htk_refresh import exhaustive
from pipeline.local_htk_state import LocalWindow


def check(stream, k, capacity):
    window, arrivals = {}, Counter()
    state = LocalWindow("singletons")
    for step, batch in enumerate(stream):
        window.pop(step-2, None)
        window[step] = batch
        arrivals.update(item for receipt in batch for item in set(receipt))
        maximum = max(arrivals.values(), default=0)
        exact = exhaustive([tuple(set(r)) for group in window.values() for r in group])
        ordered = sorted(exact.values(), reverse=True)
        threshold = ordered[k-1] if len(ordered) >= k else 1
        tracked = sorted((exact[p] for p in state.totals if exact[p]), reverse=True)
        bound = state.outsider_bound + maximum
        if step:
            assert all(n <= bound for p,n in exact.items() if p not in state.totals)
        skip = len(tracked) >= k and bound < tracked[k-1]
        out = state.update(step, {step:batch}, [step-2], k, capacity)
        assert (out.decision == "skip") == skip
        if not skip:
            arrivals.clear()
            assert state.outsider_bound == max((n for p,n in exact.items() if p not in state.totals), default=0)
        assert state.published == {p:n for p,n in exact.items() if n >= threshold}
        assert all(n == exact[p] for p,n in state.totals.items())
        assert state.update(step, {step:batch}, [step-2], k, capacity).decision == "retry"
        assert state.singleton_counts == arrivals
        assert state.singleton_max == max(arrivals.values(), default=0)


if __name__ == "__main__":
    options = [[], [("A",)], [("B",)], [("A","B")], [("A",),("A",)], [("C",),("B",)]]
    for stream in product(options, repeat=4):
        for k, capacity in ((1,1),(1,2),(2,3)):
            check(stream, k, capacity)
    print("15,552 rolling decisions matched exhaustive counts")
