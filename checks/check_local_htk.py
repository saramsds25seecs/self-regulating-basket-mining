"""Audit updates and certificates using independently enumerated itemsets."""
from random import Random
from checks.check_htk_refresh import exhaustive, check_bounds
from pipeline.local_htk_state import LocalWindow


def check():
    check_bounds()
    rng = Random(41)
    decisions = set()
    for k in (1, 2, 5):
        for capacity in (k, 2*k, 5*k):
            state, history = LocalWindow(), {}
            for i in range(80):
                new = [tuple(rng.sample("ABCDE", rng.randrange(1, 5))) for _ in range(rng.randrange(8))]
                expired = [i-4]
                history.pop(i-4, None)
                history[i] = new
                out = state.update(i, {i:new}, expired, k, capacity)
                exact = exhaustive([basket for rows in history.values() for basket in rows])
                values = sorted(exact.values(), reverse=True)
                threshold = values[k-1] if len(values) >= k else 1
                assert state.published == {p:n for p,n in exact.items() if n >= threshold}
                assert all(n == exact[p] for p,n in state.totals.items())
                outsider = max((n for p,n in exact.items() if p not in state.totals), default=0)
                assert outsider <= state.outsider_bound + state.admitted
                if out.decision == "skip":
                    assert state.outsider_bound + state.admitted < threshold
                else:
                    assert outsider == state.outsider_bound and state.admitted == 0
                assert state.update(i, {i:new}, expired, k, capacity).decision == "retry"
                decisions.add(out.decision)
    assert decisions == {"skip", "refresh"}
    print("720 rolling windows matched exhaustive enumeration and replay checks")


if __name__ == "__main__":
    check()
