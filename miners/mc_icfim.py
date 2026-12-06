"""Retail notebook implementation of MC-ICFIM."""

import math
from collections import Counter, defaultdict
from itertools import combinations
from time import perf_counter

import numpy as np


def tidmasks(db, keep=1):
    """product -> Python int whose bit n is 1 when receipt n contains the product (only products with >= keep receipts)."""
    lists = defaultdict(list)
    for n, t in enumerate(db):
        for i in t: lists[i].append(n)
    out = {}
    for i, rows in lists.items():
        if len(rows) < keep: continue
        flags = np.zeros(len(db), dtype=bool); flags[rows] = True
        out[i] = int.from_bytes(np.packbits(flags, bitorder="little").tobytes(), "little")
    return out


def mine_closed(db, min_sup):
    """Every closed itemset with support >= min_sup, as {sorted tuple: support}."""
    n = len(db)
    if n == 0: return {}
    masks = tidmasks(db, keep=min_sup)
    items = sorted(masks, key=lambda i: (-masks[i].bit_count(), i))
    m = len(items); M = [masks[i] for i in items]; sup = [x.bit_count() for x in M]
    out = {}
    def rec(P, T, core, s):
        if P: out[tuple(sorted(items[k] for k in range(m) if (P >> k) & 1))] = s
        for e in range(core + 1, m):
            if (P >> e) & 1: continue
            T2 = T & M[e]; s2 = T2.bit_count()
            if s2 < min_sup: continue
            # Prefix-preserving test: if the closure pulls in an earlier product, another branch owns this itemset.
            if any(not (P >> j) & 1 and sup[j] >= s2 and (T2 & M[j]) == T2 for j in range(e)): continue
            Q = P | (1 << e)
            for j in range(e + 1, m):
                if sup[j] >= s2 and (T2 & M[j]) == T2: Q |= 1 << j
            rec(Q, T2, e, s2)
    import sys; sys.setrecursionlimit(10000)
    root = sum(1 << k for k in range(m) if sup[k] == n)        # products on every receipt
    rec(root, (1 << n) - 1, -1, n)
    return out


def brute_closed(db, min_sup):
    """Independent check: Apriori enumeration of all frequent itemsets, then drop any with an equal-support superset."""
    sets = [frozenset(t) for t in db]
    level = Counter(frozenset([i]) for t in sets for i in t)
    level = {k: v for k, v in level.items() if v >= min_sup}; allf = dict(level)
    while level:
        keys = list(level); cand = set()
        for a, b in combinations(keys, 2):
            u = a | b
            if len(u) == len(a) + 1 and all(frozenset(x) in level for x in combinations(u, len(a))): cand.add(u)
        level = {c: v for c in cand if (v := sum(1 for t in sets if c <= t)) >= min_sup}
        allf.update(level)
    return {tuple(sorted(c)): s for c, s in allf.items() if not any(c < d and s == t for d, t in allf.items())}


def split_partitions(idx, n, seed=123):
    """Split receipt indices recursively using the paper's train/test procedure."""
    from sklearn.model_selection import train_test_split

    if n == 1: return [idx]
    left = n // 2
    a, b = train_test_split(idx, train_size=left / n, random_state=seed, shuffle=True)
    return split_partitions(a, left, seed) + split_partitions(b, n - left, seed)


def local_table(cfis):
    """Every subset of a local closed itemset -> support of its closure (max over closed supersets)."""
    table = {}
    for F, s in sorted(cfis.items(), key=lambda kv: -kv[1]):
        if len(F) > 22: raise MemoryError(f"closed itemset of length {len(F)} has too many subsets")
        for r in range(1, len(F) + 1):
            for sub in combinations(F, r):
                table.setdefault(sub, s)                      # first hit is the largest support
    return table


def similarity(flags, kind):
    """flags[row][j] is True when the row's candidate is frequent in partition j."""
    n = len(flags[0]); cnt = [sum(f[j] for f in flags) for j in range(n)]
    M = [[1.0 if a == b else 0.0 for b in range(n)] for a in range(n)]
    for a in range(n):
        for b in range(a + 1, n):
            both = sum(1 for f in flags if f[a] and f[b])
            den = {"jaccard": cnt[a] + cnt[b] - both, "dice": (cnt[a] + cnt[b]) / 2,
                   "cosine": math.sqrt(cnt[a] * cnt[b])}[kind]
            M[a][b] = M[b][a] = both / den if den else 0.0
    return M


def mc_icfim(local_cfis, sizes, ratio, sim="jaccard", basis="maximal", cap_minus_one=False):
    """Algorithm 1 from line 4 on, starting from the local closed itemsets of each partition."""
    n, N = len(sizes), sum(sizes)
    msj = [max(1, math.ceil(ratio * s)) for s in sizes]; ms = max(1, math.ceil(ratio * N))
    t0 = perf_counter()
    tables = [local_table(c) for c in local_cfis]
    S = {C: [tb.get(C, 0) for tb in tables] for C in set().union(*tables)}          # the matrix S
    keep = {C: row for C, row in S.items()                                            # pruning (Eq. 2-3)
            if sum(v if v else msj[j] - 1 for j, v in enumerate(row)) >= ms}
    # Survivors are downward closed, so a candidate is non-maximal iff it is an immediate subset of a survivor.
    nonmax = {C[:k] + C[k + 1:] for C in keep if len(C) > 1 for k in range(len(C))}
    if basis == "maximal":
        rows = [C for C in keep if C not in nonmax]; flags = [[v > 0 for v in keep[C]] for C in rows]
    else:
        closed = [set(c) for c in local_cfis]
        rows = [C for C in keep if any(C in cs for cs in closed)]; flags = [[C in cs for cs in closed] for C in rows]
    M = similarity(flags, sim) if rows else [[float(a == b) for b in range(n)] for a in range(n)]
    est = {}
    for C, row in keep.items():                                                       # Eq. 7 and Eq. 8
        m = sum(1 for v in row if v); total = 0.0
        for j, v in enumerate(row):
            if v: total += v
            else:
                e = sum(M[j2][j] * row[j2] for j2 in range(n) if j2 != j) / m
                cap = msj[j] - 1 if cap_minus_one else msj[j]
                total += min(e, cap)
        est[C] = total
    frequent = {C: s for C, s in est.items() if s >= ms - 1e-9}
    by_support = defaultdict(list)
    for C, s in frequent.items(): by_support[round(s, 9)].append(frozenset(C))
    result = {tuple(sorted(c)): frequent[tuple(sorted(c))] for group in by_support.values() for c in group
              if not any(len(o) > len(c) and c < o for o in group)}                   # closedness test
    info = dict(candidates=len(S), after_pruning=len(keep), maximal_rows=len(rows) if basis == "maximal" else 0,
                similarity_rows=len(rows), frequent=len(frequent), merge_s=perf_counter() - t0,
                M=M, S=S, keep=keep, est=est, ms=ms, msj=msj)
    return result, info


def true_support(masks, C):
    m = None
    for i in C: m = masks[i] if m is None else m & masks[i]
    return m.bit_count()


def evaluate(found, actual, masks):
    """Eq. 9-11. The true support of a reported itemset is counted directly on the receipts."""
    F, A = set(found), set(actual); tp, fp, fn = F & A, F - A, A - F
    err = sum(abs(found[C] - (t := true_support(masks, C))) / t for C in F) / len(F) * 100 if F else 0.0
    return dict(coverage=round(100 * len(tp) / len(A), 2) if A else 100.0,
                precision=round(100 * (1 - (len(fp) + len(fn)) / (len(F) + len(A))), 2) if F or A else 100.0,
                avg_sup_error=round(err, 3), false_pos=len(fp), false_neg=len(fn))
