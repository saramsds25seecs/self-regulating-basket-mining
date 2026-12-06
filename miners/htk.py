"""Retail notebook implementation of HTK-Miner and HTK-negFIN."""

from bisect import bisect_left, insort
from collections import Counter, defaultdict
from itertools import combinations
from time import perf_counter

import numpy as np


class Timeout(Exception): pass


class QHeap:
    """Algorithm 3. Sorted list of the k best supports; the last entry is the current minimum support."""
    def __init__(self, k, supports=()):
        self.k = k; self.neg = sorted(-s for s in supports)[:k]        # ascending negatives = descending supports
    def insert(self, v):
        neg = self.neg
        if len(neg) == self.k and -neg[-1] >= v: return -neg[-1]       # lines 4-9: cannot enter a full heap
        insort(neg, -v)
        if len(neg) > self.k: neg.pop()                                # lines 20-24: keep k values
        return -neg[-1] if len(neg) == self.k else 0                   # line 26: not full yet, so min support stays 0
    def insert_many(self, v, r):
        """r distinct itemsets with the same support v (used by HTK-negFIN for equivalent-item subsets)."""
        r = min(r, self.k); neg = self.neg
        if r > 0 and not (len(neg) == self.k and -neg[-1] >= v):
            pos = bisect_left(neg, -v); neg[pos:pos] = [-v] * r; del neg[self.k:]
        return -neg[-1] if len(neg) == self.k else 0


def top_k_items(supports, k):
    """Algorithm 2 / 7: the k most frequent entries plus everything tied with the k-th. Returns (dict, k-th support)."""
    ranked = sorted(supports.items(), key=lambda kv: (-kv[1], kv[0]))
    if len(ranked) < k: return dict(ranked), 0
    kth = ranked[k - 1][1]
    return {key: v for key, v in ranked if v >= kth}, kth


def vertical(db):
    """Algorithm 1: one scan, product -> list of receipt ids."""
    vr = defaultdict(list)
    for t, items in enumerate(db):
        for i in items: vr[i].append(t)
    return vr


def to_bitset(tids, n):
    flags = np.zeros(n, dtype=bool); flags[tids] = True
    return int.from_bytes(np.packbits(flags, bitorder="little").tobytes(), "little")


def htk_miner(db, k, mode="BSN", sime=True, raise_threshold=True, deadline=None, stats=None,
              budget_mib=2048, *, positive_only=False):
    """HTK-Miner (Algorithm 5). mode is TS, BSN, DTS or DBSN. Returns ({sorted itemset: support}, final minimum support)."""
    n = len(db); vr = vertical(db)
    topk, min_sup = top_k_items({i: len(t) for i, t in vr.items()}, k)
    qheap = QHeap(k, sorted((len(vr[i]) for i in topk), reverse=True))
    data = {(i,): set(vr[i]) for i in topk} if mode in ("TS", "DTS") else {(i,): to_bitset(vr[i], n) for i in topk}
    del vr
    result = {(i,): s for i, s in topk.items()}
    cur = dict(result); level = 1; evaluated = 0
    while cur:
        nxt_data, nxt_sup = {}, {}; stored = 0
        keys = sorted(cur, key=lambda c: -cur[c])                      # this level, highest support first
        ms = min_sup
        def visit(A, B):                                               # Algorithm 6 and lines 18-24 of Algorithm 5
            nonlocal ms, evaluated, stored
            if deadline and not evaluated & 1023 and perf_counter() > deadline: raise Timeout()
            evaluated += 1
            if mode == "TS": tr = data[A] & data[B]; s = len(tr)
            elif mode == "BSN": tr = data[A] & data[B]; s = tr.bit_count()
            elif mode == "DTS":
                tr = data[A] - data[B] if level == 1 else data[B] - data[A]; s = cur[A] - len(tr)
            else:
                tr = data[A] & (data[A] ^ data[B]) if level == 1 else data[B] & (data[B] ^ data[A]); s = cur[A] - tr.bit_count()
            if s >= ms and (s > 0 or not positive_only):
                if raise_threshold: ms = qheap.insert(s)
                key = A + (B[-1],)                                      # prefix(A) + (last(A), last(B))
                nxt_data[key] = tr; nxt_sup[key] = s
                stored += (tr.bit_length() >> 3) if isinstance(tr, int) else 32 * len(tr)     # rough size of the vertical set kept
                if stored > budget_mib * 2**20: raise MemoryError(f"vertical sets above {budget_mib} MiB")
        classes = defaultdict(list)
        if sime:                                                       # Smart Iteration MEchanism
            for B in keys:
                if cur[B] < ms: break
                for A in classes[B[:-1]]: visit(A, B)
                classes[B[:-1]].append(B)
        else:                                                          # plain class-by-class order
            for B in keys: classes[B[:-1]].append(B)
            for members in classes.values():
                for ib in range(1, len(members)):
                    if cur[members[ib]] < ms: break
                    for ia in range(ib): visit(members[ia], members[ib])
        nxt_sup = {c: s for c, s in nxt_sup.items() if s >= ms}
        result.update(nxt_sup)
        result, min_sup = top_k_items(result, k)                       # Algorithm 7
        cur = {c: s for c, s in nxt_sup.items() if c in result}
        data = {c: nxt_data[c] for c in cur}                           # only the current level is kept in memory
        level += 1
        if raise_threshold: qheap = QHeap(k, sorted(result.values(), reverse=True)[:k])
    if stats is not None: stats.update(evaluated=evaluated, levels=level - 1)
    return {tuple(sorted(c)): s for c, s in result.items()}, min_sup


def htk_negfin(db, k, deadline=None, stats=None):
    """HTK-negFIN (Algorithms 8-11). Returns ({sorted itemset: support}, final minimum support)."""
    sup = Counter(i for t in db for i in t)
    topk, min_sup = top_k_items(sup, k)
    qheap = QHeap(k, sorted(topk.values(), reverse=True))
    L1 = sorted(topk, key=lambda i: (topk[i], i))                      # ascending support; position = bit index
    idx = {i: p for p, i in enumerate(L1)}; nf = len(L1); W = max(1, (nf + 63) // 64)
    n_item, n_cnt, n_bm, kids = [-1], [0], [0], [dict()]                # the BMC-tree as parallel lists
    for t in db:
        cur = 0
        for p in sorted((idx[i] for i in t if i in idx), reverse=True):    # most frequent product first
            nxt = kids[cur].get(p)
            if nxt is None:
                nxt = len(n_item); kids[cur][p] = nxt
                n_item.append(p); n_cnt.append(0); n_bm.append(n_bm[cur] | (1 << p)); kids.append({})
            n_cnt[nxt] += 1; cur = nxt
    nn = len(n_item)
    BM = np.zeros((nn, W), dtype=np.uint64)                            # bitmap codes as 64-bit words
    for node in range(nn):
        for w in range(W): BM[node, w] = (n_bm[node] >> (64 * w)) & 0xFFFFFFFFFFFFFFFF
    CNT = np.array(n_cnt, dtype=np.int64); ITEM = np.array(n_item)
    del n_bm, kids
    nodeset = [np.flatnonzero(ITEM == p) for p in range(nf)]
    has = lambda rows, p: ((BM[rows, p >> 6] >> np.uint64(p & 63)) & np.uint64(1)).astype(bool)
    F = {(i,): s for i, s in topk.items()}
    state = {"min_sup": min_sup, "evaluated": 0}

    class FNode:
        __slots__ = ("item", "support", "neg", "children", "equiv")

    def construct(N, fis_parent, later):                               # Algorithm 11
        if deadline and perf_counter() > deadline: raise Timeout()
        N.children, N.equiv = [], []
        for S in later:
            state["evaluated"] += 1
            if N.neg is None: rows = nodeset[N.item]; neg = rows[~has(rows, S.item)]   # level 1: from the Nodeset
            else: neg = S.neg[has(S.neg, N.item)]                                     # deeper: from the sibling's NegNodeset
            sup_r = N.support - int(CNT[neg].sum())
            if sup_r == N.support: N.equiv.append(S.item)
            elif sup_r >= state["min_sup"]:
                state["min_sup"] = qheap.insert(sup_r)
                c = FNode(); c.item, c.support, c.neg = S.item, sup_r, neg
                N.children.append(c)
        total = (1 << len(N.equiv)) * max(1, len(fis_parent))          # itemsets this node stands for
        if N.support >= state["min_sup"] and total > 1:
            state["min_sup"] = qheap.insert_many(N.support, total - 1)
        if state["min_sup"] <= N.support:
            if total > 3_000_000: raise MemoryError(f"{total} itemsets share support {N.support}")
            pset = [(N.item,) + a for r in range(len(N.equiv) + 1) for a in combinations(N.equiv, r)]
            fis = pset if not fis_parent else [a + b for a in pset for b in fis_parent]
            for items in fis: F[tuple(sorted(L1[p] for p in items))] = N.support
            for ci in range(len(N.children) - 1, -1, -1):              # most frequent branch first
                construct(N.children[ci], fis, N.children[ci + 1:])

    import sys; sys.setrecursionlimit(10000)
    roots = []
    for p in range(nf):
        r = FNode(); r.item, r.support, r.neg = p, topk[L1[p]], None; roots.append(r)
    for ri in range(nf - 1, -1, -1): construct(roots[ri], [], roots[ri + 1:])
    result, final = top_k_items(F, k)                                  # the last getTopKFI2 call
    if stats is not None: stats.update(evaluated=state["evaluated"], tree_nodes=nn)
    return result, final


def eclat(db, min_sup):
    """Independent reference: every itemset with support >= min_sup by depth-first bitset intersection.
    It shares no code with the miners above and needs the threshold in advance, which is what top-k avoids."""
    lists = vertical(db); n = len(db)
    base = sorted(((i, to_bitset(l, n)) for i, l in lists.items() if len(l) >= min_sup))
    out = {}
    def rec(prefix, tails):
        for a, (item, bits) in enumerate(tails):
            out[prefix + (item,)] = bits.bit_count()
            ext = [(j, nb) for j, b in tails[a + 1:] if (nb := bits & b).bit_count() >= min_sup]
            if ext: rec(prefix + (item,), ext)
    import sys; sys.setrecursionlimit(10000)
    rec((), base)
    return out


def is_valid_topk(db, k, got, final):
    ref = eclat(db, max(1, final))
    return got == ref and len(got) >= k and sum(s > final for s in got.values()) < k
