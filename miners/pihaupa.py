"""Retail notebook implementation of PIHAUPA."""

from collections import Counter, defaultdict
from itertools import combinations


from fractions import Fraction


from dataclasses import dataclass, field


@dataclass
class Node:
    item: str
    entries: dict   # tid -> (pattern utility in that receipt, maximum remaining utility)
    mrn: int


@dataclass
class Branch:
    children: dict = field(default_factory=dict)
    utility: object = None  # None marks a structural prefix; zero is a numeric utility.


def construct(db):
    bounds, postings = Counter(), defaultdict(dict)
    total = 0
    for tid, basket in enumerate(db):
        total += sum(basket.values())
        mu = max(basket.values())
        for item, utility in basket.items():
            bounds[item] += mu
            postings[item][tid] = utility
    # Algorithm 1, line 3. Going backwards lets me reuse what I know about the items to the right.
    suffix_max, suffix_size = Counter(), Counter()
    nodes = []
    for item in reversed(sorted(bounds, key=lambda x:(bounds[x],x))):
        entries, mrn = {}, 0
        for tid, utility in postings[item].items():
            entries[tid] = (utility, suffix_max[tid])
            mrn = max(mrn, suffix_size[tid])
            suffix_max[tid] = max(suffix_max[tid],utility)
            suffix_size[tid] += 1
        nodes.append(Node(item,entries,mrn))
    return nodes[::-1], total


def expand(nodes, lower, stats):
    root = Branch()
    def visit(level, prefix, parent_entries):
        for index, node in enumerate(level):
            pattern = prefix + (node.item,)
            size = len(pattern)
            raw = sum(u for u,_ in node.entries.values())
            stats["evaluated"] += 1
            if raw >= lower * size:  # Algorithm 2, lines 2–4
                branch = root
                for item in pattern:
                    branch = branch.children.setdefault(item, Branch())
                branch.utility = raw
            # Eq. (1). I group terms by denominator so rounding cannot move a pattern across the cutoff.
            high = mid = 0
            for utility, rem in node.entries.values():
                if rem * size > utility:
                    high += utility + node.mrn * rem
                elif rem:
                    mid += utility + rem
            mau = Fraction(high,size+node.mrn) + Fraction(mid,size+1)
            if mau < lower:
                continue
            children = []
            for other in level[index+1:]:
                entries = {}
                for tid in node.entries.keys() & other.entries.keys():
                    u, rem = node.entries[tid]
                    v, other_rem = other.entries[tid]
                    shared = parent_entries[tid][0] if prefix else 0
                    entries[tid] = (u + v - shared, min(rem,other_rem))
                if entries:
                    children.append(Node(other.item,entries,min(node.mrn,other.mrn)))
            if children:
                visit(children,pattern,node.entries)
    visit(nodes,(),{})
    return root


def update(tree, basket, prefix_utility=0):
    # Algorithm 1, lines 17–26. Follow a stored path only if this receipt contains it.
    for item, child in tree.children.items():
        if item in basket:
            raw = prefix_utility + basket[item]
            if child.utility is not None:
                child.utility += raw
            update(child,basket,raw)


def extract(tree, threshold, prefix=()):
    for item,child in tree.children.items():
        path = prefix + (item,)
        if child.utility is not None and child.utility >= threshold * len(path):
            yield tuple(sorted(path)), Fraction(child.utility,len(path))
        yield from extract(child,threshold,path)


def pihaupa(batches, low, upper):
    assert 0 < low < upper < 1
    history, trace, snapshots = [], [], []
    stats = Counter()
    rtu = itu = imu = 0
    for index,batch in enumerate(batches):
        history.extend(batch)
        if index:
            itu += sum(sum(t.values()) for t in batch)
            imu += sum(max(t.values()) for t in batch)
            stats["receipt_visits"] += len(batch)
        rebuild = index == 0 or imu - upper*itu >= (upper-low)*rtu
        trace.append(dict(batch=index, receipts=len(history), rTU=rtu, iTU=itu,
                          inserted_MU=imu, action="build" if not index else "rescan" if rebuild else "update"))
        if rebuild:
            nodes,rtu = construct(history)
            tree = expand(nodes,low*rtu,stats)
            stats["full_passes"] += 1
            stats["receipt_visits"] += len(history)
            itu = imu = 0
        else:
            for basket in batch:
                update(tree,basket)
            stats["receipt_visits"] += len(batch)
        snapshots.append(dict(extract(tree,upper*(rtu+itu))))
    return snapshots,trace,stats


def exhaustive(db,upper):
    totals = Counter()
    for t in db:
        for n in range(1,len(t)+1):
            for p in combinations(sorted(t),n):
                totals[p] += sum(t[i] for i in p)
    threshold = upper * sum(sum(t.values()) for t in db)
    return {p:Fraction(u,len(p)) for p,u in totals.items() if u>=threshold*len(p)}


def independent_utility(db,ratio):
    # I use receipt-ID intersections here so the check is independent of the trie.
    # An extension cannot average more than the largest utility in each matching receipt.
    minimum = ratio * sum(sum(t.values()) for t in db)
    tids = defaultdict(set)
    maxima = []
    for n,t in enumerate(db):
        maxima.append(max(t.values()))
        for item in t:
            tids[item].add(n)
    def promising(ids):
        return sum(maxima[n] for n in ids) >= minimum
    pool = sorted((item,ids) for item,ids in tids.items() if promising(ids))
    result = {}
    def visit(prefix, suffix):
        for k,(item,ids) in enumerate(suffix):
            p = prefix+(item,)
            value = sum(sum(db[n][x] for x in p) for n in ids)
            if value >= minimum*len(p):
                result[p] = Fraction(value,len(p))
            children = []
            for x,matching in suffix[k+1:]:
                overlap = ids & matching
                if promising(overlap):
                    children.append((x,overlap))
            visit(p,children)
    visit((),pool)
    return result
