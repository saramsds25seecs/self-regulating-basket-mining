"""Retail notebook implementation of aETL-Miner."""

from collections import Counter, defaultdict
from itertools import combinations


from dataclasses import dataclass


@dataclass
class Edge:
    pair: int
    single: int = 0
    first: int = 0
    last: int = 0
    other: int = 0


def construct(db, minsup):
    singles, pairs = Counter(), Counter()
    for t in db:  # Algorithm 1, line 2. First I need the pair counts before deciding which links to keep.
        singles.update(t)
        pairs.update(combinations(sorted(t),2))
    order = sorted((i for i in singles if singles[i]>=minsup),key=lambda i:(-singles[i],i))
    rank = {item:k for k,item in enumerate(order)}
    children = {i:{} for i in order}
    frequent = {(i,):(singles[i],singles[i]) for i in order}
    for pair, count in pairs.items():
        if count >= minsup:
            earlier,anchor = sorted(pair,key=rank.get)
            children[anchor][earlier] = Edge(count)
            frequent[pair] = (count,count)
    for anchor,edges in children.items():
        children[anchor] = dict(sorted(edges.items(),key=lambda kv:(-kv[1].pair,rank[kv[0]])))
    pos = {i:singles[i] for i in order}
    for t in db:  # Lines 3–16. The child list already contains only the partners that matter here.
        for i in t:
            if i not in children:
                continue
            edges = children[i]
            missing = [x for x in edges if x not in t]
            if not missing:
                continue
            if len(missing) == len(edges):
                pos[i] -= 1
            elif len(missing) == 1:
                edges[missing[0]].single += 1
            else:
                edges[missing[0]].first += 1
                edges[missing[-1]].last += 1
    for i,edges in children.items():
        for e in edges.values():  # Definitions 4.6–4.7. Anything left over gets counted as an “other” absence.
            e.other = pos[i] - e.pair - e.single - e.first - e.last
    return rank,children,pos,frequent


def estimate(candidate,rank,children,pos):
    anchor = max(candidate,key=rank.get)
    w = list(children[anchor].items())
    p = set(candidate) - {anchor}
    if len(p) == len(w):  # Lemma 4.2: every missing child excludes this candidate.
        value = pos[anchor] - sum(e.first+e.single for _,e in w)
        return value,value,0
    ves = fpo = lpo = fin = lin = oin = 0
    i = len(w)
    for k,(x,e) in enumerate(w):  # Lines 4–14: find the first active endpoint.
        fpo += e.first - e.last
        if x in p:
            ves += e.last + e.single
            if e.first or e.other:
                i = k
                fin = lin = e.first + e.other
                break
    j = i
    for k in range(len(w)-1,i,-1):  # Lines 15–24: use moving right index j.
        x,e = w[k]
        lpo += e.last - e.first
        if x in p:
            ves += e.first + e.single
            if e.last or e.other:
                j = k
                lin = e.last + e.other
                break
    for x,e in w[i+1:j]:  # Lines 25–31: count only the strict interior.
        fpo += e.first
        lpo += e.last
        if x in p:
            fin += e.first
            lin += e.last
            ves += e.single
            oin += e.other
    # §4.3, Eqs. (1)–(4). I leave the width as computed so I can see if the bound fails.
    ves += max(fin,lin)
    rpo = min(fpo,lpo) - max(fin,lin)
    rin = oin - min(fin,lin)
    width = min(rpo,rin)
    high = pos[anchor] - ves
    return high-width,high,width


def candidates(level):
    groups = defaultdict(list)
    for pattern in sorted(level):
        groups[pattern[:-1]].append(pattern[-1])
    for prefix,tails in groups.items():
        for a,b in combinations(tails,2):
            c = prefix + (a,b)
            if all(c[:i]+c[i+1:] in level for i in range(len(c))):
                yield c


def aetlm(db,minsup):
    rank,children,pos,found = construct(db,minsup)
    level = {p for p in found if len(p)==2}
    stats = Counter(full_passes=2, receipt_visits=2*len(db))
    bounds = {}
    while level:
        next_level, pending = {}, {}
        for c in candidates(level):
            low,high,width = estimate(c,rank,children,pos)
            bounds[c] = (low,high)
            if high < minsup:
                stats["rejected"] += 1
            elif low >= minsup:
                next_level[c] = (low,high)
                stats["accepted"] += 1
            else:
                pending[c] = 0
        if pending:
            stats["full_passes"] += 1
            stats["receipt_visits"] += len(db)
            stats["ambiguous"] += len(pending)
            for t in db:  # Algorithm 3, line 5: one shared pass at this level.
                for c in pending:
                    if t.issuperset(c):
                        pending[c] += 1
            next_level.update({c:(n,n) for c,n in pending.items() if n>=minsup})
        found.update(next_level)
        level = set(next_level)
    return found,bounds,stats


def support_index(db):
    index = defaultdict(set)
    for tid,t in enumerate(db):
        for x in t:
            index[x].add(tid)
    return index


def exact(index,p):
    return len(set.intersection(*(index[x] for x in p)))


def audit(db, threshold, found, bounds):
    index = support_index(db)
    # I walk intersections of receipt IDs so the check never depends on the tree’s bounds.
    truth = {}
    def walk(prefix, items):
        for k,(item,tids) in enumerate(items):
            if len(tids) >= threshold:
                p = prefix+(item,)
                truth[p] = len(tids)
                walk(p,[(j,tids & ids) for j,ids in items[k+1:] if len(tids & ids)>=threshold])
    walk((),sorted((i,t) for i,t in index.items() if len(t)>=threshold))
    bad = [(p,l,exact(index,p),u) for p,(l,u) in bounds.items() if not l<=exact(index,p)<=u]
    return dict(false_positive=len(found.keys()-truth.keys()),false_negative=len(truth.keys()-found.keys()),
                invalid_bounds=len(bad)), bad
