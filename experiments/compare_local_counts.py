"""Compare three exact delta counters on reproducible 16-receipt batches."""
import json
from pathlib import Path
from random import Random
from statistics import median
from timeit import repeat
from pipeline.local_htk_state import item_masks, matches


def bitsets(rows, patterns):
    masks = item_masks(rows)
    return [matches(p, masks) for p in patterns]


def vertical_sets(rows, patterns):
    index = {}
    for tid, row in enumerate(rows):
        for item in row:
            index.setdefault(item, set()).add(tid)
    empty = set()
    return [len(set.intersection(*(index.get(i, empty) for i in p))) for p in patterns]


def horizontal(rows, patterns):
    baskets = list(map(set, rows))
    return [sum(pattern.issubset(b) for b in baskets) for pattern in map(set, patterns)]


if __name__ == "__main__":
    rng = Random(272)
    results = []
    for width in (3, 20):
        rows = [rng.sample(range(64), width) for _ in range(16)]
        for size in (20, 200, 2000):
            patterns = [tuple(rng.sample(range(64), rng.randrange(1, 5))) for _ in range(size)]
            expected = horizontal(rows, patterns)
            for fn in (horizontal, vertical_sets, bitsets):
                assert fn(rows, patterns) == expected
                seconds = repeat(lambda: fn(rows, patterns), repeat=5, number=10)
                results.append(dict(width=width, patterns=size, method=fn.__name__,
                                    median_seconds=median(seconds)/10))
    Path("evaluation/local_count_options.json").write_text(json.dumps(results, indent=2)+"\n", newline="\n")
