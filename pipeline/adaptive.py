"""Choose a buffer size at refresh using completed batches.

Each size starts with measurements from the calibration replay. The score is
mean tracking time plus mining and rebuild time amortized over those batches.
Keep up to twelve subsequent observations per size. A batch that changes size
has costs from both sizes and is left out of the estimate. Short calibration
runs and changes in the workload can make the cheapest size hard to predict.
"""

from collections import deque
from statistics import mean


class BufferCosts:
    def __init__(self, calibration):
        if not calibration or not all(calibration.values()):
            raise ValueError("Each buffer size needs calibration measurements")
        self.calibration = calibration
        self.recent = {size: deque(maxlen=12) for size in calibration}

    def choose(self, previous):
        scores = {}
        for size, calibration in self.calibration.items():
            batches = [*calibration, *self.recent[size]]
            tracking = mean(row["tracking_seconds"] for row in batches)
            mining = mean(row["mining_seconds"] for row in batches)
            rebuild = mean(row["rebuild_seconds"] for row in batches)
            scores[size] = dict(batches=len(batches), tracking_seconds=tracking,
                                mining_seconds=mining, rebuild_seconds=rebuild,
                                seconds_per_batch=tracking + mining + rebuild)
        selected = min(scores, key=lambda size: (scores[size]["seconds_per_batch"], size != previous, size))
        reason = ("current size has the lowest observed cost" if previous == selected
                  else "selected the lowest observed cost per batch")
        return dict(previous_capacity=previous, new_capacity=selected, reason=reason, costs=scores)

    def observe(self, previous, outcome):
        size = outcome.state.capacity
        if previous == size and outcome.decision != "retry":
            self.recent[size].append(dict(tracking_seconds=outcome.tracking_seconds,
                                          mining_seconds=outcome.mining_seconds,
                                          rebuild_seconds=outcome.rebuild_seconds))
