"""Choose a buffer at mandatory refreshes using measured local costs."""
from collections import deque
from pipeline.adaptive import BufferCosts


class CalibratedCapacity(BufferCosts):
    def __init__(self, calibration):
        super().__init__(calibration)
        self.recent = {size: deque(maxlen=8) for size in calibration}

    def choose(self, previous):
        choice = super().choose(previous)
        scores = choice["costs"]
        best = choice["new_capacity"]
        if previous in scores and scores[previous]["seconds_per_batch"] <= 1.05 * scores[best]["seconds_per_batch"]:
            choice.update(new_capacity=previous, reason="current size is within 5% of the cheapest estimate")
        return choice
