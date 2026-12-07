"""Fixed-buffer singleton-certified HTK and its matched scratch baseline."""
from pipeline.htk_search import htk_miner
from pipeline.local_htk_state import LocalWindow

REPRESENTATION = "BSN"


def scratch_htk(baskets, k):
    return htk_miner(baskets, k, mode=REPRESENTATION, positive_only=True)[0]


class FixedHTK(LocalWindow):
    def __init__(self, k, capacity=None):
        super().__init__("singletons", mode=REPRESENTATION)
        self.k = k
        self.buffer_size = (5*k+3)//4 if capacity is None else capacity
        if not 1 <= k <= self.buffer_size:
            raise ValueError("Expected 1 <= k <= capacity")

    def apply(self, batch_id, incoming, expired):
        return self.update(batch_id, incoming, expired, self.k, self.buffer_size)
