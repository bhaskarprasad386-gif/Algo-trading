"""Bounded source-ordered tape with exact incremental adjacent observations.

Single-worker ownership only; no shared locks, network or feed mutations.
No time-based deletion. At capacity the oldest source observation leaves
the count window, exactly as the full-sort reference did.
"""
from bisect import bisect_left


class IncrementalTape:
    def __init__(self, rows, *, key, classifier=None, capacity=180):
        self.key = key
        self.classifier = classifier
        self.capacity = capacity
        # Retain private scalar snapshots, not caller-owned mutable dicts.
        unique = {key(row): dict(row) for row in rows}
        self.keys = sorted(unique)[-capacity:]
        self.mapping = {k: unique[k] for k in self.keys}
        self.rows = [self.mapping[k] for k in self.keys]
        self.intervals = ([classifier(a, b) for a, b in zip(self.rows, self.rows[1:])]
                          if classifier else [])
        self.classifications = len(self.intervals)

    def _interval(self, i):
        self.classifications += 1
        return self.classifier(self.rows[i], self.rows[i+1])

    def insert(self, row):
        """Return (new source frontier, retained in bounded feature window)."""
        key = self.key(row)
        forward = not self.keys or key > self.keys[-1]
        i = bisect_left(self.keys, key)
        exists = i < len(self.keys) and self.keys[i] == key
        if not exists and i == 0 and len(self.keys) == self.capacity:
            return forward, False
        if exists:
            if self.rows[i] == row:
                return forward, True
            copy = dict(row)
            self.rows[i] = self.mapping[key] = copy
            if self.classifier:
                if i > 0:
                    self.intervals[i-1] = self._interval(i-1)
                if i+1 < len(self.rows):
                    self.intervals[i] = self._interval(i)
        else:
            copy = dict(row)
            self.keys.insert(i, key)
            self.rows.insert(i, copy)
            self.mapping[key] = copy
            if self.classifier:
                if i > 0 and i+1 < len(self.rows):
                    # Replace the old prev->next edge with prev->new->next.
                    self.intervals[i-1] = self._interval(i-1)
                    self.intervals.insert(i, self._interval(i))
                elif i > 0:
                    self.intervals.append(self._interval(i-1))
                elif len(self.rows) > 1:
                    self.intervals.insert(0, self._interval(0))
            if len(self.rows) > self.capacity:
                self.mapping.pop(self.keys.pop(0))
                self.rows.pop(0)
                if self.classifier:
                    self.intervals.pop(0)
        return forward, True

    def classified(self):
        # Preserve exact ordered accumulation, including floating point
        # behaviour, rather than subtracting rolling totals with drift.
        total = classified = 0
        for tick in self.intervals:
            total += tick["volume_delta"]
            classified += tick["buy_volume"] + tick["sell_volume"]
        return self.intervals, classified / total if total > 0 else 0.0


class FullRebuildTape:
    """Simple independent ordering/edge-rebuild oracle for offline replay."""
    def __init__(self, rows, *, key, classifier=None, capacity=180):
        self.key, self.classifier, self.capacity = key, classifier, capacity
        self.mapping = {key(row): dict(row) for row in rows}
        self._bound()
        self.classifications = 0

    def _bound(self):
        self.mapping = {k: self.mapping[k] for k in sorted(self.mapping)[-self.capacity:]}
        self.rows = list(self.mapping.values())

    def insert(self, row):
        k = self.key(row)
        forward = not self.mapping or k > max(self.mapping)
        self.mapping[k] = dict(row)
        self._bound()
        return forward, k in self.mapping

    def classified(self):
        intervals = [self.classifier(a, b) for a, b in zip(self.rows, self.rows[1:])]
        self.classifications += len(intervals)
        total = classified = 0
        for tick in intervals:
            total += tick["volume_delta"]
            classified += tick["buy_volume"] + tick["sell_volume"]
        return intervals, classified / total if total > 0 else 0.0
