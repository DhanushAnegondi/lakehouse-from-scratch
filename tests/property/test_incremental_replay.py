import pytest
from hypothesis import settings
from hypothesis.stateful import invariant

from lakelog.log import catch_up
from lakelog.replay import replay
from lakelog.store import MemoryStore
from tests.builders import put_commit
from tests.property.test_replay_model import ReplayModel

pytestmark = pytest.mark.timeout(600)


class IncrementalReplay(ReplayModel):
    @invariant()
    def replay_on_a_base_equals_a_full_replay_at_every_split(self) -> None:
        full = replay(self.log)
        for k in range(len(self.log)):
            base = replay(self.log[: k + 1])
            pinned = (dict(base.files), dict(base.tombstones), dict(base.txns))
            assert replay(self.log[k + 1 :], base=base) == full
            assert (dict(base.files), dict(base.tombstones), dict(base.txns)) == pinned

    @invariant()
    def catch_up_from_any_base_reads_exactly_the_missing_commits(self) -> None:
        store = MemoryStore()
        for version, c in self.log:
            put_commit(store, "t", version, c)
        full = replay(self.log)
        for k in range(len(self.log)):
            snap, winners = catch_up(store, "t", replay(self.log[: k + 1]))
            assert snap == full
            assert winners == self.log[k + 1 :]


IncrementalReplay.TestCase.settings = settings(max_examples=200, stateful_step_count=15, deadline=None)
TestIncrementalReplay = IncrementalReplay.TestCase
