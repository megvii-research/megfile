from megfile.lib.base_prefetch_reader import _PrefetchPolicy


def test_unfinished_read_does_not_count_as_a_sparse_probe() -> None:
    """Base the direct-read threshold on successful probes only."""
    policy = _PrefetchPolicy(block_size=8, block_capacity=8, block_forward=None)
    policy.plan_read(0)
    policy.record_read(1)
    policy.seek(0, 3)
    policy.plan_read(24)
    policy.record_read(25)

    # Abandon the third probe before it returns any data.
    policy.seek(3, 6)
    policy.plan_read(48)
    policy.seek(6, 9)
    policy.plan_read(72)
    assert not policy.direct(72, 1)
    policy.record_read(73)

    policy.seek(9, 12)
    policy.plan_read(96)
    assert policy.direct(96, 1)
    policy.record_read(97, direct=True)
    assert policy.forward == 0


def test_unaligned_scan_recovers_after_four_full_blocks() -> None:
    """Count sequential bytes from the start of the run across separate reads."""
    policy = _PrefetchPolicy(block_size=8, block_capacity=8, block_forward=None)
    for offset in (0, 64, 128):
        policy.plan_read(offset)
        policy.next_block(offset // 8 + 1)
        policy.record_read(offset + 16)
        policy.seek(offset // 8 + 1, (offset + 64) // 8)

    # A 16-byte scan starting one byte into block 24 needs blocks 24–26.
    policy.plan_read(193)
    assert policy.planned_forward == 2
    policy.next_block(25)
    policy.next_block(26)
    policy.record_read(209)
    assert policy.forward == 0

    policy.plan_read(209)
    policy.next_block(27)
    policy.next_block(28)
    assert policy.planned_forward == 0
    policy.next_block(29)
    policy.record_read(233)
    assert policy.forward == 1
