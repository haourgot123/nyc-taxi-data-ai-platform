from lakehouse_jobs.common.watermark import resolve_start


def test_no_watermark_reads_whole_table():
    assert resolve_start(None, {1, 2, 3}) is None


def test_watermark_in_history_is_used():
    assert resolve_start(2, {1, 2, 3}) == 2


def test_expired_watermark_falls_back_to_whole_table():
    # Maintenance expired snapshot 2: reading "after 2" would fail or miss rows
    assert resolve_start(2, {5, 6, 7}) is None
