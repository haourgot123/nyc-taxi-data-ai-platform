from datetime import datetime

from simulator.replayer import sim_time


def test_sim_time_scales_elapsed_wall_time_by_speed():
    start = datetime(2024, 1, 1, 0, 0)
    # 10 real seconds at x60 -> 10 simulated minutes
    assert sim_time(start, wall_start=100.0, wall_now=110.0, speed=60) == datetime(
        2024, 1, 1, 0, 10
    )


def test_sim_time_at_start_is_sim_start():
    start = datetime(2024, 1, 1, 8, 30)
    assert sim_time(start, 5.0, 5.0, 3600) == start
