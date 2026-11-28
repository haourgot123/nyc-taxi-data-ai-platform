from datetime import datetime

from lakehouse_jobs.maintenance import job

NOW = datetime(2026, 11, 28, 3, 0, 0)


def test_compaction_targets_small_file_tables():
    sql = job.rewrite_data_files_sql("bronze.trips")
    assert sql.startswith("CALL lakehouse.system.rewrite_data_files(table => 'bronze.trips'")
    assert "'target-file-size-bytes', '134217728'" in sql
    assert "'min-input-files', '5'" in sql


def test_expiry_keeps_three_days_and_recent_snapshots():
    sql = job.expire_snapshots_sql("silver.trips", NOW)
    assert "older_than => TIMESTAMP '2026-11-25 03:00:00'" in sql
    assert "retain_last => 20" in sql


def test_orphan_cleanup_uses_prefix_listing_and_safe_age():
    sql = job.remove_orphan_files_sql("gold.mart_kpi_daily", NOW)
    assert "older_than => TIMESTAMP '2026-11-25 03:00:00'" in sql
    assert "prefix_listing => true" in sql


def test_plan_compacts_before_expiring_and_covers_every_table():
    statements = job.maintenance_statements(NOW)
    first_expire = next(i for i, s in enumerate(statements) if "expire_snapshots" in s)
    last_rewrite = max(i for i, s in enumerate(statements) if "rewrite_data_files" in s)
    assert last_rewrite < first_expire
    expired = {s.split("table => '")[1].split("'")[0] for s in statements if "expire" in s}
    assert {"bronze.trips", "silver.trips", "gold.mart_kpi_daily", "gold.dim_zone"} <= expired
