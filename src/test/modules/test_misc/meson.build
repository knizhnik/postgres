# Copyright (c) 2022-2026, PostgreSQL Global Development Group

tests += {
  'name': 'test_misc',
  'sd': meson.current_source_dir(),
  'bd': meson.current_build_dir(),
  'tap': {
    'env': {
       'enable_injection_points': get_option('injection_points') ? 'yes' : 'no',
    },
    'tests': [
      't/001_constraint_validation.pl',
      't/002_tablespace.pl',
      't/003_check_guc.pl',
      't/004_io_direct.pl',
      't/005_timeouts.pl',
      't/006_signal_autovacuum.pl',
      't/007_catcache_inval.pl',
      't/008_replslot_single_user.pl',
      't/009_log_temp_files.pl',
      't/010_index_concurrently_upsert.pl',
      't/011_lock_stats.pl',
      't/012_ddlutils.pl',
      't/013_temp_obj_multisession.pl',
      't/014_log_statement_max_length.pl',
      't/015_temp_schema_exit_deferrable.pl',
      't/016_heap_scan_stream.pl',
      't/017_toast_oid_reuse.pl',
      't/018_shared_cache.pl',
      't/019_shared_cache_races.pl',
      't/020_shared_cache_correctness.pl',
      't/021_shared_cache_standby.pl',
      't/022_shared_cache_commit_gap.pl',
      't/023_shared_cache_crash_recovery.pl',
      't/024_plan_cache_limit.pl',
      't/025_shared_plan_cache.pl',
      't/026_function_cache_limit.pl',
    ],
    # The injection points are cluster-wide, so disable installcheck
    'runningcheck': false,
  },
}
