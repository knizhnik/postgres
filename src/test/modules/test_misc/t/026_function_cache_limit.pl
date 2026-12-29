# Copyright (c) 2026, PostgreSQL Global Development Group

# Test per-backend function_cache_max_size soft limit (CLOCK eviction of
# compiled PL/pgSQL and SQL functions, fn_extra link tracking, memory bounds,
# and interaction with plan_cache_max_size and PL/Python opt-out).

use strict;
use warnings FATAL => 'all';
use PostgreSQL::Test::Cluster;
use PostgreSQL::Test::Utils;
use Test::More;

my $node = PostgreSQL::Test::Cluster->new('funccache');
$node->init;
$node->append_conf('postgresql.conf', "autovacuum = off\n");
$node->start;

# ---------------------------------------------------------------------------
# 1. Default setting, ACL, and pg_cache_stats() funccache_* columns
# ---------------------------------------------------------------------------
is($node->safe_psql('postgres', 'SHOW function_cache_max_size'),
	'0', 'function_cache_max_size defaults to 0');

$node->safe_psql('postgres', 'CREATE ROLE regress_funccache_nonsuper');
my ($rc, $stdout, $stderr) = $node->psql(
	'postgres',
	"SET SESSION AUTHORIZATION regress_funccache_nonsuper; SET function_cache_max_size = '64kB';"
);
isnt($rc, 0, 'non-superuser cannot set function_cache_max_size');
like($stderr, qr/permission denied to set parameter "function_cache_max_size"/,
	'PGC_SUSET error message for function_cache_max_size');
$node->safe_psql('postgres', 'DROP ROLE regress_funccache_nonsuper');

is( $node->safe_psql(
		'postgres',
		'SELECT funccache_bytes >= 0 AND funccache_entries >= 0 AND '
		  . 'funccache_compiles >= 0 AND funccache_evictions >= 0 FROM pg_cache_stats()'
	),
	't',
	'pg_cache_stats() returns non-negative funccache counters');

# ---------------------------------------------------------------------------
# 2. PL/pgSQL function eviction & CLOCK hot-set retention
# ---------------------------------------------------------------------------
$node->safe_psql(
	'postgres', q{
CREATE TABLE fc_data (id int PRIMARY KEY, v text);
INSERT INTO fc_data SELECT g, 'val_' || g FROM generate_series(1, 50) g;

DO $$
DECLARE
  i int;
  body text;
BEGIN
  FOR i IN 0..39 LOOP
    -- Build a multi-statement function with enough AST + SPI plans (~15-30 kB)
    body := 'DECLARE r int := 0; t text; BEGIN ';
    FOR j IN 1..10 LOOP
      body := body || format(
        'SELECT length(v) + %s INTO STRICT r FROM fc_data WHERE id = (($1 + %s) %% 50) + 1; ',
        i + j, j);
    END LOOP;
    body := body || format('RETURN r + %s; END;', i);
    EXECUTE format(
      'CREATE FUNCTION fc_pl_%s(int) RETURNS int LANGUAGE plpgsql AS %L',
      i, body);
  END LOOP;
END $$;
});

my $s = $node->background_psql('postgres');
$s->query_safe("SET function_cache_max_size = '384kB'");

# Warm hot functions fc_pl_0 and fc_pl_1 across several transactions so their
# CLOCK access counter reaches max.
for my $round (1 .. 4)
{
	is($s->query_safe('SELECT fc_pl_0(1)'), '16', "warm fc_pl_0 round $round");
	is($s->query_safe('SELECT fc_pl_1(1)'), '18', "warm fc_pl_1 round $round");
}

# Stream cold functions fc_pl_2 .. fc_pl_39 across transactions.
for my $i (2 .. 39)
{
	my $expected = 16 + 2 * $i;
	is($s->query_safe("SELECT fc_pl_$i(1)"), "$expected",
		"stream fc_pl_$i")
	  if $i < 5 || $i == 39;
	$s->query_safe("SELECT fc_pl_$i(1)") if $i >= 5 && $i < 39;

	# Periodically touch fc_pl_0 and fc_pl_1 so CLOCK keeps them hot.
	if ($i % 3 == 0)
	{
		$s->query_safe('SELECT fc_pl_0(1)');
		$s->query_safe('SELECT fc_pl_1(1)');
	}
}

my ($fbytes, $fentries, $fcompiles, $fevict) = split(/\|/,
	$s->query_safe(
		'SELECT funccache_bytes, funccache_entries, funccache_compiles, funccache_evictions FROM pg_cache_stats()'
	));
cmp_ok($fevict, '>', 0,
	"PL/pgSQL workload evicted cold functions (evictions=$fevict)");
cmp_ok($fbytes, '<=', 448 * 1024,
	"funccache_bytes bounded under 384kB limit (got $fbytes bytes, entries=$fentries)");

my $pl_ctx_bytes = $s->query_safe(
	"SELECT coalesce(sum(total_bytes), 0) FROM pg_backend_memory_contexts WHERE name = 'PL/pgSQL function'"
);
cmp_ok($pl_ctx_bytes, '<=', 448 * 1024,
	"PL/pgSQL function contexts bounded (got $pl_ctx_bytes bytes)");

# Hot functions fc_pl_0 and fc_pl_1 should still be cached (no recompile)
my $compiles_before_hot = $s->query_safe('SELECT funccache_compiles FROM pg_cache_stats()');
is($s->query_safe('SELECT fc_pl_0(1)'), '16', 'hot fc_pl_0 returns exact result');
is($s->query_safe('SELECT fc_pl_1(1)'), '18', 'hot fc_pl_1 returns exact result');
my $compiles_after_hot = $s->query_safe('SELECT funccache_compiles FROM pg_cache_stats()');
is($compiles_after_hot, $compiles_before_hot,
	'CLOCK preserved hot functions fc_pl_0 and fc_pl_1 without recompile');

# Cold evicted function fc_pl_2 recompiles cleanly and returns exact result
is($s->query_safe('SELECT fc_pl_2(1)'), '20',
	'evicted cold function fc_pl_2 recompiles and returns exact result');
my $compiles_after_cold = $s->query_safe('SELECT funccache_compiles FROM pg_cache_stats()');
cmp_ok($compiles_after_cold, '>', $compiles_after_hot,
	'calling evicted fc_pl_2 incremented funccache_compiles');

$s->quit;

# ---------------------------------------------------------------------------
# 3. Partitioned table trigger explosion (1 trigger function x 100 partitions)
# ---------------------------------------------------------------------------
$node->safe_psql(
	'postgres', q{
CREATE TABLE trig_audit (part_id int, val text);
CREATE TABLE trig_part (id int, val text) PARTITION BY RANGE (id);
SELECT format(
  'CREATE TABLE trig_part_%s PARTITION OF trig_part FOR VALUES FROM (%s) TO (%s)',
  g, g * 10, (g + 1) * 10)
FROM generate_series(0, 99) g \gexec

CREATE FUNCTION trig_part_fn() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
  INSERT INTO trig_audit VALUES (NEW.id, NEW.val);
  RETURN NEW;
END;
$$;
CREATE TRIGGER trig_part_ai AFTER INSERT ON trig_part
  FOR EACH ROW EXECUTE FUNCTION trig_part_fn();
});

$s = $node->background_psql('postgres');
$s->query_safe("SET function_cache_max_size = '128kB'");
for my $p (0 .. 99)
{
	my $id = $p * 10 + 1;
	$s->query_safe("INSERT INTO trig_part VALUES ($id, 'p$p')");
}
my ($t_bytes, $t_entries, $t_evict) = split(/\|/,
	$s->query_safe(
		'SELECT funccache_bytes, funccache_entries, funccache_evictions FROM pg_cache_stats()'
	));
cmp_ok($t_evict, '>', 0,
	"partitioned trigger workload evicted per-partition trigger entries (evictions=$t_evict)");
cmp_ok($t_bytes, '<=', 160 * 1024,
	"partitioned trigger funccache_bytes bounded (got $t_bytes bytes, entries=$t_entries)");
is($s->query_safe('SELECT count(*) FROM trig_audit'),
	'100', 'all 100 partitioned trigger inserts audited accurately');
$s->quit;

# ---------------------------------------------------------------------------
# 4. Temp-table trigger churn: zero TopMemoryContext leak via link_count pfree
# ---------------------------------------------------------------------------
$node->safe_psql(
	'postgres', q{
CREATE FUNCTION temp_trig_fn() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
  NEW.v := NEW.v || '_ok';
  RETURN NEW;
END;
$$;
});

$s = $node->background_psql('postgres');
$s->query_safe("SET function_cache_max_size = '128kB'");

my $run_temp_trig = sub {
	my ($i) = @_;
	$s->query_safe(qq{
		CREATE TEMP TABLE tmp_t_$i (id int, v text);
		CREATE TRIGGER tr_$i BEFORE INSERT ON tmp_t_$i
			FOR EACH ROW EXECUTE FUNCTION temp_trig_fn();
		INSERT INTO tmp_t_$i VALUES ($i, 'x');
		DROP TABLE tmp_t_$i;
	});
};

for my $i (1 .. 20)
{
	$run_temp_trig->($i);
}
my $top_used_20 = $s->query_safe(
	"SELECT used_bytes FROM pg_backend_memory_contexts WHERE name = 'TopMemoryContext'"
);

for my $i (21 .. 80)
{
	$run_temp_trig->($i);
}
my $top_used_80 = $s->query_safe(
	"SELECT used_bytes FROM pg_backend_memory_contexts WHERE name = 'TopMemoryContext'"
);
my ($tmp_fbytes, $tmp_evict) = split(/\|/,
	$s->query_safe(
		'SELECT funccache_bytes, funccache_evictions FROM pg_cache_stats()'
	));
cmp_ok($tmp_evict, '>', 0,
	"temp-table trigger churn evicted orphaned trigger entries (evictions=$tmp_evict)");
cmp_ok($tmp_fbytes, '<=', 160 * 1024,
	"temp-table trigger funccache_bytes bounded (got $tmp_fbytes bytes)");
cmp_ok($top_used_80 - $top_used_20, '<=', 16384,
	"TopMemoryContext did not leak evicted PLpgSQL_function headers across 60 temp-table cycles (delta="
	  . ($top_used_80 - $top_used_20) . " bytes)");
$s->quit;

# ---------------------------------------------------------------------------
# 5. Polymorphic PL/pgSQL function across many composite types
# ---------------------------------------------------------------------------
$node->safe_psql(
	'postgres', q{
CREATE FUNCTION poly_echo(x anyelement) RETURNS anyelement LANGUAGE plpgsql AS $$
DECLARE
  r ALIAS FOR x;
BEGIN
  RETURN r;
END;
$$;
DO $$
BEGIN
  FOR i IN 0..39 LOOP
    EXECUTE format('CREATE TYPE poly_t_%s AS (a int, b text)', i);
  END LOOP;
END $$;
});

$s = $node->background_psql('postgres');
$s->query_safe("SET function_cache_max_size = '64kB'");
for my $i (0 .. 39)
{
	$s->query_safe("SELECT poly_echo(ROW($i, 'p$i')::poly_t_$i)");
}
my ($p_bytes, $p_evict) = split(/\|/,
	$s->query_safe('SELECT funccache_bytes, funccache_evictions FROM pg_cache_stats()'));
cmp_ok($p_evict, '>', 0,
	"polymorphic PL/pgSQL function evicted cold instantiations (evictions=$p_evict)");
cmp_ok($p_bytes, '<=', 96 * 1024,
	"polymorphic funccache_bytes bounded (got $p_bytes bytes)");
is($s->query_safe("SELECT (poly_echo(ROW(7, 'seven')::poly_t_0)).b"),
	'seven', 'evicted polymorphic instantiation recompiles and returns exact result');
$s->quit;

# ---------------------------------------------------------------------------
# 6. SQL-language functions (functions.c)
# ---------------------------------------------------------------------------
$node->safe_psql(
	'postgres', q{
DO $$
BEGIN
  FOR i IN 0..39 LOOP
    EXECUTE format(
      'CREATE FUNCTION fc_sql_%s(int) RETURNS int LANGUAGE sql VOLATILE AS $f$ '
      'SELECT $1 + %s; '
      'SELECT id + %s FROM fc_data WHERE id = (($1 + %s) %% 50) + 1; '
      '$f$',
      i, i, i, i);
  END LOOP;
END $$;
});

$s = $node->background_psql('postgres');
$s->query_safe("SET function_cache_max_size = '64kB'");
for my $i (0 .. 39)
{
	my $res = $s->query_safe("SELECT fc_sql_$i(1)");
	my $expected = ((1 + $i) % 50) + 1 + $i;
	is($res, "$expected", "SQL function fc_sql_$i") if $i < 3 || $i == 39;
}
my ($sql_fbytes, $sql_fevict) = split(/\|/,
	$s->query_safe('SELECT funccache_bytes, funccache_evictions FROM pg_cache_stats()'));
cmp_ok($sql_fevict, '>', 0,
	"SQL functions evicted under 64kB limit (evictions=$sql_fevict)");
cmp_ok($sql_fbytes, '<=', 96 * 1024,
	"SQL funccache_bytes bounded (got $sql_fbytes bytes)");
is($s->query_safe('SELECT fc_sql_0(1)'), '2',
	'evicted SQL function fc_sql_0 recompiles and returns exact result');
$s->quit;

# ---------------------------------------------------------------------------
# 7. In-use protection (use_count > 0 across COMMIT + recursion) and
#    cached_function_notify_unused() re-arming
# ---------------------------------------------------------------------------
$node->safe_psql(
	'postgres', q{
CREATE FUNCTION fc_rec(n int) RETURNS int LANGUAGE plpgsql AS $$
DECLARE
  v int := 0;
BEGIN
  IF n <= 0 THEN
    v := fc_pl_0(1) + fc_pl_1(1) + fc_pl_2(1) + fc_pl_3(1) + fc_pl_4(1);
    RETURN v;
  END IF;
  RETURN n + fc_rec(n - 1);
END;
$$;

-- Oversized non-atomic procedure (> 64kB once its SPI plans are prepared)
-- that executes COMMIT mid-procedure so AtEOXact_FuncCache() runs while
-- use_count == 1, testing both use_count > 0 protection and
-- cached_function_notify_unused() re-arming on procedure exit.
CREATE TABLE fc_proc_log (step int, val int);
DO $$
DECLARE
  body text := 'DECLARE r int := 0; BEGIN ';
  j int;
BEGIN
  FOR j IN 1..15 LOOP
    body := body || format(
      'SELECT length(v) + %s INTO STRICT r FROM fc_data WHERE id = %s; ',
      j, j);
  END LOOP;
  body := body || 'INSERT INTO fc_proc_log VALUES (1, r); COMMIT; ';
  FOR j IN 16..25 LOOP
    body := body || format(
      'SELECT length(v) + %s INTO STRICT r FROM fc_data WHERE id = %s; ',
      j, j);
  END LOOP;
  body := body || 'INSERT INTO fc_proc_log VALUES (2, r); COMMIT; END;';
  EXECUTE format(
    'CREATE PROCEDURE fc_commit_proc() LANGUAGE plpgsql AS %L', body);
END $$;
});

$s = $node->background_psql('postgres');
$s->query_safe("SET function_cache_max_size = '64kB'");
for my $i (10 .. 25)
{
	$s->query_safe("SELECT fc_pl_$i(1)");
}
is($s->query_safe('SELECT fc_rec(10)'),
	55 + 16 + 18 + 20 + 22 + 24,
	'recursive function completes cleanly under tight limit');
$s->quit;

# Fresh session: only fc_commit_proc is compiled (> 64kB).  Its internal
# COMMIT triggers AtEOXact_FuncCache() while use_count == 1 (must not evict
# itself, and clears funccache_eoxact_dirty).  On exit, plpgsql_call_handler
# drops use_count to 0 and calls cached_function_notify_unused(), so the
# outer transaction's COMMIT evicts fc_commit_proc without any further compiles.
$s = $node->background_psql('postgres');
$s->query_safe("SET function_cache_max_size = '64kB'");
$s->query_safe('CALL fc_commit_proc()');
is($s->query_safe('SELECT count(*) FROM fc_proc_log'),
	'2', 'non-atomic procedure survived mid-execution COMMIT while use_count == 1');
my ($proc_bytes, $proc_evict) = split(/\|/,
	$s->query_safe('SELECT funccache_bytes, funccache_evictions FROM pg_cache_stats()'));
cmp_ok($proc_evict, '>=', 1,
	"cached_function_notify_unused() re-armed eviction on procedure exit (evictions=$proc_evict)");
cmp_ok($proc_bytes, '<=', 64 * 1024,
	"oversized procedure evicted at commit after use_count dropped to 0 (got $proc_bytes bytes)");
$s->quit;

# ---------------------------------------------------------------------------
# 8. Long-lived FmgrInfo / fn_extra across eviction (TypeCacheEntry rng_cmp_proc_finfo)
# ---------------------------------------------------------------------------
# Range type subtype_opclass comparators are initialized with
# fmgr_info_cxt(..., &typentry->rng_cmp_proc_finfo, CacheMemoryContext) and
# invoked directly via FunctionCall2Coll(&typcache->rng_cmp_proc_finfo, ...),
# so their FmgrInfo and PLpgSQL_fn_extra links persist in CacheMemoryContext
# across transactions and evictions.
$node->safe_psql(
	'postgres', q{
CREATE FUNCTION fc_pl_cmp(a int4, b int4) RETURNS int4
  LANGUAGE plpgsql IMMUTABLE AS $$
DECLARE
  r int4;
BEGIN
  IF a < b THEN
    r := -1;
  ELSIF a > b THEN
    r := 1;
  ELSE
    r := 0;
  END IF;
  RETURN r;
END;
$$;

CREATE OPERATOR CLASS fc_pl_int_ops FOR TYPE int4 USING btree AS
  OPERATOR 1 <,
  OPERATOR 2 <=,
  OPERATOR 3 =,
  OPERATOR 4 >=,
  OPERATOR 5 >,
  FUNCTION 1 fc_pl_cmp(int4, int4);

CREATE TYPE fc_pl_rng1 AS RANGE (subtype = int4, subtype_opclass = fc_pl_int_ops);
CREATE TYPE fc_pl_rng2 AS RANGE (subtype = int4, subtype_opclass = fc_pl_int_ops);
});

$s = $node->background_psql('postgres');
$s->query_safe("SET function_cache_max_size = '64kB'");

# Populate both TypeCacheEntry.rng_cmp_proc_finfo fn_extra links -> link_count == 2
is($s->query_safe("SELECT '[1,5]'::fc_pl_rng1 @> 3"), 't', 'fc_pl_rng1 initial call');
is($s->query_safe("SELECT '[1,5]'::fc_pl_rng2 @> 3"), 't', 'fc_pl_rng2 initial call');

# Path A: evict fc_pl_cmp (header survives because link_count == 2), then
# touch fc_pl_rng1 (reuses evicted header in place while preserving
# saved_link_count == 2), then touch fc_pl_rng2 (hits the reused header with
# zero extra compiles).
for my $i (0 .. 25)
{
	$s->query_safe("SELECT fc_pl_$i(1)");
}
my $compiles_before_reuse = $s->query_safe('SELECT funccache_compiles FROM pg_cache_stats()');
is($s->query_safe("SELECT '[2,8]'::fc_pl_rng1 @> 4"), 't',
	'fc_pl_rng1 works after eviction (in-place reuse)');
my $compiles_after_rng1 = $s->query_safe('SELECT funccache_compiles FROM pg_cache_stats()');
is($compiles_after_rng1, $compiles_before_reuse + 1,
	'first long-lived typcache fn_extra recompiled evicted fc_pl_cmp in place');
is($s->query_safe("SELECT '[2,8]'::fc_pl_rng2 @> 4"), 't',
	'fc_pl_rng2 works after in-place reuse');
my $compiles_after_rng2 = $s->query_safe('SELECT funccache_compiles FROM pg_cache_stats()');
is($compiles_after_rng2, $compiles_after_rng1,
	'second long-lived typcache fn_extra hit the reused header with zero extra compiles');

# Path B: evict fc_pl_cmp again, then call fc_pl_cmp() directly via a fresh
# FmgrInfo (inserting a NEW CachedFunction F2 into cfunc_hashtable while both
# typcache fn_extra links still point at evicted F1).  Subsequent calls via
# fc_pl_rng1 and fc_pl_rng2 must recheck cfunc_hashtable, adopt F2 without
# recompiling, and pfree F1 once the second link switches to F2.
for my $i (0 .. 25)
{
	$s->query_safe("SELECT fc_pl_$i(1)");
}
is($s->query_safe('SELECT fc_pl_cmp(1, 2)'), '-1',
	'direct call compiles replacement entry F2 after eviction');
my $compiles_after_direct = $s->query_safe('SELECT funccache_compiles FROM pg_cache_stats()');
is($s->query_safe("SELECT '[3,9]'::fc_pl_rng1 @> 5"), 't',
	'fc_pl_rng1 adopts F2 via hashtable recheck');
is($s->query_safe("SELECT '[3,9]'::fc_pl_rng2 @> 5"), 't',
	'fc_pl_rng2 adopts F2 via hashtable recheck and pfrees evicted F1');
my $compiles_after_recheck = $s->query_safe('SELECT funccache_compiles FROM pg_cache_stats()');
is($compiles_after_recheck, $compiles_after_direct,
	'both stale typcache fn_extra links adopted F2 without duplicate insert or recompile');

# Path C: CREATE OR REPLACE FUNCTION while both long-lived typcache links exist
$node->safe_psql(
	'postgres', q{
CREATE OR REPLACE FUNCTION fc_pl_cmp(a int4, b int4) RETURNS int4
  LANGUAGE plpgsql IMMUTABLE AS $$
BEGIN
  RETURN CASE WHEN a < b THEN -1 WHEN a > b THEN 1 ELSE 0 END;
END;
$$;
});
is($s->query_safe("SELECT '[1,10]'::fc_pl_rng1 @> 7"), 't',
	'fc_pl_rng1 sees CREATE OR REPLACE on long-lived typcache FmgrInfo');
is($s->query_safe("SELECT '[1,10]'::fc_pl_rng2 @> 7"), 't',
	'fc_pl_rng2 sees CREATE OR REPLACE on long-lived typcache FmgrInfo');
$s->quit;

# Path D (limit enabled once, then back to 0): failed recompile while
# long-lived TypeCacheEntry fn_extra links exist must preserve link_count across
# the in-place header reuse and recover cleanly once a valid body is restored.
$s = $node->background_psql('postgres', on_error_stop => 0);
$s->query_safe("SET function_cache_max_size = '64kB'");
$s->query_safe('SET function_cache_max_size = 0');
is($s->query_safe("SELECT '[1,10]'::fc_pl_rng1 @> 5"), 't',
	'Path D: fc_pl_rng1 link populated at limit 0');
is($s->query_safe("SELECT '[1,10]'::fc_pl_rng2 @> 5"), 't',
	'Path D: fc_pl_rng2 link populated at limit 0');
$node->safe_psql(
	'postgres', q{
SET check_function_bodies = off;
CREATE OR REPLACE FUNCTION fc_pl_cmp(a int4, b int4) RETURNS int4
  LANGUAGE plpgsql IMMUTABLE AS $$
BEGIN
  INVALID SYNTAX FOR FAILED RECOMPILE;
END;
$$;
});
my ($out, $err) = $s->query("SELECT '[1,10]'::fc_pl_rng1 @> 5");
is($err, 1, 'Path D: fc_pl_rng1 fails cleanly on broken body');
like($s->{stderr}, qr/syntax error/,
	'Path D: fc_pl_rng1 reports PL/pgSQL compile error');
$s->{stderr} = '';
($out, $err) = $s->query("SELECT '[1,10]'::fc_pl_rng2 @> 5");
is($err, 1, 'Path D: fc_pl_rng2 fails cleanly on broken body');
like($s->{stderr}, qr/syntax error/,
	'Path D: fc_pl_rng2 reports PL/pgSQL compile error');
$s->{stderr} = '';
($out, $err) = $s->query("SELECT fc_pl_cmp(1, 2)");
is($err, 1, 'Path D: direct call fails cleanly on broken body');
like($s->{stderr}, qr/syntax error/,
	'Path D: direct call reports PL/pgSQL compile error');
$s->{stderr} = '';
$node->safe_psql(
	'postgres', q{
CREATE OR REPLACE FUNCTION fc_pl_cmp(a int4, b int4) RETURNS int4
  LANGUAGE plpgsql IMMUTABLE AS $$
BEGIN
  RETURN CASE WHEN a < b THEN -1 WHEN a > b THEN 1 ELSE 0 END;
END;
$$;
});
is($s->query_safe("SELECT '[1,10]'::fc_pl_rng1 @> 5"), 't',
	'Path D: fc_pl_rng1 recovers after restoring valid body');
is($s->query_safe("SELECT '[1,10]'::fc_pl_rng2 @> 5"), 't',
	'Path D: fc_pl_rng2 recovers after restoring valid body');
is($s->query_safe("SELECT fc_pl_cmp(1, 2)"), '-1',
	'Path D: direct call recovers after restoring valid body');
$s->quit;

# Path E: fn_extra pointers saved before the limit was first enabled hold no
# link, so eviction frees the header under them.  They must not be read again,
# even after the limit is back at 0.
$s = $node->background_psql('postgres');
is($s->query_safe("SELECT '[1,10]'::fc_pl_rng1 @> 5"), 't',
	'Path E: fc_pl_rng1 pointer saved while limit never enabled');
is($s->query_safe("SELECT '[1,10]'::fc_pl_rng2 @> 5"), 't',
	'Path E: fc_pl_rng2 pointer saved while limit never enabled');
$s->query_safe("SET function_cache_max_size = '64kB'");
for my $i (0 .. 25)
{
	$s->query_safe("SELECT fc_pl_$i(1)");
}
$compiles_before_reuse =
  $s->query_safe('SELECT funccache_compiles FROM pg_cache_stats()');
$s->query_safe('SET function_cache_max_size = 0');
is($s->query_safe("SELECT '[2,8]'::fc_pl_rng1 @> 4"), 't',
	'Path E: fc_pl_rng1 works after its unlinked entry was evicted');
is($s->query_safe("SELECT '[2,8]'::fc_pl_rng2 @> 4"), 't',
	'Path E: fc_pl_rng2 works after its unlinked entry was evicted');
is($s->query_safe('SELECT funccache_compiles FROM pg_cache_stats()'),
	$compiles_before_reuse + 1,
	'Path E: fc_pl_cmp was evicted and recompiled once for both pointers');
$s->quit;

# ---------------------------------------------------------------------------
# 9. Aborted transaction (CleanupTransaction -> AtEOXact_FuncCache)
# ---------------------------------------------------------------------------
$s = $node->background_psql('postgres');
$s->query_safe("SET function_cache_max_size = '64kB'");
$s->query_safe(q{
	BEGIN;
	SELECT fc_pl_0(1), fc_pl_1(1), fc_pl_2(1), fc_pl_3(1),
	       fc_pl_4(1), fc_pl_5(1), fc_pl_6(1), fc_pl_7(1);
	ROLLBACK;
});
my ($ab_bytes, $ab_evict) = split(/\|/,
	$s->query_safe('SELECT funccache_bytes, funccache_evictions FROM pg_cache_stats()'));
cmp_ok($ab_evict, '>', 0,
	"CleanupTransaction evicted over-limit functions after ROLLBACK (evictions=$ab_evict)");
cmp_ok($ab_bytes, '<=', 96 * 1024,
	"funccache_bytes bounded after ROLLBACK (got $ab_bytes bytes)");
$s->quit;

# ---------------------------------------------------------------------------
# 10. SQL function pinned across transactions (use_count > 0) and
#     RemoveSQLFunctionCache -> cached_function_notify_unused() re-arming
# ---------------------------------------------------------------------------
$node->safe_psql(
	'postgres', q{
CREATE FUNCTION fc_sql_cmp(a int4, b int4) RETURNS int4
  LANGUAGE sql IMMUTABLE AS $$
  SELECT CASE WHEN a < b THEN -1 WHEN a > b THEN 1 ELSE 0 END;
$$;

CREATE OPERATOR CLASS fc_sql_int_ops FOR TYPE int4 USING btree AS
  OPERATOR 1 <,
  OPERATOR 2 <=,
  OPERATOR 3 =,
  OPERATOR 4 >=,
  OPERATOR 5 >,
  FUNCTION 1 fc_sql_cmp(int4, int4);

CREATE TYPE fc_sql_rng AS RANGE (subtype = int4, subtype_opclass = fc_sql_int_ops);

CREATE FUNCTION fc_sql_pin(x int) RETURNS int LANGUAGE sql VOLATILE AS $$
  SELECT id + $1 FROM fc_data WHERE id = 1;
$$;
CREATE TABLE fc_sql_pin_log (evictions bigint, entries bigint, bytes bigint);
});

# Part 10a: SQL function permanently pinned in TypeCacheEntry.rng_cmp_proc_finfo
# (fn_mcxt = CacheMemoryContext) keeps use_count == 1 across COMMITs and must
# never be evicted even when exceeding function_cache_max_size.
$s = $node->background_psql('postgres');
$s->query_safe("SET function_cache_max_size = '4kB'");
is($s->query_safe("SELECT '[1,5]'::fc_sql_rng @> 3"), 't',
	'fc_sql_rng pins fc_sql_cmp in CacheMemoryContext typcache');
$s->query_safe('SELECT 1');
my ($pin_bytes, $pin_entries, $pin_evict) = split(/\|/,
	$s->query_safe(
		'SELECT funccache_bytes, funccache_entries, funccache_evictions FROM pg_cache_stats()'
	));
cmp_ok($pin_bytes, '>', 4 * 1024,
	"pinned SQL function in typcache exceeded 4kB limit without eviction ($pin_bytes bytes)");
is($pin_entries, '1', 'pinned SQL function remained in cache across COMMIT');
is($pin_evict, '0', 'pinned SQL function had zero evictions while use_count == 1');
$s->quit;

# Part 10b: Non-atomic DO block keeps simple_eval_estate alive across an inner
# COMMIT (pinning fc_sql_pin with use_count == 1 while AtEOXact_FuncCache runs
# and clears funccache_eoxact_dirty).  On DO exit, FreeExecutorState runs
# RemoveSQLFunctionCache() -> cached_function_notify_unused(), and the outer
# COMMIT evicts fc_sql_pin with zero new function compiles.
$s = $node->background_psql('postgres');
$s->query_safe("SET function_cache_max_size = '4kB'");
$s->query_safe(q{
	DO $$
	DECLARE
	  v int;
	  ev bigint;
	  en bigint;
	  fbytes bigint;
	BEGIN
	  v := fc_sql_pin(10);
	  COMMIT;
	  SELECT funccache_evictions, funccache_entries, funccache_bytes
	    INTO ev, en, fbytes FROM pg_cache_stats();
	  INSERT INTO fc_sql_pin_log VALUES (ev, en, fbytes);
	END $$;
});
my ($mid_ev, $mid_en, $mid_by) = split(/\|/,
	$s->query_safe('SELECT evictions, entries, bytes FROM fc_sql_pin_log'));
is($mid_ev, '0',
	'SQL function pinned in DO simple_eval_estate was not evicted at inner COMMIT');
is($mid_en, '1', 'SQL function remained cached after inner COMMIT while use_count == 1');
cmp_ok($mid_by, '>', 4 * 1024,
	"pinned SQL function exceeded 4kB limit at inner COMMIT ($mid_by bytes)");

my ($unpin_bytes, $unpin_entries, $unpin_evict) = split(/\|/,
	$s->query_safe(
		'SELECT funccache_bytes, funccache_entries, funccache_evictions FROM pg_cache_stats()'
	));
is($unpin_evict, '1',
	'RemoveSQLFunctionCache -> cached_function_notify_unused re-armed eviction on DO exit');
is($unpin_entries, '0', 'unpinned SQL function was evicted at outer COMMIT');
is($unpin_bytes, '0', 'funccache_bytes returned to 0 after unpinned SQL function eviction');
$s->quit;

# ---------------------------------------------------------------------------
# 11. Combined plan_cache_max_size + function_cache_max_size
# ---------------------------------------------------------------------------
$s = $node->background_psql('postgres');
$s->query_safe("SET plan_cache_mode = 'force_generic_plan'");
$s->query_safe("SET plan_cache_max_size = '64kB'");
$s->query_safe("SET function_cache_max_size = '128kB'");

for my $i (0 .. 29)
{
	my $expected = 16 + 2 * $i;
	is($s->query_safe("SELECT fc_pl_$i(1)"), "$expected",
		"combined limits fc_pl_$i")
	  if $i < 3 || $i == 29;
	$s->query_safe("SELECT fc_pl_$i(1)") if $i >= 3 && $i < 29;
}
for my $i (0 .. 19)
{
	$s->query_safe("SELECT fc_sql_$i(1)");
}

my ($comb_fbytes, $comb_fevict) = split(/\|/,
	$s->query_safe('SELECT funccache_bytes, funccache_evictions FROM pg_cache_stats()'));
cmp_ok($comb_fevict, '>', 0,
	"combined plan_cache_max_size + function_cache_max_size evicted functions ($comb_fevict)");
cmp_ok($comb_fbytes, '<=', 160 * 1024,
	"combined limits kept funccache_bytes bounded (got $comb_fbytes bytes)");
$s->quit;

# ---------------------------------------------------------------------------
# 12. Dynamic lowering & disabling of function_cache_max_size
# ---------------------------------------------------------------------------
$s = $node->background_psql('postgres');
for my $i (0 .. 29)
{
	$s->query_safe("SELECT fc_pl_$i(1)");
}

# Do NOT call pg_cache_stats() before enabling the limit, so
# assign_function_cache_max_size() -> FuncCacheRefreshAllSizes() is what
# populates the deferred fn_memsize values and triggers eviction at commit.
$s->query_safe("SET function_cache_max_size = '64kB'");
my ($trimmed_bytes, $trimmed_evict) = split(/\|/,
	$s->query_safe('SELECT funccache_bytes, funccache_evictions FROM pg_cache_stats()'));
cmp_ok($trimmed_evict, '>', 0,
	"enabling function_cache_max_size mid-session refreshed sizes and evicted entries ($trimmed_evict)");
cmp_ok($trimmed_bytes, '<=', 96 * 1024,
	"enabling function_cache_max_size trimmed cache (got $trimmed_bytes bytes)");

# Disabling stops further evictions and lets cache grow past 200kB again
$s->query_safe('SET function_cache_max_size = 0');
my $evict_before_disable = $s->query_safe('SELECT funccache_evictions FROM pg_cache_stats()');
for my $i (0 .. 29)
{
	$s->query_safe("SELECT fc_pl_$i(1)");
}
my ($unlimited_bytes, $evict_after_disable) = split(/\|/,
	$s->query_safe('SELECT funccache_bytes, funccache_evictions FROM pg_cache_stats()'));
is($evict_after_disable, $evict_before_disable,
	'setting function_cache_max_size = 0 stops evictions');
cmp_ok($unlimited_bytes, '>', 200 * 1024,
	"unlimited session accumulated >200kB of compiled functions ($unlimited_bytes bytes)");
$s->quit;

# ---------------------------------------------------------------------------
# 13. PL/Python eviction opt-out (run when plpython3u is installed)
# ---------------------------------------------------------------------------
my $has_plpython = $node->safe_psql('postgres',
	"SELECT count(*) FROM pg_available_extensions WHERE name = 'plpython3u'");
if ($has_plpython)
{
	$node->safe_psql('postgres', q{
		CREATE EXTENSION plpython3u;
		CREATE FUNCTION fc_py_state() RETURNS text LANGUAGE plpython3u AS $$
			SD['n'] = SD.get('n', 0) + 1
			globals()['g'] = globals().get('g', 0) + 1
			return f"{SD['n']}:{globals()['g']}"
		$$;
	});
	$s = $node->background_psql('postgres');
	$s->query_safe("SET function_cache_max_size = '64kB'");
	is($s->query_safe('SELECT fc_py_state()'), '1:1',
		'PL/Python initial call populates SD and per-procedure globals');
	my ($py_entries, $py_compiles) = split(/\|/,
		$s->query_safe('SELECT funccache_entries, funccache_compiles FROM pg_cache_stats()'));
	is($py_entries, 0,
		'PL/Python entry is not tracked in evictable function cache');
	is($py_compiles, 1,
		'PL/Python compile is counted in funccache_compiles');
	for my $i (0 .. 25)
	{
		$s->query_safe("SELECT fc_pl_$i(1)");
	}
	my ($compiles_before, $evictions_before) = split(/\|/,
		$s->query_safe('SELECT funccache_compiles, funccache_evictions FROM pg_cache_stats()'));
	cmp_ok($evictions_before, '>', 0,
		'PL/pgSQL churn triggered evictions while PL/Python entry was live');
	is($s->query_safe('SELECT fc_py_state()'), '2:2',
		'PL/Python SD and per-procedure globals preserved across evictions');
	my $compiles_after =
		$s->query_safe('SELECT funccache_compiles FROM pg_cache_stats()');
	is($compiles_after, $compiles_before,
		'PL/Python function was not evicted or recompiled');
	$s->quit;
}

# ---------------------------------------------------------------------------
# 14. The last fn_extra link to an entry is released while the entry is being
#     rebuilt in place
# ---------------------------------------------------------------------------
# A partition support function's FmgrInfo lives as long as the relcache entry,
# which an invalidation can destroy while the function is being recompiled.
# Blocking the compile on a table lock makes the invalidation arrive in the
# middle of it.
$node->safe_psql(
	'postgres', q{
CREATE TABLE fc_lockme (x int);
CREATE FUNCTION fc_hash(v int4, seed int8) RETURNS int8
  LANGUAGE plpgsql IMMUTABLE AS $$ BEGIN RETURN v; END $$;
CREATE OPERATOR CLASS fc_hash_ops FOR TYPE int4 USING hash AS
  OPERATOR 1 =, FUNCTION 2 fc_hash(int4, int8);
CREATE TABLE fc_part (a int) PARTITION BY HASH (a fc_hash_ops);
CREATE TABLE fc_part0 PARTITION OF fc_part
  FOR VALUES WITH (MODULUS 1, REMAINDER 0);
});

my $replace_fc_hash = sub {
	my ($body) = @_;
	$node->safe_psql(
		'postgres', qq{
SET check_function_bodies = off;
CREATE OR REPLACE FUNCTION fc_hash(v int4, seed int8) RETURNS int8
  LANGUAGE plpgsql IMMUTABLE AS \$\$ $body \$\$;
});
};

# Returns the session and the output of the call that recompiled fc_hash.
my $recompile_across_inval = sub {
	my ($body, $column) = @_;

	# The first compile must not look up fc_lockme, or the second one would
	# find it cached and take no lock.
	$replace_fc_hash->('BEGIN RETURN v; END');
	my $session = $node->background_psql('postgres', on_error_stop => 0);
	$session->query_safe("SET function_cache_max_size = '1MB'");
	# Link fc_hash from the partition key of fc_part.
	$session->query_safe('INSERT INTO fc_part (a) VALUES (1)');
	$replace_fc_hash->($body);

	my $locker = $node->background_psql('postgres');
	$locker->query_safe('BEGIN; LOCK TABLE fc_lockme');
	$session->query_until(qr/started/,
		"\\echo started\nSELECT fc_hash(7, 0);\n");
	$node->poll_query_until(
		'postgres', q{
SELECT count(*) > 0 FROM pg_locks
WHERE relation = 'fc_lockme'::regclass AND NOT granted
}) or die "recompile of fc_hash did not block on fc_lockme";
	$node->safe_psql('postgres',
		"ALTER TABLE fc_part ADD COLUMN $column int");
	$locker->query_safe('COMMIT');
	$locker->quit;

	my ($output) = $session->query("SELECT 'done'");
	return ($session, $output);
};

my ($session, $output) =
  $recompile_across_inval->('DECLARE r fc_lockme; BEGIN RETURN v; END', 'b');
is($session->{stderr}, '',
	'recompile survives the release of its last link');
is($output, "7\ndone", 'recompiled function returns its result');
$session->{stderr} = '';
is($session->query_safe('SELECT fc_hash(8, 0)'),
	'8', 'the rebuilt entry can be called again');
is($session->query_safe('SELECT funccache_compiles FROM pg_cache_stats()'),
	'2', 'the rebuilt entry stays cached');
$session->quit;

($session, $output) = $recompile_across_inval->(
	'DECLARE r fc_lockme; x fc_no_such_type; BEGIN RETURN v; END', 'c');
like(
	$session->{stderr},
	qr/type "fc_no_such_type" does not exist/,
	'recompile that fails after losing its last link reports the error');
$session->{stderr} = '';
$replace_fc_hash->('BEGIN RETURN v; END');
$session->query_safe('INSERT INTO fc_part (a) VALUES (2)');
is($session->query_safe('SELECT fc_hash(8, 0)'),
	'8', 'function recovers after a failed recompile');
$session->quit;

$node->stop;
done_testing();
