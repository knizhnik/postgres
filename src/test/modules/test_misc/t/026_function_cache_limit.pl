# Copyright (c) 2026, PostgreSQL Global Development Group

# Test per-backend function_cache_max_size soft limit (CLOCK eviction of
# compiled PL/pgSQL and SQL functions, fn_extra link tracking, memory bounds,
# and interaction with plan_cache_max_size and PL/Python SD).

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
# 7. Recursive / in-use protection (use_count > 0 must never be evicted)
# ---------------------------------------------------------------------------
$node->safe_psql(
	'postgres', q{
CREATE FUNCTION fc_rec(n int) RETURNS int LANGUAGE plpgsql AS $$
DECLARE
  v int := 0;
BEGIN
  IF n <= 0 THEN
    -- Call several other functions while fc_rec has use_count > 1
    v := fc_pl_0(1) + fc_pl_1(1) + fc_pl_2(1) + fc_pl_3(1) + fc_pl_4(1);
    RETURN v;
  END IF;
  RETURN n + fc_rec(n - 1);
END;
$$;
});

$s = $node->background_psql('postgres');
$s->query_safe("SET function_cache_max_size = '64kB'");
# Warm some cold entries first, then invoke recursion
for my $i (10 .. 25)
{
	$s->query_safe("SELECT fc_pl_$i(1)");
}
is($s->query_safe('SELECT fc_rec(10)'),
	55 + 16 + 18 + 20 + 22 + 24,
	'recursive function protected by use_count > 0 under tight limit');
$s->quit;

# ---------------------------------------------------------------------------
# 8. Long-lived FmgrInfo / fn_extra across eviction (prepared stmts + expr index)
# ---------------------------------------------------------------------------
$node->safe_psql(
	'postgres', q{
CREATE FUNCTION fc_idx_fn(int) RETURNS int LANGUAGE plpgsql IMMUTABLE AS $$
BEGIN
  RETURN $1 * 3 + 1;
END;
$$;
CREATE FUNCTION fc_prep_fn(int) RETURNS int LANGUAGE plpgsql AS $$
DECLARE
  r int;
BEGIN
  SELECT id + $1 INTO r FROM fc_data WHERE id = 1;
  RETURN r;
END;
$$;
CREATE TABLE fc_idx_tbl (a int);
CREATE INDEX fc_idx_expr ON fc_idx_tbl (fc_idx_fn(a));
});

$s = $node->background_psql('postgres');
$s->query_safe("SET function_cache_max_size = '64kB'");

# Two prepared statements pointing at the same function (two fn_extra links)
# plus an expression index insert (long-lived relcache FmgrInfo).
$s->query_safe('PREPARE p_fn1(int) AS SELECT fc_prep_fn($1)');
$s->query_safe('PREPARE p_fn2(int) AS SELECT fc_prep_fn($1)');
is($s->query_safe('EXECUTE p_fn1(10)'), '11', 'p_fn1 initial execute');
is($s->query_safe('EXECUTE p_fn2(20)'), '21', 'p_fn2 initial execute');
$s->query_safe('INSERT INTO fc_idx_tbl VALUES (5)');

# Churn other functions across transactions to evict fc_prep_fn and fc_idx_fn
for my $i (0 .. 25)
{
	$s->query_safe("SELECT fc_pl_$i(1)");
}

# Re-execute through the stale fn_extra links (p_fn1 recompiles/reuses, p_fn2
# must find the replacement without inserting a duplicate hash key)
is($s->query_safe('EXECUTE p_fn1(100)'), '101',
	'p_fn1 works after function eviction via fn_extra');
is($s->query_safe('EXECUTE p_fn2(200)'), '201',
	'p_fn2 finds replacement after eviction without duplicate hash key');
$s->query_safe('INSERT INTO fc_idx_tbl VALUES (7)');
is( $s->query_safe(
		'SET enable_seqscan = off; SELECT a FROM fc_idx_tbl WHERE fc_idx_fn(a) = 22'
	),
	'7',
	'expression index FmgrInfo works after function eviction');

# CREATE OR REPLACE FUNCTION after eviction (and while live)
$node->safe_psql(
	'postgres', q{
CREATE OR REPLACE FUNCTION fc_prep_fn(int) RETURNS int LANGUAGE plpgsql AS $$
BEGIN
  RETURN $1 + 1000;
END;
$$;
});
is($s->query_safe('EXECUTE p_fn1(5)'), '1005',
	'p_fn1 sees CREATE OR REPLACE after eviction');
is($s->query_safe('EXECUTE p_fn2(6)'), '1006',
	'p_fn2 sees CREATE OR REPLACE after eviction');

# Deallocate prepared statements to exercise RemovePLpgSQLFnExtra callbacks
$s->query_safe('DEALLOCATE ALL');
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
# 10. WITH HOLD cursor pinning an SQL SRF across transactions
# ---------------------------------------------------------------------------
$node->safe_psql(
	'postgres', q{
CREATE FUNCTION fc_srf_sql() RETURNS SETOF int LANGUAGE sql VOLATILE AS $$
  SELECT g FROM generate_series(1, 5) g;
$$;
});

$s = $node->background_psql('postgres');
$s->query_safe("SET function_cache_max_size = '64kB'");
$s->query_safe('BEGIN');
$s->query_safe('DECLARE hc CURSOR WITH HOLD FOR SELECT * FROM fc_srf_sql()');
is($s->query_safe('FETCH 1 FROM hc'), '1', 'WITH HOLD cursor first fetch');
$s->query_safe('COMMIT');

# Churn functions while hc is held open across transactions
for my $i (0 .. 15)
{
	$s->query_safe("SELECT fc_pl_$i(1)");
}
is($s->query_safe('FETCH 2 FROM hc'), "2\n3",
	'WITH HOLD cursor continues fetching after eviction churn');
$s->query_safe('CLOSE hc');

# After closing cursor, cached_function_notify_unused re-arms EOXact eviction
for my $i (16 .. 25)
{
	$s->query_safe("SELECT fc_pl_$i(1)");
}
my $post_hc_bytes = $s->query_safe('SELECT funccache_bytes FROM pg_cache_stats()');
cmp_ok($post_hc_bytes, '<=', 96 * 1024,
	"eviction stays active after WITH HOLD cursor closes (got $post_hc_bytes bytes)");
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
my $unlimited_bytes = $s->query_safe('SELECT funccache_bytes FROM pg_cache_stats()');
cmp_ok($unlimited_bytes, '>', 200 * 1024,
	"unlimited session accumulated >200kB of compiled functions ($unlimited_bytes bytes)");

# Enabling limit mid-session triggers refresh and trims at transaction end
$s->query_safe("SET function_cache_max_size = '64kB'");
my ($trimmed_bytes, $trimmed_evict) = split(/\|/,
	$s->query_safe('SELECT funccache_bytes, funccache_evictions FROM pg_cache_stats()'));
cmp_ok($trimmed_evict, '>', 0,
	"lowering function_cache_max_size mid-session evicted entries ($trimmed_evict)");
cmp_ok($trimmed_bytes, '<=', 96 * 1024,
	"lowering function_cache_max_size trimmed cache (got $trimmed_bytes bytes)");

# Disabling stops further evictions
$s->query_safe('SET function_cache_max_size = 0');
my $evict_before_disable = $s->query_safe('SELECT funccache_evictions FROM pg_cache_stats()');
for my $i (0 .. 20)
{
	$s->query_safe("SELECT fc_pl_$i(1)");
}
my $evict_after_disable = $s->query_safe('SELECT funccache_evictions FROM pg_cache_stats()');
is($evict_after_disable, $evict_before_disable,
	'setting function_cache_max_size = 0 stops evictions');
$s->quit;

# ---------------------------------------------------------------------------
# 13. PL/Python SD opt-out (run when plpython3u is installed in this build)
# ---------------------------------------------------------------------------
my $has_plpython = $node->safe_psql('postgres',
	"SELECT count(*) FROM pg_available_extensions WHERE name = 'plpython3u'");
if ($has_plpython)
{
	$node->safe_psql('postgres', q{
		CREATE EXTENSION plpython3u;
		CREATE FUNCTION fc_py_sd() RETURNS int LANGUAGE plpython3u AS $$
			SD['n'] = SD.get('n', 0) + 1
			return SD['n']
		$$;
	});
	$s = $node->background_psql('postgres');
	$s->query_safe("SET function_cache_max_size = '64kB'");
	is($s->query_safe('SELECT fc_py_sd()'), '1', 'PL/Python SD initial call');
	for my $i (0 .. 25)
	{
		$s->query_safe("SELECT fc_pl_$i(1)");
	}
	is($s->query_safe('SELECT fc_py_sd()'), '2',
		'PL/Python SD state preserved across function_cache_max_size evictions');
	$s->quit;
}

$node->stop;
done_testing();
