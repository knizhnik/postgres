# Copyright (c) 2026, PostgreSQL Global Development Group

# Test releasing rejected generic plans and per-backend plan_cache_max_size
# soft limit (evicting generic plans and cold query trees).

use strict;
use warnings FATAL => 'all';
use PostgreSQL::Test::Cluster;
use PostgreSQL::Test::Utils;
use Test::More;

my $node = PostgreSQL::Test::Cluster->new('plancache');
$node->init;
$node->append_conf('postgresql.conf', "autovacuum = off\n");
$node->start;

# 1. Partitioned table: rejected generic plan must be freed immediately in auto mode
$node->safe_psql(
	'postgres', q{
CREATE TABLE p (id int PRIMARY KEY, v text) PARTITION BY RANGE (id);
SELECT format('CREATE TABLE p%s PARTITION OF p FOR VALUES FROM (%s) TO (%s)',
			  g, g * 10, (g + 1) * 10) FROM generate_series(0, 99) g \gexec
INSERT INTO p SELECT g, 'v' || g FROM generate_series(0, 999) g;
ANALYZE p;
});

my $s = $node->background_psql('postgres');
$s->query_safe('PREPARE sp(int) AS SELECT v FROM p WHERE id = $1');
for my $i (1 .. 8)
{
	is($s->query_safe("EXECUTE sp($i)"), "v$i", "partitioned execute $i");
}
my $plan_bytes = $s->query_safe(
	"SELECT coalesce(sum(total_bytes), 0) FROM pg_backend_memory_contexts WHERE name = 'CachedPlan'"
);
is($plan_bytes, '0', 'rejected generic plan on partitioned table was freed');
my ($gp, $cp) = split(/\|/,
	$s->query_safe(
		"SELECT generic_plans, custom_plans FROM pg_prepared_statements WHERE name = 'sp'"
	));
is($gp, '0', 'generic plan was not executed');
is($cp, '8', 'all 8 executions used custom plans');
$s->quit;

# 2. plan_cache_max_size bounds CachedPlan + CachedPlanQuery across many statements
$node->safe_psql(
	'postgres', q{
DO $$
DECLARE
  cols text;
  i int;
BEGIN
  SELECT string_agg(format('c%s int DEFAULT %s', g, g), ', ') INTO cols FROM generate_series(1, 30) g;
  FOR i IN 0..39 LOOP
    EXECUTE format('CREATE TABLE w%s (id int PRIMARY KEY, %s)', i, cols);
    EXECUTE format('INSERT INTO w%s (id) SELECT g FROM generate_series(1, 20) g', i);
  END LOOP;
END $$;
CREATE FUNCTION helper_inc(int) RETURNS int LANGUAGE plpgsql IMMUTABLE AS $$
DECLARE r int;
BEGIN
  SELECT $1 + 1 INTO r;
  RETURN r;
END $$;
CREATE FUNCTION helper_sql(int) RETURNS int LANGUAGE sql AS $$
  SELECT id FROM w0 WHERE id = $1
$$;
});

$s = $node->background_psql('postgres');
$s->query_safe("SET plan_cache_mode = 'force_generic_plan'");
$s->query_safe("SET plan_cache_max_size = '128kB'");

for my $i (0 .. 39)
{
	$s->query_safe(
		"PREPARE q$i(int) AS SELECT id, c1, c10, c20, c30 FROM w$i WHERE id = helper_inc(\$1)"
	);
	my $res = $s->query_safe("EXECUTE q$i(5)");
	is($res, '6|1|10|20|30', "initial execute q$i") if $i < 3 || $i == 39;
}

my $bounded = $s->query_safe(
	"SELECT coalesce(sum(total_bytes), 0) FROM pg_backend_memory_contexts WHERE name IN ('CachedPlan', 'CachedPlanQuery')"
);
cmp_ok($bounded, '<=', 160 * 1024,
	"CachedPlan + CachedPlanQuery bounded under 128kB limit (got $bounded bytes)");

# Evicted cold statements still execute and return exact results
is($s->query_safe('EXECUTE q0(4)'), '5|1|10|20|30', 'cold statement q0 rebuilds cleanly');
is($s->query_safe('EXECUTE q1(7)'), '8|1|10|20|30', 'cold statement q1 rebuilds cleanly');
is($s->query_safe('SELECT helper_sql(3)'), '3', 'SQL function works under plan_cache_max_size');

# DDL invalidation on an already-evicted and on a live statement
$node->safe_psql('postgres', 'ALTER TABLE w0 ADD COLUMN extra int DEFAULT 99');
$node->safe_psql('postgres', 'ALTER TABLE w39 ADD COLUMN extra int DEFAULT 99');
is($s->query_safe('EXECUTE q0(2)'), '3|1|10|20|30', 'q0 works after ALTER TABLE');
is($s->query_safe('EXECUTE q39(2)'), '3|1|10|20|30', 'q39 works after ALTER TABLE');

# Lowering plan_cache_max_size trims cached plans on next execute
$s->query_safe("SET plan_cache_max_size = '64kB'");
is($s->query_safe('EXECUTE q2(1)'), '2|1|10|20|30', 'q2 works after lowering limit');
my $smaller = $s->query_safe(
	"SELECT coalesce(sum(total_bytes), 0) FROM pg_backend_memory_contexts WHERE name IN ('CachedPlan', 'CachedPlanQuery')"
);
cmp_ok($smaller, '<=', 96 * 1024,
	"lowered 64kB limit trimmed plan cache (got $smaller bytes)");

# Disabling limit and deallocating cleans up cleanly
$s->query_safe('SET plan_cache_max_size = 0');
$s->query_safe('DEALLOCATE ALL');
my $after_dealloc = $s->query_safe(
	"SELECT coalesce(sum(total_bytes), 0) FROM pg_backend_memory_contexts WHERE name IN ('CachedPlan', 'CachedPlanQuery')"
);
# helper_inc() and helper_sql() keep their own cached plans (~12kB) independent of DEALLOCATE ALL
cmp_ok($after_dealloc, '<', $smaller,
	"DEALLOCATE ALL freed prepared statement plan/query contexts (now $after_dealloc bytes)");

$s->quit;
$node->stop;
done_testing();
