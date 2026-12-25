/*-------------------------------------------------------------------------
 *
 * sharedplan.h
 *	  Generic plans in the shared L2 cache.
 *
 * Portions Copyright (c) 1996-2026, PostgreSQL Global Development Group
 * Portions Copyright (c) 1994, Regents of the University of California
 *
 * src/include/utils/sharedplan.h
 *
 *-------------------------------------------------------------------------
 */
#ifndef SHAREDPLAN_H
#define SHAREDPLAN_H

#include "catalog/namespace.h"
#include "storage/lockdefs.h"
#include "utils/plancache.h"
#include "utils/shcache.h"

/* GUC parameter */
extern PGDLLIMPORT bool shared_plan_cache;

/* No shared plan lookup or publishing while this is non-zero */
extern PGDLLIMPORT int plan_cache_explain_depth;

/* Advanced by MarkPlanUnshareable(); compared before and after planning */
extern PGDLLIMPORT uint64 plan_cache_unshareable_events;

/*
 * The planner calls this when the plan being built must not be shared: it is
 * valid only for this backend's snapshot, or depends on something it does not
 * record.
 */
static inline void
MarkPlanUnshareable(void)
{
	plan_cache_unshareable_events++;
}

/*
 * What a CachedPlanSource keeps when its query_context is evicted by
 * plan_cache_max_size (not DDL-invalidated).  Everything but the image is one
 * palloc chunk.  Both live in plansource->context and, like the rest of it,
 * are not counted toward the limit, since they cannot be dropped.
 */
typedef struct EvictedInvalItem
{
	int32		cacheId;
	uint32		hashValue;
} EvictedInvalItem;

typedef struct EvictedRelLock
{
	Oid			relid;
	LOCKMODE	lockmode;
} EvictedRelLock;

typedef struct EvictedQueryMeta
{
	SearchPathMatcher search_path;	/* schemas points inside this chunk */
	int			nrels;
	int			ninvals;
	int			nlocks;
	bool		fast_path;		/* see PlanCacheFastPathAllowed() */
	Oid		   *rels;
	EvictedInvalItem *invals;
	EvictedRelLock *locks;		/* what AcquirePlannerLocks() would lock */
	char	   *image;			/* FlatNodeImage of query_list */
	int32		image_len;
	int32		image_rawlen;	/* if compressed, original length, else 0 */
} EvictedQueryMeta;

/* in sharedplan.c */
extern bool BuildSharedPlanKey(CachedPlanSource *plansource,
							   QueryEnvironment *queryEnv,
							   bool use_evicted_meta,
							   char *stack_buf, Size stack_cap,
							   char **key_out, uint16 *key_len_out,
							   uint32 *hash_out);
extern CachedPlan *RestoreSharedPlan(CachedPlanSource *plansource,
									 const void *payload, Size payload_len,
									 const ShCacheLoadHandle *handle,
									 bool expect_evicted_meta,
									 double *generic_cost_out,
									 bool *stale_deps_out);
extern void PublishSharedPlan(CachedPlanSource *plansource, CachedPlan *plan,
							  double generic_cost, ShCacheLoadHandle *handle);

/* in plancache.c */
extern bool StmtPlanRequiresRevalidation(CachedPlanSource *plansource);
extern void AcquireExecutorLocks(List *stmt_list, bool acquire);

#endif							/* SHAREDPLAN_H */
