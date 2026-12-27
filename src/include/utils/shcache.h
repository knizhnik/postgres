/*-------------------------------------------------------------------------
 *
 * shcache.h
 *	  Shared L2 cache for catalog and relation metadata and generic plans,
 *	  backed by DSA.
 *
 * Portions Copyright (c) 1996-2026, PostgreSQL Global Development Group
 * Portions Copyright (c) 1994, Regents of the University of California
 *
 * src/include/utils/shcache.h
 *
 *-------------------------------------------------------------------------
 */
#ifndef SHCACHE_H
#define SHCACHE_H

#include "utils/dsa.h"

typedef enum ShCacheKind
{
	SHCACHE_KIND_CATTUP = 1,	/* single positive CatCTup */
	SHCACHE_KIND_CATLIST = 2,	/* non-empty ordered CatCList + members */
	SHCACHE_KIND_RELCACHE = 3,	/* serialized Relation descriptor image */
	SHCACHE_KIND_PARTDESC = 4,	/* serialized PartitionDesc image */
	SHCACHE_KIND_PLAN = 5,		/* serialized generic CachedPlan image */
} ShCacheKind;

typedef enum ShCacheLookupResult
{
	SHCACHE_FOUND = 0,			/* hit: copied into CurTransactionContext;
								 * caller must pfree and
								 * Confirm/RejectHitInstall */
	SHCACHE_MISS_LOAD,			/* miss: caller loads & calls Finish/Abort */
	SHCACHE_MISS_BYPASS,		/* ineligible: caller loads locally only */
} ShCacheLookupResult;

/*
 * Invalidation state sampled before a backend starts reading the catalogs to
 * build an entry.  The entry may be published only if neither value has
 * moved by then: msg_seq counts sinval messages inserted into the queue plus
 * out-of-band bumps via SharedInvalidBumpTotalSeq() and
 * SIForceAllBackendsReset(), and drain_seq is bumped before each batch of
 * messages is applied to L2 and by ShCacheUnwindInvalGap(),
 * SharedCacheInvalidateAll(), ShCachePurgeDatabaseFenced(), and L2 disable.
 */
typedef struct ShCacheStamp
{
	uint64		msg_seq;
	uint64		drain_seq;
} ShCacheStamp;

/*
 * Stack-allocated handle tracking an L2 lookup or in-progress miss so that
 * hit installation checks, singleflight LOADING stubs, and invalidation
 * sequence checks are paired cleanly.
 */
typedef struct ShCacheLoadHandle
{
	bool		active;			/* true if this handle owns a LOADING stub */
	bool		can_store;		/* true if FinishLoad may store into L2 */
	ShCacheKind kind;
	Oid			db_id;
	int16		cache_id;
	uint32		obj_hash;
	uint32		bucket_hash;	/* routing hash of kind, db_id, cache_id,
								 * obj_hash */
	ShCacheStamp start;
	uint64		global_epoch;	/* shcache_ctl->global_epoch at lookup */
	uint64		kind_epoch;		/* catlist_epoch[cache_id] for CATLIST,
								 * relcache_epoch for RELCACHE/PARTDESC,
								 * plan_global_epoch for PLAN, 1 for CATTUP,
								 * sampled at lookup */
	dsa_pointer stub_dp;
	uint16		key_len;
	char	   *key_alloc;		/* CurTransactionContext copy of long keys */
	char		key_inline[128];
} ShCacheLoadHandle;

/* Counters reported by SharedCacheGetStats() (and pg_cache_stats() in tests/extensions) */
typedef struct ShCacheStats
{
	uint64		bytes;			/* allocation size of valid entries */
	uint64		dsa_bytes;		/* DSA segments, including free space */
	int64		entries;		/* number of valid entries */
	uint64		cat_hits;		/* CATTUP and CATLIST lookups */
	uint64		cat_misses;
	uint64		rel_hits;		/* RELCACHE and PARTDESC lookups */
	uint64		rel_misses;
	uint64		plan_hits;		/* PLAN lookups */
	uint64		plan_misses;
	uint64		evictions;		/* live entries evicted for space */
	uint64		invals;			/* point deletes, db purges (>=1), global,
								 * relcache or plan-global epoch resets */
} ShCacheStats;

/* GUC: soft limit on shared L2 cache size, in kB (0 = disabled) */
extern PGDLLIMPORT int shared_cache_max_size;

struct HeapTupleHeaderData;

extern void SharedCacheInitBackend(void);
extern bool SharedCacheIsActive(void);

/*
 * Check whether this backend may read from or publish to the shared L2 cache.
 *
 * When a reload changed shared_cache_max_size (or disable_cleanup_pending is
 * set), an otherwise eligible backend enforces the new limit before checking
 * ShCacheLimitBytes() == 0, which may attach to shcache_dsa and acquire
 * inval_lock and partition locks.
 */
extern bool SharedCacheCanUse(void);
extern void SharedCacheSyncInvalidations(void);

/*
 * Guard the inval gap (the window after a catalog change becomes visible to
 * concurrent backends or standby readers and before its sinval messages are
 * queued) so other backends bypass L2 throughout that window.
 *
 * Calls are nestable per backend via PGPROC->shcacheInvalGapDepth.
 */
extern void SharedCacheEnterInvalGap(void);
extern void SharedCacheExitInvalGap(void);
extern void SharedCacheProcExitCleanup(void);
extern void SharedCacheInvalidateAll(void);
extern void SharedCacheInvalidateDatabase(Oid db_id);
extern void SharedCacheMarkHistoricTaint(void);
extern void SharedCacheClearHistoricTaint(void);
extern bool SharedCacheEnsureTupleHintCommitted(struct HeapTupleHeaderData *tup_hdr);

/*
 * Look up an entry in shared L2 or, except for CATTUP and PLAN, reserve a
 * LOADING stub on a miss.
 *
 * Identifies one L2 entry:
 *	 CATTUP, CATLIST: cache_id is the syscache ID, obj_hash the CatCache hash
 *		value, and key_bytes the encoded lookup keys (exact match).
 *	 RELCACHE, PARTDESC: cache_id is 0, obj_hash the relation OID, and there
 *		are no key bytes.
 *	 PLAN: cache_id is 0, obj_hash the hash of the key, and key_bytes the
 *		encoded key built by sharedplan.c.
 * db_id is the database OID, or InvalidOid for shared catalogs.
 */
extern ShCacheLookupResult SharedCacheLookupOrBeginLoad(ShCacheKind kind,
														Oid db_id,
														int16 cache_id,
														uint32 obj_hash,
														const void *key_bytes,
														uint16 key_len,
														void **data_out,
														Size *len_out,
														ShCacheLoadHandle *handle);
extern ShCacheLookupResult SharedCacheLookupOrBeginLoadInContext(ShCacheKind kind,
																 Oid db_id,
																 int16 cache_id,
																 uint32 obj_hash,
																 const void *key_bytes,
																 uint16 key_len,
																 MemoryContext hit_cxt,
																 void **data_out,
																 Size *len_out,
																 ShCacheLoadHandle *handle);

extern bool SharedCacheConfirmHitInstall(const ShCacheLoadHandle *handle);
extern void SharedCacheRejectHitInstall(const ShCacheLoadHandle *handle);

extern void SharedCacheFinishLoad(ShCacheLoadHandle *handle,
								  const void *payload,
								  Size payload_len,
								  bool publish_ok);

extern void SharedCacheAbortLoad(ShCacheLoadHandle *handle);
extern void SharedCacheAbortLoadOnError(ShCacheLoadHandle *handle);

extern void SharedCacheInvalidateKey(ShCacheKind kind,
									 Oid db_id,
									 int16 cache_id,
									 uint32 obj_hash,
									 const void *key_bytes,
									 uint16 key_len);

extern Size SharedCacheMaxPlanPayloadBytes(void);
/* version counters that shared plan dependencies hash into */
#define SHCACHE_PLAN_EPOCH_BUCKETS	1024
extern uint16 SharedCachePlanRelBucket(Oid relid);
/* All functions of a database share one bucket; hashval is ignored for them */
extern uint16 SharedCachePlanObjBucket(Oid db_id, int16 cache_id, uint32 hashval);
extern uint64 SharedCachePlanReadRoleEpoch(void);
extern uint64 SharedCachePlanReadDepEpoch(uint16 bucket);

extern void SharedCacheGetStats(ShCacheStats *stats);

#endif							/* SHCACHE_H */
