/*-------------------------------------------------------------------------
 *
 * shcache.h
 *	  Shared L2 catalog and relation metadata cache backed by DSA.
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
} ShCacheKind;

typedef enum ShCacheLookupResult
{
	SHCACHE_FOUND = 0,			/* hit: copied into caller's memory context */
	SHCACHE_MISS_LOAD,			/* miss: caller loads & calls Finish/Abort */
	SHCACHE_MISS_BYPASS,		/* ineligible: caller loads locally only */
} ShCacheLookupResult;

/*
 * Invalidation state sampled before a backend starts reading the catalogs to
 * build an entry.  The entry may be published only if neither value has
 * moved by then: msg_seq counts sinval messages inserted into the queue, and
 * drain_seq counts batches of messages applied to L2 by any backend.
 */
typedef struct ShCacheStamp
{
	uint64		msg_seq;
	uint64		drain_seq;
} ShCacheStamp;

/*
 * Identifies one L2 entry:
 *	 CATTUP, CATLIST: cache_id is the syscache ID, obj_hash the CatCache hash
 *		value, and key_bytes the encoded lookup keys (exact match).
 *	 RELCACHE, PARTDESC: cache_id is 0, obj_hash the relation OID, and there
 *		are no key bytes.
 * db_id is the database OID, or InvalidOid for shared catalogs.
 */

/*
 * Stack-allocated handle tracking an L2 lookup or in-progress miss so that
 * hit installation checks, singleflight LOADING stubs, and invalidation
 * sequence checks are paired cleanly.
 */
typedef struct ShCacheLoadHandle
{
	bool		active;			/* true if this handle owns a LOADING stub */
	bool		can_store;		/* true if FinishLoad may store into L2 */
	bool		miss_recorded;	/* true if miss counter was already bumped */
	ShCacheKind kind;
	Oid			db_id;
	int16		cache_id;
	uint32		obj_hash;
	uint32		bucket_hash;
	ShCacheStamp start;
	uint64		global_epoch;
	uint64		kind_epoch;
	dsa_pointer stub_dp;
	uint16		key_len;
	char	   *key_alloc;		/* CurTransactionContext copy of long keys */
	char		key_inline[128];
} ShCacheLoadHandle;

/* Counters reported by pg_cache_stats() */
typedef struct ShCacheStats
{
	uint64		bytes;			/* allocation size of valid entries */
	uint64		dsa_bytes;		/* DSA segments, including free space */
	int64		entries;		/* number of valid entries */
	uint64		cat_hits;		/* CATTUP and CATLIST lookups */
	uint64		cat_misses;
	uint64		rel_hits;		/* RELCACHE and PARTDESC lookups */
	uint64		rel_misses;
	uint64		evictions;		/* live entries evicted for space */
	uint64		invals;			/* entries deleted plus epoch bumps */
} ShCacheStats;

/* GUC: soft limit on shared L2 cache size, in kB (0 = disabled) */
extern PGDLLIMPORT int shared_cache_max_size;

struct HeapTupleHeaderData;

extern void SharedCacheInitBackend(void);
extern bool SharedCacheCanUse(void);
extern void SharedCacheSyncInvalidations(void);
extern void SharedCacheEnterInvalGap(void);
extern void SharedCacheExitInvalGap(void);
extern void SharedCacheProcExitCleanup(void);
extern void SharedCacheInvalidateAll(void);
extern void SharedCacheInvalidateDatabase(Oid db_id);
extern void SharedCacheMarkHistoricTaint(void);
extern void SharedCacheClearHistoricTaint(void);
extern bool SharedCacheEnsureTupleHintCommitted(struct HeapTupleHeaderData *tup_hdr);

extern ShCacheLookupResult SharedCacheLookupOrBeginLoad(ShCacheKind kind,
														Oid db_id,
														int16 cache_id,
														uint32 obj_hash,
														const void *key_bytes,
														uint16 key_len,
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

extern void SharedCacheGetStats(ShCacheStats *stats);

#endif							/* SHCACHE_H */
