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
	SHCACHE_KIND_CATLIST = 2,	/* positive CatCList + member tuples */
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
 * Stack-allocated handle tracking an in-progress L2 miss so that singleflight
 * LOADING stubs and invalidation sequence checks are paired cleanly.
 */
typedef struct ShCacheLoadHandle
{
	bool		active;			/* true while a LOADING stub is in L2 */
	bool		can_store;		/* true if FinishLoad may store into L2 */
	ShCacheKind kind;
	Oid			db_id;
	int16		cache_id;
	uint32		obj_hash;
	uint32		bucket_hash;
	uint64		start_seq;
	uint64		global_epoch;
	uint64		kind_epoch;
	dsa_pointer stub_dp;
	uint16		key_len;
	char	   *key_alloc;
	char		key_inline[128];
} ShCacheLoadHandle;

typedef struct ShCacheStats
{
	uint64		bytes;
	uint64		dsa_bytes;
	int64		entries;
	uint64		cat_hits;
	uint64		cat_misses;
	uint64		rel_hits;
	uint64		rel_misses;
	uint64		evictions;
	uint64		invals;
} ShCacheStats;

/* GUC: soft limit on shared L2 cache size, in kB (0 = disabled) */
extern PGDLLIMPORT int shared_cache_max_size;

extern bool SharedCacheCanUse(void);
extern void SharedCacheSyncInvalidations(void);

extern ShCacheLookupResult SharedCacheLookupOrBeginLoad(ShCacheKind kind,
														Oid db_id,
														int16 cache_id,
														uint32 obj_hash,
														const void *key_bytes,
														uint16 key_len,
														void **data_out,
														Size *len_out,
														ShCacheLoadHandle *handle);

extern void SharedCacheFinishLoad(ShCacheLoadHandle *handle,
								  const void *payload,
								  Size payload_len,
								  bool publish_ok);

extern void SharedCacheAbortLoad(ShCacheLoadHandle *handle);

extern void SharedCacheUpsert(ShCacheKind kind,
							  Oid db_id,
							  int16 cache_id,
							  uint32 obj_hash,
							  const void *key_bytes,
							  uint16 key_len,
							  const void *payload,
							  Size payload_len,
							  uint64 start_seq);

extern void SharedCacheGetStats(ShCacheStats *stats);

#endif							/* SHCACHE_H */
