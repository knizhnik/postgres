/*-------------------------------------------------------------------------
 *
 * shcache.c
 *	  Shared L2 cache for catalog and relation metadata and generic plans,
 *	  backed by DSA.
 *
 * The backend-local caches (catcache.c, relcache.c and the PartitionDesc
 * built by partdesc.c) are the first level ("L1").  This module is a second
 * level ("L2") shared by all backends of the cluster: on an L1 miss, a
 * backend may copy a serialized image of the object out of L2 instead of
 * scanning the system catalogs, and after scanning it publishes the image
 * for other backends.  L1 stays backend-local and lock-free on hits; callers
 * outside the cache modules still see ordinary HeapTuple and Relation
 * pointers.
 *
 * Cached kinds: positive catcache tuples (CATTUP) and non-empty ordered
 * catcache lists (CATLIST), including those of shared catalogs (with db_id
 * InvalidOid); relation descriptors (RELCACHE) and PartitionDescs (PARTDESC)
 * of user relations; and generic plans (PLAN), keyed by sharedplan.c.  System
 * catalogs and other shared relations, views, materialized views, foreign
 * tables, temporary relations, relations created or rewritten in the current
 * transaction, and relations with rules, triggers, row security or
 * non-built-in AMs keep their descriptors in L1 only (see
 * RelCacheIsShareable()).
 *
 * Visibility.  ROLLBACK sends no invalidations, so L2 must never contain
 * anything another backend could see as uncommitted.  SharedCacheCanUse()
 * therefore bypasses L2 while the backend has pending local invalidations
 * (uncommitted catalog changes), unread or partially dispatched shared
 * invalidations, a historic snapshot (until InvalidateSystemCaches() flushes
 * L1), or is in parallel mode.  Because commits, 2PC commits, inplace heap
 * updates and Hot Standby WAL replay expose catalog changes in ProcArray or
 * shared buffers before sinval messages finish entering SISeg, writers
 * bracket that window with shcache_ctl->inval_gap_count (with per-process
 * ownership tracked on PGPROC->shcacheInvalGapDepth and unwound on top-level
 * abort or ProcKill/AuxiliaryProcKill) so concurrent readers bypass L2 and
 * neither read stale entries nor publish pre-commit snapshots during the gap.
 * Hits re-verify the stamp, epochs, gap and pending-sinval state both after
 * copying the payload (once the partition lock is released) and again
 * immediately before linking the materialized entry into L1, so a copied hit
 * is never made reachable in a backend-local cache once the stamp or either
 * epoch has moved.  A loader samples an ShCacheStamp before
 * reading the catalogs and publishes only if inval_gap_count is zero, no
 * invalidation was queued or applied to L2 in between, and the cache epochs
 * did not move.
 *
 * Invalidation.  SIInsertDataEntries() runs in critical sections, so it never
 * touches L2.  Instead SISeg keeps a non-blocking virtual cursor
 * (shcacheNextMsgNum), and backends entering L2 drain pending messages under
 * shcache_ctl->inval_lock.  Point invalidations delete entries; database-wide
 * flushes (DROP DATABASE, non-shared catalog rewrites) purge only that
 * database's entries; shared catalog flushes, CLOG truncation, CatCList
 * flushes and sinval queue resets are O(1) bumps of global_epoch,
 * relcache_epoch or catlist_epoch.  Plan entries are not deleted when an
 * object they use changes: invalidations advance per-object, role or
 * plan-global epochs.  All functions of a database share one per-object epoch.
 * A lookup here rejects entries with an old plan-global epoch; sharedplan.c
 * compares the other two when it reads an entry.
 *
 * Memory.  Entries live in a DSA area rooted in a 256 kB in-place header in
 * fixed shared memory; when shared_cache_max_size starts at 0, buckets and the
 * DSA header are left uninitialized until shared_cache_max_size is raised at
 * reload (standalone backends request
 * no shared memory at all).  The hash table has 128
 * cacheline-aligned partitions of 512..8192 buckets (scaled from boot-time
 * shared_cache_max_size), each with its own LWLock, CLOCK hand, quota
 * (limit / 128) and size-class freelists that recycle freed blocks without
 * going back to dsa.c.  Past 75% of its quota a partition admits only a sample
 * of new entries, so a working set larger than the limit does not churn the
 * cache.
 *
 * Loading.  For multi-catalog builds (CATLIST, RELCACHE, PARTDESC) the first
 * backend to miss inserts a LOADING stub; others wait on the partition's
 * ConditionVariable for at most 10 ms, and never while they own a stub
 * themselves or hold any lock at or above ShareUpdateExclusiveLock or any
 * LWLock.  A stub left by an error is marked dead immediately by
 * SharedCacheAbortLoadOnError() inside callers' PG_CATCH() handlers (when no
 * LWLock is held) or at (sub)transaction abort / backend exit, and is freed
 * by the next scan of its bucket that may unlink entries.
 *
 * The limit.  The postmaster publishes shared_cache_max_size in shared
 * memory, and the first backend to use L2 after a change applies it.  The
 * memory of an idle cluster is released when L2 is next used, or when
 * SharedCacheGetStats() is called.
 *
 * Portions Copyright (c) 1996-2026, PostgreSQL Global Development Group
 * Portions Copyright (c) 1994, Regents of the University of California
 *
 * IDENTIFICATION
 *	  src/backend/utils/cache/shcache.c
 *
 *-------------------------------------------------------------------------
 */
#include "postgres.h"

#include "access/htup_details.h"
#include "access/parallel.h"
#include "access/transam.h"
#include "access/xact.h"
#include "access/xlogutils.h"
#include "catalog/binary_upgrade.h"
#include "catalog/catalog.h"
#include "common/hashfn.h"
#include "miscadmin.h"
#include "portability/instr_time.h"
#include "storage/condition_variable.h"
#include "storage/ipc.h"
#include "storage/lock.h"
#include "storage/lwlock.h"
#include "storage/proc.h"
#include "storage/procarray.h"
#include "storage/procnumber.h"
#include "storage/shmem.h"
#include "storage/sinval.h"
#include "storage/sinvaladt.h"
#include "storage/subsystems.h"
#include "utils/dsa.h"
#include "utils/guc_hooks.h"
#include "utils/injection_point.h"
#include "utils/inval.h"
#include "utils/memutils.h"
#include "utils/relcache.h"
#include "utils/resowner.h"
#include "utils/shcache.h"
#include "utils/snapmgr.h"
#include "utils/syscache.h"
#include "utils/wait_event.h"

/* GUC: soft limit on shared L2 cache size in kB (0 = disabled) */
int			shared_cache_max_size = 0;

#define SHCACHE_DSA_INIT_SIZE			(256 * 1024)

#define SHCACHE_NUM_PARTITIONS_LOG2		7
#define SHCACHE_NUM_PARTITIONS			(1 << SHCACHE_NUM_PARTITIONS_LOG2)	/* 128 */
#define SHCACHE_MIN_BUCKETS_PER_PART	512
#define SHCACHE_MAX_BUCKETS_PER_PART	8192

/* Max buckets visited per partition CLOCK eviction sweep (4 full passes for clock_ref <= 3) */
#define SHCACHE_EVICT_MAX_STEPS(ctl)	((ctl)->buckets_per_part * 4)

/* Minimum per-partition quota where strict per-partition budgeting applies */
#define SHCACHE_MIN_PART_QUOTA			(32 * 1024)

/* Max headroom freed in one partition sweep */
#define SHCACHE_EVICT_MAX_HEADROOM		(64 * 1024)

/* Max wait time (ms) on another backend's LOADING stub before loading locally */
#define SHCACHE_LOAD_WAIT_MS			10

/*
 * Entry state flags (protected by owning partition LW_EXCLUSIVE lock).
 * Valid combinations:
 *   SHCACHE_FLAG_VALID                         live cached entry
 *   SHCACHE_FLAG_LOADING                       active singleflight stub
 *   SHCACHE_FLAG_LOADING | SHCACHE_FLAG_INVALIDATED  active stub invalidated
 *                                              mid-load (waiters ignore it;
 *                                              owner unlinks and skips publish)
 *   SHCACHE_FLAG_INVALIDATED                   abandoned dead stub with no
 *                                              owner (unlinked by next scan)
 */
#define SHCACHE_FLAG_VALID				0x01
#define SHCACHE_FLAG_LOADING			0x02
#define SHCACHE_FLAG_INVALIDATED		0x04

typedef struct ShCacheEntry
{
	dsa_pointer next;			/* next entry in bucket chain */
	uint32		bucket_hash;	/* routing hash */
	uint8		kind;			/* ShCacheKind */
	uint8		flags;			/* SHCACHE_FLAG_* */
	int16		cache_id;		/* syscache ID (CATTUP/CATLIST) or 0 */
	uint16		key_len;		/* exact key bytes length */
	uint16		pad;
	pg_atomic_uint32 clock_ref; /* updated under LW_SHARED */
	Oid			db_id;			/* database OID, or InvalidOid if shared */
	uint32		obj_hash;		/* CatCache hashValue, relation OID, or plan
								 * key hash */
	ProcNumber	loader_proc;	/* backend owning SHCACHE_FLAG_LOADING */
	uint32		alloc_size;		/* bytes charged against shared_cache_max_size */
	uint32		data_len;		/* serialized payload length */
	uint64		global_epoch;	/* ctl->global_epoch when created */
	uint64		kind_epoch;		/* catlist, relcache or plan-global epoch when
								 * created */
} ShCacheEntry;

#define SHCACHE_ENTRY_KEY_OFFSET	MAXALIGN(sizeof(ShCacheEntry))
#define SHCACHE_ENTRY_KEY_PTR(e)	((char *) (e) + SHCACHE_ENTRY_KEY_OFFSET)
#define SHCACHE_ENTRY_DATA_OFFSET(key_len) \
	(SHCACHE_ENTRY_KEY_OFFSET + MAXALIGN((Size) (key_len)))
#define SHCACHE_ENTRY_DATA_PTR(e) \
	((char *) (e) + SHCACHE_ENTRY_DATA_OFFSET((e)->key_len))

#define SHCACHE_NUM_SIZE_CLASSES		11

#define SHCACHE_PLAN_EPOCH_MASK			(SHCACHE_PLAN_EPOCH_BUCKETS - 1)

typedef struct ShCachePartition
{
	LWLock		lock;
	ConditionVariable wait_cv;
	uint32		clock_hand;
	uint32		free_bytes;
	dsa_pointer garbage_head;
	dsa_pointer freelist[SHCACHE_NUM_SIZE_CLASSES];
	pg_atomic_uint64 bytes;
	pg_atomic_uint64 entries;
	pg_atomic_uint64 cat_hits;
	pg_atomic_uint64 cat_misses;
	pg_atomic_uint64 rel_hits;
	pg_atomic_uint64 rel_misses;
	pg_atomic_uint64 plan_hits;
	pg_atomic_uint64 plan_misses;
	pg_atomic_uint64 evictions;
}			pg_attribute_aligned(PG_CACHE_LINE_SIZE)
ShCachePartition;

StaticAssertDecl(sizeof(ShCachePartition) % PG_CACHE_LINE_SIZE == 0,
				 "ShCachePartition size must be a multiple of cache line size");

typedef struct SharedCacheShmemControl
{
	/* Read-mostly fields, isolated on their own cache line */
	void	   *raw_dsa_area;
	uint32		buckets_per_part;
	uint32		buckets_mask;
	pg_atomic_uint32 dsa_initialized;
	pg_atomic_uint32 config_limit;	/* postmaster's shared_cache_max_size */
	pg_atomic_uint32 applied_limit; /* config_limit last enforced */
	pg_atomic_uint32 disable_cleanup_pending;	/* dead stub, concurrent
												 * insert, or deferred
												 * dsa_trim left when
												 * disabling to 0 */
	char		inval_pad[PG_CACHE_LINE_SIZE];

	/* Invalidation state modified by commits, DDL, and L2 drains */
	LWLock		inval_lock;
	pg_atomic_uint32 inval_gap_count;	/* commits/inplace updates visible
										 * before their sinvals are queued */
	pg_atomic_uint64 drain_seq; /* bumped before each batch, reset, purge, or
								 * disable */
	pg_atomic_uint64 invals;
	pg_atomic_uint64 global_epoch;
	pg_atomic_uint64 relcache_epoch;
	pg_atomic_uint64 plan_global_epoch;
	pg_atomic_uint64 plan_role_epoch;
	pg_atomic_uint64 plan_dep_epoch[SHCACHE_PLAN_EPOCH_BUCKETS];
	pg_atomic_uint64 catlist_epoch[SysCacheSize];
	ShCachePartition parts[SHCACHE_NUM_PARTITIONS];
	dsa_pointer buckets[FLEXIBLE_ARRAY_MEMBER];
} SharedCacheShmemControl;

static SharedCacheShmemControl *shcache_ctl = NULL;
static dsa_area *shcache_dsa = NULL;
static bool shcache_callbacks_registered = false;
static bool shcache_historic_tainted = false;

/*
 * true while this backend owns a LOADING stub; suppresses nested LOADING
 * stubs and waits on other backends' LOADING stubs (nested L2 lookups still
 * probe L2 and serve hits normally)
 */
static bool shcache_loading = false;
static uint32 shcache_admit_sample = 0;

static const uint32 shcache_size_classes[SHCACHE_NUM_SIZE_CLASSES] = {
	64, 128, 256, 512, 1024, 2048, 4096, 8192, 16384, 24576, 32768
};

/* LOADING stub owned by this backend, released on (sub)abort and at exit */
typedef struct ShCacheProcStub
{
	bool		active;
	SubTransactionId subid;		/* subtransaction that created the stub */
	uint32		bucket_hash;
	dsa_pointer stub_dp;
} ShCacheProcStub;

static ShCacheProcStub shcache_proc_stub = {false, InvalidSubTransactionId, 0, InvalidDsaPointer};

/* DSA block allocated by this backend but not yet linked or freed */
static dsa_pointer shcache_pending_alloc = InvalidDsaPointer;

/* Partition whose wait_cv needs a broadcast once part->lock is released */
static int	shcache_pending_broadcast_part = -1;

static void SharedCacheShmemRequest(void *arg);
static void SharedCacheShmemInit(void *arg);
static bool ShCacheEnsureAttached(void);
static void ShCacheReleaseStubOnExit(int code, Datum arg);
static void ShCacheDetachOnExit(int code, Datum arg);
static void ShCacheReleaseProcStub(void);
static void ShCacheXactCallback(XactEvent event, void *arg);
static void ShCacheSubXactCallback(SubXactEvent event, SubTransactionId mySubid,
								   SubTransactionId parentSubid, void *arg);
static void ShCacheEnforceLimit(void);
static void ShCacheEvictPartitionLocked(uint32 part_idx, uint64 part_target_bytes);

const ShmemCallbacks SharedCacheShmemCallbacks = {
	.request_fn = SharedCacheShmemRequest,
	.init_fn = SharedCacheShmemInit,
};

static inline Size
shcache_dsa_init_size(void)
{
	Size		sz = SHCACHE_DSA_INIT_SIZE;

	Assert(dsa_minimum_size() <= sz);
	return MAXALIGN(sz);
}

/*
 * Hard DSA ceiling covering shared_cache_max_size plus DSA segment metadata,
 * superblock fragmentation, and per-partition freelists.  When disabled (0),
 * pin the ceiling at the in-place header so no external DSM segments are
 * created.
 */
static inline Size
ShCacheDsaSizeLimit(uint64 limit_bytes)
{
	uint64		slack;
	uint64		total;

	if (limit_bytes == 0)
		return shcache_dsa_init_size();

	slack = Max(limit_bytes / 2, (uint64) (4 * 1024 * 1024));
	if (limit_bytes > PG_UINT64_MAX - slack)
		total = PG_UINT64_MAX;
	else
		total = limit_bytes + slack;

	if (total > SIZE_MAX)
		return SIZE_MAX;

	return (Size) Max(total, (uint64) shcache_dsa_init_size());
}

static inline uint32
ShCacheComputeBucketsPerPart(void)
{
	uint64		total_buckets;
	uint32		bpp;

	if (shared_cache_max_size <= 0)
		return SHCACHE_MIN_BUCKETS_PER_PART;

	/*
	 * Target roughly one bucket per kB of boot-time limit, clamped to
	 * 512..8192
	 */
	total_buckets = (uint64) shared_cache_max_size;
	bpp = SHCACHE_MIN_BUCKETS_PER_PART;
	while (bpp < SHCACHE_MAX_BUCKETS_PER_PART &&
		   (uint64) bpp * SHCACHE_NUM_PARTITIONS < total_buckets)
		bpp <<= 1;

	return bpp;
}

static inline Size
ShCacheControlHeaderSize(uint32 buckets_per_part)
{
	return MAXALIGN(offsetof(SharedCacheShmemControl, buckets) +
					(Size) SHCACHE_NUM_PARTITIONS * buckets_per_part * sizeof(dsa_pointer));
}

static Size
SharedCacheShmemSize(void)
{
	Size		sz;

	sz = ShCacheControlHeaderSize(ShCacheComputeBucketsPerPart());
	sz = add_size(sz, shcache_dsa_init_size());
	return sz;
}

static void
SharedCacheShmemRequest(void *arg)
{
	/*
	 * Standalone backends and initdb never attach L2; skip reserving fixed
	 * shared memory outside postmaster clusters.
	 */
	if (!IsPostmasterEnvironment)
		return;

	ShmemRequestStruct(.name = "Shared Metadata Cache",
					   .size = SharedCacheShmemSize(),
					   .ptr = (void **) &shcache_ctl,
		);
}

static void
ShCacheInitDsaLocked(SharedCacheShmemControl *ctl, uint32 limit_kb)
{
	MemoryContext oldcxt;
	ResourceOwner oldowner;
	dsa_area   *dsa;

	memset(ctl->buckets, 0,
		   (Size) SHCACHE_NUM_PARTITIONS * ctl->buckets_per_part * sizeof(dsa_pointer));

	oldcxt = MemoryContextSwitchTo(TopMemoryContext);
	oldowner = CurrentResourceOwner;
	CurrentResourceOwner = NULL;
	dsa = dsa_create_in_place(ctl->raw_dsa_area,
							  shcache_dsa_init_size(),
							  LWTRANCHE_SHCACHE_DSA, NULL);
	CurrentResourceOwner = oldowner;
	MemoryContextSwitchTo(oldcxt);

	dsa_set_size_limit(dsa, ShCacheDsaSizeLimit((uint64) limit_kb * 1024));
	dsa_pin(dsa);
	dsa_detach(dsa);

	pg_atomic_write_u32(&ctl->applied_limit, limit_kb);
	pg_write_barrier();
	pg_atomic_write_u32(&ctl->dsa_initialized, 1);
}

static bool
ShCacheEnsureInitialized(void)
{
	uint32		limit_kb;

	if (likely(pg_atomic_read_u32(&shcache_ctl->dsa_initialized) != 0))
	{
		pg_read_barrier();
		return true;
	}

	if (LWLockHoldingAny() || CritSectionCount > 0)
		return false;

	LWLockAcquire(&shcache_ctl->inval_lock, LW_EXCLUSIVE);
	if (pg_atomic_read_u32(&shcache_ctl->dsa_initialized) == 0)
	{
		limit_kb = pg_atomic_read_u32(&shcache_ctl->config_limit);
		if (limit_kb == 0)
		{
			LWLockRelease(&shcache_ctl->inval_lock);
			return false;
		}
		ShCacheInitDsaLocked(shcache_ctl, limit_kb);
	}
	LWLockRelease(&shcache_ctl->inval_lock);
	return true;
}

static void
SharedCacheShmemInit(void *arg)
{
	SharedCacheShmemControl *ctl = shcache_ctl;
	uint32		buckets_per_part;
	Size		ctrl_sz;

	if (ctl == NULL)
		return;

	buckets_per_part = ShCacheComputeBucketsPerPart();
	ctrl_sz = ShCacheControlHeaderSize(buckets_per_part);

	/* Leave buckets[] and raw_dsa_area untouched while L2 starts disabled */
	memset(ctl, 0, offsetof(SharedCacheShmemControl, buckets));
	LWLockInitialize(&ctl->inval_lock, LWTRANCHE_SHCACHE_INVAL);

	ctl->buckets_per_part = buckets_per_part;
	ctl->buckets_mask = buckets_per_part - 1;
	ctl->raw_dsa_area = (char *) ctl + ctrl_sz;

	pg_atomic_init_u32(&ctl->dsa_initialized, 0);
	pg_atomic_init_u32(&ctl->config_limit, (uint32) Max(shared_cache_max_size, 0));
	pg_atomic_init_u32(&ctl->applied_limit, (uint32) Max(shared_cache_max_size, 0));
	pg_atomic_init_u32(&ctl->disable_cleanup_pending, 0);
	pg_atomic_init_u32(&ctl->inval_gap_count, 0);
	pg_atomic_init_u64(&ctl->drain_seq, 0);
	pg_atomic_init_u64(&ctl->invals, 0);
	pg_atomic_init_u64(&ctl->global_epoch, 1);
	pg_atomic_init_u64(&ctl->relcache_epoch, 1);
	pg_atomic_init_u64(&ctl->plan_global_epoch, 1);
	pg_atomic_init_u64(&ctl->plan_role_epoch, 1);

	for (int i = 0; i < SHCACHE_PLAN_EPOCH_BUCKETS; i++)
		pg_atomic_init_u64(&ctl->plan_dep_epoch[i], 1);

	for (int i = 0; i < SysCacheSize; i++)
		pg_atomic_init_u64(&ctl->catlist_epoch[i], 1);

	for (int i = 0; i < SHCACHE_NUM_PARTITIONS; i++)
	{
		LWLockInitialize(&ctl->parts[i].lock, LWTRANCHE_SHCACHE_HASH);
		ConditionVariableInit(&ctl->parts[i].wait_cv);
		ctl->parts[i].clock_hand = 0;
		ctl->parts[i].free_bytes = 0;
		ctl->parts[i].garbage_head = InvalidDsaPointer;
		for (int c = 0; c < SHCACHE_NUM_SIZE_CLASSES; c++)
			ctl->parts[i].freelist[c] = InvalidDsaPointer;
		pg_atomic_init_u64(&ctl->parts[i].bytes, 0);
		pg_atomic_init_u64(&ctl->parts[i].entries, 0);
		pg_atomic_init_u64(&ctl->parts[i].cat_hits, 0);
		pg_atomic_init_u64(&ctl->parts[i].cat_misses, 0);
		pg_atomic_init_u64(&ctl->parts[i].rel_hits, 0);
		pg_atomic_init_u64(&ctl->parts[i].rel_misses, 0);
		pg_atomic_init_u64(&ctl->parts[i].plan_hits, 0);
		pg_atomic_init_u64(&ctl->parts[i].plan_misses, 0);
		pg_atomic_init_u64(&ctl->parts[i].evictions, 0);
	}

	if (shared_cache_max_size > 0)
		ShCacheInitDsaLocked(ctl, (uint32) shared_cache_max_size);
}

static bool
ShCacheEnsureAttached(void)
{
	MemoryContext oldcxt;
	dsa_area   *dsa;

	/*
	 * Startup process (InRecovery / AmStartupProcess()) never attaches to
	 * dynamic DSA segments; Hot Standby query backends have InRecovery ==
	 * false and use L2 normally.
	 */
	if (proc_exit_inprogress || shmem_exit_inprogress ||
		InRecovery || AmStartupProcess())
		return false;

	if (likely(shcache_dsa != NULL))
		return true;

	if (shcache_ctl == NULL || !IsUnderPostmaster ||
		!shcache_callbacks_registered)
		return false;

	if (pg_atomic_read_u32(&shcache_ctl->dsa_initialized) == 0)
	{
		if (pg_atomic_read_u32(&shcache_ctl->config_limit) == 0 ||
			!ShCacheEnsureInitialized())
			return false;
	}
	pg_read_barrier();

	/*
	 * Nothing may fail between the attach, which bumps the refcount of the
	 * shared DSA control block, and setting shcache_dsa: ShCacheDetachOnExit
	 * releases the refcount only when shcache_dsa is set.
	 */
	oldcxt = MemoryContextSwitchTo(TopMemoryContext);
	dsa = dsa_attach_in_place(shcache_ctl->raw_dsa_area, NULL);
	MemoryContextSwitchTo(oldcxt);
	shcache_dsa = dsa;
	dsa_pin_mapping(dsa);

	return true;
}

/*
 * Register the backend's exit and transaction callbacks.  Called once from
 * InitPostgres(), right after ShutdownPostgres is registered, so that these
 * run first at exit, before the transaction is aborted.
 *
 * They must not be registered lazily from a lookup: a cache miss can happen
 * inside a PG_ENSURE_ERROR_CLEANUP block, and cancel_before_shmem_exit() then
 * fails because our callbacks are no longer the most recent entries.
 */
void
SharedCacheInitBackend(void)
{
	if (shcache_callbacks_registered || shcache_ctl == NULL)
		return;

	before_shmem_exit(ShCacheDetachOnExit, (Datum) 0);
	before_shmem_exit(ShCacheReleaseStubOnExit, (Datum) 0);
	RegisterXactCallback(ShCacheXactCallback, NULL);
	RegisterSubXactCallback(ShCacheSubXactCallback, NULL);
	shcache_callbacks_registered = true;
}

static inline uint32
ShCacheComputeBucketHash(ShCacheKind kind, Oid db_id, int16 cache_id, uint32 obj_hash)
{
	uint32		h;

	h = murmurhash32(((uint32) kind << 24) ^ ((uint32) (uint16) cache_id));
	h = hash_combine(h, murmurhash32((uint32) db_id));
	h = hash_combine(h, murmurhash32(obj_hash));
	return h;
}

static inline uint32
ShCachePartIdx(uint32 bucket_hash)
{
	return bucket_hash & (SHCACHE_NUM_PARTITIONS - 1);
}

static inline uint32
ShCacheBucketIdx(uint32 bucket_hash)
{
	return (bucket_hash >> SHCACHE_NUM_PARTITIONS_LOG2) & shcache_ctl->buckets_mask;
}

static inline dsa_pointer *
ShCacheBucketPtr(SharedCacheShmemControl *ctl, uint32 part_idx, uint32 bucket_idx)
{
	Assert(part_idx < SHCACHE_NUM_PARTITIONS);
	Assert(bucket_idx < ctl->buckets_per_part);
	return &ctl->buckets[(Size) part_idx * ctl->buckets_per_part + bucket_idx];
}

/*
 * The limit in effect.  Backends process a reload at different times, so
 * the postmaster's value is published in shared memory and used by all of
 * them; a backend's own shared_cache_max_size may lag behind.
 */
static inline uint64
ShCacheLimitBytes(void)
{
	return (uint64) pg_atomic_read_u32(&shcache_ctl->config_limit) * 1024;
}

void
assign_shared_cache_max_size(int newval, void *extra)
{
	/*
	 * Only the postmaster publishes the value.  A child restoring GUCs at
	 * startup could otherwise publish a stale one.
	 */
	if (!IsUnderPostmaster && shcache_ctl != NULL)
		pg_atomic_write_u32(&shcache_ctl->config_limit, (uint32) Max(newval, 0));
}

static inline uint64
ShCacheCurrentKindEpoch(ShCacheKind kind, int16 cache_id)
{
	switch (kind)
	{
		case SHCACHE_KIND_CATTUP:
			return 1;
		case SHCACHE_KIND_CATLIST:
			Assert(cache_id >= 0 && cache_id < SysCacheSize);
			return pg_atomic_read_u64(&shcache_ctl->catlist_epoch[cache_id]);
		case SHCACHE_KIND_RELCACHE:
		case SHCACHE_KIND_PARTDESC:
			return pg_atomic_read_u64(&shcache_ctl->relcache_epoch);
		case SHCACHE_KIND_PLAN:
			return pg_atomic_read_u64(&shcache_ctl->plan_global_epoch);
	}
	return 1;
}

static inline const char *
ShCacheHandleKeyPtr(const ShCacheLoadHandle *handle)
{
	return handle->key_alloc ? handle->key_alloc : handle->key_inline;
}

static inline void
ShCacheFreeHandleKey(ShCacheLoadHandle *handle)
{
	if (handle->key_alloc != NULL)
	{
		pfree(handle->key_alloc);
		handle->key_alloc = NULL;
	}
}

static inline void
ShCacheRecordHit(ShCachePartition *part, ShCacheKind kind)
{
	if (kind == SHCACHE_KIND_CATTUP || kind == SHCACHE_KIND_CATLIST)
		pg_atomic_fetch_add_u64(&part->cat_hits, 1);
	else if (kind == SHCACHE_KIND_PLAN)
		pg_atomic_fetch_add_u64(&part->plan_hits, 1);
	else
		pg_atomic_fetch_add_u64(&part->rel_hits, 1);
}

static inline void
ShCacheRecordMiss(ShCachePartition *part, ShCacheKind kind)
{
	if (kind == SHCACHE_KIND_CATTUP || kind == SHCACHE_KIND_CATLIST)
		pg_atomic_fetch_add_u64(&part->cat_misses, 1);
	else if (kind == SHCACHE_KIND_PLAN)
		pg_atomic_fetch_add_u64(&part->plan_misses, 1);
	else
		pg_atomic_fetch_add_u64(&part->rel_misses, 1);
}

/*
 * Higher-cost entries (PartitionDesc, RelCacheImage, Plan, CatCList) get
 * higher CLOCK retention counts so one-off CatCTup scans cannot displace them
 * when L2 is smaller than the total metadata working set.
 */
static inline uint8
ShCacheInitialClockRef(ShCacheKind kind)
{
	switch (kind)
	{
		case SHCACHE_KIND_PARTDESC:
		case SHCACHE_KIND_RELCACHE:
		case SHCACHE_KIND_PLAN:
			return 3;
		case SHCACHE_KIND_CATLIST:
			return 2;
		case SHCACHE_KIND_CATTUP:
			return 1;
	}
	return 1;
}

static inline uint8
ShCacheHitClockRef(ShCacheKind kind)
{
	switch (kind)
	{
		case SHCACHE_KIND_PARTDESC:
		case SHCACHE_KIND_RELCACHE:
		case SHCACHE_KIND_PLAN:
			return 3;
		case SHCACHE_KIND_CATLIST:
		case SHCACHE_KIND_CATTUP:
			return 2;
	}
	return 2;
}

static inline void
ShCachePartAddUsageLocked(ShCachePartition *part, uint64 add_bytes, uint64 add_entries)
{
	pg_atomic_write_u64(&part->bytes, pg_atomic_read_u64(&part->bytes) + add_bytes);
	pg_atomic_write_u64(&part->entries, pg_atomic_read_u64(&part->entries) + add_entries);
}

static inline void
ShCachePartSubUsageLocked(ShCachePartition *part, uint64 sub_bytes, uint64 sub_entries)
{
	uint64		cur_b = pg_atomic_read_u64(&part->bytes);
	uint64		cur_e = pg_atomic_read_u64(&part->entries);

	pg_atomic_write_u64(&part->bytes, cur_b >= sub_bytes ? cur_b - sub_bytes : 0);
	pg_atomic_write_u64(&part->entries, cur_e >= sub_entries ? cur_e - sub_entries : 0);
}

static uint64
ShCacheTotalBytes(void)
{
	uint64		sum = 0;

	for (int i = 0; i < SHCACHE_NUM_PARTITIONS; i++)
		sum += pg_atomic_read_u64(&shcache_ctl->parts[i].bytes);
	return sum;
}

/*
 * Round an entry allocation size up to one of the freelist size classes, so
 * blocks freed in a partition can be reused for any entry of the same class
 * under part->lock, without going back to dsa.c.  Classes up to 8 kB match
 * dsa.c's own size classes; 16, 24 and 32 kB blocks are dsa.c "large"
 * allocations, which this rounding keeps reusable as well.
 */
static inline int
ShCacheRoundSizeClass(Size raw_sz, Size *rounded_out)
{
	for (int c = 0; c < SHCACHE_NUM_SIZE_CLASSES; c++)
	{
		if (raw_sz <= shcache_size_classes[c])
		{
			*rounded_out = shcache_size_classes[c];
			return c;
		}
	}
	*rounded_out = raw_sz;
	return -1;
}

static inline int
ShCacheExactSizeClass(uint32 alloc_sz)
{
	for (int c = 0; c < SHCACHE_NUM_SIZE_CLASSES; c++)
	{
		if (alloc_sz == shcache_size_classes[c])
			return c;
	}
	return -1;
}

static inline uint32
ShCacheMaxPartFreeBytes(void)
{
	uint64		part_quota = ShCacheLimitBytes() / SHCACHE_NUM_PARTITIONS;

	if (part_quota < SHCACHE_MIN_PART_QUOTA)
		return 0;
	return (uint32) Min(part_quota / 8, (uint64) (64 * 1024));
}

static inline void
ShCacheQueueGarbageLocked(ShCachePartition *part, dsa_pointer dp, void *addr)
{
	*(dsa_pointer *) addr = part->garbage_head;
	part->garbage_head = dp;
}

/*
 * Return blocks queued on part->garbage_head to the DSA allocator while
 * holding part->lock exclusively.  dsa_get_address() and dsa_free() may fail
 * to attach a DSM segment created by another backend; advancing garbage_head
 * immediately after reading each node's next pointer keeps remaining blocks
 * queued without ever retrying dsa_free() on a partially freed block.
 */
static void
ShCacheFlushGarbageLocked(ShCachePartition *part)
{
	while (DsaPointerIsValid(part->garbage_head))
	{
		dsa_pointer dp = part->garbage_head;
		dsa_pointer next = *(dsa_pointer *) dsa_get_address(shcache_dsa, dp);

		part->garbage_head = next;
		dsa_free(shcache_dsa, dp);
	}
}

static void
ShCacheFreeBlockLocked(ShCachePartition *part, dsa_pointer dp, void *addr,
					   uint32 alloc_sz, uint32 max_free_bytes)
{
	int			cls = ShCacheExactSizeClass(alloc_sz);

	if (cls >= 0 && part->free_bytes + alloc_sz <= max_free_bytes)
	{
		*(dsa_pointer *) addr = part->freelist[cls];
		part->freelist[cls] = dp;
		part->free_bytes += alloc_sz;
		return;
	}
	ShCacheQueueGarbageLocked(part, dp, addr);
}

static void
ShCacheDrainFreelistLocked(ShCachePartition *part)
{
	/*
	 * dsa_get_address() and dsa_free() can fail to map a segment, so keep the
	 * list consistent after every node.
	 */
	for (int c = 0; c < SHCACHE_NUM_SIZE_CLASSES; c++)
	{
		while (DsaPointerIsValid(part->freelist[c]))
		{
			dsa_pointer dp = part->freelist[c];
			dsa_pointer next = *(dsa_pointer *) dsa_get_address(shcache_dsa, dp);

			part->freelist[c] = next;
			part->free_bytes -= shcache_size_classes[c];
			dsa_free(shcache_dsa, dp);
		}
	}
	Assert(part->free_bytes == 0);
}

/*
 * Free an entry the caller has just unlinked from its bucket.  The usage
 * counters are updated per entry, so that they stay right if a later step
 * of the caller's scan fails.  Because e is already mapped, queueing the
 * block onto the size-class freelist or garbage_head cannot throw ERROR.
 * Returns false for a dead stub, which was never counted.
 */
static bool
ShCacheFreeEntryLocked(ShCachePartition *part, dsa_pointer dp, ShCacheEntry *e)
{
	uint32		alloc_size = e->alloc_size;
	bool		valid = (e->flags & SHCACHE_FLAG_VALID) != 0;

	if (valid)
		ShCachePartSubUsageLocked(part, alloc_size, 1);
	ShCacheFreeBlockLocked(part, dp, e, alloc_size, ShCacheMaxPartFreeBytes());
	return valid;
}

static void
ShCacheFlushPendingBroadcast(void)
{
	if (shcache_pending_broadcast_part >= 0 && shcache_ctl != NULL)
	{
		int			pidx = shcache_pending_broadcast_part;

		shcache_pending_broadcast_part = -1;
		ConditionVariableBroadcast(&shcache_ctl->parts[pidx].wait_cv);
	}
}

/*
 * After an error or at exit, give up this backend's LOADING stub.  The stub
 * is marked dead (neither VALID nor LOADING) and waiters are woken, so later
 * lookups ignore it.  The next scan of its bucket that unlinks dead stubs
 * frees it.
 *
 * This runs during abort and exit, so it does not walk the bucket chain:
 * mapping a segment another backend created could fail.  The stub itself is
 * in a segment this backend allocated from, so it is mapped.
 */
static void
ShCacheReleaseProcStub(void)
{
	ShCachePartition *part;
	ShCacheEntry *stub;
	dsa_pointer stub_dp;

	shcache_loading = false;

	/*
	 * SharedCacheFinishLoad() sets shcache_pending_broadcast_part when it
	 * moves our stub to part->garbage_head.  If it is still set, that call
	 * was interrupted before it could trim, and the stub is no longer active,
	 * so request the cleanup here when L2 is disabled.
	 */
	if (shcache_pending_broadcast_part >= 0 && shcache_ctl != NULL &&
		pg_atomic_read_u32(&shcache_ctl->config_limit) == 0)
		pg_atomic_write_u32(&shcache_ctl->disable_cleanup_pending, 1);
	ShCacheFlushPendingBroadcast();
	if (!shcache_proc_stub.active || shcache_dsa == NULL || shcache_ctl == NULL)
		return;

	part = &shcache_ctl->parts[ShCachePartIdx(shcache_proc_stub.bucket_hash)];
	stub_dp = shcache_proc_stub.stub_dp;

	LWLockAcquire(&part->lock, LW_EXCLUSIVE);
	stub = (ShCacheEntry *) dsa_get_address(shcache_dsa, stub_dp);
	Assert(stub->flags & SHCACHE_FLAG_LOADING);
	stub->flags = SHCACHE_FLAG_INVALIDATED;
	if (pg_atomic_read_u32(&shcache_ctl->config_limit) == 0)
		pg_atomic_write_u32(&shcache_ctl->disable_cleanup_pending, 1);
	shcache_proc_stub.active = false;
	shcache_proc_stub.stub_dp = InvalidDsaPointer;
	LWLockRelease(&part->lock);

	ConditionVariableBroadcast(&part->wait_cv);
}

/*
 * When shared_cache_max_size was dropped to 0 concurrently with freeing a stub
 * or pre-allocation, ShCacheEnforceLimit() may have already recorded
 * applied_limit = 0 before the free ran.  Trim empty external DSM segments now
 * when safe, or set disable_cleanup_pending so an eligible caller sweeps.
 *
 * Pass request_sweep = true when a new entry may have been inserted into L2
 * concurrently with a drop to 0, so a partition sweep evicts it rather than
 * relying solely on dsa_trim().
 */
static void
ShCacheMaybeTrimDisabled(bool request_sweep)
{
	if (shcache_ctl == NULL ||
		pg_atomic_read_u32(&shcache_ctl->config_limit) != 0)
		return;

	if (request_sweep)
		pg_atomic_write_u32(&shcache_ctl->disable_cleanup_pending, 1);

	if (!proc_exit_inprogress && !shmem_exit_inprogress &&
		!LWLockHoldingAny() && CritSectionCount == 0)
		dsa_trim(shcache_dsa);
	else
		pg_atomic_write_u32(&shcache_ctl->disable_cleanup_pending, 1);
}

/*
 * Free a DSA block that was allocated but not linked into a bucket yet.  This
 * runs after ShCacheReleaseProcStub(), so waiters are already released when
 * dsa_free() runs; it may need to map a segment another backend created.
 */
static void
ShCacheFreePendingAlloc(void)
{
	if (DsaPointerIsValid(shcache_pending_alloc) && shcache_dsa != NULL)
	{
		dsa_pointer dp = shcache_pending_alloc;

		shcache_pending_alloc = InvalidDsaPointer;
		dsa_free(shcache_dsa, dp);
		ShCacheMaybeTrimDisabled(false);
	}
}

/*
 * Unwind any inval gap counts owned by MyProc if an ERROR or FATAL aborted
 * post-visibility commit/replay cleanup before sinvals finished being queued.
 * Because the catalog change may already be visible to other backends while
 * its sinval messages were never sent, expire all L2 entries and in-flight
 * load stamps before releasing inval_gap_count.
 *
 * Tracked on PGPROC and cleared both on top-level abort and in ProcKill /
 * AuxiliaryProcKill so an abnormal exit never strands inval_gap_count > 0.
 */
static void
ShCacheUnwindInvalGap(void)
{
	uint32		depth;

	if (MyProc == NULL)
		return;

	depth = MyProc->shcacheInvalGapDepth;
	if (depth == 0)
		return;

	MyProc->shcacheInvalGapDepth = 0;
	if (shcache_ctl != NULL)
	{
		pg_atomic_fetch_add_u64(&shcache_ctl->drain_seq, 1);
		pg_atomic_fetch_add_u64(&shcache_ctl->global_epoch, 1);
		pg_atomic_fetch_add_u64(&shcache_ctl->invals, 1);
		SIForceAllBackendsReset();
		pg_atomic_fetch_sub_u32(&shcache_ctl->inval_gap_count, depth);
	}
}

void
SharedCacheProcExitCleanup(void)
{
	ShCacheUnwindInvalGap();
}

/* Give up everything this backend has in flight after an abort or at exit */
static void
ShCacheAbandonLoads(void)
{
	ShCacheUnwindInvalGap();
	ShCacheReleaseProcStub();
	ShCacheFreePendingAlloc();
}

/*
 * AbortTransaction() and AbortSubTransaction() release all LWLocks before
 * calling these, so taking the partition lock is safe.  Loads never span a
 * commit, so at commit there is nothing left to release.
 */
static void
ShCacheXactCallback(XactEvent event, void *arg)
{
	switch (event)
	{
		case XACT_EVENT_ABORT:
		case XACT_EVENT_PARALLEL_ABORT:
			ShCacheAbandonLoads();
			break;
		case XACT_EVENT_COMMIT:
		case XACT_EVENT_PARALLEL_COMMIT:
		case XACT_EVENT_PREPARE:
			Assert(!shcache_proc_stub.active &&
				   !DsaPointerIsValid(shcache_pending_alloc));
			ShCacheReleaseProcStub();
			ShCacheFreePendingAlloc();
			break;
		default:
			break;
	}
}

static void
ShCacheSubXactCallback(SubXactEvent event, SubTransactionId mySubid,
					   SubTransactionId parentSubid, void *arg)
{
	if (event == SUBXACT_EVENT_ABORT_SUB)
	{
		/*
		 * Do not unwind inval_gap_count on subtransaction abort: the gap is
		 * entered only at top-level commit, prepared commit, inplace update,
		 * DB purge, and WAL redo, so unwinding here could drop an enclosing
		 * gap early.
		 */
		/* An outer subtransaction's stub stays, as its load is still running */
		ShCacheFlushPendingBroadcast();
		if (shcache_proc_stub.active && shcache_proc_stub.subid == mySubid)
			ShCacheReleaseProcStub();
		ShCacheFreePendingAlloc();
	}
	else if (event == SUBXACT_EVENT_COMMIT_SUB &&
			 shcache_proc_stub.active && shcache_proc_stub.subid == mySubid)
		shcache_proc_stub.subid = parentSubid;
}

/*
 * Runs before ShutdownPostgres() aborts the transaction (see
 * SharedCacheInitBackend()).  shmem_exit() has already released LWLocks held
 * at that point, but callbacks registered after ours run first, and an
 * ensure block may still hold some, so release any remaining ones here.  A
 * condition variable sleep may also still be queued on part->wait_cv; cancel
 * it so that this backend is removed from the wait list before we abandon the
 * load.
 *
 * Note: do NOT unwind inval_gap_count here!  ShutdownPostgres() has not yet
 * removed our XID from ProcArray; ShCacheXactCallback(XACT_EVENT_ABORT) and
 * SharedCacheProcExitCleanup() unwind the gap only after ProcArray cleanup.
 */
static void
ShCacheReleaseStubOnExit(int code, Datum arg)
{
	ConditionVariableCancelSleep();
	LWLockReleaseAll();
	ShCacheReleaseProcStub();
	ShCacheFreePendingAlloc();
}

/* Separate from ShCacheReleaseStubOnExit, so that it runs even if that fails */
static void
ShCacheDetachOnExit(int code, Datum arg)
{
	if (shcache_dsa != NULL)
	{
		dsa_detach(shcache_dsa);
		shcache_dsa = NULL;
		dsa_release_in_place(shcache_ctl->raw_dsa_area);
	}
}

void
SharedCacheEnterInvalGap(void)
{
	if (shcache_ctl == NULL || MyProc == NULL)
		return;

	pg_atomic_fetch_add_u32(&shcache_ctl->inval_gap_count, 1);
	MyProc->shcacheInvalGapDepth++;
}

void
SharedCacheExitInvalGap(void)
{
	if (shcache_ctl == NULL || MyProc == NULL ||
		MyProc->shcacheInvalGapDepth == 0)
		return;

	MyProc->shcacheInvalGapDepth--;
	pg_atomic_fetch_sub_u32(&shcache_ctl->inval_gap_count, 1);
}

void
SharedCacheInvalidateAll(void)
{
	if (shcache_ctl == NULL ||
		pg_atomic_read_u32(&shcache_ctl->dsa_initialized) == 0)
		return;

	pg_atomic_fetch_add_u64(&shcache_ctl->drain_seq, 1);
	pg_atomic_fetch_add_u64(&shcache_ctl->global_epoch, 1);
	pg_atomic_fetch_add_u64(&shcache_ctl->invals, 1);
	SharedInvalidBumpTotalSeq();
}

void
SharedCacheMarkHistoricTaint(void)
{
	shcache_historic_tainted = true;
}

void
SharedCacheClearHistoricTaint(void)
{
	shcache_historic_tainted = false;
}

/*
 * Ensure HEAP_XMIN_COMMITTED is set on a tuple header before publishing it to
 * L2 so readers (e.g. check_safe_enum_use) never probe CLOG after truncation.
 * Guards any CLOG lookup with XactTruncationLock + oldestClogXid, returning
 * false if the tuple's commit status cannot be verified safely.
 */
bool
SharedCacheEnsureTupleHintCommitted(HeapTupleHeader tup_hdr)
{
	TransactionId raw_xmin;
	bool		committed = false;

	if (HeapTupleHeaderXminCommitted(tup_hdr) ||
		HeapTupleHeaderXminFrozen(tup_hdr))
		return true;

	raw_xmin = HeapTupleHeaderGetRawXmin(tup_hdr);
	if (!TransactionIdIsNormal(raw_xmin))
	{
		tup_hdr->t_infomask |= HEAP_XMIN_COMMITTED;
		return true;
	}
	if (TransactionIdIsCurrentTransactionId(raw_xmin) ||
		TransactionIdIsInProgress(raw_xmin))
		return false;

	LWLockAcquire(XactTruncationLock, LW_SHARED);
	if (!TransactionIdPrecedes(raw_xmin, TransamVariables->oldestClogXid))
		committed = TransactionIdDidCommit(raw_xmin);
	LWLockRelease(XactTruncationLock);

	if (committed)
	{
		tup_hdr->t_infomask |= HEAP_XMIN_COMMITTED;
		return true;
	}
	return false;
}

/*
 * True while L2 is configured, or disabled via SIGHUP but not yet torn down
 * (applied_limit still nonzero).
 */
bool
SharedCacheIsActive(void)
{
	return shcache_ctl != NULL &&
		(pg_atomic_read_u32(&shcache_ctl->config_limit) != 0 ||
		 pg_atomic_read_u32(&shcache_ctl->applied_limit) != 0);
}

/*
 * Check whether this backend may read from or publish to the shared L2 cache.
 *
 * Cheap context/eligibility checks run first so ineligible callers (startup,
 * bootstrap, non-transaction, critical section, LWLock-holding, parallel
 * workers) never attach to shcache_dsa or enforce limits.  Eligible backends
 * apply any pending config_limit or disable_cleanup_pending transition before
 * testing ShCacheLimitBytes() == 0, because lowering shared_cache_max_size to
 * 0 still requires one ShCacheEnforceLimit() sweep to drain L2.
 */
bool
SharedCacheCanUse(void)
{
	/*
	 * InRecovery and AmStartupProcess() exclude only the startup process; Hot
	 * Standby query backends run with InRecovery == false and actively use
	 * L2.
	 *
	 * Loads must not start inside a critical section or while holding an
	 * LWLock: finishing or aborting a stub acquires part->lock and may
	 * allocate or free DSA blocks (SharedCacheAbortLoad() and
	 * SharedCacheAbortLoadOnError() skip locking only if an LWLock is held,
	 * leaving the stub for abort cleanup).
	 */
	if (shcache_ctl == NULL ||
		proc_exit_inprogress ||
		shmem_exit_inprogress ||
		!IsUnderPostmaster ||
		InRecovery ||
		AmStartupProcess() ||
		!criticalRelcachesBuilt ||
		IsBootstrapProcessingMode() ||
		IsBinaryUpgrade ||
		!IsTransactionState() ||
		CritSectionCount > 0 ||
		LWLockHoldingAny() ||
		IsParallelWorker())
		return false;

	if (unlikely(pg_atomic_read_u32(&shcache_ctl->applied_limit) !=
				 pg_atomic_read_u32(&shcache_ctl->config_limit) ||
				 pg_atomic_read_u32(&shcache_ctl->disable_cleanup_pending) != 0))
		ShCacheEnforceLimit();

	if (ShCacheLimitBytes() == 0)
		return false;

	/*
	 * Check inval_gap_count before checking pending sinval messages, ordered
	 * by a read barrier: if a committer has already exited the gap, its
	 * barriered decrement guarantees we observe the sinval messages it
	 * queued.
	 */
	if (HistoricSnapshotActive() ||
		shcache_historic_tainted ||
		IsInParallelMode() ||
		TransactionHasPendingInvalidations() ||
		pg_atomic_read_u32(&shcache_ctl->inval_gap_count) != 0)
		return false;

	pg_read_barrier();
	if (SharedInvalidHasPendingMessages() ||
		SharedInvalidHasBufferedMessages())
		return false;

	return true;
}

/*
 * Unlink and free the dead stubs of one bucket, left by
 * ShCacheReleaseProcStub().  Called with part->lock held exclusively.  No
 * backend refers to a dead stub, so it is only freed, never woken.
 */
static void
ShCacheUnlinkDeadStubsLocked(ShCachePartition *part, uint32 part_idx,
							 uint32 bucket_idx)
{
	dsa_pointer *prev_ptr = ShCacheBucketPtr(shcache_ctl, part_idx, bucket_idx);
	dsa_pointer cur_dp = *prev_ptr;

	while (DsaPointerIsValid(cur_dp))
	{
		ShCacheEntry *e = (ShCacheEntry *) dsa_get_address(shcache_dsa, cur_dp);
		dsa_pointer next_dp = e->next;

		if (!(e->flags & (SHCACHE_FLAG_VALID | SHCACHE_FLAG_LOADING)))
		{
			*prev_ptr = next_dp;
			ShCacheFreeEntryLocked(part, cur_dp, e);
		}
		else
			prev_ptr = &e->next;
		cur_dp = next_dp;
	}
}

/*
 * Delete all entries matching (kind, db_id, cache_id, obj_hash) from their
 * bucket, or mark in-progress LOADING stubs as invalidated.
 */
static void
ShCacheInvalidateBucketKey(ShCacheKind kind, Oid db_id, int16 cache_id, uint32 obj_hash)
{
	uint32		bucket_hash = ShCacheComputeBucketHash(kind, db_id, cache_id, obj_hash);
	uint32		part_idx = ShCachePartIdx(bucket_hash);
	uint32		bucket_idx = ShCacheBucketIdx(bucket_hash);
	ShCachePartition *part = &shcache_ctl->parts[part_idx];
	dsa_pointer *prev_ptr;
	dsa_pointer cur_dp;
	uint64		freed_entries = 0;

	LWLockAcquire(&part->lock, LW_EXCLUSIVE);

	ShCacheUnlinkDeadStubsLocked(part, part_idx, bucket_idx);

	prev_ptr = ShCacheBucketPtr(shcache_ctl, part_idx, bucket_idx);
	cur_dp = *prev_ptr;
	while (DsaPointerIsValid(cur_dp))
	{
		ShCacheEntry *e = (ShCacheEntry *) dsa_get_address(shcache_dsa, cur_dp);
		dsa_pointer next_dp = e->next;

		if (e->kind == (uint8) kind &&
			e->db_id == db_id &&
			e->cache_id == cache_id &&
			e->obj_hash == obj_hash)
		{
			if (e->flags & SHCACHE_FLAG_LOADING)
			{
				e->flags |= SHCACHE_FLAG_INVALIDATED;
				prev_ptr = &e->next;
			}
			else
			{
				*prev_ptr = next_dp;
				if (ShCacheFreeEntryLocked(part, cur_dp, e))
					freed_entries++;
			}
		}
		else
		{
			prev_ptr = &e->next;
		}
		cur_dp = next_dp;
	}

	if (freed_entries > 0)
		pg_atomic_fetch_add_u64(&shcache_ctl->invals, freed_entries);

	ShCacheFlushGarbageLocked(part);
	LWLockRelease(&part->lock);
}

/*
 * Delete all L2 entries belonging to db_id across all partitions (and mark any
 * in-flight LOADING stubs for db_id as invalidated).  Caller must have
 * attached shcache_dsa and fenced concurrent readers/loaders with
 * inval_gap_count.
 */
static void
ShCachePurgeDatabaseEntries(Oid db_id)
{
	uint64		freed_entries = 0;

	Assert(OidIsValid(db_id));
	Assert(shcache_dsa != NULL);

	for (uint32 part_idx = 0; part_idx < SHCACHE_NUM_PARTITIONS; part_idx++)
	{
		ShCachePartition *part = &shcache_ctl->parts[part_idx];

		LWLockAcquire(&part->lock, LW_EXCLUSIVE);
		for (uint32 bucket_idx = 0; bucket_idx < shcache_ctl->buckets_per_part; bucket_idx++)
		{
			dsa_pointer *prev_ptr;
			dsa_pointer cur_dp;

			ShCacheUnlinkDeadStubsLocked(part, part_idx, bucket_idx);

			prev_ptr = ShCacheBucketPtr(shcache_ctl, part_idx, bucket_idx);
			cur_dp = *prev_ptr;
			while (DsaPointerIsValid(cur_dp))
			{
				ShCacheEntry *e = (ShCacheEntry *) dsa_get_address(shcache_dsa, cur_dp);
				dsa_pointer next_dp = e->next;

				if (e->db_id == db_id)
				{
					if (e->flags & SHCACHE_FLAG_LOADING)
					{
						e->flags |= SHCACHE_FLAG_INVALIDATED;
						prev_ptr = &e->next;
					}
					else
					{
						*prev_ptr = next_dp;
						if (ShCacheFreeEntryLocked(part, cur_dp, e))
							freed_entries++;
					}
				}
				else
				{
					prev_ptr = &e->next;
				}
				cur_dp = next_dp;
			}
		}
		ShCacheFlushGarbageLocked(part);
		LWLockRelease(&part->lock);
	}

	pg_atomic_fetch_add_u64(&shcache_ctl->invals,
							freed_entries > 0 ? freed_entries : 1);
}

static void
ShCachePurgeDatabaseFenced(Oid db_id)
{
	if (!OidIsValid(db_id) || shcache_dsa == NULL)
	{
		SharedCacheInvalidateAll();
		return;
	}

	SharedCacheEnterInvalGap();
	PG_TRY();
	{
		pg_atomic_fetch_add_u64(&shcache_ctl->drain_seq, 1);
		SharedInvalidBumpTotalSeq();
		ShCachePurgeDatabaseEntries(db_id);
	}
	PG_CATCH();
	{
		/*
		 * If mapping a DSA segment threw ERROR mid-purge, expire all L2
		 * entries before dropping inval_gap_count so remaining partitions
		 * cannot serve stale entries for db_id.
		 */
		SharedCacheInvalidateAll();
		SharedCacheExitInvalGap();
		PG_RE_THROW();
	}
	PG_END_TRY();

	SharedCacheExitInvalGap();
}

void
SharedCacheInvalidateDatabase(Oid db_id)
{
	if (shcache_ctl == NULL ||
		pg_atomic_read_u32(&shcache_ctl->dsa_initialized) == 0)
		return;

	/*
	 * Startup process (InRecovery / AmStartupProcess()) must never attach to
	 * dynamic DSA segments (segment attach failure is FATAL there), and
	 * disabled L2 skips bucket walks.  Hot Standby query backends run with
	 * InRecovery == false and actively use L2.
	 */
	if (!OidIsValid(db_id) ||
		!IsNormalProcessingMode() ||
		InRecovery ||
		AmStartupProcess() ||
		ShCacheLimitBytes() == 0 ||
		CritSectionCount > 0 ||
		LWLockHoldingAny() ||
		!ShCacheEnsureAttached())
	{
		SharedCacheInvalidateAll();
		return;
	}

	ShCachePurgeDatabaseFenced(db_id);
}

/*
 * Drain any pending sinval messages from SISeg and apply them to L2.
 */
void
SharedCacheSyncInvalidations(void)
{
#define SHCACHE_INVAL_BATCH 64
	SharedInvalidationMessage msgs[SHCACHE_INVAL_BATCH];

	/* Startup process (InRecovery / AmStartupProcess()) never attaches L2 */
	if (shcache_ctl == NULL ||
		InRecovery ||
		AmStartupProcess() ||
		ShCacheLimitBytes() == 0 ||
		!SharedInvalidNeedsShCacheDrain())
		return;

	if (!ShCacheEnsureAttached())
		return;

	LWLockAcquire(&shcache_ctl->inval_lock, LW_EXCLUSIVE);

	while (SharedInvalidNeedsShCacheDrain())
	{
		int			n = SIGetSharedCacheEntries(msgs, SHCACHE_INVAL_BATCH);

		if (n == 0)
			break;

		/*
		 * Bump drain_seq before applying anything.  A loader that started
		 * before this point then either publishes before we take its
		 * partition lock (and we delete the entry) or sees the new drain_seq
		 * and does not publish.
		 */
		pg_atomic_fetch_add_u64(&shcache_ctl->drain_seq, 1);

		if (n < 0)
		{
			/* Queue wrapped past L2's cursor: O(1) global epoch reset */
			pg_atomic_fetch_add_u64(&shcache_ctl->global_epoch, 1);
			pg_atomic_fetch_add_u64(&shcache_ctl->invals, 1);
			SIAdvanceSharedCacheEntries(-1);
			break;
		}

		for (int i = 0; i < n; i++)
		{
			const SharedInvalidationMessage *msg = &msgs[i];

			if (msg->id >= 0)
			{
				if (msg->cc.id < SysCacheSize)
					pg_atomic_fetch_add_u64(&shcache_ctl->catlist_epoch[msg->cc.id], 1);
				if (msg->cc.id == AMPROCNUM)
				{
					/* Cached index images hold rd_support[] from pg_amproc */
					pg_atomic_fetch_add_u64(&shcache_ctl->relcache_epoch, 1);
					pg_atomic_fetch_add_u64(&shcache_ctl->invals, 1);
				}

				switch (msg->cc.id)
				{
					case PROCOID:
					case TYPEOID:
						{
							uint16		b = SharedCachePlanObjBucket(msg->cc.dbId,
																	 msg->cc.id,
																	 msg->cc.hashValue);

							pg_atomic_fetch_add_u64(&shcache_ctl->plan_dep_epoch[b], 1);
						}
						break;

					case AUTHMEMROLEMEM:
					case AUTHOID:
						pg_atomic_fetch_add_u64(&shcache_ctl->plan_role_epoch, 1);
						break;

					case NAMESPACEOID:
					case FOREIGNSERVEROID:
					case FOREIGNDATAWRAPPEROID:
					case CLAOID:	/* default operator classes */
					case OPEROID:
					case AMOPOPID:
					case AMPROCNUM:
					case CASTSOURCETARGET:	/* casts in inlined functions */
						/* Text search objects are folded into plan constants */
					case TSCONFIGOID:
					case TSCONFIGMAP:
					case TSDICTOID:
					case TSPARSEROID:
					case TSTEMPLATEOID:
					case TABLESPACEOID: /* planner cost parameters */
						pg_atomic_fetch_add_u64(&shcache_ctl->plan_global_epoch, 1);
						pg_atomic_fetch_add_u64(&shcache_ctl->invals, 1);
						break;

					default:
						break;
				}

				ShCacheInvalidateBucketKey(SHCACHE_KIND_CATTUP,
										   msg->cc.dbId,
										   msg->cc.id,
										   msg->cc.hashValue);
			}
			else
			{
				switch (msg->id)
				{
					case SHAREDINVALCATALOG_ID:
						ShCachePurgeDatabaseFenced(msg->cat.dbId);
						break;

					case SHAREDINVALRELCACHE_ID:
						if (!OidIsValid(msg->rc.relId))
						{
							if (OidIsValid(msg->rc.dbId))
								ShCachePurgeDatabaseFenced(msg->rc.dbId);
							else
							{
								pg_atomic_fetch_add_u64(&shcache_ctl->relcache_epoch, 1);
								pg_atomic_fetch_add_u64(&shcache_ctl->plan_global_epoch, 1);
								pg_atomic_fetch_add_u64(&shcache_ctl->invals, 1);
							}
						}
						else
						{
							uint16		b = SharedCachePlanRelBucket(msg->rc.relId);

							pg_atomic_fetch_add_u64(&shcache_ctl->plan_dep_epoch[b], 1);

							if (msg->rc.relId >= FirstNormalObjectId &&
								OidIsValid(msg->rc.dbId))
							{
								ShCacheInvalidateBucketKey(SHCACHE_KIND_RELCACHE,
														   msg->rc.dbId, 0,
														   msg->rc.relId);
								ShCacheInvalidateBucketKey(SHCACHE_KIND_PARTDESC,
														   msg->rc.dbId, 0,
														   msg->rc.relId);
							}
						}

						/*
						 * System catalog relcache flushes (e.g. VACUUM
						 * pg_class/pg_index relstats) and shared relations
						 * are not cached in RELCACHE/PARTDESC, though plans
						 * touching them are tracked via plan_dep_epoch above.
						 * VACUUM FULL / CLUSTER emit SHAREDINVALCATALOG_ID
						 * and CLOG truncation invalidates L2 globally.
						 */
						break;

					case SHAREDINVALRELMAP_ID:

						/*
						 * A mapped catalog rewrite updates pg_filenode.map
						 * before commit; purge cached CATTUP/CATLIST t_self
						 * TIDs as well as RELCACHE/PARTDESC entries.
						 */
						ShCachePurgeDatabaseFenced(msg->rm.dbId);
						break;

					case SHAREDINVALSMGR_ID:
					case SHAREDINVALSNAPSHOT_ID:
					case SHAREDINVALRELSYNC_ID:

						/*
						 * L2 does not store smgr handles, snapshot-only
						 * catalogs (RelationInvalidatesSnapshotsOnly() has no
						 * syscaches), or logical-decoding RelationSyncCache
						 * entries.
						 */
						break;

					default:
						/* Fail safe if a new sinval message ID is added */
						Assert(false);
						pg_atomic_fetch_add_u64(&shcache_ctl->global_epoch, 1);
						pg_atomic_fetch_add_u64(&shcache_ctl->invals, 1);
						break;
				}
			}
		}

		SIAdvanceSharedCacheEntries(n);
	}

	LWLockRelease(&shcache_ctl->inval_lock);
}

/*
 * Sample the invalidation state before reading the catalogs to build an
 * entry, for SharedCacheLookupOrBeginLoad().
 * msg_seq is read before draining, so a message queued while we drain also
 * prevents publication; drain_seq is read after, so our own drain does not.
 */
static void
SharedCacheTakeStamp(ShCacheStamp *stamp)
{
	if (shcache_ctl == NULL || ShCacheLimitBytes() == 0)
	{
		stamp->msg_seq = 0;
		stamp->drain_seq = 0;
		return;
	}

	stamp->msg_seq = SharedInvalidGetTotalSeq();
	SharedCacheSyncInvalidations();
	pg_read_barrier();
	stamp->drain_seq = shcache_ctl != NULL ?
		pg_atomic_read_u64(&shcache_ctl->drain_seq) : 0;
	pg_read_barrier();
}

/*
 * True if no invalidation was queued or applied to L2 since the stamp was
 * taken.  Callers must hold part->lock or issue a memory barrier beforehand.
 */
static inline bool
ShCacheStampIsCurrent(const ShCacheStamp *stamp)
{
	if (pg_atomic_read_u32(&shcache_ctl->inval_gap_count) != 0)
		return false;
	pg_read_barrier();
	if (SharedInvalidNeedsShCacheDrain() ||
		SharedInvalidGetTotalSeq() != stamp->msg_seq)
		return false;
	pg_read_barrier();
	return pg_atomic_read_u64(&shcache_ctl->drain_seq) == stamp->drain_seq;
}

/*
 * Verify after memcpy'ing a hit payload and releasing part->lock that no
 * epoch invalidation, inval gap, DB purge, or pending sinval
 * overlapped the copy.  SharedCacheInvalidateAll() and ShCacheUnwindInvalGap()
 * bump global_epoch without acquiring part->lock or setting hasMessages.
 */
static bool
ShCacheHitIsStillValid(const ShCacheStamp *start, ShCacheKind kind,
					   int16 cache_id, uint64 global_epoch,
					   uint64 kind_epoch)
{
	pg_memory_barrier();

	if (!ShCacheStampIsCurrent(start) ||
		SharedInvalidHasPendingMessages() ||
		SharedInvalidHasBufferedMessages())
		return false;

	if (pg_atomic_read_u64(&shcache_ctl->global_epoch) != global_epoch ||
		ShCacheCurrentKindEpoch(kind, cache_id) != kind_epoch)
		return false;

	return true;
}

/*
 * Apply a changed shared_cache_max_size.  The first backend to see that the
 * postmaster's value differs from the last applied one does the work, under
 * inval_lock so that only one does it; others carry on meanwhile.  When the
 * limit is lowered, entries are evicted down to the new partition quotas;
 * when it is set to 0, everything is freed and the queue stops waiting for
 * L2's cursor.  In both cases the freelists and empty DSA segments are
 * released.  The new limit is recorded as applied (and
 * disable_cleanup_pending is restored on error when the target is 0) only
 * after the sweep finishes, so if we fail midway another backend retries.
 */
static void
ShCacheEnforceLimit(void)
{
	uint32		applied;
	uint32		target;
	uint64		part_target;
	bool		cleanup_pending;
	bool		do_cleanup;

	if (!IsUnderPostmaster ||
		(pg_atomic_read_u32(&shcache_ctl->dsa_initialized) == 0 &&
		 pg_atomic_read_u32(&shcache_ctl->config_limit) == 0) ||
		CritSectionCount > 0 ||
		LWLockHoldingAny() ||
		!ShCacheEnsureAttached())
		return;

	if (!LWLockConditionalAcquire(&shcache_ctl->inval_lock, LW_EXCLUSIVE))
		return;

	cleanup_pending = (pg_atomic_exchange_u32(&shcache_ctl->disable_cleanup_pending, 0) != 0);
	applied = pg_atomic_read_u32(&shcache_ctl->applied_limit);
	target = pg_atomic_read_u32(&shcache_ctl->config_limit);
	do_cleanup = (target < applied) || (target == 0 && cleanup_pending);
	if (do_cleanup)
	{
		PG_TRY();
		{
			if (target == 0)
			{
				/* Expire everything, so each partition is freed in one sweep */
				pg_atomic_fetch_add_u64(&shcache_ctl->drain_seq, 1);
				pg_atomic_fetch_add_u64(&shcache_ctl->global_epoch, 1);
				SIResetSharedCacheCursor();
			}

			part_target = ((uint64) target * 1024) / SHCACHE_NUM_PARTITIONS;
			for (uint32 i = 0; i < SHCACHE_NUM_PARTITIONS; i++)
			{
				ShCachePartition *part = &shcache_ctl->parts[i];

				LWLockAcquire(&part->lock, LW_EXCLUSIVE);
				ShCacheEvictPartitionLocked(i, part_target);
				if (target == 0)
				{
					for (uint32 b = 0; b < shcache_ctl->buckets_per_part; b++)
						ShCacheUnlinkDeadStubsLocked(part, i, b);
				}
				ShCacheDrainFreelistLocked(part);
				ShCacheFlushGarbageLocked(part);
				LWLockRelease(&part->lock);
			}

			dsa_trim(shcache_dsa);
		}
		PG_CATCH();
		{
			/*
			 * Restore disable_cleanup_pending so a mid-sweep error (such as
			 * dsm_attach() failure on another backend's segment) when target
			 * is 0 is retried by the next eligible backend.
			 * Transaction/subxact abort releases inval_lock and part->lock
			 * via LWLockReleaseAll().
			 */
			if (pg_atomic_read_u32(&shcache_ctl->config_limit) == 0)
				pg_atomic_write_u32(&shcache_ctl->disable_cleanup_pending, 1);
			PG_RE_THROW();
		}
		PG_END_TRY();
	}
	if (target != applied)
		dsa_set_size_limit(shcache_dsa,
						   ShCacheDsaSizeLimit((uint64) target * 1024));
	pg_atomic_write_u32(&shcache_ctl->applied_limit, target);

	LWLockRelease(&shcache_ctl->inval_lock);
}

/*
 * CLOCK sweep within a single partition whose LW_EXCLUSIVE lock is already
 * held by the caller, evicting down to part_target_bytes.  Reclaims
 * expired-epoch entries immediately and decrements clock_ref on live entries
 * before evicting unreferenced ones.
 */
static void
ShCacheEvictPartitionLocked(uint32 part_idx, uint64 part_target_bytes)
{
	ShCachePartition *part = &shcache_ctl->parts[part_idx];
	uint64		global_epoch;
	uint64		rel_epoch;
	uint64		plan_epoch;

	if (pg_atomic_read_u64(&part->bytes) <= part_target_bytes)
		return;

	global_epoch = pg_atomic_read_u64(&shcache_ctl->global_epoch);
	rel_epoch = pg_atomic_read_u64(&shcache_ctl->relcache_epoch);
	plan_epoch = pg_atomic_read_u64(&shcache_ctl->plan_global_epoch);

	for (uint32 step = 0;
		 step < SHCACHE_EVICT_MAX_STEPS(shcache_ctl) &&
		 pg_atomic_read_u64(&part->bytes) > part_target_bytes;
		 step++)
	{
		uint32		b = part->clock_hand & shcache_ctl->buckets_mask;
		dsa_pointer *prev_ptr = ShCacheBucketPtr(shcache_ctl, part_idx, b);
		dsa_pointer cur_dp = *prev_ptr;

		part->clock_hand = (b + 1) & shcache_ctl->buckets_mask;

		while (DsaPointerIsValid(cur_dp))
		{
			ShCacheEntry *e = (ShCacheEntry *) dsa_get_address(shcache_dsa, cur_dp);
			dsa_pointer next_dp = e->next;
			bool		expired = false;

			if (e->flags & SHCACHE_FLAG_LOADING)
			{
				prev_ptr = &e->next;
				cur_dp = next_dp;
				continue;
			}

			if (e->global_epoch != global_epoch)
				expired = true;
			else if (e->kind == SHCACHE_KIND_RELCACHE || e->kind == SHCACHE_KIND_PARTDESC)
				expired = (e->kind_epoch != rel_epoch);
			else if (e->kind == SHCACHE_KIND_PLAN)
				expired = (e->kind_epoch != plan_epoch);
			else if (e->kind == SHCACHE_KIND_CATLIST &&
					 e->cache_id >= 0 && e->cache_id < SysCacheSize)
				expired = (e->kind_epoch != pg_atomic_read_u64(&shcache_ctl->catlist_epoch[e->cache_id]));

			if (!expired)
			{
				uint32		cref = pg_atomic_read_u32(&e->clock_ref);

				if (cref > 0)
				{
					pg_atomic_write_u32(&e->clock_ref, cref - 1);
					prev_ptr = &e->next;
					cur_dp = next_dp;
					continue;
				}
			}

			*prev_ptr = next_dp;
			if (ShCacheFreeEntryLocked(part, cur_dp, e) && !expired)
				pg_atomic_fetch_add_u64(&part->evictions, 1);
			cur_dp = next_dp;
		}
	}
}

static inline bool
ShCacheEntryMatches(const ShCacheEntry *e,
					ShCacheKind kind,
					Oid db_id,
					int16 cache_id,
					uint32 obj_hash,
					const void *key_bytes,
					uint16 key_len,
					uint64 global_epoch,
					uint64 kind_epoch)
{
	if (e->kind != (uint8) kind ||
		e->db_id != db_id ||
		e->cache_id != cache_id ||
		e->obj_hash != obj_hash ||
		e->key_len != key_len)
		return false;

	if ((e->flags & (SHCACHE_FLAG_VALID | SHCACHE_FLAG_LOADING)) &&
		(e->global_epoch != global_epoch || e->kind_epoch != kind_epoch))
		return false;

	if (key_len > 0 &&
		memcmp(SHCACHE_ENTRY_KEY_PTR(e), key_bytes, key_len) != 0)
		return false;

	return true;
}

/*
 * Probe L2 for an entry; on miss, optionally register a LOADING stub so
 * concurrent backends wait briefly rather than stampeding the system catalogs.
 * Hit payloads are allocated in hit_cxt (or CurTransactionContext if NULL).
 */
ShCacheLookupResult
SharedCacheLookupOrBeginLoadInContext(ShCacheKind kind,
									  Oid db_id,
									  int16 cache_id,
									  uint32 obj_hash,
									  const void *key_bytes,
									  uint16 key_len,
									  MemoryContext hit_cxt,
									  void **data_out,
									  Size *len_out,
									  ShCacheLoadHandle *handle)
{
	uint32		bucket_hash;
	uint32		part_idx;
	uint32		bucket_idx;
	ShCachePartition *part;
	ShCacheStamp start;
	uint64		global_epoch;
	uint64		kind_epoch;
	bool		sleeping = false;
	instr_time	wait_start;
	MemoryContext alloc_cxt = hit_cxt != NULL ? hit_cxt : CurTransactionContext;

	memset(handle, 0, sizeof(ShCacheLoadHandle));
	handle->stub_dp = InvalidDsaPointer;
	*data_out = NULL;
	*len_out = 0;

	if (!SharedCacheCanUse() || !ShCacheEnsureAttached())
		return SHCACHE_MISS_BYPASS;

	bucket_hash = ShCacheComputeBucketHash(kind, db_id, cache_id, obj_hash);
	part_idx = ShCachePartIdx(bucket_hash);
	bucket_idx = ShCacheBucketIdx(bucket_hash);
	part = &shcache_ctl->parts[part_idx];

	for (;;)
	{
		dsa_pointer cur_dp;
		ProcNumber	loader_proc = INVALID_PROC_NUMBER;
		bool		found_loading = false;

		SharedCacheTakeStamp(&start);

		/* Checks for unread messages, so after drain_seq was read */
		if (!SharedCacheCanUse())
		{
			if (sleeping)
				ConditionVariableCancelSleep();
			return SHCACHE_MISS_BYPASS;
		}

		LWLockAcquire(&part->lock, LW_SHARED);

		/*
		 * Read after the drain above, so that the epoch bumps of all messages
		 * this backend has already consumed are visible.
		 */
		global_epoch = pg_atomic_read_u64(&shcache_ctl->global_epoch);
		kind_epoch = ShCacheCurrentKindEpoch(kind, cache_id);

		cur_dp = *ShCacheBucketPtr(shcache_ctl, part_idx, bucket_idx);
		while (DsaPointerIsValid(cur_dp))
		{
			ShCacheEntry *e = (ShCacheEntry *) dsa_get_address(shcache_dsa, cur_dp);

			if (ShCacheEntryMatches(e, kind, db_id, cache_id, obj_hash,
									key_bytes, key_len, global_epoch, kind_epoch))
			{
				if (e->flags & SHCACHE_FLAG_VALID)
				{
					void	   *buf;
					uint32		dlen = e->data_len;

					buf = MemoryContextAllocExtended(alloc_cxt,
													 dlen, MCXT_ALLOC_NO_OOM);
					if (buf == NULL)
					{
						LWLockRelease(&part->lock);
						if (sleeping)
							ConditionVariableCancelSleep();
						return SHCACHE_MISS_BYPASS;
					}
					memcpy(buf, SHCACHE_ENTRY_DATA_PTR(e), dlen);
					{
						uint32		hit_ref = ShCacheHitClockRef(kind);

						if (pg_atomic_read_u32(&e->clock_ref) < hit_ref)
							pg_atomic_write_u32(&e->clock_ref, hit_ref);
					}
					LWLockRelease(&part->lock);

					if (sleeping)
						ConditionVariableCancelSleep();

					INJECTION_POINT("shcache-after-hit-copy", NULL);

					if (!ShCacheHitIsStillValid(&start, kind, cache_id,
												global_epoch, kind_epoch))
					{
						pfree(buf);
						if (!HistoricSnapshotActive())
							InvalidateCatalogSnapshot();
						ShCacheRecordMiss(part, kind);
						return SHCACHE_MISS_BYPASS;
					}

					handle->kind = kind;
					handle->db_id = db_id;
					handle->cache_id = cache_id;
					handle->obj_hash = obj_hash;
					handle->bucket_hash = bucket_hash;
					handle->start = start;
					handle->global_epoch = global_epoch;
					handle->kind_epoch = kind_epoch;
					*data_out = buf;
					*len_out = dlen;
					return SHCACHE_FOUND;
				}
				else if ((e->flags & SHCACHE_FLAG_LOADING) &&
						 !(e->flags & SHCACHE_FLAG_INVALIDATED))
				{
					found_loading = true;
					loader_proc = e->loader_proc;
					break;
				}
			}
			cur_dp = e->next;
		}

		LWLockRelease(&part->lock);

		if (!found_loading)
			break;

		/*
		 * Another backend is currently loading this exact key.  Only sleep if
		 * we cannot participate in any lock/loader cycle: we hold no LOADING
		 * stub of our own, hold no heavyweight locks >=
		 * ShareUpdateExclusiveLock or LWLocks, and have not exceeded our
		 * short 10 ms wait budget.
		 */
		if (shcache_loading ||
			loader_proc == MyProcNumber ||
			HoldsLockAtOrAboveShareUpdateExclusive() ||
			LWLockHoldingAny())
		{
			if (sleeping)
				ConditionVariableCancelSleep();
			ShCacheRecordMiss(part, kind);
			return SHCACHE_MISS_BYPASS;
		}

		/*
		 * The first ConditionVariableTimedSleep() call only joins the wait
		 * list and returns, so we rescan the bucket once more before sleeping
		 * and cannot miss a broadcast sent after the scan above.
		 */
		{
			long		wait_ms = SHCACHE_LOAD_WAIT_MS;

			if (!sleeping)
			{
				INSTR_TIME_SET_CURRENT(wait_start);
				sleeping = true;
			}
			else
			{
				instr_time	now;
				int64		elapsed_ms;

				INSTR_TIME_SET_CURRENT(now);
				INSTR_TIME_SUBTRACT(now, wait_start);
				elapsed_ms = INSTR_TIME_GET_MILLISEC(now);
				if (elapsed_ms >= SHCACHE_LOAD_WAIT_MS)
				{
					ConditionVariableCancelSleep();
					ShCacheRecordMiss(part, kind);
					return SHCACHE_MISS_BYPASS;
				}
				wait_ms = (long) Min(SHCACHE_LOAD_WAIT_MS,
									 Max(1, SHCACHE_LOAD_WAIT_MS - elapsed_ms));
			}

			ConditionVariableTimedSleep(&part->wait_cv, wait_ms,
										WAIT_EVENT_SHARED_CACHE_LOAD);
		}
	}

	if (sleeping)
		ConditionVariableCancelSleep();

	/*
	 * Eviction brings a full partition back to its quota minus min(quota/8,
	 * 64 kB). Past 75%, admit only one in 4 (CATLIST), 8 (RELCACHE) or 16
	 * (CATTUP) misses, so that a working set larger than
	 * shared_cache_max_size does not keep replacing entries that are still
	 * hit.  A frequently used key still gets in after a few misses.
	 * PartitionDescs and plans are always admitted.
	 */
	if (kind != SHCACHE_KIND_PARTDESC && kind != SHCACHE_KIND_PLAN)
	{
		uint64		part_quota = ShCacheLimitBytes() / SHCACHE_NUM_PARTITIONS;

		if (part_quota >= SHCACHE_MIN_PART_QUOTA &&
			pg_atomic_read_u64(&part->bytes) >= (part_quota * 3) / 4)
		{
			uint32		mask = (kind == SHCACHE_KIND_CATTUP) ? 15U :
				(kind == SHCACHE_KIND_RELCACHE) ? 7U : 3U;
			uint32		s = (++shcache_admit_sample) + (uint32) MyProcNumber;

			if ((s & mask) != 0)
			{
				ShCacheRecordMiss(part, kind);
				return SHCACHE_MISS_BYPASS;
			}
		}
	}

	/* Prepare handle so caller can publish the entry once loaded */
	handle->can_store = true;
	handle->kind = kind;
	handle->db_id = db_id;
	handle->cache_id = cache_id;
	handle->obj_hash = obj_hash;
	handle->bucket_hash = bucket_hash;
	handle->start = start;
	handle->global_epoch = global_epoch;
	handle->kind_epoch = kind_epoch;
	handle->key_len = key_len;
	if (key_len > sizeof(handle->key_inline))
	{
		/* Freed by FinishLoad, or at abort if the load fails */
		handle->key_alloc = (char *)
			MemoryContextAllocExtended(CurTransactionContext, key_len,
									   MCXT_ALLOC_NO_OOM);
		if (handle->key_alloc == NULL)
		{
			handle->can_store = false;
			ShCacheRecordMiss(part, kind);
			return SHCACHE_MISS_BYPASS;
		}
		memcpy(handle->key_alloc, key_bytes, key_len);
	}
	else if (key_len > 0)
	{
		memcpy(handle->key_inline, key_bytes, key_len);
	}

	/*
	 * Insert a singleflight LOADING stub for multi-catalog / list builds
	 * (RELCACHE, PARTDESC, CATLIST) while this backend does not already hold
	 * a LOADING stub so concurrent backends wait rather than stampeding the
	 * system catalogs, while nested misses never create loader-to-loader wait
	 * chains.  Skip LOADING stubs for single-tuple CATTUP lookups to halve
	 * DSA/LWLock traffic on misses, and for plans: planning loads catalog
	 * entries itself and often ends without publishing.
	 */

	/*
	 * If we waited for another loader that then did not publish, the entry is
	 * probably not shareable; don't make the next waiter wait for us.
	 */
	if (!shcache_loading && kind != SHCACHE_KIND_CATTUP &&
		kind != SHCACHE_KIND_PLAN && !sleeping)
	{
		Size		stub_sz = SHCACHE_ENTRY_KEY_OFFSET + MAXALIGN((Size) key_len);
		dsa_pointer stub_dp;

		stub_dp = dsa_allocate_extended(shcache_dsa, stub_sz, DSA_ALLOC_NO_OOM | DSA_ALLOC_SOFT_DSM);
		if (DsaPointerIsValid(stub_dp))
		{
			ShCacheEntry *stub;
			dsa_pointer cur_dp;
			bool		race_lost = false;

			shcache_pending_alloc = stub_dp;
			stub = (ShCacheEntry *) dsa_get_address(shcache_dsa, stub_dp);

			memset(stub, 0, sizeof(ShCacheEntry));
			stub->bucket_hash = bucket_hash;
			stub->kind = (uint8) kind;
			stub->flags = SHCACHE_FLAG_LOADING;
			stub->cache_id = cache_id;
			stub->key_len = key_len;
			stub->db_id = db_id;
			stub->obj_hash = obj_hash;
			stub->loader_proc = MyProcNumber;
			stub->global_epoch = global_epoch;
			stub->kind_epoch = kind_epoch;
			if (key_len > 0)
				memcpy(SHCACHE_ENTRY_KEY_PTR(stub), key_bytes, key_len);

			LWLockAcquire(&part->lock, LW_EXCLUSIVE);

			ShCacheUnlinkDeadStubsLocked(part, part_idx, bucket_idx);

			/*
			 * Do not insert a doomed stub if an invalidation or epoch bump
			 * arrived since start was sampled, or if L2 was just disabled.
			 */
			if (ShCacheLimitBytes() == 0 ||
				!ShCacheStampIsCurrent(&start) ||
				pg_atomic_read_u64(&shcache_ctl->global_epoch) != global_epoch ||
				ShCacheCurrentKindEpoch(kind, cache_id) != kind_epoch)
			{
				race_lost = true;
			}

			cur_dp = race_lost ? InvalidDsaPointer : *ShCacheBucketPtr(shcache_ctl, part_idx, bucket_idx);
			while (DsaPointerIsValid(cur_dp))
			{
				ShCacheEntry *e = (ShCacheEntry *) dsa_get_address(shcache_dsa, cur_dp);

				if (ShCacheEntryMatches(e, kind, db_id, cache_id, obj_hash,
										key_bytes, key_len, global_epoch, kind_epoch))
				{
					if (e->flags & SHCACHE_FLAG_VALID)
					{
						void	   *buf;
						uint32		dlen = e->data_len;

						buf = MemoryContextAllocExtended(alloc_cxt,
														 dlen, MCXT_ALLOC_NO_OOM);
						if (buf != NULL)
						{
							uint32		hit_ref = ShCacheHitClockRef(kind);

							memcpy(buf, SHCACHE_ENTRY_DATA_PTR(e), dlen);
							if (pg_atomic_read_u32(&e->clock_ref) < hit_ref)
								pg_atomic_write_u32(&e->clock_ref, hit_ref);
							ShCacheFlushGarbageLocked(part);
							LWLockRelease(&part->lock);
							shcache_pending_alloc = InvalidDsaPointer;
							dsa_free(shcache_dsa, stub_dp);
							ShCacheMaybeTrimDisabled(false);
							ShCacheFreeHandleKey(handle);
							handle->can_store = false;

							INJECTION_POINT("shcache-after-hit-copy", NULL);

							if (!ShCacheHitIsStillValid(&start, kind, cache_id,
														global_epoch, kind_epoch))
							{
								pfree(buf);
								if (!HistoricSnapshotActive())
									InvalidateCatalogSnapshot();
								ShCacheRecordMiss(part, kind);
								return SHCACHE_MISS_BYPASS;
							}

							*data_out = buf;
							*len_out = dlen;
							return SHCACHE_FOUND;
						}
					}
					if (e->flags & (SHCACHE_FLAG_VALID | SHCACHE_FLAG_LOADING))
					{
						race_lost = true;
						break;
					}
				}
				cur_dp = e->next;
			}

			if (!race_lost)
			{
				dsa_pointer *head = ShCacheBucketPtr(shcache_ctl, part_idx, bucket_idx);

				stub->next = *head;
				*head = stub_dp;
				shcache_pending_alloc = InvalidDsaPointer;
				handle->active = true;
				handle->stub_dp = stub_dp;
				shcache_proc_stub.active = true;
				shcache_proc_stub.subid = GetCurrentSubTransactionId();
				shcache_proc_stub.bucket_hash = bucket_hash;
				shcache_proc_stub.stub_dp = stub_dp;
				shcache_loading = true;
			}

			ShCacheFlushGarbageLocked(part);
			LWLockRelease(&part->lock);

			if (race_lost)
			{
				shcache_pending_alloc = InvalidDsaPointer;
				dsa_free(shcache_dsa, stub_dp);
				ShCacheMaybeTrimDisabled(false);
			}
		}
	}

	ShCacheRecordMiss(part, kind);

	/* No locks are held here; tests pause the loader with its stub visible */
	if (handle->active)
		INJECTION_POINT("shcache-load-started", NULL);

	return SHCACHE_MISS_LOAD;
}

ShCacheLookupResult
SharedCacheLookupOrBeginLoad(ShCacheKind kind,
							 Oid db_id,
							 int16 cache_id,
							 uint32 obj_hash,
							 const void *key_bytes,
							 uint16 key_len,
							 void **data_out,
							 Size *len_out,
							 ShCacheLoadHandle *handle)
{
	return SharedCacheLookupOrBeginLoadInContext(kind, db_id, cache_id,
												 obj_hash, key_bytes, key_len,
												 CurTransactionContext,
												 data_out, len_out, handle);
}

/*
 * Final check immediately before linking a materialized L2 hit into a
 * backend-local cache (catcache, relcache, PartitionDesc, or plan cache).  Enforces the
 * invariant that a copied hit is never made reachable in L1 once the lookup
 * stamp, inval_gap_count, pending/buffered sinval state, or relevant cache
 * epochs have moved during materialization.
 */
bool
SharedCacheConfirmHitInstall(const ShCacheLoadHandle *handle)
{
	ShCachePartition *part;

	Assert(!handle->active && !handle->can_store);
	INJECTION_POINT("shcache-before-hit-install", NULL);

	if (shcache_ctl == NULL)
		return false;

	part = &shcache_ctl->parts[ShCachePartIdx(handle->bucket_hash)];

	if (!ShCacheHitIsStillValid(&handle->start, handle->kind,
								handle->cache_id, handle->global_epoch,
								handle->kind_epoch))
	{
		if (!HistoricSnapshotActive())
			InvalidateCatalogSnapshot();
		ShCacheRecordMiss(part, handle->kind);
		return false;
	}

	ShCacheRecordHit(part, handle->kind);
	return true;
}

/*
 * Record a miss when a caller declines to install an SHCACHE_FOUND payload
 * before calling SharedCacheConfirmHitInstall().
 */
void
SharedCacheRejectHitInstall(const ShCacheLoadHandle *handle)
{
	Assert(!handle->active && !handle->can_store);
	if (shcache_ctl != NULL)
		ShCacheRecordMiss(&shcache_ctl->parts[ShCachePartIdx(handle->bucket_hash)],
						  handle->kind);
}

/*
 * Complete a load started by SharedCacheLookupOrBeginLoad(), optionally
 * publishing the serialized payload into L2 and waking any waiters.
 */
void
SharedCacheFinishLoad(ShCacheLoadHandle *handle,
					  const void *payload,
					  Size payload_len,
					  bool publish_ok)
{
	uint32		part_idx;
	uint32		bucket_idx;
	ShCachePartition *part;
	uint64		limit_bytes;
	Size		alloc_sz = 0;
	int			alloc_cls = -1;
	dsa_pointer new_dp = InvalidDsaPointer;
	bool		do_publish;
	bool		was_active;
	bool		stub_invalidated = false;
	const char *key_ptr;

	if (!handle->active && !handle->can_store)
		return;

	/* No locks are held here; tests widen the window before publication */
	if (publish_ok)
		INJECTION_POINT("shcache-before-publish", NULL);

	part_idx = ShCachePartIdx(handle->bucket_hash);
	bucket_idx = ShCacheBucketIdx(handle->bucket_hash);
	part = &shcache_ctl->parts[part_idx];
	limit_bytes = ShCacheLimitBytes();
	key_ptr = ShCacheHandleKeyPtr(handle);
	/* After ShCacheReleaseProcStub(), stub_dp may already be reused */
	was_active = handle->active && shcache_proc_stub.active &&
		shcache_proc_stub.stub_dp == handle->stub_dp;

	do_publish = publish_ok &&
		handle->can_store &&
		payload != NULL &&
		payload_len > 0 &&
		AllocSizeIsValid(payload_len) &&
		SharedCacheCanUse() &&
		ShCacheStampIsCurrent(&handle->start);

	if (do_publish)
	{
		Size		raw_sz = SHCACHE_ENTRY_DATA_OFFSET(handle->key_len) + MAXALIGN(payload_len);

		alloc_cls = ShCacheRoundSizeClass(raw_sz, &alloc_sz);
		/* Avoid displacing the entire L2 cache with a single oversized entry */
		if (!AllocSizeIsValid(alloc_sz) || alloc_sz > limit_bytes)
			do_publish = false;
	}

	/*
	 * Pre-allocate outside part->lock only for oversized (> 32 kB) entries;
	 * standard size-class entries pop directly from part->freelist[alloc_cls]
	 * under part->lock with zero dsa.c lock traffic once L2 is warm.
	 */
	if (do_publish && alloc_cls < 0)
	{
		new_dp = dsa_allocate_extended(shcache_dsa, alloc_sz, DSA_ALLOC_NO_OOM | DSA_ALLOC_SOFT_DSM);
		if (!DsaPointerIsValid(new_dp))
		{
			LWLockAcquire(&part->lock, LW_EXCLUSIVE);
			ShCacheDrainFreelistLocked(part);
			ShCacheEvictPartitionLocked(part_idx, pg_atomic_read_u64(&part->bytes) / 2);
			ShCacheDrainFreelistLocked(part);
			ShCacheFlushGarbageLocked(part);
			LWLockRelease(&part->lock);
			new_dp = dsa_allocate_extended(shcache_dsa, alloc_sz, DSA_ALLOC_NO_OOM | DSA_ALLOC_SOFT_DSM);
		}
		if (!DsaPointerIsValid(new_dp))
			do_publish = false;
		shcache_pending_alloc = new_dp;
	}

	if (was_active || do_publish)
	{
		dsa_pointer *prev_ptr;
		dsa_pointer cur_dp;
		uint64		part_quota;
		bool		inserted = false;
		bool		check_global_limit = false;

		LWLockAcquire(&part->lock, LW_EXCLUSIVE);

		/*
		 * shared_cache_max_size may have been lowered since limit_bytes was
		 * read above.  Read it again under part->lock, so that the quota and
		 * the size check use the value a concurrent ShCacheEnforceLimit()
		 * sees.  A limit of 0 means the cache is being disabled.
		 */
		limit_bytes = ShCacheLimitBytes();
		part_quota = limit_bytes / SHCACHE_NUM_PARTITIONS;
		if (limit_bytes == 0 || alloc_sz > limit_bytes)
			do_publish = false;

		/*
		 * First pass: unlink our own LOADING stub (recording
		 * stub_invalidated) and any dead stubs.  Decide whether publication
		 * is valid BEFORE unlinking any existing VALID entry, so an expired
		 * load never destroys a fresher VALID entry published concurrently.
		 */
		prev_ptr = ShCacheBucketPtr(shcache_ctl, part_idx, bucket_idx);
		cur_dp = *prev_ptr;
		while (DsaPointerIsValid(cur_dp))
		{
			ShCacheEntry *e = (ShCacheEntry *) dsa_get_address(shcache_dsa, cur_dp);
			dsa_pointer next_dp = e->next;

			if (was_active && cur_dp == handle->stub_dp)
			{
				stub_invalidated = (e->flags & SHCACHE_FLAG_INVALIDATED) != 0;
				*prev_ptr = next_dp;
				shcache_proc_stub.active = false;
				shcache_proc_stub.stub_dp = InvalidDsaPointer;
				shcache_loading = false;
				shcache_pending_broadcast_part = (int) part_idx;
				ShCacheQueueGarbageLocked(part, cur_dp, e);
				cur_dp = next_dp;
				continue;
			}

			if (!(e->flags & (SHCACHE_FLAG_VALID | SHCACHE_FLAG_LOADING)))
			{
				*prev_ptr = next_dp;
				ShCacheFreeEntryLocked(part, cur_dp, e);
				cur_dp = next_dp;
				continue;
			}

			prev_ptr = &e->next;
			cur_dp = next_dp;
		}

		if (do_publish &&
			!stub_invalidated &&
			ShCacheStampIsCurrent(&handle->start) &&
			pg_atomic_read_u64(&shcache_ctl->global_epoch) == handle->global_epoch &&
			ShCacheCurrentKindEpoch(handle->kind, handle->cache_id) == handle->kind_epoch)
		{
			/* Replace any older VALID entry for the exact same key */
			prev_ptr = ShCacheBucketPtr(shcache_ctl, part_idx, bucket_idx);
			cur_dp = *prev_ptr;
			while (DsaPointerIsValid(cur_dp))
			{
				ShCacheEntry *e = (ShCacheEntry *) dsa_get_address(shcache_dsa, cur_dp);
				dsa_pointer next_dp = e->next;

				if (!(e->flags & SHCACHE_FLAG_LOADING) &&
					e->kind == (uint8) handle->kind &&
					e->db_id == handle->db_id &&
					e->cache_id == handle->cache_id &&
					e->obj_hash == handle->obj_hash &&
					e->key_len == handle->key_len &&
					(handle->key_len == 0 ||
					 memcmp(SHCACHE_ENTRY_KEY_PTR(e), key_ptr, handle->key_len) == 0))
				{
					*prev_ptr = next_dp;
					ShCacheFreeEntryLocked(part, cur_dp, e);
					cur_dp = next_dp;
					continue;
				}
				prev_ptr = &e->next;
				cur_dp = next_dp;
			}

			if (alloc_cls >= 0)
			{
				/*
				 * If the partition is already at quota and our size-class
				 * freelist is empty, sweep first so evicted blocks populate
				 * part->freelist before we touch dsa_allocate_extended().
				 */
				if (!DsaPointerIsValid(part->freelist[alloc_cls]) &&
					part_quota >= SHCACHE_MIN_PART_QUOTA &&
					alloc_sz <= part_quota / 2 &&
					pg_atomic_read_u64(&part->bytes) + alloc_sz > part_quota)
				{
					uint64		headroom = Min(part_quota / 8, (uint64) SHCACHE_EVICT_MAX_HEADROOM);

					ShCacheEvictPartitionLocked(part_idx, part_quota - headroom);
				}

				if (DsaPointerIsValid(part->freelist[alloc_cls]))
				{
					dsa_pointer dp = part->freelist[alloc_cls];

					part->freelist[alloc_cls] =
						*(dsa_pointer *) dsa_get_address(shcache_dsa, dp);
					part->free_bytes -= (uint32) alloc_sz;
					new_dp = dp;
				}
				else
				{
					new_dp = dsa_allocate_extended(shcache_dsa, alloc_sz, DSA_ALLOC_NO_OOM | DSA_ALLOC_SOFT_DSM);
					if (!DsaPointerIsValid(new_dp))
					{
						ShCacheDrainFreelistLocked(part);
						ShCacheEvictPartitionLocked(part_idx, pg_atomic_read_u64(&part->bytes) / 2);
						ShCacheDrainFreelistLocked(part);
						ShCacheFlushGarbageLocked(part);
						new_dp = dsa_allocate_extended(shcache_dsa, alloc_sz, DSA_ALLOC_NO_OOM | DSA_ALLOC_SOFT_DSM);
					}
				}
			}

			if (DsaPointerIsValid(new_dp))
			{
				ShCacheEntry *ne;

				shcache_pending_alloc = new_dp;
				ne = (ShCacheEntry *) dsa_get_address(shcache_dsa, new_dp);
				memset(ne, 0, sizeof(ShCacheEntry));
				ne->bucket_hash = handle->bucket_hash;
				ne->kind = (uint8) handle->kind;
				ne->flags = SHCACHE_FLAG_VALID;
				pg_atomic_init_u32(&ne->clock_ref, ShCacheInitialClockRef(handle->kind));
				ne->cache_id = handle->cache_id;
				ne->key_len = handle->key_len;
				ne->db_id = handle->db_id;
				ne->obj_hash = handle->obj_hash;
				ne->loader_proc = INVALID_PROC_NUMBER;
				ne->alloc_size = (uint32) alloc_sz;
				ne->data_len = (uint32) payload_len;
				ne->global_epoch = handle->global_epoch;
				ne->kind_epoch = handle->kind_epoch;
				if (handle->key_len > 0)
					memcpy(SHCACHE_ENTRY_KEY_PTR(ne), key_ptr, handle->key_len);
				memcpy(SHCACHE_ENTRY_DATA_PTR(ne), payload, payload_len);

				{
					dsa_pointer *head = ShCacheBucketPtr(shcache_ctl, part_idx, bucket_idx);

					ne->next = *head;
					*head = new_dp;
				}
				shcache_pending_alloc = InvalidDsaPointer;
				ShCachePartAddUsageLocked(part, alloc_sz, 1);
				inserted = true;

				if (part_quota >= SHCACHE_MIN_PART_QUOTA && alloc_sz <= part_quota / 2)
				{
					if (pg_atomic_read_u64(&part->bytes) > part_quota)
					{
						uint64		headroom = Min(part_quota / 8, (uint64) SHCACHE_EVICT_MAX_HEADROOM);

						ShCacheEvictPartitionLocked(part_idx, part_quota - headroom);
					}
				}
				else
				{
					uint64		local_cap = Max(part_quota, (uint64) alloc_sz);

					if (pg_atomic_read_u64(&part->bytes) > local_cap)
						ShCacheEvictPartitionLocked(part_idx, local_cap);
					check_global_limit = true;
				}
			}
		}

		Assert(!was_active || !shcache_proc_stub.active);
		ShCacheFlushGarbageLocked(part);
		LWLockRelease(&part->lock);

		ShCacheFlushPendingBroadcast();

		if (DsaPointerIsValid(new_dp) && !inserted)
		{
			shcache_pending_alloc = InvalidDsaPointer;
			dsa_free(shcache_dsa, new_dp);
		}

		/*
		 * Fallback for very small shared_cache_max_size (< 4 MB, e.g. test
		 * configs) or oversized entries exceeding half a partition quota
		 * (typically large PartitionDesc or relcache images): sweep
		 * neighboring partitions in small increments until global usage fits
		 * within limit_bytes.
		 */
		if (inserted && check_global_limit && ShCacheTotalBytes() > limit_bytes)
		{
			uint64		step_free = Max(limit_bytes / 16, (uint64) 4096);

			for (uint32 k = 0;
				 k < SHCACHE_NUM_PARTITIONS && ShCacheTotalBytes() > limit_bytes;
				 k++)
			{
				uint32		other_idx = (part_idx + k) & (SHCACHE_NUM_PARTITIONS - 1);
				ShCachePartition *other_part = &shcache_ctl->parts[other_idx];
				uint64		other_cur = pg_atomic_read_u64(&other_part->bytes);

				if (other_cur == 0)
					continue;
				if (other_idx == part_idx && other_cur <= alloc_sz)
					continue;

				if (LWLockConditionalAcquire(&other_part->lock, LW_EXCLUSIVE))
				{
					uint64		cur = pg_atomic_read_u64(&other_part->bytes);
					uint64		target = cur > step_free ? cur - step_free : 0;

					if (other_idx == part_idx && target < alloc_sz)
						target = alloc_sz;
					ShCacheEvictPartitionLocked(other_idx, target);
					ShCacheFlushGarbageLocked(other_part);
					LWLockRelease(&other_part->lock);
				}
			}
		}

		/*
		 * If shared_cache_max_size was dropped to 0 while we held a stub or
		 * pre-allocation (or concurrently with inserting an entry),
		 * ShCacheEnforceLimit() may have already set applied_limit = 0.  Trim
		 * empty external DSM segments now, and request a partition sweep when
		 * inserted == true (or if trimming is deferred during exit).
		 */
		ShCacheMaybeTrimDisabled(inserted);
	}

	handle->active = false;
	handle->can_store = false;
	handle->stub_dp = InvalidDsaPointer;
	ShCacheFreeHandleKey(handle);
}

/*
 * Give up a load without publishing during normal (non-error) control flow.
 */
void
SharedCacheAbortLoad(ShCacheLoadHandle *handle)
{
	if (LWLockHoldingAny())
	{
		handle->active = false;
		handle->can_store = false;
		return;
	}
	SharedCacheFinishLoad(handle, NULL, 0, false);
}

/*
 * Give up a load from a PG_CATCH() unwind path without risking a secondary
 * ERROR (such as dsm_attach() failure while scanning other backends' entries).
 * Releases only this handle's own already-mapped LOADING stub; unlinking and
 * freeing happen on subsequent scans or at ShCacheEnforceLimit().
 */
void
SharedCacheAbortLoadOnError(ShCacheLoadHandle *handle)
{
	bool		owns_stub;

	if (!handle->active && !handle->can_store)
		return;

	owns_stub = handle->active &&
		shcache_proc_stub.active &&
		shcache_proc_stub.stub_dp == handle->stub_dp;

	handle->active = false;
	handle->can_store = false;
	handle->stub_dp = InvalidDsaPointer;
	ShCacheFreeHandleKey(handle);

	if (owns_stub && !LWLockHoldingAny())
		ShCacheReleaseProcStub();
	else if (shcache_ctl != NULL &&
			 pg_atomic_read_u32(&shcache_ctl->config_limit) == 0)
		pg_atomic_write_u32(&shcache_ctl->disable_cleanup_pending, 1);
}

void
SharedCacheGetStats(ShCacheStats *stats)
{
	memset(stats, 0, sizeof(ShCacheStats));
	if (shcache_ctl == NULL)
		return;

	if ((pg_atomic_read_u32(&shcache_ctl->applied_limit) !=
		 pg_atomic_read_u32(&shcache_ctl->config_limit) ||
		 pg_atomic_read_u32(&shcache_ctl->disable_cleanup_pending) != 0) &&
		(pg_atomic_read_u32(&shcache_ctl->config_limit) > 0 ||
		 pg_atomic_read_u32(&shcache_ctl->dsa_initialized) != 0))
		ShCacheEnforceLimit();

	stats->invals = pg_atomic_read_u64(&shcache_ctl->invals);

	if (pg_atomic_read_u32(&shcache_ctl->dsa_initialized) == 0)
		return;
	pg_read_barrier();

	if (shcache_dsa != NULL || (ShCacheLimitBytes() > 0 && ShCacheEnsureAttached()))
		stats->dsa_bytes = dsa_get_total_size(shcache_dsa);

	for (int i = 0; i < SHCACHE_NUM_PARTITIONS; i++)
	{
		ShCachePartition *part = &shcache_ctl->parts[i];

		stats->bytes += pg_atomic_read_u64(&part->bytes);
		stats->entries += (int64) pg_atomic_read_u64(&part->entries);
		stats->cat_hits += pg_atomic_read_u64(&part->cat_hits);
		stats->cat_misses += pg_atomic_read_u64(&part->cat_misses);
		stats->rel_hits += pg_atomic_read_u64(&part->rel_hits);
		stats->rel_misses += pg_atomic_read_u64(&part->rel_misses);
		stats->plan_hits += pg_atomic_read_u64(&part->plan_hits);
		stats->plan_misses += pg_atomic_read_u64(&part->plan_misses);
		stats->evictions += pg_atomic_read_u64(&part->evictions);
	}
}

/*
 * Remove a specific exact-key entry from L2 (e.g. a cached plan whose
 * per-relation dependency epoch has advanced).
 */
void
SharedCacheInvalidateKey(ShCacheKind kind,
						 Oid db_id,
						 int16 cache_id,
						 uint32 obj_hash,
						 const void *key_bytes,
						 uint16 key_len)
{
	uint32		bucket_hash;
	uint32		part_idx;
	uint32		bucket_idx;
	ShCachePartition *part;
	dsa_pointer *prev_ptr;
	dsa_pointer cur_dp;

	if (shcache_ctl == NULL || !ShCacheEnsureAttached())
		return;

	bucket_hash = ShCacheComputeBucketHash(kind, db_id, cache_id, obj_hash);
	part_idx = ShCachePartIdx(bucket_hash);
	bucket_idx = ShCacheBucketIdx(bucket_hash);
	part = &shcache_ctl->parts[part_idx];

	LWLockAcquire(&part->lock, LW_EXCLUSIVE);
	prev_ptr = ShCacheBucketPtr(shcache_ctl, part_idx, bucket_idx);
	cur_dp = *prev_ptr;
	while (DsaPointerIsValid(cur_dp))
	{
		ShCacheEntry *e = (ShCacheEntry *) dsa_get_address(shcache_dsa, cur_dp);
		dsa_pointer next_dp = e->next;

		if (!(e->flags & SHCACHE_FLAG_LOADING) &&
			e->kind == (uint8) kind &&
			e->db_id == db_id &&
			e->cache_id == cache_id &&
			e->obj_hash == obj_hash &&
			e->key_len == key_len &&
			(key_len == 0 || memcmp(SHCACHE_ENTRY_KEY_PTR(e), key_bytes, key_len) == 0))
		{
			*prev_ptr = next_dp;
			ShCacheFreeEntryLocked(part, cur_dp, e);
			pg_atomic_fetch_add_u64(&shcache_ctl->invals, 1);
			cur_dp = next_dp;
			continue;
		}
		prev_ptr = &e->next;
		cur_dp = next_dp;
	}
	ShCacheFlushGarbageLocked(part);
	LWLockRelease(&part->lock);
}

Size
SharedCacheMaxPlanPayloadBytes(void)
{
	uint64		limit = ShCacheLimitBytes();
	uint64		cap = limit / 4;

	if (cap > (uint64) (8 * 1024 * 1024))
		cap = (uint64) (8 * 1024 * 1024);
	return (Size) cap;
}

uint16
SharedCachePlanRelBucket(Oid relid)
{
	return (uint16) (murmurhash32((uint32) relid) & SHCACHE_PLAN_EPOCH_MASK);
}

/*
 * All functions of a database share a bucket.  The planner uses functions that
 * the plan does not record, such as those called by constraints, partition
 * bounds, type I/O or other functions, so changing any function has to discard
 * every plan of the database.
 */
uint16
SharedCachePlanObjBucket(Oid db_id, int16 cache_id, uint32 hashval)
{
	uint32		h;

	if (cache_id == PROCOID)
		hashval = murmurhash32((uint32) db_id);
	h = hash_combine(murmurhash32((uint32) cache_id), hashval);

	return (uint16) (h & SHCACHE_PLAN_EPOCH_MASK);
}

uint64
SharedCachePlanReadRoleEpoch(void)
{
	if (shcache_ctl == NULL)
		return 0;
	return pg_atomic_read_u64(&shcache_ctl->plan_role_epoch);
}

uint64
SharedCachePlanReadDepEpoch(uint16 bucket)
{
	if (shcache_ctl == NULL)
		return 0;
	Assert(bucket < SHCACHE_PLAN_EPOCH_BUCKETS);
	return pg_atomic_read_u64(&shcache_ctl->plan_dep_epoch[bucket]);
}
