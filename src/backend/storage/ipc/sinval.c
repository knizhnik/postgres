/*-------------------------------------------------------------------------
 *
 * sinval.c
 *	  POSTGRES shared cache invalidation communication code.
 *
 * Portions Copyright (c) 1996-2026, PostgreSQL Global Development Group
 * Portions Copyright (c) 1994, Regents of the University of California
 *
 *
 * IDENTIFICATION
 *	  src/backend/storage/ipc/sinval.c
 *
 *-------------------------------------------------------------------------
 */
#include "postgres.h"

#include "access/xact.h"
#include "miscadmin.h"
#include "storage/latch.h"
#include "storage/sinvaladt.h"
#include "utils/inval.h"
#include "utils/shcache.h"


uint64		SharedInvalidMessageCounter;


/*
 * Because backends sitting idle will not be reading sinval events, we
 * need a way to give an idle backend a swift kick in the rear and make
 * it catch up before the sinval queue overflows and forces it to go
 * through a cache reset exercise.  This is done by sending
 * PROCSIG_CATCHUP_INTERRUPT to any backend that gets too far behind.
 *
 * The signal handler will set an interrupt pending flag and will set the
 * processes latch. Whenever starting to read from the client, or when
 * interrupted while doing so, ProcessClientReadInterrupt() will call
 * ProcessCatchupEvent().
 */
volatile sig_atomic_t catchupInterruptPending = false;


/*
 * SendSharedInvalidMessages
 *	Add shared-cache-invalidation message(s) to the global SI message queue.
 */
void
SendSharedInvalidMessages(const SharedInvalidationMessage *msgs, int n)
{
	SIInsertDataEntries(msgs, n);
}

/*
 * File-scope invalidation dispatch state so
 * SharedInvalidHasBufferedMessages() can keep L2 bypassed until local
 * invalidation or reset processing finishes (including the final message of a
 * batch and resetFunction()):
 * - nextmsg / nummsgs: messages copied out of sinvaladt.c not yet dispatched
 * - sinval_dispatch_depth: nesting depth inside ReceiveSharedInvalidMessages()
 * - sinval_reset_depth: outermost dispatch depth where resetFunction() is
 *   running, so inner recursive calls defer sinval_force_reset retries until
 *   that outer reset finishes and do not clear sinval_reset_depth early
 * - sinval_force_reset: set on PG_CATCH() if a ReceiveSharedInvalidMessages()
 *   call aborts while SharedCacheIsActive() or inside any resetFunction() call
 *   (and also used by the fast path to hand a getResult < 0 reset into the
 *   PG_TRY() loop), so the next call completes a full resetFunction() pass
 *   before draining further messages from sinvaladt.c
 *
 * We use volatile to prevent bugs if a compiler doesn't realize that
 * recursion is a possibility.
 */
static volatile int nextmsg = 0;
static volatile int nummsgs = 0;
static volatile int sinval_dispatch_depth = 0;
static volatile int sinval_reset_depth = 0;
static volatile bool sinval_force_reset = false;

bool
SharedInvalidHasBufferedMessages(void)
{
	Assert(sinval_reset_depth <= sinval_dispatch_depth);

	return sinval_dispatch_depth > 0 ||
		sinval_force_reset ||
		nextmsg < nummsgs;
}

#define MAXINVALMSGS 32

/*
 * ReceiveSharedInvalidMessagesBatch
 *		Core drain loop shared inside the PG_TRY-guarded body of
 *		ReceiveSharedInvalidMessages().
 */
static void
ReceiveSharedInvalidMessagesBatch(SharedInvalidationMessage *messages,
								  void (*invalFunction) (SharedInvalidationMessage *msg),
								  void (*resetFunction) (void))
{
	/* Deal with any messages still pending from an outer recursion */
	while (nextmsg < nummsgs)
	{
		SharedInvalidationMessage msg = messages[nextmsg++];

		SharedInvalidMessageCounter++;
		invalFunction(&msg);
	}

	do
	{
		int			getResult;

		nextmsg = nummsgs = 0;

		/* Try to get some more messages */
		getResult = SIGetDataEntries(messages, MAXINVALMSGS);

		if (getResult < 0)
		{
			/* got a reset message */
			int			prev_reset_depth = sinval_reset_depth;

			elog(DEBUG4, "cache state reset");
			SharedInvalidMessageCounter++;
			if (prev_reset_depth == 0)
				sinval_reset_depth = sinval_dispatch_depth;
			resetFunction();
			sinval_reset_depth = prev_reset_depth;
			break;				/* nothing more to do */
		}

		/*
		 * Process them, being wary that a recursive call might eat some
		 */
		nextmsg = 0;
		nummsgs = getResult;

		while (nextmsg < nummsgs)
		{
			SharedInvalidationMessage msg = messages[nextmsg++];

			SharedInvalidMessageCounter++;
			invalFunction(&msg);
		}

		/*
		 * We only need to loop if the last SIGetDataEntries call (which might
		 * have been within a recursive call) returned a full buffer.
		 */
	} while (nummsgs == MAXINVALMSGS);
}

/*
 * ReceiveSharedInvalidMessages
 *		Process shared-cache-invalidation messages waiting for this backend
 *
 * We guarantee to process all messages that had been queued before the
 * routine was entered.  It is of course possible for more messages to get
 * queued right after our last SIGetDataEntries call.
 *
 * NOTE: it is entirely possible for this routine to be invoked recursively
 * as a consequence of processing inside the invalFunction or resetFunction.
 * Furthermore, such a recursive call must guarantee that all outstanding
 * inval messages have been processed before it exits.  This is the reason
 * for the strange-looking choice to use a statically allocated buffer array
 * and counters; it's so that a recursive call can process messages already
 * sucked out of sinvaladt.c.
 */
void
ReceiveSharedInvalidMessages(void (*invalFunction) (SharedInvalidationMessage *msg),
							 void (*resetFunction) (void))
{
	static SharedInvalidationMessage messages[MAXINVALMSGS];

	/*
	 * Keep the zero-PG_TRY fast path strictly for idle calls when L2 is
	 * inactive.  If SIGetDataEntries() finds messages or a reset, hand them
	 * off to the PG_TRY loop below so sinval_dispatch_depth /
	 * sinval_reset_depth and abort recovery still apply if
	 * shared_cache_max_size is raised 0 -> >0 during dispatch.
	 */
	if (!SharedCacheIsActive() &&
		!sinval_force_reset &&
		sinval_dispatch_depth == 0 &&
		nextmsg == nummsgs)
	{
		int			getResult = SIGetDataEntries(messages, MAXINVALMSGS);

		if (getResult == 0)
		{
			/*
			 * We are now caught up.  Pass on any catchup signal, as below.
			 */
			if (catchupInterruptPending)
			{
				elog(DEBUG4, "sinval catchup complete, cleaning queue");
				SICleanupQueue(false, 0);
			}
			return;
		}

		if (getResult < 0)
			sinval_force_reset = true;
		else
		{
			nextmsg = 0;
			nummsgs = getResult;
		}
	}

	sinval_dispatch_depth++;
	PG_TRY();
	{
		for (;;)
		{
			/*
			 * If an earlier ReceiveSharedInvalidMessages() call failed while
			 * SharedCacheIsActive() (possibly mid-batch or before a reset
			 * completed), force a full local cache reset before resuming
			 * normal invalidation processing.
			 */
			if (unlikely(sinval_force_reset) && sinval_reset_depth == 0)
			{
				sinval_force_reset = false;
				nextmsg = nummsgs = 0;
				SharedInvalidMessageCounter++;
				sinval_reset_depth = sinval_dispatch_depth;
				resetFunction();
				sinval_reset_depth = 0;
			}

			ReceiveSharedInvalidMessagesBatch(messages, invalFunction,
											  resetFunction);

			if (likely(!sinval_force_reset) || sinval_reset_depth != 0)
				break;
		}

		/*
		 * We are now caught up.  If we received a catchup signal, call
		 * SICleanupQueue().  This is not so much because we need to flush
		 * dead messages right now, as that we want to pass on the catchup
		 * signal to the next slowest backend.  "Daisy chaining" the catchup
		 * signal this way avoids creating spikes in system load for what
		 * should be just a background maintenance activity.
		 *
		 * SICleanupQueue() resets catchupInterruptPending, unless we got
		 * signaled again in the meanwhile.
		 */
		if (catchupInterruptPending)
		{
			elog(DEBUG4, "sinval catchup complete, cleaning queue");
			SICleanupQueue(false, 0);
		}
	}
	PG_CATCH();
	{
		/*
		 * Force a full local reset on retry whenever L2 is active or an outer
		 * resetFunction() aborted mid-reset (even if L2 was just disabled >0
		 * -> 0 while fulfilling a pending sinval_force_reset).
		 */
		if (SharedCacheIsActive() || sinval_reset_depth == sinval_dispatch_depth)
		{
			sinval_force_reset = true;
			nextmsg = 0;
			nummsgs = 0;
		}
		if (sinval_reset_depth == sinval_dispatch_depth)
			sinval_reset_depth = 0;
		sinval_dispatch_depth--;
		PG_RE_THROW();
	}
	PG_END_TRY();
	sinval_dispatch_depth--;
}


/*
 * HandleCatchupInterrupt
 *
 * This is called when PROCSIG_CATCHUP_INTERRUPT is received.
 *
 * We used to directly call ProcessCatchupEvent directly when idle. These days
 * we just set a flag to do it later and notify the process of that fact by
 * setting the process's latch.
 */
void
HandleCatchupInterrupt(void)
{
	/*
	 * Note: this is called by a SIGNAL HANDLER. You must be very wary what
	 * you do here.
	 */

	catchupInterruptPending = true;

	/* latch will be set by procsignal_sigusr1_handler */
}

/*
 * ProcessCatchupInterrupt
 *
 * The portion of catchup interrupt handling that runs outside of the signal
 * handler, which allows it to actually process pending invalidations.
 */
void
ProcessCatchupInterrupt(void)
{
	while (catchupInterruptPending)
	{
		/*
		 * What we need to do here is cause ReceiveSharedInvalidMessages() to
		 * run, which will do the necessary work and also reset the
		 * catchupInterruptPending flag.  If we are inside a transaction we
		 * can just call AcceptInvalidationMessages() to do this.  If we
		 * aren't, we start and immediately end a transaction; the call to
		 * AcceptInvalidationMessages() happens down inside transaction start.
		 *
		 * It is awfully tempting to just call AcceptInvalidationMessages()
		 * without the rest of the xact start/stop overhead, and I think that
		 * would actually work in the normal case; but I am not sure that
		 * things would clean up nicely if we got an error partway through.
		 */
		if (IsTransactionOrTransactionBlock())
		{
			elog(DEBUG4, "ProcessCatchupEvent inside transaction");
			AcceptInvalidationMessages();
		}
		else
		{
			elog(DEBUG4, "ProcessCatchupEvent outside transaction");
			StartTransactionCommand();
			CommitTransactionCommand();
		}
	}
}
