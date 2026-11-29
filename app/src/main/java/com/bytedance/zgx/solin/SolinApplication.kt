package com.bytedance.zgx.solin

import android.app.Application
import com.bytedance.zgx.solin.data.SolinDatabase
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.Job
import kotlinx.coroutines.NonCancellable
import kotlinx.coroutines.SupervisorJob
import kotlinx.coroutines.TimeoutCancellationException
import kotlinx.coroutines.coroutineScope
import kotlinx.coroutines.flow.MutableStateFlow
import kotlinx.coroutines.flow.StateFlow
import kotlinx.coroutines.flow.asStateFlow
import kotlinx.coroutines.launch
import kotlinx.coroutines.runBlocking
import kotlinx.coroutines.withContext
import kotlinx.coroutines.withTimeout

class SolinApplication : Application() {
    private val applicationScope = CoroutineScope(SupervisorJob() + Dispatchers.IO)
    private val slots = ContainerSlots(
        scope = applicationScope,
        create = { skipLocalModelRuntime ->
            SolinAppContainer(
                context = this,
                skipLocalModelRuntime = skipLocalModelRuntime,
            )
        },
        close = SolinAppContainer::close,
        awaitClosed = SolinAppContainer::awaitClosed,
        closeDatabase = SolinDatabase::closeForInstrumentation,
        loading = SolinAppContainerInitialization.Loading,
        ready = SolinAppContainerInitialization::Ready,
        failed = SolinAppContainerInitialization::Failed,
    )

    fun appContainerState(
        skipLocalModelRuntime: Boolean,
    ): StateFlow<SolinAppContainerInitialization> = slots.state(skipLocalModelRuntime)

    fun readyAppContainer(skipLocalModelRuntime: Boolean): SolinAppContainer? =
        slots.readyContainer(skipLocalModelRuntime)

    /**
     * Instrumentation reset for the container/UI-runtime scope: every container is closed and
     * quiescent (initialization joined, ViewModel roots, container scope and agent runtime exited)
     * before [SolinDatabase] is closed. Throws on timeout or close failure without closing Room;
     * see [ContainerSlots.reset].
     *
     * Not claimed here: migration fixtures that open their own raw databases, Room's cancellable
     * one-shot SELECTs, and independent background executors such as the process-wide shadow
     * executor of `DecisionModelPlacementPolicy`.
     */
    internal fun clearContainersForInstrumentation() = slots.reset()
}

/**
 * Per-flavor container initialization slots plus the quiescence barrier that resets them.
 *
 * Threat: closing Room while an old container's coroutines still run lets a stale job hit a
 * closed database or overwrite state a later test restored. Reset therefore cancels first, then
 * waits under one deadline, and only then closes the database. A timeout keeps the retired slots
 * so a retry can finish the job, and new initialization is rejected until a reset succeeds.
 */
internal class ContainerSlots<C : Any, S : Any>(
    private val scope: CoroutineScope,
    private val create: (Boolean) -> C,
    private val close: (C) -> Unit,
    private val awaitClosed: suspend (C) -> Unit,
    private val closeDatabase: () -> Unit,
    private val loading: S,
    private val ready: (C) -> S,
    private val failed: (Throwable) -> S,
    private val resetTimeoutMillis: Long = RESET_TIMEOUT_MILLIS,
) {
    private class Slot<C : Any, S : Any>(initial: S) {
        val state = MutableStateFlow(initial)
        var job: Job? = null
        var container: C? = null
        var stale = false
        var closeIssued = false
    }

    private val lock = Any()
    private val resetLock = Any()
    private val active = mutableMapOf<Boolean, Slot<C, S>>()
    private val retirees = mutableListOf<Slot<C, S>>()
    private var resetting = false

    fun state(skipLocalModelRuntime: Boolean): StateFlow<S> = synchronized(lock) {
        val slot = active[skipLocalModelRuntime]
            ?: if (resetting || retirees.isNotEmpty()) {
                Slot<C, S>(failed(IllegalStateException(REJECTED_MESSAGE)))
            } else {
                start(skipLocalModelRuntime)
            }
        slot.state.asStateFlow()
    }

    fun readyContainer(skipLocalModelRuntime: Boolean): C? = synchronized(lock) {
        active[skipLocalModelRuntime]?.container
    }

    private fun start(skip: Boolean): Slot<C, S> {
        val slot = Slot<C, S>(loading)
        active[skip] = slot
        slot.job = scope.launch {
            val result = runCatching { create(skip) }
            val stale = synchronized(lock) {
                if (active[skip] !== slot) {
                    result.getOrNull()?.also {
                        slot.container = it
                        slot.stale = true
                    }
                } else {
                    slot.container = result.getOrNull()
                    slot.state.value = result.fold(onSuccess = ready, onFailure = failed)
                    null
                }
            }
            // Retired while constructing: close and drain it here. A failure is never rethrown into
            // the application scope; the container stays on the slot (closeIssued=false) and the
            // reset that is joining this job closes it again and reports the failure.
            if (stale != null) {
                withContext(NonCancellable) {
                    runCatching {
                        close(stale)
                        synchronized(lock) { slot.closeIssued = true }
                        awaitClosed(stale)
                    }
                }
            }
        }
        return slot
    }

    fun reset() = synchronized(resetLock) {
        val batch = synchronized(lock) {
            resetting = true
            retirees += active.values
            active.clear()
            retirees.toList()
        }
        try {
            batch.forEach { it.job?.cancel() }
            // Ready containers are closed before anything is awaited. A failed close is retried by
            // the next reset and rethrown only after the waits, so the waits still run.
            var closeFailure = closePending(batch, includeStale = false)
            try {
                runBlocking {
                    withTimeout(resetTimeoutMillis) {
                        coroutineScope { batch.forEach { slot -> launch { slot.job?.join() } } }
                        // Containers whose constructor finished after retirement are only known now.
                        closePending(batch, includeStale = true)?.let { failure ->
                            closeFailure = closeFailure?.also { it.addSuppressed(failure) } ?: failure
                        }
                        val containers = synchronized(lock) { batch.mapNotNull { it.container } }
                        coroutineScope { containers.forEach { launch { awaitClosed(it) } } }
                    }
                }
            } catch (timeout: TimeoutCancellationException) {
                throw IllegalStateException(
                    "Container quiescence timed out after ${resetTimeoutMillis}ms " +
                        "(initializing=${batch.count { it.job?.isCompleted == false }}, " +
                        "containers=${synchronized(lock) { batch.count { it.container != null } }}); " +
                        "database left open, retry reset",
                    closeFailure ?: timeout,
                )
            }
            closeFailure?.let { throw it }
            closeDatabase()
            synchronized(lock) { retirees.clear() }
        } finally {
            synchronized(lock) { resetting = false }
        }
    }

    private fun closePending(batch: List<Slot<C, S>>, includeStale: Boolean): Throwable? {
        var failure: Throwable? = null
        batch.forEach { slot ->
            val container = synchronized(lock) {
                slot.container?.takeIf { !slot.closeIssued && (includeStale || !slot.stale) }
            } ?: return@forEach
            try {
                close(container)
                synchronized(lock) { slot.closeIssued = true }
            } catch (t: Throwable) {
                failure = failure?.also { it.addSuppressed(t) } ?: t
            }
        }
        return failure
    }

    companion object {
        const val RESET_TIMEOUT_MILLIS = 10_000L
        const val REJECTED_MESSAGE = "Container initialization rejected: reset in progress or incomplete"
    }
}

sealed interface SolinAppContainerInitialization {
    data object Loading : SolinAppContainerInitialization

    data class Ready(
        val container: SolinAppContainer,
    ) : SolinAppContainerInitialization

    data class Failed(
        val cause: Throwable,
    ) : SolinAppContainerInitialization
}
