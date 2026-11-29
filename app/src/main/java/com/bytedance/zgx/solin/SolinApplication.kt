package com.bytedance.zgx.solin

import android.app.Application
import com.bytedance.zgx.solin.data.SolinDatabase
import java.util.concurrent.atomic.AtomicInteger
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
        containerOf = { (it as? SolinAppContainerInitialization.Ready)?.container },
    )

    fun appContainerState(
        skipLocalModelRuntime: Boolean,
    ): StateFlow<SolinAppContainerInitialization> = slots.state(skipLocalModelRuntime)

    fun readyAppContainer(skipLocalModelRuntime: Boolean): SolinAppContainer? =
        slots.readyContainer(skipLocalModelRuntime)

    /**
     * Single Room-close gate for instrumentation: every container is closed and quiescent
     * (initialization joined, ViewModel roots and agent runtime exited) before [SolinDatabase] is
     * closed. Throws on timeout without closing Room; see [ContainerSlots.reset].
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
    private val containerOf: (S) -> C?,
    private val resetTimeoutMillis: Long = RESET_TIMEOUT_MILLIS,
) {
    private class Slot<S : Any>(initial: S) {
        val state = MutableStateFlow(initial)
        var job: Job? = null
        var closeIssued = false
    }

    private val lock = Any()
    private val resetLock = Any()
    private val active = mutableMapOf<Boolean, Slot<S>>()
    private val retirees = mutableListOf<Slot<S>>()
    private var resetting = false

    fun state(skipLocalModelRuntime: Boolean): StateFlow<S> = synchronized(lock) {
        val slot = active[skipLocalModelRuntime]
            ?: if (resetting || retirees.isNotEmpty()) {
                Slot(failed(IllegalStateException(REJECTED_MESSAGE)))
            } else {
                start(skipLocalModelRuntime)
            }
        slot.state.asStateFlow()
    }

    fun readyContainer(skipLocalModelRuntime: Boolean): C? = synchronized(lock) {
        active[skipLocalModelRuntime]?.state?.value?.let(containerOf)
    }

    private fun start(skip: Boolean): Slot<S> {
        val slot = Slot(loading)
        active[skip] = slot
        slot.job = scope.launch {
            val result = runCatching { create(skip) }
            val stale = synchronized(lock) {
                if (active[skip] !== slot) {
                    result.getOrNull()
                } else {
                    slot.state.value = result.fold(onSuccess = ready, onFailure = failed)
                    null
                }
            }
            // Retired while constructing: this coroutine owns the container, so it closes and
            // drains it itself even though the reset already cancelled this job.
            if (stale != null) {
                withContext(NonCancellable) {
                    close(stale)
                    awaitClosed(stale)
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
            val containers = batch.mapNotNull { slot ->
                containerOf(slot.state.value)?.let { container -> slot to container }
            }
            containers.forEach { (slot, container) ->
                if (!slot.closeIssued) {
                    slot.closeIssued = true
                    close(container)
                }
            }
            val unfinished = AtomicInteger(batch.size + containers.size)
            try {
                runBlocking {
                    withTimeout(resetTimeoutMillis) {
                        coroutineScope {
                            batch.forEach { slot ->
                                launch {
                                    slot.job?.join()
                                    unfinished.decrementAndGet()
                                }
                            }
                            containers.forEach { (_, container) ->
                                launch {
                                    awaitClosed(container)
                                    unfinished.decrementAndGet()
                                }
                            }
                        }
                    }
                }
            } catch (timeout: TimeoutCancellationException) {
                throw IllegalStateException(
                    "Container quiescence timed out after ${resetTimeoutMillis}ms " +
                        "(initializing=${batch.count { it.job?.isCompleted == false }}, " +
                        "unfinishedWaits=${unfinished.get()}); database left open, retry reset",
                    timeout,
                )
            }
            closeDatabase()
            synchronized(lock) { retirees.clear() }
        } finally {
            synchronized(lock) { resetting = false }
        }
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
