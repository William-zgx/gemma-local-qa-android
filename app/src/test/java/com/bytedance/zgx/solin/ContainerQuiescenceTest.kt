package com.bytedance.zgx.solin

import java.util.concurrent.CopyOnWriteArrayList
import java.util.concurrent.CountDownLatch
import java.util.concurrent.ExecutionException
import java.util.concurrent.ExecutorService
import java.util.concurrent.Executors
import java.util.concurrent.Future
import java.util.concurrent.TimeUnit
import java.util.concurrent.TimeoutException
import java.util.concurrent.atomic.AtomicBoolean
import java.util.concurrent.atomic.AtomicInteger
import kotlinx.coroutines.CompletableDeferred
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.Job
import kotlinx.coroutines.SupervisorJob
import kotlinx.coroutines.asCoroutineDispatcher
import kotlinx.coroutines.launch
import kotlinx.coroutines.runBlocking
import kotlinx.coroutines.yield
import org.junit.After
import org.junit.Assert.assertEquals
import org.junit.Assert.assertFalse
import org.junit.Assert.assertNotNull
import org.junit.Assert.assertNull
import org.junit.Assert.assertTrue
import org.junit.Assert.fail
import org.junit.Test

/**
 * Deterministic fixtures for the container quiescence barrier: real threads, latches and
 * deferreds, no sleeps used as synchronization (sleeps only prove "still blocked").
 */
class ContainerQuiescenceTest {
    private val pool: ExecutorService = Executors.newFixedThreadPool(8)
    private val dispatcher = pool.asCoroutineDispatcher()
    private val scope = CoroutineScope(SupervisorJob() + dispatcher)
    private val releases = CopyOnWriteArrayList<() -> Unit>()
    private val events = CopyOnWriteArrayList<String>()
    private val roomCloses = AtomicInteger()

    @After
    fun tearDown() {
        releases.forEach { runCatching(it) }
        scope.coroutineContext[Job]?.cancel()
        pool.shutdownNow()
    }

    private class Fake {
        val awaitGate = CompletableDeferred<Unit>()
        val closeCalls = AtomicInteger()
    }

    private object Loading

    private fun latch(): CountDownLatch = CountDownLatch(1).also { releases += { it.countDown() } }

    private fun gate(fake: Fake): Fake = fake.also { releases += { it.awaitGate.complete(Unit) } }

    private fun newSlots(
        timeoutMillis: Long = 10_000L,
        create: (Boolean) -> Fake,
    ) = ContainerSlots<Fake, Any>(
        scope = scope,
        create = create,
        close = {
            it.closeCalls.incrementAndGet()
            events += "close"
        },
        awaitClosed = { it.awaitGate.await() },
        closeDatabase = {
            roomCloses.incrementAndGet()
            events += "room"
        },
        loading = Loading,
        ready = { it },
        failed = { it },
        containerOf = { it as? Fake },
        resetTimeoutMillis = timeoutMillis,
    )

    private fun resetAsync(slots: ContainerSlots<*, *>): Future<*> = pool.submit { slots.reset() }

    private fun assertStillRunning(future: Future<*>) {
        try {
            future.get(300, TimeUnit.MILLISECONDS)
            fail("expected the barrier to still be waiting")
        } catch (expected: TimeoutException) {
            // still blocked, as required
        }
    }

    private fun waitUntil(condition: () -> Boolean) {
        val deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5)
        while (!condition()) {
            check(System.nanoTime() < deadline) { "condition not reached" }
            Thread.sleep(5)
        }
    }

    @Test
    fun initBlockedThenStaleCleanupBlocks_roomClosesOnlyAfterBoth() {
        val createEntered = latch()
        val createRelease = latch()
        val fake = gate(Fake())
        val slots = newSlots {
            createEntered.countDown()
            createRelease.await()
            fake
        }
        slots.state(false)
        assertTrue(createEntered.await(5, TimeUnit.SECONDS))

        val reset = resetAsync(slots)
        assertStillRunning(reset)
        assertEquals("room must stay open while init is blocked", 0, roomCloses.get())

        createRelease.countDown()
        waitUntil { fake.closeCalls.get() == 1 }
        assertStillRunning(reset)
        assertEquals("room must stay open while stale cleanup is blocked", 0, roomCloses.get())

        fake.awaitGate.complete(Unit)
        reset.get(5, TimeUnit.SECONDS)
        assertEquals(1, roomCloses.get())
        assertEquals(listOf("close", "room"), events.toList())
    }

    @Test
    fun readyContainerIsClosedBeforeWaitingAndRoomClosesAfterAwait() {
        val fake = gate(Fake())
        val slots = newSlots { fake }
        slots.state(false)
        waitUntil { slots.readyContainer(false) != null }

        val reset = resetAsync(slots)
        waitUntil { fake.closeCalls.get() == 1 }
        assertStillRunning(reset)
        assertEquals(0, roomCloses.get())

        fake.awaitGate.complete(Unit)
        reset.get(5, TimeUnit.SECONDS)
        assertEquals(1, roomCloses.get())
        assertNull(slots.readyContainer(false))
    }

    @Test
    fun timeoutLeavesRoomOpenRejectsInitAndRetryClosesExactlyOnce() {
        val created = AtomicInteger()
        val fake = gate(Fake())
        val slots = newSlots(timeoutMillis = 300L) {
            created.incrementAndGet()
            fake
        }
        slots.state(false)
        waitUntil { slots.readyContainer(false) != null }

        try {
            resetAsync(slots).get(5, TimeUnit.SECONDS)
            fail("expected timeout failure")
        } catch (e: ExecutionException) {
            val cause = e.cause
            assertTrue(cause is IllegalStateException)
            assertTrue(cause!!.message!!.contains("timed out"))
            assertTrue(cause.message!!.contains("database left open"))
        }
        assertEquals("room must not close on timeout", 0, roomCloses.get())
        assertEquals(1, fake.closeCalls.get())

        val rejected = slots.state(false).value
        assertTrue(rejected is IllegalStateException)
        assertEquals(1, created.get())
        assertNull(slots.readyContainer(false))

        fake.awaitGate.complete(Unit)
        resetAsync(slots).get(5, TimeUnit.SECONDS)
        assertEquals("exactly one eventual room close", 1, roomCloses.get())
        assertEquals("container closed exactly once across retries", 1, fake.closeCalls.get())

        val reopened = slots.state(false)
        waitUntil { created.get() == 2 }
        assertNotNull(reopened.value)
    }

    @Test
    fun blockedDaoInViewModelRootKeepsRoomOpenAndSuppressesContinuation() {
        val containerJob = SupervisorJob()
        val registry = ViewModelRootRegistry(containerJob)
        val daoEntered = latch()
        val daoRelease = latch()
        val continued = AtomicBoolean(false)
        val root = Job()
        registry.create<Job>(rootOf = { it }) { root }
        CoroutineScope(root + dispatcher).launch {
            daoEntered.countDown()
            daoRelease.await() // legacy blocking DAO call, ignores cancellation
            yield() // the currentState continuation point
            continued.set(true)
        }
        assertTrue(daoEntered.await(5, TimeUnit.SECONDS))

        val slots = ContainerSlots<ViewModelRootRegistry, Any>(
            scope = scope,
            create = { registry },
            close = { it.close() },
            awaitClosed = { it.awaitClosed() },
            closeDatabase = { roomCloses.incrementAndGet() },
            loading = Loading,
            ready = { it },
            failed = { it },
            containerOf = { it as? ViewModelRootRegistry },
        )
        slots.state(false)
        waitUntil { slots.readyContainer(false) != null }

        val reset = resetAsync(slots)
        waitUntil { root.isCancelled }
        assertStillRunning(reset)
        assertEquals(0, roomCloses.get())

        daoRelease.countDown()
        reset.get(5, TimeUnit.SECONDS)
        assertEquals(1, roomCloses.get())
        assertFalse("cancelled root must not continue after the DAO call", continued.get())
    }

    @Test
    fun containerScopeTerminationIsJoinedAndPostCloseTerminationNeverEntersRoom() {
        val containerJob = SupervisorJob()
        val terminationScope = CoroutineScope(dispatcher + containerJob)
        val registry = ViewModelRootRegistry(containerJob)
        val roomEntered = latch()
        val roomRelease = latch()
        val roomEntries = AtomicInteger()
        terminationScope.launch {
            roomEntries.incrementAndGet()
            roomEntered.countDown()
            roomRelease.await()
        }
        assertTrue(roomEntered.await(5, TimeUnit.SECONDS))

        registry.close()
        val waiter = pool.submit { runBlocking { registry.awaitClosed() } }
        assertStillRunning(waiter)

        terminationScope.launch { roomEntries.incrementAndGet() } // onCleared after container close
        roomRelease.countDown()
        waiter.get(5, TimeUnit.SECONDS)
        assertEquals("termination after cancel must not reach Room", 1, roomEntries.get())
    }

    @Test
    fun factoryHoldsLockAgainstCloseSoViewModelIsTrackedThenCancelled() {
        val containerJob = SupervisorJob()
        val registry = ViewModelRootRegistry(containerJob)
        val factoryEntered = latch()
        val factoryRelease = latch()
        val root = Job()
        val created = pool.submit {
            registry.create<Job>(rootOf = { it }) {
                factoryEntered.countDown()
                factoryRelease.await()
                root
            }
        }
        assertTrue(factoryEntered.await(5, TimeUnit.SECONDS))

        val closed = pool.submit { registry.close() }
        assertStillRunning(closed)
        assertTrue("close must not snapshot before registration", root.isActive)

        factoryRelease.countDown()
        created.get(5, TimeUnit.SECONDS)
        closed.get(5, TimeUnit.SECONDS)
        assertTrue("registered root must be cancelled by close", root.isCancelled)
        runBlocking { registry.awaitClosed() }
        try {
            registry.create<Job>(rootOf = { it }) { Job() }
            fail("creation after close must be rejected")
        } catch (expected: IllegalStateException) {
            // rejected
        }
    }

    @Test
    fun factoryCloseRaceNeverLeavesAnUntrackedActiveViewModel() {
        repeat(200) {
            val registry = ViewModelRootRegistry(SupervisorJob())
            val start = CountDownLatch(1)
            val root = Job()
            val creation = pool.submit<Boolean> {
                start.await()
                try {
                    registry.create<Job>(rootOf = { it }) { root }
                    true
                } catch (rejected: IllegalStateException) {
                    false
                }
            }
            val closing = pool.submit {
                start.await()
                registry.close()
            }
            start.countDown()
            val registered = creation.get(5, TimeUnit.SECONDS)
            closing.get(5, TimeUnit.SECONDS)
            runBlocking { registry.awaitClosed() }
            if (registered) {
                assertTrue("registered ViewModel must be cancelled by close", root.isCancelled)
            } else {
                assertTrue("rejected factory never published its root", root.isActive)
                root.cancel()
            }
        }
    }
}
