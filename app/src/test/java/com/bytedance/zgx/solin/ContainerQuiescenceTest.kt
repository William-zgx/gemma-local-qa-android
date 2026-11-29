package com.bytedance.zgx.solin

import com.bytedance.zgx.solin.audit.RemoteSendAuditLog
import com.bytedance.zgx.solin.audit.RemoteSendAuditSink
import com.bytedance.zgx.solin.audit.ToolAuditLog
import com.bytedance.zgx.solin.background.BackgroundTaskScheduler
import com.bytedance.zgx.solin.background.PeriodicCheckPolicySummary
import com.bytedance.zgx.solin.data.BundledModelInstaller
import com.bytedance.zgx.solin.data.FirstRunSetupStore
import com.bytedance.zgx.solin.data.GenerationParametersStore
import com.bytedance.zgx.solin.data.HuggingFaceAuthStore
import com.bytedance.zgx.solin.data.ModelRepositoryFacade
import com.bytedance.zgx.solin.data.ModelSelectionState
import com.bytedance.zgx.solin.data.RemoteModelStore
import com.bytedance.zgx.solin.data.RemoteSendPendingStore
import com.bytedance.zgx.solin.data.SessionStore
import com.bytedance.zgx.solin.download.ModelDownloadClient
import com.bytedance.zgx.solin.memory.MemoryRepository
import com.bytedance.zgx.solin.orchestration.AssistantRouter
import com.bytedance.zgx.solin.presentation.ChatPlacementRuntime
import com.bytedance.zgx.solin.resource.StableResourceBand
import com.bytedance.zgx.solin.resource.StableResourceState
import com.bytedance.zgx.solin.resource.ThermalPressure
import com.bytedance.zgx.solin.runtime.DisabledLiteRtRuntime
import com.bytedance.zgx.solin.runtime.RemoteChatRuntime
import com.bytedance.zgx.solin.tool.ToolExecutor
import java.lang.reflect.Proxy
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
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.ExperimentalCoroutinesApi
import kotlinx.coroutines.Job
import kotlinx.coroutines.SupervisorJob
import kotlinx.coroutines.asCoroutineDispatcher
import kotlinx.coroutines.joinAll
import kotlinx.coroutines.launch
import kotlinx.coroutines.runBlocking
import kotlinx.coroutines.test.resetMain
import kotlinx.coroutines.test.setMain
import kotlinx.coroutines.yield
import org.junit.After
import org.junit.Assert.assertEquals
import org.junit.Assert.assertFalse
import org.junit.Assert.assertNotNull
import org.junit.Assert.assertNull
import org.junit.Assert.assertTrue
import org.junit.Assert.fail
import org.junit.Before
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

    @OptIn(ExperimentalCoroutinesApi::class)
    @Before
    fun installMain() {
        Dispatchers.setMain(dispatcher) // viewModelScope runs on Main.immediate
    }

    @OptIn(ExperimentalCoroutinesApi::class)
    @After
    fun tearDown() {
        Dispatchers.resetMain()
        releases.forEach { runCatching(it) }
        scope.coroutineContext[Job]?.cancel()
        pool.shutdownNow()
    }

    private class Fake {
        val awaitGate = CompletableDeferred<Unit>()
        val closeCalls = AtomicInteger()
        var onClose: (Fake) -> Unit = {}
    }

    private object Loading

    private fun latch(): CountDownLatch = CountDownLatch(1).also { releases += { it.countDown() } }

    private fun gate(fake: Fake): Fake = fake.also { releases += { it.awaitGate.complete(Unit) } }

    private fun newSlots(
        timeoutMillis: Long = 10_000L,
        create: (Boolean) -> Fake
    ) = ContainerSlots<Fake, Any>(
        scope = scope,
        create = create,
        close = {
            it.closeCalls.incrementAndGet()
            events += "close"
            it.onClose(it)
        },
        awaitClosed = { it.awaitGate.await() },
        closeDatabase = {
            roomCloses.incrementAndGet()
            events += "room"
        },
        loading = Loading,
        ready = { it },
        failed = { it },
        resetTimeoutMillis = timeoutMillis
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
        val registry = ViewModelRootRegistry()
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
            failed = { it }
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
        val registry = ViewModelRootRegistry()
        val roomEntered = latch()
        val roomRelease = latch()
        val roomEntries = AtomicInteger()
        terminationScope.launch {
            roomEntries.incrementAndGet()
            roomEntered.countDown()
            roomRelease.await()
        }
        assertTrue(roomEntered.await(5, TimeUnit.SECONDS))

        // Same order as SolinAppContainer.close()/awaitClosed(): roots, then container job.
        registry.close()
        containerJob.cancel()
        val waiter = pool.submit {
            runBlocking {
                registry.awaitClosed()
                containerJob.join()
            }
        }
        assertStillRunning(waiter)

        terminationScope.launch { roomEntries.incrementAndGet() } // onCleared after container close
        roomRelease.countDown()
        waiter.get(5, TimeUnit.SECONDS)
        assertEquals("termination after cancel must not reach Room", 1, roomEntries.get())
    }

    @Test
    fun factoryHoldsLockAgainstCloseSoViewModelIsTrackedThenCancelled() {
        val containerJob = SupervisorJob()
        val registry = ViewModelRootRegistry()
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
            val registry = ViewModelRootRegistry()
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

    @Test
    fun closeFailureStillRunsLaterStepsAndRetryClosesRoomOnce() {
        val fake = gate(Fake())
        // Models SolinAppContainer.close(): the first step throws, the runtime step must still run.
        fake.onClose = { f ->
            val attempt = f.closeCalls.get()
            closeAll(
                { if (attempt == 1) throw IllegalStateException("close boom") },
                { f.awaitGate.complete(Unit) }
            )
        }
        val slots = newSlots { fake }
        slots.state(false)
        waitUntil { slots.readyContainer(false) != null }

        try {
            resetAsync(slots).get(5, TimeUnit.SECONDS)
            fail("close failure must propagate")
        } catch (e: ExecutionException) {
            assertEquals("close boom", e.cause?.message)
        }
        assertEquals("room stays open after a failed close", 0, roomCloses.get())
        assertTrue("later close steps ran despite the failure", fake.awaitGate.isCompleted)
        assertTrue(slots.state(false).value is IllegalStateException)

        resetAsync(slots).get(5, TimeUnit.SECONDS)
        assertEquals("failed close is retried", 2, fake.closeCalls.get())
        assertEquals(1, roomCloses.get())
    }

    @Test
    fun closeAllRunsEveryStepAndRethrowsFirstFailureWithRestSuppressed() {
        val ran = mutableListOf<String>()
        try {
            closeAll(
                {
                    ran += "a"
                    throw IllegalStateException("first")
                },
                { ran += "b" },
                {
                    ran += "c"
                    throw IllegalArgumentException("second")
                }
            )
            fail("expected failure")
        } catch (e: IllegalStateException) {
            assertEquals("first", e.message)
            assertEquals("second", e.suppressed.single().message)
        }
        assertEquals(listOf("a", "b", "c"), ran)
        closeAll({ ran += "d" }) // idempotent no-failure path
    }

    @Test
    fun viewModelOnClearedLaunchesTerminationIntoInjectedScopeOnlyOnce() {
        val entered = latch()
        val release = latch()
        val terminated = CopyOnWriteArrayList<String>()
        val router = stub<AssistantRouter> { method, args ->
            if (method.name == "terminateRun") {
                terminated += args!![0] as String
                entered.countDown()
                release.await()
            }
            null
        }
        val terminationJob = SupervisorJob()
        val viewModel = newViewModel(router, CoroutineScope(terminationJob + dispatcher))
        setActiveRun(viewModel, "run-clear")

        invokeOnCleared(viewModel)
        invokeOnCleared(viewModel)
        assertTrue(entered.await(5, TimeUnit.SECONDS))
        assertEquals(
            "termination must be a child of the injected scope",
            1,
            terminationJob.children.count()
        )
        release.countDown()
        runBlocking { terminationJob.children.toList().joinAll() }
        assertEquals(listOf("run-clear"), terminated.toList())

        val cancelledScope = CoroutineScope(SupervisorJob().also { it.cancel() } + dispatcher)
        val late = newViewModel(router, cancelledScope)
        setActiveRun(late, "run-late")
        invokeOnCleared(late)
        Thread.sleep(100)
        assertEquals("post-cancel termination must not enter the runtime", listOf("run-clear"), terminated.toList())
    }

    @Suppress("UNCHECKED_CAST")
    private inline fun <reified T : Any> stub(
        crossinline handler: (java.lang.reflect.Method, Array<out Any?>?) -> Any?
    ): T = Proxy.newProxyInstance(T::class.java.classLoader, arrayOf(T::class.java)) { _, method, args ->
        handler(method, args) ?: defaultValue(method.returnType)
    } as T

    /** Best-effort non-null default so Kotlin parameter checks in ViewModel init pass. */
    private fun defaultValue(type: Class<*>): Any? = when {
        type == java.lang.Boolean.TYPE -> false
        type == java.lang.Integer.TYPE -> 0
        type == java.lang.Long.TYPE -> 0L
        type == java.lang.Float.TYPE -> 0f
        type == java.lang.Double.TYPE -> 0.0
        type == String::class.java -> ""
        type == List::class.java || type == Collection::class.java -> emptyList<Any>()
        type == Set::class.java -> emptySet<Any>()
        type == Map::class.java -> emptyMap<Any, Any>()
        type.isEnum -> type.enumConstants.first()
        type == kotlinx.coroutines.flow.StateFlow::class.java -> kotlinx.coroutines.flow.MutableStateFlow<Any?>(null)
        type == kotlinx.coroutines.flow.Flow::class.java -> kotlinx.coroutines.flow.emptyFlow<Any>()
        type.isInterface || java.lang.reflect.Modifier.isAbstract(type.modifiers) -> null
        else -> runCatching { type.getDeclaredConstructor().newInstance() }.getOrNull()
    }

    private fun newViewModel(router: AssistantRouter, terminationScope: CoroutineScope) = SolinViewModel(
        modelRepository = stub<ModelRepositoryFacade> { method, _ ->
            if (method.name == "currentState") {
                ModelSelectionState(DEFAULT_CHAT_MODEL_ID, null, null, emptyList())
            } else {
                null
            }
        },
        sessionRepository = stub<SessionStore> { _, _ -> null },
        generationParametersRepository = stub<GenerationParametersStore> { _, _ -> null },
        remoteModelRepository = stub<RemoteModelStore> { _, _ -> null },
        huggingFaceAuthStore = stub<HuggingFaceAuthStore> { _, _ -> null },
        firstRunSetupRepository = stub<FirstRunSetupStore> { _, _ -> null },
        downloadService = stub<ModelDownloadClient> { _, _ -> null },
        runtime = DisabledLiteRtRuntime,
        remoteRuntime = stub<RemoteChatRuntime> { _, _ -> null },
        memoryRepository = MemoryRepository(),
        longTermMemoryControls = MemoryRepository(),
        backgroundTaskScheduler = stub<BackgroundTaskScheduler> { method, _ ->
            if (method.name == "periodicCheckPolicy") PeriodicCheckPolicySummary.disabled() else null
        },
        toolAuditLog = stub<ToolAuditLog> { _, _ -> null },
        actionExecutor = stub<ToolExecutor> { _, _ -> null },
        assistantOrchestrator = router,
        isArm64DeviceProvider = { true },
        ioDispatcher = dispatcher,
        chatPlacementRuntime = stub<ChatPlacementRuntime> { _, _ -> null },
        stableResourceStateProvider = {
            StableResourceState(
                band = StableResourceBand.Normal,
                stableLowMemory = false,
                latestLowMemory = false,
                localHardBlocked = false,
                thermalPressure = ThermalPressure.Normal
            )
        },
        bootCountProvider = { 1L },
        elapsedRealtimeMillis = { 10L },
        remoteSendAuditSink = stub<RemoteSendAuditSink> { _, _ -> null },
        remoteSendAuditLog = stub<RemoteSendAuditLog> { _, _ -> null },
        remoteSendPendingStore = stub<RemoteSendPendingStore> { _, _ -> null },
        bundledModelInstaller = stub<BundledModelInstaller> { _, _ -> null },
        terminationScope = terminationScope
    )

    private fun setActiveRun(viewModel: SolinViewModel, runId: String) {
        val controller = SolinViewModel::class.java.getDeclaredField("chatController").apply {
            isAccessible = true
        }.get(viewModel)
        controller.javaClass.getDeclaredField("activeGenerationRunId").apply {
            isAccessible = true
            set(controller, runId)
        }
    }

    private fun invokeOnCleared(viewModel: SolinViewModel) {
        SolinViewModel::class.java.getDeclaredMethod("onCleared").apply {
            isAccessible = true
            invoke(viewModel)
        }
    }

    @Test
    fun staleConstructorCloseFailureIsRetainedRetriedAndNeverEscapes() {
        val uncaught = CopyOnWriteArrayList<Throwable>()
        val previous = Thread.getDefaultUncaughtExceptionHandler()
        Thread.setDefaultUncaughtExceptionHandler { _, e -> uncaught += e }
        try {
            val createEntered = latch()
            val createRelease = latch()
            val fake = gate(Fake())
            fake.onClose = { f -> if (f.closeCalls.get() == 1) throw IllegalStateException("stale boom") }
            val slots = newSlots {
                createEntered.countDown()
                createRelease.await()
                fake
            }
            slots.state(false)
            assertTrue(createEntered.await(5, TimeUnit.SECONDS))
            val reset = resetAsync(slots)
            assertStillRunning(reset)

            createRelease.countDown() // constructor finishes after retirement; first stale close fails
            waitUntil { fake.closeCalls.get() >= 2 } // the joining reset retries the retained container
            assertStillRunning(reset) // await still pending
            assertEquals("room stays open while stale cleanup is incomplete", 0, roomCloses.get())

            fake.awaitGate.complete(Unit)
            reset.get(5, TimeUnit.SECONDS)
            assertEquals(2, fake.closeCalls.get())
            assertEquals(1, roomCloses.get())
            Thread.sleep(100)
            assertTrue("no uncaught application-scope failure: $uncaught", uncaught.isEmpty())
        } finally {
            Thread.setDefaultUncaughtExceptionHandler(previous)
        }
    }

    @Test
    fun permanentStaleCloseFailureKeepsRoomOpenUntilRetrySucceeds() {
        val createRelease = latch()
        val fail = AtomicBoolean(true)
        val fake = gate(Fake())
        fake.awaitGate.complete(Unit)
        fake.onClose = { if (fail.get()) throw IllegalStateException("stale permanent") }
        val slots = newSlots(timeoutMillis = 2_000L) {
            createRelease.await()
            fake
        }
        slots.state(false)
        val first = resetAsync(slots)
        createRelease.countDown()
        try {
            first.get(5, TimeUnit.SECONDS)
            fail("stale close failure must propagate")
        } catch (e: ExecutionException) {
            assertEquals("stale permanent", e.cause?.message)
        }
        assertEquals(0, roomCloses.get())
        try {
            resetAsync(slots).get(5, TimeUnit.SECONDS)
            fail("retained stale container must fail again")
        } catch (e: ExecutionException) {
            assertEquals("stale permanent", e.cause?.message)
        }
        assertEquals(0, roomCloses.get())
        assertTrue(slots.state(false).value is IllegalStateException)

        fail.set(false)
        resetAsync(slots).get(5, TimeUnit.SECONDS)
        assertEquals(1, roomCloses.get())
    }
}
