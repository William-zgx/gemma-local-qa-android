package com.bytedance.zgx.solin.tool

import com.bytedance.zgx.solin.action.MobileActionFunctions
import com.bytedance.zgx.solin.device.CurrentScreenControlProvider
import com.bytedance.zgx.solin.device.ScreenNode
import com.bytedance.zgx.solin.device.ScreenStateReadResult
import com.bytedance.zgx.solin.device.ScreenStateSnapshot
import com.bytedance.zgx.solin.device.SnapshotRefRegistry
import com.bytedance.zgx.solin.device.UiActionExecutionResult
import com.bytedance.zgx.solin.device.UiActionFailureKind
import com.bytedance.zgx.solin.device.UiActionReadResult
import com.bytedance.zgx.solin.device.UiActionStatus
import com.bytedance.zgx.solin.device.UiScrollDirection
import com.bytedance.zgx.solin.device.UiSystemKey
import kotlinx.coroutines.runBlocking
import org.junit.Assert.assertEquals
import org.junit.Assert.assertFalse
import org.junit.Assert.assertNull
import org.junit.Assert.assertTrue
import org.junit.Test

class UiWaitConditionTest {
    private fun snapshot(vararg texts: String, packageName: String = "com.example.shop") = ScreenStateSnapshot(
        id = "s-${texts.joinToString()}",
        packageName = packageName,
        capturedAtMillis = 1L,
        nodes = texts.map { text ->
            ScreenNode(
                id = text,
                text = text,
                contentDescription = "",
                className = "android.widget.TextView",
                bounds = null,
                clickable = false,
                editable = false,
                scrollable = false,
                enabled = true
            )
        },
        textSummary = texts.joinToString(" "),
        truncated = false
    )

    /** Serves [reads] in order (the last one repeats) and records every call it gets. */
    private class ScriptedProvider(private val reads: List<ScreenStateReadResult>) : CurrentScreenControlProvider {
        val calls = mutableListOf<String>()
        private var index = 0

        override fun observeCurrentScreen(maxTextChars: Int, maxNodes: Int): ScreenStateReadResult {
            calls += "observe"
            return reads[minOf(index++, reads.lastIndex)]
        }

        override fun tap(target: String, timeoutMillis: Long) = record("tap")
        override fun typeText(text: String, target: String?, timeoutMillis: Long, allowClipboardPasteFallback: Boolean) = record("type_text")
        override fun submitSearch(timeoutMillis: Long) = record("submit_search")
        override fun scroll(direction: UiScrollDirection, target: String?, timeoutMillis: Long) = record("scroll")
        override fun swipe(
            startXNorm: Int,
            startYNorm: Int,
            endXNorm: Int,
            endYNorm: Int,
            durationMillis: Long,
            timeoutMillis: Long
        ) = record("swipe")
        override fun longPress(xNorm: Int, yNorm: Int, holdMillis: Long, timeoutMillis: Long) = record("long_press")
        override fun pressKey(key: UiSystemKey, timeoutMillis: Long) = record("press_key")
        override fun pressBack(timeoutMillis: Long) = record("press_back")
        override fun waitForScreen(timeoutMillis: Long) = record("wait:$timeoutMillis")
        override fun tapByNormalizedCoords(normalizedX: Int, normalizedY: Int, timeoutMillis: Long) = record("tap_normalized")

        private fun record(action: String): UiActionReadResult {
            calls += action
            return UiActionReadResult.Available(
                UiActionExecutionResult(UiActionStatus.Succeeded, before = null, after = null, summary = "ok", retryable = false)
            )
        }
    }

    private fun waitRequest(vararg arguments: Pair<String, String>) = ToolRequest(toolName = MobileActionFunctions.UI_WAIT, arguments = mapOf(*arguments))

    private fun available(snapshot: ScreenStateSnapshot) = ScreenStateReadResult.Available(snapshot)

    // ── Executor ────────────────────────────────────────────────────────────────────────────

    @Test
    fun conditionMetSucceedsAndOnlyObserves() {
        val provider = ScriptedProvider(listOf(available(snapshot("加载中")), available(snapshot("搜索 结果", "综合"))))
        val request = waitRequest("expectText" to "搜索结果")
        val result = DeviceControlToolExecutor(provider).execute(request)

        assertEquals(ToolStatus.Succeeded, result.status)
        assertEquals("true", result.data["conditionMet"])
        assertEquals("wait", result.data["actionType"])
        // ui_wait never taps or types; it does not even run the settle wait.
        assertEquals(listOf("observe", "observe"), provider.calls)
        assertNull(defaultBuiltInToolRegistry.validateResult(request, result))
    }

    @Test
    fun timeoutFailsWithTimeoutKindAndConditionNotMet() {
        val provider = ScriptedProvider(listOf(available(snapshot("加载中"))))
        val started = System.currentTimeMillis()
        val request = waitRequest("expectText" to "搜索结果", "timeoutMillis" to "100")
        val result = DeviceControlToolExecutor(provider).execute(request)

        assertEquals(ToolStatus.Failed, result.status)
        assertEquals("false", result.data["conditionMet"])
        assertEquals("timeout", result.data["failureKind"])
        assertTrue(result.retryable)
        // 100ms was clamped up to the 500ms floor.
        assertTrue(System.currentTimeMillis() - started >= UI_WAIT_CONDITION_MIN_TIMEOUT_MILLIS)
        assertTrue(provider.calls.all { it == "observe" })
        // Failed private results are sanitized to value-free diagnostics; conditionMet survives.
        val sanitized = defaultBuiltInToolRegistry.validateResult(request, result) ?: result
        assertEquals("false", sanitized.data["conditionMet"])
        assertEquals("timeout", sanitized.data["failureKind"])
    }

    @Test
    fun noConditionKeepsTheSettleWaitPath() {
        val provider = ScriptedProvider(listOf(available(snapshot("x"))))
        val result = DeviceControlToolExecutor(provider).execute(waitRequest("timeoutMillis" to "500"))

        assertEquals(ToolStatus.Succeeded, result.status)
        assertEquals(listOf("wait:500"), provider.calls)
        assertFalse(result.data.containsKey("conditionMet"))
    }

    @Test
    fun noConditionStillRejectsTheOldOutOfRangeTimeout() {
        assertEquals(ToolStatus.Rejected, defaultBuiltInToolRegistry.validate(waitRequest("timeoutMillis" to "15000"))?.status)
        assertNull(defaultBuiltInToolRegistry.validate(waitRequest("timeoutMillis" to "10000")))

        val provider = ScriptedProvider(listOf(available(snapshot("x"))))
        val result = DeviceControlToolExecutor(provider).execute(waitRequest("timeoutMillis" to "15000"))

        assertEquals(ToolStatus.Failed, result.status)
        assertEquals(ToolErrorCode.InvalidRequest, result.error?.code)
        assertTrue(provider.calls.isEmpty())
    }

    @Test
    fun conditionArgumentsPassTheSchema() {
        assertNull(
            defaultBuiltInToolRegistry.validate(
                waitRequest(
                    "expectText" to "综合",
                    "expectGoneText" to "加载中",
                    "expectPackage" to "com.example.shop",
                    "timeoutMillis" to "20000"
                )
            )
        )
    }

    // ── Poll loop (fake clock) ──────────────────────────────────────────────────────────────

    private fun poll(
        condition: UiWaitCondition,
        reads: List<ScreenStateReadResult>,
        guardPackage: String? = null
    ): Pair<UiWaitOutcome, Int> {
        var now = 0L
        var observed = 0
        val outcome = runBlocking {
            awaitUiWaitCondition(
                condition = condition,
                guardPackage = guardPackage,
                observe = { reads[minOf(observed++, reads.lastIndex)] },
                clock = { now },
                sleep = { millis -> now += millis }
            )
        }
        return outcome to observed
    }

    private fun condition(text: String? = null, gone: String? = null, pkg: String? = null, timeout: Long = 2_000L) = UiWaitCondition(expectText = text, expectGoneText = gone, expectPackage = pkg, timeoutMillis = timeout)

    @Test
    fun textMatchingIgnoresWhitespaceAndCase() {
        assertTrue(condition(text = "Search Results").holds(snapshot("search results")))
        assertTrue(condition(text = "搜索结果").holds(snapshot("搜 索\n结果")))
        assertFalse(condition(text = "搜索结果").holds(snapshot("搜索")))
    }

    @Test
    fun goneNeedsAReadableScreen() {
        assertTrue(condition(gone = "加载中").holds(snapshot("综合")))
        assertFalse(condition(gone = "加载中").holds(snapshot("加 载 中…")))
        assertFalse(condition(gone = "加载中").holds(snapshot()))
    }

    @Test
    fun allConditionsMustHold() {
        val both = condition(text = "综合", pkg = "com.example.shop")
        assertTrue(both.holds(snapshot("综合")))
        assertFalse(both.holds(snapshot("综合", packageName = "com.other")))
    }

    @Test
    fun timeoutIsBoundedEvenWhenTheClockStalls() {
        var observed = 0
        val outcome = runBlocking {
            awaitUiWaitCondition(
                condition = condition(text = "never", timeout = 900L),
                guardPackage = null,
                observe = {
                    observed++
                    available(snapshot("x"))
                },
                clock = { 0L },
                sleep = {}
            )
        }
        assertEquals(UiWaitStop.Timeout, outcome.stop)
        assertEquals(900L / UI_WAIT_CONDITION_POLL_INTERVAL_MILLIS + 2, observed.toLong())
    }

    @Test
    fun appSwitchStopsEarlyAfterTwoReads() {
        val (outcome, observed) = poll(
            condition(text = "综合"),
            listOf(available(snapshot("a")), available(snapshot("b", packageName = "com.other"))),
            guardPackage = "com.example.shop"
        )
        assertEquals(UiWaitStop.AppSwitched, outcome.stop)
        assertEquals(3, observed)
    }

    @Test
    fun theWaitedForPackageIsNotAnAppSwitch() {
        val (outcome, _) = poll(
            condition(pkg = "com.other"),
            listOf(available(snapshot("a")), available(snapshot("b", packageName = "com.other"))),
            guardPackage = "com.example.shop"
        )
        assertEquals(UiWaitStop.Met, outcome.stop)
    }

    @Test
    fun aNewOverlayStopsTheWait() {
        val (outcome, _) = poll(
            condition(text = "综合"),
            listOf(available(snapshot("首页")), available(snapshot("优惠券", "红包", "综合")))
        )
        assertEquals(UiWaitStop.DialogAppeared, outcome.stop)
    }

    @Test
    fun theConditionTimeoutFitsTheDeviceControlBoundary() {
        // Worst case: the deadline lands just as one more observe starts (5s observe hard timeout).
        assertTrue(UI_WAIT_CONDITION_MAX_TIMEOUT_MILLIS + 5_000L < DEVICE_CONTROL_TOOL_EXECUTION_TIMEOUT_MILLIS)
    }

    @Test
    fun argumentsParseAndClamp() {
        assertNull(UiWaitCondition.fromArguments(mapOf("timeoutMillis" to "3000")))
        assertEquals(
            UiWaitCondition("综合", null, null, UI_WAIT_CONDITION_DEFAULT_TIMEOUT_MILLIS),
            UiWaitCondition.fromArguments(mapOf("expectText" to " 综合 "))
        )
        assertEquals(
            UI_WAIT_CONDITION_MAX_TIMEOUT_MILLIS,
            UiWaitCondition.fromArguments(mapOf("expectPackage" to "a.b", "timeoutMillis" to "99999"))?.timeoutMillis
        )
    }

    @Test
    fun plainWaitWithExpectedPackageWaitsForTargetAppArrivalAfterLaunch() {
        val oldApp = snapshot("Previous App", packageName = "com.other.prev")
        val targetApp = snapshot("淘宝", "搜索商品", packageName = "com.taobao.taobao")
        var waitCalls = 0
        val provider = object : CurrentScreenControlProvider {
            private var observeCount = 0
            override fun observeCurrentScreen(maxTextChars: Int, maxNodes: Int): ScreenStateReadResult {
                observeCount += 1
                return available(if (observeCount < 2) oldApp else targetApp)
            }
            override fun tap(target: String, timeoutMillis: Long) = error("unused")
            override fun typeText(text: String, target: String?, timeoutMillis: Long, allowClipboardPasteFallback: Boolean) = error("unused")
            override fun submitSearch(timeoutMillis: Long) = error("unused")
            override fun scroll(direction: UiScrollDirection, target: String?, timeoutMillis: Long) = error("unused")
            override fun swipe(startXNorm: Int, startYNorm: Int, endXNorm: Int, endYNorm: Int, durationMillis: Long, timeoutMillis: Long) = error("unused")
            override fun longPress(xNorm: Int, yNorm: Int, holdMillis: Long, timeoutMillis: Long) = error("unused")
            override fun pressKey(key: UiSystemKey, timeoutMillis: Long) = error("unused")
            override fun pressBack(timeoutMillis: Long) = error("unused")
            override fun tapByNormalizedCoords(normalizedX: Int, normalizedY: Int, timeoutMillis: Long) = error("unused")
            override fun waitForScreen(timeoutMillis: Long): UiActionReadResult {
                waitCalls += 1
                val snap = if (waitCalls == 1) oldApp else targetApp
                return UiActionReadResult.Available(
                    UiActionExecutionResult(UiActionStatus.Succeeded, before = snap, after = snap, summary = "ok", retryable = false)
                )
            }
        }

        val result = DeviceControlToolExecutor(provider).execute(
            waitRequest("expectedPackageName" to "com.taobao.taobao", "timeoutMillis" to "2000")
        )

        assertEquals(ToolStatus.Succeeded, result.status)
        assertEquals(2, waitCalls)
    }

    @Test
    fun plainWaitWithExpectedPackageFailsImmediatelyWhenTargetAppLeavesForeground() {
        val targetApp = snapshot("淘宝", packageName = "com.taobao.taobao")
        val otherApp = snapshot("Other", packageName = "com.other.app")
        var observeCalls = 0
        val provider = object : CurrentScreenControlProvider {
            override fun observeCurrentScreen(maxTextChars: Int, maxNodes: Int): ScreenStateReadResult {
                observeCalls += 1
                return available(targetApp)
            }
            override fun tap(target: String, timeoutMillis: Long) = error("unused")
            override fun typeText(text: String, target: String?, timeoutMillis: Long, allowClipboardPasteFallback: Boolean) = error("unused")
            override fun submitSearch(timeoutMillis: Long) = error("unused")
            override fun scroll(direction: UiScrollDirection, target: String?, timeoutMillis: Long) = error("unused")
            override fun swipe(startXNorm: Int, startYNorm: Int, endXNorm: Int, endYNorm: Int, durationMillis: Long, timeoutMillis: Long) = error("unused")
            override fun longPress(xNorm: Int, yNorm: Int, holdMillis: Long, timeoutMillis: Long) = error("unused")
            override fun pressKey(key: UiSystemKey, timeoutMillis: Long) = error("unused")
            override fun pressBack(timeoutMillis: Long) = error("unused")
            override fun tapByNormalizedCoords(normalizedX: Int, normalizedY: Int, timeoutMillis: Long) = error("unused")
            override fun waitForScreen(timeoutMillis: Long): UiActionReadResult = UiActionReadResult.Available(
                UiActionExecutionResult(UiActionStatus.Succeeded, before = targetApp, after = otherApp, summary = "ok", retryable = false)
            )
        }

        val result = DeviceControlToolExecutor(provider).execute(
            waitRequest("expectedPackageName" to "com.taobao.taobao", "timeoutMillis" to "2000")
        )

        assertEquals(ToolStatus.Failed, result.status)
        assertEquals("app_not_foreground", result.data["failureKind"])
        assertEquals(0, observeCalls)
    }

    /** Initial wait settles on the old app; arrival polling then serves [observes] in order (last repeats). */
    private class ArrivalProvider(
        private val oldApp: ScreenStateSnapshot,
        private val observes: List<ScreenStateReadResult>
    ) : CurrentScreenControlProvider {
        val waitTimeouts = mutableListOf<Long>()
        private var observeIndex = 0

        override fun observeCurrentScreen(maxTextChars: Int, maxNodes: Int): ScreenStateReadResult = observes[minOf(observeIndex++, observes.lastIndex)]
        override fun waitForScreen(timeoutMillis: Long): UiActionReadResult {
            waitTimeouts += timeoutMillis
            // The first settle wait lands on the old app; later waits see whatever app the polling arrived in.
            val shown = if (waitTimeouts.size == 1) oldApp else (observes.lastOrNull() as? ScreenStateReadResult.Available)?.snapshot ?: oldApp
            return UiActionReadResult.Available(
                UiActionExecutionResult(UiActionStatus.Succeeded, before = shown, after = shown, summary = "ok", retryable = false)
            )
        }
        override fun tap(target: String, timeoutMillis: Long) = error("unused")
        override fun typeText(text: String, target: String?, timeoutMillis: Long, allowClipboardPasteFallback: Boolean) = error("unused")
        override fun submitSearch(timeoutMillis: Long) = error("unused")
        override fun scroll(direction: UiScrollDirection, target: String?, timeoutMillis: Long) = error("unused")
        override fun swipe(startXNorm: Int, startYNorm: Int, endXNorm: Int, endYNorm: Int, durationMillis: Long, timeoutMillis: Long) = error("unused")
        override fun longPress(xNorm: Int, yNorm: Int, holdMillis: Long, timeoutMillis: Long) = error("unused")
        override fun pressKey(key: UiSystemKey, timeoutMillis: Long) = error("unused")
        override fun pressBack(timeoutMillis: Long) = error("unused")
        override fun tapByNormalizedCoords(normalizedX: Int, normalizedY: Int, timeoutMillis: Long) = error("unused")
    }

    private fun runArrival(
        observes: List<ScreenStateReadResult>,
        timeout: String = "2000"
    ): Triple<ToolResult, ArrivalProvider, ScreenStateSnapshot> {
        val oldApp = snapshot("Previous App", packageName = "com.other.prev")
        val provider = ArrivalProvider(oldApp, observes)
        SnapshotRefRegistry.clear()
        val result = DeviceControlToolExecutor(provider).execute(
            waitRequest("expectedPackageName" to "com.taobao.taobao", "timeoutMillis" to timeout)
        )
        return Triple(result, provider, oldApp)
    }

    private fun assertFailedClosedWithoutObservation(result: ToolResult) {
        assertEquals(ToolStatus.Failed, result.status)
        val keys = result.data.keys
        assertFalse(keys.toString(), keys.any { it.startsWith("before") || it.startsWith("after") })
        assertFalse(result.data.toString(), result.data.values.any { it.contains("Previous App") })
        assertNull(SnapshotRefRegistry.publishedSnapshot)
    }

    @Test
    fun arrivalPollingSnapshotUnknownFailsClosedWithoutStaleObservation() {
        val old = snapshot("Previous App", packageName = "com.other.prev")
        val (result, provider, _) = runArrival(
            listOf(
                available(old),
                ScreenStateReadResult.Failed("locked", UiActionFailureKind.SnapshotUnknown)
            )
        )
        assertFailedClosedWithoutObservation(result)
        assertEquals(1, provider.waitTimeouts.size)
    }

    @Test
    fun arrivalPollingPermissionDeniedFailsClosedWithoutStaleObservation() {
        val old = snapshot("Previous App", packageName = "com.other.prev")
        val (result, _, _) = runArrival(listOf(available(old), ScreenStateReadResult.PermissionDenied("revoked")))
        assertFailedClosedWithoutObservation(result)
    }

    @Test
    fun arrivalPollingPermissionMissingFailsClosedWithoutStaleObservation() {
        val old = snapshot("Previous App", packageName = "com.other.prev")
        val (result, _, _) = runArrival(
            listOf(available(old), ScreenStateReadResult.Failed("gone", UiActionFailureKind.PermissionMissing))
        )
        assertFailedClosedWithoutObservation(result)
    }

    @Test
    fun arrivalPollingOrdinaryTimeoutKeepsInitialResult() {
        val old = snapshot("Previous App", packageName = "com.other.prev")
        val (result, provider, _) = runArrival(listOf(available(old)), timeout = "600")
        assertEquals(1, provider.waitTimeouts.size)
        assertTrue(result.data["afterObservationId"].orEmpty().isNotEmpty())
        assertEquals(old.id, SnapshotRefRegistry.publishedSnapshot?.id)
    }

    @Test
    fun arrivalPollingTransientFailureKeepsPolling() {
        val old = snapshot("Previous App", packageName = "com.other.prev")
        val target = snapshot("淘宝", packageName = "com.taobao.taobao")
        val (result, provider, _) = runArrival(
            listOf(ScreenStateReadResult.Failed("busy", UiActionFailureKind.Timeout), available(old), available(target))
        )
        assertEquals(ToolStatus.Succeeded, result.status)
        assertEquals(2, provider.waitTimeouts.size)
    }

    @Test
    fun immediateArrivalWithShortBudgetBoundsTheSecondWait() {
        val target = snapshot("淘宝", packageName = "com.taobao.taobao")
        for (budget in listOf(100L, 499L)) {
            val (result, provider, _) = runArrival(listOf(available(target)), timeout = budget.toString())
            assertEquals(ToolStatus.Succeeded, result.status)
            assertEquals(2, provider.waitTimeouts.size)
            assertTrue(provider.waitTimeouts[1] in 1L..budget)
        }
    }

    private fun conditionWaitAfterLoss(loss: ScreenStateReadResult): Pair<ToolResult, ScriptedProvider> {
        val provider = ScriptedProvider(listOf(available(snapshot("加载中")), loss))
        SnapshotRefRegistry.clear()
        val result = DeviceControlToolExecutor(provider).execute(
            waitRequest("expectText" to "搜索结果", "timeoutMillis" to "1000")
        )
        return result to provider
    }

    private fun assertConditionWaitFailedClosed(result: ToolResult, kind: String) {
        assertEquals(ToolStatus.Failed, result.status)
        assertEquals(kind, result.data["failureKind"])
        assertFalse(result.retryable)
        assertFalse(result.data.keys.toString(), result.data.keys.any { it.startsWith("before") || it.startsWith("after") })
        assertFalse(result.data.toString(), result.data.values.any { it.contains("加载中") })
        assertNull(SnapshotRefRegistry.publishedSnapshot)
    }

    @Test
    fun conditionWaitLockRefusalAfterAnEarlierReadFailsClosedWithoutStaleEvidence() {
        val (result, provider) = conditionWaitAfterLoss(ScreenStateReadResult.Failed("locked", UiActionFailureKind.SnapshotUnknown))
        assertConditionWaitFailedClosed(result, "snapshot_unknown")
        assertEquals(2, provider.calls.size)
    }

    @Test
    fun conditionWaitPermissionMissingAfterAnEarlierReadFailsClosedWithoutStaleEvidence() {
        val (result, _) = conditionWaitAfterLoss(ScreenStateReadResult.Failed("gone", UiActionFailureKind.PermissionMissing))
        assertConditionWaitFailedClosed(result, "permission_missing")
    }

    @Test
    fun conditionWaitTransientFailureKeepsPollingUntilMet() {
        val provider = ScriptedProvider(
            listOf(
                available(snapshot("加载中")),
                ScreenStateReadResult.Failed("busy", UiActionFailureKind.Timeout),
                available(snapshot("搜索结果"))
            )
        )
        val result = DeviceControlToolExecutor(provider).execute(waitRequest("expectText" to "搜索结果"))
        assertEquals(ToolStatus.Succeeded, result.status)
        assertEquals("true", result.data["conditionMet"])
    }

    @Test
    fun conditionWaitPollLoopStopsOnLockRefusalWithoutSnapshots() {
        val (outcome, _) = poll(
            condition(text = "never"),
            listOf(available(snapshot("a")), ScreenStateReadResult.Failed("locked", UiActionFailureKind.SnapshotUnknown))
        )
        assertEquals(UiWaitStop.LockRefused, outcome.stop)
        assertNull(outcome.first)
        assertNull(outcome.last)
    }
}
