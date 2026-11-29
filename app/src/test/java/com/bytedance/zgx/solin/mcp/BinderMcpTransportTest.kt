package com.bytedance.zgx.solin.mcp

import android.content.ServiceConnection
import android.os.IBinder
import kotlinx.coroutines.ExperimentalCoroutinesApi
import kotlinx.coroutines.async
import kotlinx.coroutines.launch
import kotlinx.coroutines.test.advanceTimeBy
import kotlinx.coroutines.test.runCurrent
import kotlinx.coroutines.test.runTest
import org.junit.Assert.assertEquals
import org.junit.Assert.assertFalse
import org.junit.Assert.assertTrue
import org.junit.Test
import java.lang.reflect.Proxy

@OptIn(ExperimentalCoroutinesApi::class)
class BinderMcpTransportTest {

    private class FakeEndpoint : McpEndpoint {
        val sent = mutableListOf<String>()

        override fun send(json: String, waitForReply: Boolean) {
            sent += json
        }
    }

    private class FakePlatform : BinderMcpPlatform {
        val bound = mutableListOf<ServiceConnection>()
        val unbound = mutableListOf<ServiceConnection>()
        val endpoints = mutableListOf<FakeEndpoint>()
        val replySinks = mutableListOf<(Int, String) -> Unit>()

        var trusted = true

        override fun isTrustedServer(): Boolean = trusted

        override fun serverUid(): Int = SERVER_UID

        override fun bind(connection: ServiceConnection): Boolean {
            bound += connection
            return true
        }

        override fun unbind(connection: ServiceConnection) {
            unbound += connection
        }

        override fun open(binder: IBinder, onReply: (Int, String) -> Unit): McpEndpoint {
            replySinks += onReply
            return FakeEndpoint().also { endpoints += it }
        }
    }

    private fun fakeBinder(): IBinder =
        Proxy.newProxyInstance(
            IBinder::class.java.classLoader,
            arrayOf(IBinder::class.java),
        ) { _, _, _ -> null } as IBinder

    private fun transport(platform: FakePlatform, timeoutMs: Long = 1_000) =
        BinderMcpTransport("test/.Server", timeoutMs, platform)

    @Test
    fun normalConnectAndRequestRoundTrip() = runTest {
        val platform = FakePlatform()
        val transport = transport(platform)
        val connecting = async { transport.connect() }
        runCurrent()
        platform.bound.single().onServiceConnected(null, fakeBinder())
        assertTrue(connecting.await())
        assertTrue(transport.isConnected())

        val response = async { transport.request(McpRequest(id = 7, method = "ping")) }
        runCurrent()
        assertEquals(1, platform.endpoints.single().sent.size)
        platform.replySinks.single().invoke(SERVER_UID, """{"jsonrpc":"2.0","id":7,"result":{}}""")
        assertEquals(7L, response.await().id)
    }

    @Test
    fun replyFromWrongUidIsDropped() = runTest {
        val platform = FakePlatform()
        val transport = transport(platform, timeoutMs = 500)
        val connecting = async { transport.connect() }
        runCurrent()
        platform.bound.single().onServiceConnected(null, fakeBinder())
        assertTrue(connecting.await())

        val response = async { runCatching { transport.request(McpRequest(id = 3, method = "ping")) } }
        runCurrent()
        platform.replySinks.single().invoke(SERVER_UID + 1, """{"jsonrpc":"2.0","id":3,"result":{}}""")
        advanceTimeBy(501)
        assertTrue(response.await().isFailure)
    }

    @Test
    fun lateConnectedAfterTimeoutDoesNotReinstallBinder() = runTest {
        val platform = FakePlatform()
        val transport = transport(platform, timeoutMs = 100)
        val connecting = async { transport.connect() }
        advanceTimeBy(101)
        assertFalse(connecting.await())
        val stale = platform.bound.single()
        assertTrue(platform.unbound.contains(stale))

        stale.onServiceConnected(null, fakeBinder())

        assertFalse(transport.isConnected())
        assertTrue(platform.endpoints.isEmpty())
        assertTrue(runCatching { transport.request(McpRequest(id = 1, method = "ping")) }.isFailure)
    }

    @Test
    fun lateConnectedAfterCancelDoesNotReinstallBinder() = runTest {
        val platform = FakePlatform()
        val transport = transport(platform)
        val connecting = launch { transport.connect() }
        runCurrent()
        connecting.cancel()
        runCurrent()
        val stale = platform.bound.single()
        assertTrue(platform.unbound.contains(stale))

        stale.onServiceConnected(null, fakeBinder())

        assertFalse(transport.isConnected())
        assertTrue(platform.endpoints.isEmpty())
    }

    @Test
    fun lateConnectedAfterCloseDuringConnectDoesNotReinstallBinder() = runTest {
        val platform = FakePlatform()
        val transport = transport(platform)
        val connecting = async { transport.connect() }
        runCurrent()
        val stale = platform.bound.single()

        transport.close()
        assertFalse(connecting.await())
        stale.onServiceConnected(null, fakeBinder())

        assertFalse(transport.isConnected())
        assertTrue(platform.endpoints.isEmpty())
        assertTrue(platform.unbound.contains(stale))
    }

    @Test
    fun lateConnectedAfterCloseOfConnectedTransportStaysClosed() = runTest {
        val platform = FakePlatform()
        val transport = transport(platform)
        val connecting = async { transport.connect() }
        runCurrent()
        val conn = platform.bound.single()
        conn.onServiceConnected(null, fakeBinder())
        assertTrue(connecting.await())

        transport.close()
        conn.onServiceConnected(null, fakeBinder())

        assertFalse(transport.isConnected())
        assertEquals(1, platform.endpoints.size)
    }

    @Test
    fun oldDisconnectAndBindingDiedCannotTearDownNewerAttempt() = runTest {
        val platform = FakePlatform()
        val transport = transport(platform, timeoutMs = 100)
        val first = async { transport.connect() }
        advanceTimeBy(101)
        assertFalse(first.await())
        val old = platform.bound.single()

        val second = async { transport.connect() }
        runCurrent()
        val current = platform.bound[1]
        current.onServiceConnected(null, fakeBinder())
        assertTrue(second.await())
        val pending = async { runCatching { transport.request(McpRequest(id = 9, method = "ping")) } }
        runCurrent()

        old.onServiceDisconnected(null)
        old.onBindingDied(null)

        assertTrue(transport.isConnected())
        assertTrue(pending.isActive)
        platform.replySinks.last().invoke(SERVER_UID, """{"jsonrpc":"2.0","id":9,"result":{}}""")
        assertTrue(pending.await().isSuccess)
    }

    @Test
    fun currentDisconnectThenReconnectUsesFreshAttempt() = runTest {
        val platform = FakePlatform()
        val transport = transport(platform)
        val first = async { transport.connect() }
        runCurrent()
        val old = platform.bound.single()
        old.onServiceConnected(null, fakeBinder())
        assertTrue(first.await())

        old.onServiceDisconnected(null)
        assertFalse(transport.isConnected())

        val second = async { transport.connect() }
        runCurrent()
        assertTrue(platform.unbound.contains(old))
        val fresh = platform.bound[1]
        fresh.onServiceConnected(null, fakeBinder())
        assertTrue(second.await())

        old.onServiceConnected(null, fakeBinder())
        old.onServiceDisconnected(null)
        assertTrue(transport.isConnected())
        assertEquals(2, platform.endpoints.size)

        val response = async { transport.request(McpRequest(id = 11, method = "ping")) }
        runCurrent()
        assertTrue(platform.endpoints[0].sent.isEmpty())
        assertEquals(1, platform.endpoints[1].sent.size)
        platform.replySinks[1].invoke(SERVER_UID, """{"jsonrpc":"2.0","id":11,"result":{}}""")
        assertEquals(11L, response.await().id)
    }

    @Test
    fun nullBinderFailsConnectAndUnbinds() = runTest {
        val platform = FakePlatform()
        val transport = transport(platform)
        val connecting = async { transport.connect() }
        runCurrent()
        val conn = platform.bound.single()

        conn.onServiceConnected(null, null)

        assertFalse(connecting.await())
        assertTrue(platform.unbound.contains(conn))
        assertFalse(transport.isConnected())
    }

    @Test
    fun closeDuringBindLeavesNothingBoundAfterConnectReturns() = runTest {
        val platform = FakePlatform()
        val transport = transport(platform)
        val connecting = async { transport.connect() }
        runCurrent()
        val conn = platform.bound.single()

        transport.close()

        assertFalse(connecting.await())
        assertTrue(platform.unbound.contains(conn))
        assertFalse(transport.isConnected())
    }

    @Test
    fun untrustedServerIsNeverBound() = runTest {
        val platform = FakePlatform().apply { trusted = false }
        val transport = transport(platform)

        assertFalse(transport.connect())

        assertTrue(platform.bound.isEmpty())
        assertFalse(transport.isConnected())
    }

    @Test
    fun correctUidReplyAfterCloseIsDropped() = runTest {
        val platform = FakePlatform()
        val transport = transport(platform, timeoutMs = 500)
        val connecting = async { transport.connect() }
        runCurrent()
        platform.bound.single().onServiceConnected(null, fakeBinder())
        assertTrue(connecting.await())
        val response = async { runCatching { transport.request(McpRequest(id = 5, method = "ping")) } }
        runCurrent()

        transport.close()
        platform.replySinks.single().invoke(SERVER_UID, """{"jsonrpc":"2.0","id":5,"result":{}}""")

        assertTrue(response.await().isFailure)
    }

    @Test
    fun correctUidReplyFromRetiredAttemptIsDropped() = runTest {
        val platform = FakePlatform()
        val transport = transport(platform, timeoutMs = 100)
        val first = async { transport.connect() }
        runCurrent()
        platform.bound.single().onServiceConnected(null, fakeBinder())
        assertTrue(first.await())
        platform.bound.single().onServiceDisconnected(null)
        val second = async { transport.connect() }
        runCurrent()
        platform.bound[1].onServiceConnected(null, fakeBinder())
        assertTrue(second.await())
        val response = async { runCatching { transport.request(McpRequest(id = 6, method = "ping")) } }
        runCurrent()

        platform.replySinks.first().invoke(SERVER_UID, """{"jsonrpc":"2.0","id":6,"result":{}}""")
        assertTrue(response.isActive)
        platform.replySinks.last().invoke(SERVER_UID, """{"jsonrpc":"2.0","id":6,"result":{}}""")
        assertTrue(response.await().isSuccess)
    }

    @Test
    fun currentDisconnectFailsPendingRequests() = runTest {
        val platform = FakePlatform()
        val transport = transport(platform, timeoutMs = 10_000)
        val connecting = async { transport.connect() }
        runCurrent()
        val conn = platform.bound.single()
        conn.onServiceConnected(null, fakeBinder())
        assertTrue(connecting.await())
        val response = async { runCatching { transport.request(McpRequest(id = 8, method = "ping")) } }
        runCurrent()

        conn.onServiceDisconnected(null)

        val failure = response.await().exceptionOrNull()
        assertTrue(failure is android.os.RemoteException)
        assertFalse(transport.isConnected())
    }

    private companion object {
        const val SERVER_UID = 10_042
    }
}
