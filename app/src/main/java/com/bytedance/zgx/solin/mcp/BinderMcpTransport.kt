package com.bytedance.zgx.solin.mcp

import android.content.ComponentName
import android.content.Context
import android.content.Intent
import android.content.ServiceConnection
import android.os.Bundle
import android.os.Handler
import android.os.IBinder
import android.os.Looper
import android.os.Message
import android.os.Messenger
import android.os.RemoteException
import com.bytedance.zgx.solin.logging.solinW
import kotlinx.coroutines.CompletableDeferred
import kotlinx.coroutines.TimeoutCancellationException
import kotlinx.coroutines.sync.Mutex
import kotlinx.coroutines.sync.withLock
import kotlinx.coroutines.withTimeout

/**
 * MCP transport over Android Binder Messenger. Connects to a remote Service
 * that advertises the "com.bytedance.zgx.solin.MCP_SERVER" action and holds
 * the signature permission com.bytedance.zgx.solin.permission.MCP_SERVER.
 *
 * Wire protocol (one JSON message per Messenger Message):
 *   Message.what = MSG_REQUEST  (0) -> request/notification  (data.getString("json"))
 *   Message.what = MSG_RESPONSE (1) -> response              (data.getString("json"))
 *   Message.replyTo = responder Messenger
 *
 * Notifications per JSON-RPC use id=0; requests carry a non-zero monotonically
 * increasing id and expect a matching response.
 *
 * This transport is opt-in; applications must explicitly bind to servers.
 * Default installation binds zero servers.
 *
 * Security hardening:
 * - [connect] binds only after [McpServerVerifier] confirms the server package holds the
 *   MCP_SERVER signature permission and exports the MCP service at this exact component.
 * - Replies are accepted only when `Message.sendingUid` equals the verified server UID, so another
 *   app that obtains the reply Messenger cannot inject responses.
 * - Response payloads are size-capped and never written to logcat (they may contain private data).
 * - Binder is an on-device IPC channel (no network/TLS involved); data sent to the server still
 *   leaves Solin's trust boundary, which callers treat as leaving the device.
 * - Every bind attempt is its own [ServiceConnection]; reset/close/timeout retire it, so a late
 *   callback from a retired attempt cannot reinstall a binder or tear down a newer attempt.
 */
class BinderMcpTransport internal constructor(
    override val serverId: String,
    private val requestTimeoutMs: Long,
    private val platform: BinderMcpPlatform,
) : McpTransport {

    constructor(
        context: Context,
        component: ComponentName,
        requestTimeoutMs: Long = McpProtocol.DEFAULT_REQUEST_TIMEOUT_MS,
    ) : this(
        component.flattenToShortString(),
        requestTimeoutMs,
        AndroidBinderMcpPlatform(context, component),
    )

    private val stateLock = Any()

    /**
     * The one live bind attempt; guarded by [stateLock]. Callbacks of any other attempt are
     * recognised by identity and ignored.
     */
    @Volatile private var active: Attempt? = null

    /** Pending in-flight requests keyed by id; guarded by [stateLock]. */
    private val pending = mutableMapOf<Long, CompletableDeferred<McpResponse>>()

    private val connectMutex = Mutex()

    private inner class Attempt(val serverUid: Int) : ServiceConnection {
        val connected = CompletableDeferred<Boolean>()

        /** Set once this attempt's service is connected; written only under [stateLock]. */
        @Volatile var endpoint: McpEndpoint? = null

        override fun onServiceConnected(name: ComponentName?, binder: IBinder?) {
            synchronized(stateLock) {
                if (active !== this) return
                if (binder == null) {
                    endpoint = null
                    connected.complete(false)
                    return
                }
                endpoint = platform.open(binder) { uid, json -> onReply(this, uid, json) }
                connected.complete(true)
            }
        }

        override fun onServiceDisconnected(name: ComponentName?) {
            val toFail: List<CompletableDeferred<McpResponse>>
            synchronized(stateLock) {
                if (active !== this) return
                endpoint = null
                toFail = pending.values.toList()
                pending.clear()
                connected.complete(false)
            }
            toFail.forEach {
                it.completeExceptionally(RemoteException("MCP server disconnected: $serverId"))
            }
        }

        override fun onBindingDied(name: ComponentName?) {
            onServiceDisconnected(name)
        }
    }

    private fun onReply(attempt: Attempt, uid: Int, json: String) {
        val accepted = synchronized(stateLock) { active === attempt && uid == attempt.serverUid }
        if (!accepted) {
            solinW(TAG, "dropping MCP reply from unexpected source for $serverId")
            return
        }
        if (json.length > MAX_RESPONSE_CHARS) {
            solinW(TAG, "dropping oversized MCP reply from $serverId")
            return
        }
        handleIncomingResponse(json)
    }

    private fun handleIncomingResponse(json: String) {
        val resp = try {
            McpJsonRpcCodec.parseResponse(json)
        } catch (t: Throwable) {
            // Never log the payload: MCP results may contain private data.
            solinW(TAG, "failed to parse response from $serverId (${t.javaClass.simpleName})")
            return
        }
        val def = synchronized(stateLock) { pending.remove(resp.id) }
        if (def == null) {
            solinW(TAG, "received response for unknown/expired id ${resp.id} from $serverId")
            return
        }
        def.complete(resp)
    }

    /**
     * Bind to the remote service. Suspends until [ServiceConnection.onServiceConnected]
     * fires or [requestTimeoutMs] elapses. Safe to call concurrently; only the first
     * caller performs the actual bind.
     */
    override suspend fun connect(): Boolean {
        if (isConnected()) return true
        connectMutex.withLock {
            if (isConnected()) return true
            if (!platform.isTrustedServer()) {
                solinW(TAG, "refusing to bind untrusted MCP server $serverId")
                return false
            }
            val uid = platform.serverUid() ?: return false
            val attempt = Attempt(uid)
            val stale = synchronized(stateLock) {
                val previous = active
                active = attempt
                previous
            }
            // An earlier attempt that lost its service still holds a connection record.
            stale?.let { runCatching { platform.unbind(it) } }
            val bindOk = try {
                platform.bind(attempt)
            } catch (t: SecurityException) {
                solinW(TAG, "bind denied for $serverId")
                false
            }
            if (!bindOk) {
                // bindService may still hold a connection record after returning false.
                retire(attempt)
                return false
            }
            return try {
                withTimeout(requestTimeoutMs) { attempt.connected.await() }.also { ok ->
                    // Closed or null-binder outcomes must not leave BIND_AUTO_CREATE bound.
                    if (!ok) retire(attempt)
                }
            } catch (t: TimeoutCancellationException) {
                solinW(TAG, "bind timed out for $serverId")
                retire(attempt)
                false
            } catch (t: kotlinx.coroutines.CancellationException) {
                retire(attempt)
                throw t
            }
        }
    }

    /** Invalidates [attempt] so its late callbacks are ignored, then drops its connection. */
    private fun retire(attempt: Attempt) {
        synchronized(stateLock) {
            if (active === attempt) active = null
        }
        runCatching { platform.unbind(attempt) }
    }

    override fun isConnected(): Boolean = active?.endpoint != null

    override suspend fun request(request: McpRequest): McpResponse {
        check(isConnected()) { "not connected to $serverId" }
        require(request.id != 0L) { "request id must be non-zero; use notify() for notifications" }
        val def = CompletableDeferred<McpResponse>()
        synchronized(stateLock) {
            pending[request.id] = def
        }
        return try {
            sendJson(McpJsonRpcCodec.serialize(request), waitForReply = true)
            withTimeout(requestTimeoutMs) { def.await() }
        } catch (timeout: TimeoutCancellationException) {
            synchronized(stateLock) { pending.remove(request.id) }
            def.cancel()
            // A server timeout is a tool failure, not a cancellation of the caller's agent run.
            throw java.io.IOException("MCP request timed out: ${request.method}")
        } catch (t: Throwable) {
            synchronized(stateLock) { pending.remove(request.id) }
            def.completeExceptionally(t)
            throw t
        }
    }

    override suspend fun notify(method: String, params: Map<String, Any?>?) {
        if (!isConnected()) {
            solinW(TAG, "dropping notification $method; not connected to $serverId")
            return
        }
        // JSON-RPC notifications carry id=0 and receive no response.
        val notif = McpRequest(id = 0, method = method, params = params)
        sendJson(McpJsonRpcCodec.serialize(notif), waitForReply = false)
    }

    private fun sendJson(json: String, waitForReply: Boolean) {
        val ep = active?.endpoint ?: throw RemoteException("MCP service not bound: $serverId")
        ep.send(json, waitForReply)
    }

    override fun close() {
        val toCancel: List<CompletableDeferred<McpResponse>>
        val old: Attempt?
        synchronized(stateLock) {
            toCancel = pending.values.toList()
            pending.clear()
            old = active
            active = null
        }
        old?.let {
            it.connected.complete(false)
            runCatching { platform.unbind(it) }
        }
        toCancel.forEach { it.cancel() }
    }

    companion object {
        private const val TAG = "BinderMcpTransport"

        /** Upper bound for one JSON reply; larger replies are dropped (request then times out). */
        private const val MAX_RESPONSE_CHARS = 512 * 1024
    }
}

/** Outbound half of one established Binder connection. */
internal interface McpEndpoint {
    @Throws(RemoteException::class)
    fun send(json: String, waitForReply: Boolean)
}

/** Android-facing seam of [BinderMcpTransport]; faked in JVM tests. */
internal interface BinderMcpPlatform {
    fun isTrustedServer(): Boolean

    fun serverUid(): Int?

    fun bind(connection: ServiceConnection): Boolean

    fun unbind(connection: ServiceConnection)

    /** Wraps [binder]; replies are delivered on the main thread as (sendingUid, json). */
    fun open(binder: IBinder, onReply: (Int, String) -> Unit): McpEndpoint
}

private class AndroidBinderMcpPlatform(
    private val context: Context,
    private val component: ComponentName,
) : BinderMcpPlatform {
    override fun isTrustedServer(): Boolean = McpServerVerifier.isTrustedServer(context, component)

    override fun serverUid(): Int? = McpServerVerifier.serverUid(context, component)

    override fun bind(connection: ServiceConnection): Boolean {
        val intent = Intent(McpServerVerifier.ACTION_MCP_SERVER).setComponent(component)
        return context.bindService(intent, connection, Context.BIND_AUTO_CREATE)
    }

    override fun unbind(connection: ServiceConnection) = context.unbindService(connection)

    override fun open(binder: IBinder, onReply: (Int, String) -> Unit): McpEndpoint {
        val service = Messenger(binder)
        val handler = object : Handler(Looper.getMainLooper()) {
            override fun handleMessage(msg: Message) {
                if (msg.what != MSG_RESPONSE) {
                    super.handleMessage(msg)
                    return
                }
                val json = runCatching { msg.data?.getString("json") }.getOrNull() ?: return
                onReply(msg.sendingUid, json)
            }
        }
        val replyTo = Messenger(handler)
        return object : McpEndpoint {
            override fun send(json: String, waitForReply: Boolean) {
                val msg = Message.obtain(null, MSG_REQUEST)
                msg.data = Bundle().apply { putString("json", json) }
                if (waitForReply) msg.replyTo = replyTo
                service.send(msg)
            }
        }
    }

    private companion object {
        const val MSG_REQUEST = 0
        const val MSG_RESPONSE = 1
    }
}
