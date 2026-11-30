package com.clockworklabs.spacetimedb

import com.clockworklabs.spacetimedb.protocol.*
import com.clockworklabs.spacetimedb.websocket.ConnectionState
import com.clockworklabs.spacetimedb.websocket.WebSocketTransport
import com.clockworklabs.spacetimedb.websocket.ReconnectIdentityChangedException
import kotlinx.coroutines.*
import kotlinx.coroutines.flow.StateFlow
import kotlinx.coroutines.sync.Mutex
import kotlinx.coroutines.sync.withLock
import kotlinx.atomicfu.locks.SynchronizedObject
import kotlinx.atomicfu.locks.synchronized
import kotlin.concurrent.atomics.AtomicInt
import kotlin.concurrent.atomics.AtomicReference
import kotlin.concurrent.atomics.incrementAndFetch

/** Called when a connection is established. Receives the connection, the user's [Identity], and an auth token. */
typealias ConnectCallback = (DbConnection, Identity, String) -> Unit
/** Called when a connection is lost. The [Throwable] is null for clean disconnects. */
typealias DisconnectCallback = (DbConnection, Throwable?) -> Unit
/** Called when the initial connection attempt fails. */
typealias ConnectErrorCallback = (Throwable) -> Unit

/**
 * Primary client for interacting with a SpacetimeDB module.
 *
 * Create instances via [DbConnection.builder]:
 * ```kotlin
 * val conn = DbConnection.builder()
 *     .withUri("ws://localhost:3000")
 *     .withModuleName("my_module")
 *     .onConnect { conn, identity, token -> println("Connected as $identity") }
 *     .build()
 * ```
 *
 * The connection is opened immediately on [build][DbConnectionBuilder.build]. Use [disconnect]
 * to tear it down, or configure automatic reconnection via [DbConnectionBuilder.withReconnectPolicy].
 */
/** Compression mode negotiated with the server for host→client messages. */
enum class CompressionMode(internal val queryValue: String) {
    NONE("None"),
    GZIP("Gzip"),
    BROTLI("Brotli"),
}

/** Result of a procedure invocation, including the server-side [timestamp] and [status]. */
data class ProcedureResult(
    val requestId: UInt,
    val timestamp: Timestamp,
    val status: ProcedureStatus,
)

private class PendingRequests<T> {
    private val requests = AtomicReference<Map<UInt, CompletableDeferred<T>>>(emptyMap())

    fun put(id: UInt, request: CompletableDeferred<T>) {
        while (true) {
            val current = requests.load()
            if (requests.compareAndSet(current, current + (id to request))) return
        }
    }

    fun remove(id: UInt): CompletableDeferred<T>? {
        while (true) {
            val current = requests.load()
            val request = current[id] ?: return null
            if (requests.compareAndSet(current, current - id)) return request
        }
    }

    fun cancelAll(error: CancellationException) {
        while (true) {
            val current = requests.load()
            if (requests.compareAndSet(current, emptyMap())) {
                current.values.forEach { it.cancel(error) }
                return
            }
        }
    }
}

class DbConnection internal constructor(
    private val uri: String,
    private val moduleName: String,
    private val token: String?,
    private val connectCallbacks: List<ConnectCallback>,
    private val reconnectCallbacks: List<ConnectCallback> = emptyList(),
    private val restoredCallbacks: List<ConnectCallback> = emptyList(),
    private val disconnectCallbacks: List<DisconnectCallback>,
    private val connectErrorCallbacks: List<ConnectErrorCallback>,
    private val keepAliveIntervalMs: Long = 30_000L,
    private val reconnectPolicy: ReconnectPolicy? = null,
    private val compression: CompressionMode = CompressionMode.GZIP,
    private val confirmedReads: Boolean? = null,
    private val lightMode: Boolean = false,
) : DbContext {
    private val scope = CoroutineScope(SupervisorJob() + Dispatchers.Default)
    private val requestCounter = AtomicInt(0)
    private val mutex = Mutex()
    private val stateLock = SynchronizedObject()

    val clientCache = ClientCache()
    private val tableHandles = mutableMapOf<String, TableHandle>()
    private val subscriptions = mutableMapOf<UInt, SubscriptionHandle>()
    private val subscriptionsByQuerySet = mutableMapOf<QuerySetId, SubscriptionHandle>()
    private var recovering = false
    private var replayRequest: UInt? = null
    private var replayIds: Set<QuerySetId> = emptySet()
    private var notifyRestored = false
    private val pendingReducers = PendingRequests<ReducerResult>()
    private val pendingProcedures = PendingRequests<ProcedureResult>()
    private val pendingOneOffQueries = PendingRequests<ServerMessage.OneOffQueryResult>()

    override var identity: Identity? = null
        private set
    override var connectionId: ConnectionId = ConnectionId.random()
        private set
    override var savedToken: String? = null
        private set

    private val transport: WebSocketTransport = WebSocketTransport(
        scope = scope,
        onMessage = { handleMessage(it) },
        onConnect = {},
        onDisconnect = { error ->
            failPendingOperations()
            if (reconnectPolicy != null && transportStateIsReconnecting()) prepareReconnect()
            else endSubscriptions()
            disconnectCallbacks.forEach { it(this, error) }
        },
        onConnectError = { error ->
            failPendingOperations()
            if (reconnectPolicy != null && transportStateIsReconnecting()) prepareReconnect()
            else endSubscriptions()
            connectErrorCallbacks.forEach { it(error) }
        },
        onReconnectEnded = { endSubscriptions() },
        keepAliveIntervalMs = keepAliveIntervalMs,
        reconnectPolicy = reconnectPolicy,
        compression = compression,
        connectionId = connectionId,
        confirmedReads = confirmedReads,
        lightMode = lightMode,
    )

    override val connectionState: StateFlow<ConnectionState> get() = transport.state
    override val isActive: Boolean get() = transport.state.value == ConnectionState.CONNECTED
    private fun transportStateIsReconnecting(): Boolean = transport.state.value == ConnectionState.RECONNECTING

    init {
        transport.connect(uri, moduleName, token)
    }

    /** Closes the connection, cancels pending operations, and stops any reconnection attempts. */
    override fun disconnect() {
        transport.disconnect()
        failPendingOperations()
        try {
            endSubscriptions()
        } finally {
            scope.cancel()
        }
    }

    /** Returns the [TableHandle] for [name], creating it if needed. Register callbacks before connecting. */
    fun table(name: String): TableHandle {
        return synchronized(stateLock) { tableHandles.getOrPut(name) { TableHandle(name) } }
    }

    /** Creates a [SubscriptionBuilder] for subscribing to SQL queries on this connection. */
    override fun subscriptionBuilder(): SubscriptionBuilder = SubscriptionBuilder(this)

    /** Invokes a server-side reducer by name with BSATN-encoded [args] and suspends until the result arrives. */
    suspend fun callReducer(reducerName: String, args: ByteArray = ByteArray(0)): ReducerResult {
        val reqId = nextRequestId()
        val deferred = CompletableDeferred<ReducerResult>()
        pendingReducers.put(reqId, deferred)
        try {
            transport.send(
                ClientMessage.CallReducer(
                    requestId = reqId,
                    reducer = reducerName,
                    args = args,
                )
            )
            return deferred.await()
        } finally {
            pendingReducers.remove(reqId)
        }
    }

    /** Invokes a server-side procedure by name with BSATN-encoded [args] and suspends until the result arrives. */
    suspend fun callProcedure(procedureName: String, args: ByteArray = ByteArray(0)): ProcedureResult {
        val reqId = nextRequestId()
        val deferred = CompletableDeferred<ProcedureResult>()
        pendingProcedures.put(reqId, deferred)
        try {
            transport.send(
                ClientMessage.CallProcedure(
                    requestId = reqId,
                    procedure = procedureName,
                    args = args,
                )
            )
            return deferred.await()
        } finally {
            pendingProcedures.remove(reqId)
        }
    }

    /** Executes a one-off SQL query against the module and suspends until the result arrives. */
    suspend fun oneOffQuery(query: String): ServerMessage.OneOffQueryResult {
        val reqId = nextRequestId()
        val deferred = CompletableDeferred<ServerMessage.OneOffQueryResult>()
        pendingOneOffQueries.put(reqId, deferred)
        try {
            transport.send(ClientMessage.OneOffQuery(requestId = reqId, queryString = query))
            return deferred.await()
        } finally {
            pendingOneOffQueries.remove(reqId)
        }
    }

    /** Callback variant of [oneOffQuery] — launches a coroutine and invokes [callback] with the result. */
    fun oneOffQuery(query: String, callback: (ServerMessage.OneOffQueryResult) -> Unit) {
        val reqId = nextRequestId()
        val deferred = CompletableDeferred<ServerMessage.OneOffQueryResult>()
        scope.launch {
            pendingOneOffQueries.put(reqId, deferred)
            try {
                transport.send(ClientMessage.OneOffQuery(requestId = reqId, queryString = query))
                callback(deferred.await())
            } finally {
                pendingOneOffQueries.remove(reqId)
            }
        }
    }

    internal fun subscribe(
        queries: List<String>,
        handle: SubscriptionHandle,
    ): UInt {
        val reqId = nextRequestId()
        val qsId = QuerySetId(reqId)
        handle.querySetId = qsId
        handle.requestId = reqId
        // Register synchronously before sending to avoid race with server response
        synchronized(stateLock) {
            subscriptions[reqId] = handle
            subscriptionsByQuerySet[qsId] = handle
            try {
                if ((recovering && replayRequest == null) || transportStateIsReconnecting()) return@synchronized
                transport.send(
                    ClientMessage.Subscribe(
                        requestId = reqId,
                        querySetId = qsId,
                        queryStrings = queries,
                    )
                )
            } catch (error: Exception) {
                subscriptions.remove(reqId)
                subscriptionsByQuerySet.remove(qsId)
                throw error
            }
        }
        return reqId
    }

    internal fun unsubscribe(handle: SubscriptionHandle, onEnded: (() -> Unit)?) {
        var ended: (() -> Unit)? = null
        synchronized(stateLock) {
            val previous = handle.state
            if (previous != SubscriptionState.PENDING && previous != SubscriptionState.ACTIVE) return@synchronized
            val qsId = handle.querySetId ?: return@synchronized
            val oldCallback = handle.onEndedCallback
            if (onEnded != null) handle.onEndedCallback = onEnded
            if ((recovering && replayRequest == null) || transportStateIsReconnecting()) {
                subscriptions.remove(handle.requestId)
                subscriptionsByQuerySet.remove(qsId)
                ended = handle.finish()
            } else {
                handle.state = if (previous == SubscriptionState.ACTIVE) SubscriptionState.ENDED else SubscriptionState.CANCELLED
                try {
                    transport.send(ClientMessage.Unsubscribe(nextRequestId(), qsId, 1u))
                } catch (error: Exception) {
                    handle.state = previous
                    handle.onEndedCallback = oldCallback
                    throw error
                }
            }
        }
        ended?.invoke()
    }

    fun unsubscribeAll() {
        val handles = synchronized(stateLock) { subscriptionsByQuerySet.values.toList() }
        handles.forEach { it.unsubscribe() }
    }

    private fun nextRequestId(): UInt = requestCounter.incrementAndFetch().toUInt()

    private fun failPendingOperations() {
        val error = CancellationException("Connection closed")
        pendingOneOffQueries.cancelAll(error)
        pendingReducers.cancelAll(error)
        pendingProcedures.cancelAll(error)
    }

    private fun endSubscriptions() {
        val handles = synchronized(stateLock) {
            val active = subscriptionsByQuerySet.values.toList()
            subscriptions.clear()
            subscriptionsByQuerySet.clear()
            recovering = false
            replayRequest = null
            replayIds = emptySet()
            notifyRestored = false
            clientCache.clear()
            active.mapNotNull { it.finish() }
        }
        handles.forEach { it() }
    }

    private fun prepareReconnect() {
        val ended = synchronized(stateLock) {
            recovering = true
            replayRequest = null
            replayIds = emptySet()
            notifyRestored = false
            val cancelled = subscriptionsByQuerySet.values.filter {
                it.state == SubscriptionState.CANCELLED || it.state == SubscriptionState.ENDED
            }
            cancelled.forEach {
                subscriptions.remove(it.requestId)
                subscriptionsByQuerySet.remove(it.querySetId)
            }
            subscriptionsByQuerySet.values.forEach { it.state = SubscriptionState.PENDING }
            cancelled.mapNotNull { it.finish() }
        }
        ended.forEach { it() }
    }

    private fun replaySubscriptions() {
        val operations = synchronized(stateLock) {
            val handles = subscriptionsByQuerySet.values.toList()
            val requestId = nextRequestId()
            val sets = handles.map { handle ->
                subscriptions.remove(handle.requestId)
                subscriptionsByQuerySet.remove(handle.querySetId)
                val id = nextRequestId()
                handle.requestId = id
                handle.querySetId = QuerySetId(id)
                subscriptions[id] = handle
                subscriptionsByQuerySet[QuerySetId(id)] = handle
                ClientMessage.SubscribeSet(QuerySetId(id), handle.queries)
            }
            replayRequest = requestId
            replayIds = sets.map { it.querySetId }.toSet()
            if (sets.isEmpty()) {
                replayRequest = null
                recovering = false
                clientCache.reconcile(emptyList())
            } else {
                transport.send(ClientMessage.SubscribeBatch(requestId, sets))
                emptyList()
            }
        }
        fireTableCallbacks(operations)
    }

    private suspend fun handleMessage(msg: ServerMessage) {
        mutex.withLock {
            when (msg) {
                is ServerMessage.InitialConnection -> {
                    val reconnect = identity != null
                    if (reconnect && identity != msg.identity) throw ReconnectIdentityChangedException()
                    identity = msg.identity
                    connectionId = msg.connectionId
                    savedToken = msg.token
                    transport.updateToken(msg.token)
                    notifyRestored = reconnect
                    if (synchronized(stateLock) { recovering }) replaySubscriptions()
                    if (reconnect) {
                        reconnectCallbacks.forEach { it(this, msg.identity, msg.token) }
                        if (synchronized(stateLock) { !recovering }) {
                            restoredCallbacks.forEach { it(this, msg.identity, msg.token) }
                            notifyRestored = false
                        }
                    } else {
                        connectCallbacks.forEach { it(this, msg.identity, msg.token) }
                    }
                    if (synchronized(stateLock) { !recovering }) transport.markReady()
                }

                is ServerMessage.SubscribeBatchApplied -> {
                    val callbacks = mutableListOf<() -> Unit>()
                    val operations = synchronized(stateLock) {
                        check(msg.requestId == replayRequest && msg.results.size == replayIds.size &&
                            msg.results.map { it.querySetId }.toSet() == replayIds) {
                            "Unexpected subscription replay response"
                        }
                        val snapshots = mutableListOf<QueryRows>()
                        for (result in msg.results) {
                            val handle = subscriptionsByQuerySet[result.querySetId] ?: continue
                            if (result.error != null) {
                                subscriptionsByQuerySet.remove(result.querySetId)
                                subscriptions.remove(handle.requestId)
                                val onEnded = handle.finish()
                                callbacks.add {
                                    handle.onErrorCallback?.invoke(result.error)
                                    onEnded?.invoke()
                                }
                            } else {
                                snapshots.add(requireNotNull(result.rows))
                                if (handle.markApplied()) callbacks.add { handle.onAppliedCallback?.invoke() }
                            }
                        }
                        replayRequest = null
                        replayIds = emptySet()
                        recovering = false
                        clientCache.reconcile(snapshots)
                    }
                    callbacks.forEach { it() }
                    fireTableCallbacks(operations)
                    if (notifyRestored) {
                        val currentIdentity = requireNotNull(identity)
                        val currentToken = requireNotNull(savedToken)
                        restoredCallbacks.forEach { it(this, currentIdentity, currentToken) }
                        notifyRestored = false
                    }
                    transport.markReady()
                }

                is ServerMessage.SubscribeApplied -> {
                    val ops = clientCache.applySubscribeRows(msg.rows)
                    fireTableCallbacks(ops)
                    val handle = synchronized(stateLock) { subscriptions[msg.requestId] }
                    if (handle != null) {
                        if (handle.markApplied()) {
                            handle.onAppliedCallback?.invoke()
                        }
                    }
                }

                is ServerMessage.UnsubscribeApplied -> {
                    msg.rows?.let { fireTableCallbacks(clientCache.applyUnsubscribeRows(it)) }
                    val ended = synchronized(stateLock) {
                        subscriptionsByQuerySet.remove(msg.querySetId)?.also {
                            subscriptions.remove(it.requestId)
                        }?.finish()
                    }
                    ended?.invoke()
                }

                is ServerMessage.SubscriptionError -> {
                    val failed = synchronized(stateLock) {
                        val found = if (msg.requestId != null) subscriptions[msg.requestId]
                        else subscriptionsByQuerySet[msg.querySetId]
                        found?.also {
                            subscriptions.remove(it.requestId)
                            subscriptionsByQuerySet.remove(msg.querySetId)
                        }?.let { it to it.finish() }
                    }
                    if (failed != null) {
                        val (handle, onEnded) = failed
                        handle.onErrorCallback?.invoke(msg.error)
                        onEnded?.invoke()
                    }
                }

                is ServerMessage.TransactionUpdate -> {
                    val ops = clientCache.applyTransactionUpdate(msg.querySets)
                    fireTableCallbacks(ops)
                }

                is ServerMessage.ReducerResult -> {
                    if (msg.result is ReducerOutcome.Ok) {
                        val txUpdate = msg.result.transactionUpdate
                        val ops = clientCache.applyTransactionUpdate(txUpdate.querySets)
                        fireTableCallbacks(ops)
                    }
                    pendingReducers.remove(msg.requestId)?.complete(
                        ReducerResult(msg.requestId, msg.timestamp, msg.result)
                    )
                }

                is ServerMessage.ProcedureResult -> {
                    pendingProcedures.remove(msg.requestId)?.complete(
                        ProcedureResult(msg.requestId, msg.timestamp, msg.status)
                    )
                }

                is ServerMessage.OneOffQueryResult -> {
                    pendingOneOffQueries.remove(msg.requestId)?.complete(msg)
                }
            }
        }
    }

    private fun fireTableCallbacks(ops: List<TableOperation>) {
        for (op in ops) {
            val handle = synchronized(stateLock) { tableHandles[when (op) {
                is TableOperation.Insert -> op.tableName
                is TableOperation.Delete -> op.tableName
                is TableOperation.Update -> op.tableName
                is TableOperation.EventInsert -> op.tableName
            }] }
            when (op) {
                is TableOperation.Insert -> handle?.fireInsert(op.row)
                is TableOperation.Delete -> handle?.fireDelete(op.row)
                is TableOperation.Update -> handle?.fireUpdate(op.oldRow, op.newRow)
                is TableOperation.EventInsert -> handle?.fireInsert(op.row)
            }
        }
    }

    companion object {
        fun builder(): DbConnectionBuilder = DbConnectionBuilder()
    }
}

/** Result of a reducer invocation, including the server-side [timestamp] and [outcome]. */
data class ReducerResult(
    val requestId: UInt,
    val timestamp: Timestamp,
    val outcome: ReducerOutcome,
)

/** Builder for configuring and creating a [DbConnection]. */
class DbConnectionBuilder {
    private var uri: String? = null
    private var moduleName: String? = null
    private var token: String? = null
    private var keepAliveIntervalMs: Long = 30_000L
    private var reconnectPolicy: ReconnectPolicy? = null
    private var compression: CompressionMode = CompressionMode.GZIP
    private var confirmedReads: Boolean? = null
    private var lightMode: Boolean = false
    private val connectCallbacks = mutableListOf<ConnectCallback>()
    private val reconnectCallbacks = mutableListOf<ConnectCallback>()
    private val restoredCallbacks = mutableListOf<ConnectCallback>()
    private val disconnectCallbacks = mutableListOf<DisconnectCallback>()
    private val connectErrorCallbacks = mutableListOf<ConnectErrorCallback>()

    fun withUri(uri: String) = apply { this.uri = uri }

    fun withModuleName(name: String) = apply { this.moduleName = name }

    fun withToken(token: String?) = apply { this.token = token }

    /** Called once on the first successful connection, not on automatic reconnects. */
    fun onConnect(callback: ConnectCallback) = apply { connectCallbacks.add(callback) }

    /** Called after reconnecting, before restored subscriptions have been applied. */
    fun onAutomaticReconnect(callback: ConnectCallback) = apply { reconnectCallbacks.add(callback) }

    /** Called after restored subscriptions and cache reconciliation have completed. */
    fun onSubscriptionsRestored(callback: ConnectCallback) = apply { restoredCallbacks.add(callback) }

    fun onDisconnect(callback: DisconnectCallback) = apply { disconnectCallbacks.add(callback) }

    fun onConnectError(callback: ConnectErrorCallback) = apply { connectErrorCallbacks.add(callback) }

    fun withKeepAliveInterval(intervalMs: Long) = apply { this.keepAliveIntervalMs = intervalMs }

    fun withReconnectPolicy(policy: ReconnectPolicy) = apply { this.reconnectPolicy = policy }

    fun withCompression(mode: CompressionMode) = apply { this.compression = mode }

    fun withConfirmedReads(enabled: Boolean) = apply { this.confirmedReads = enabled }

    fun withLightMode(enabled: Boolean) = apply { this.lightMode = enabled }

    fun build(): DbConnection {
        val uri = requireNotNull(uri) { "URI is required. Call withUri() before build()." }
        val module = requireNotNull(moduleName) { "Module name is required. Call withModuleName() before build()." }
        return DbConnection(
            uri = uri,
            moduleName = module,
            token = token,
            connectCallbacks = connectCallbacks.toList(),
            reconnectCallbacks = reconnectCallbacks.toList(),
            restoredCallbacks = restoredCallbacks.toList(),
            disconnectCallbacks = disconnectCallbacks.toList(),
            connectErrorCallbacks = connectErrorCallbacks.toList(),
            keepAliveIntervalMs = keepAliveIntervalMs,
            reconnectPolicy = reconnectPolicy,
            compression = compression,
            confirmedReads = confirmedReads,
            lightMode = lightMode,
        )
    }
}
