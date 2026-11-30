package com.clockworklabs.spacetimedb

import com.clockworklabs.spacetimedb.bsatn.BsatnWriter
import com.clockworklabs.spacetimedb.protocol.ReducerOutcome
import kotlinx.coroutines.CompletableDeferred
import kotlinx.coroutines.async
import kotlinx.coroutines.awaitAll
import kotlinx.coroutines.channels.Channel
import kotlinx.coroutines.runBlocking
import kotlinx.coroutines.withTimeout
import java.util.concurrent.atomic.AtomicInteger
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertIs
import kotlin.test.assertNull
import kotlin.test.assertTrue

class EventIntegrationTest {
    private val enabled = System.getenv("SPACETIMEDB_EVENT_TEST") == "1"
    private val uri = System.getenv("SPACETIMEDB_URI") ?: "ws://127.0.0.1:18457"
    private val module = System.getenv("SPACETIMEDB_MODULE") ?: "kotlin-event-test"

    @Test
    fun eventRowsAreDeliveredWithoutCaching() {
        if (!enabled) return
        runBlocking {
            val connected = CompletableDeferred<DbConnection>()
            val subscribed = CompletableDeferred<Unit>()
            val received = CompletableDeferred<Unit>()
            var count = 0
            val conn = DbConnection.builder().withUri(uri).withModuleName(module)
                .onConnect { c, _, _ ->
                    c.table("test_event").onInsert {
                        count++
                        if (count == 3) received.complete(Unit)
                    }
                    c.subscriptionBuilder().onApplied { subscribed.complete(Unit) }
                        .onError { subscribed.completeExceptionally(IllegalStateException(it)) }
                        .subscribe("SELECT * FROM test_event")
                    connected.complete(c)
                }
                .onConnectError { connected.completeExceptionally(it) }
                .build()
            try {
                withTimeout(10_000) { connected.await(); subscribed.await() }
                withTimeout(10_000) { conn.callReducer("emit_multiple_test_events"); received.await() }
                assertEquals(3, count)
                assertNull(conn.clientCache.getTable("test_event"))
            } finally {
                conn.disconnect()
            }
        }
    }

    @Test
    fun cancellingPendingSubscriptionEndsAfterServerAcknowledges() {
        if (!enabled) return
        runBlocking {
            val connected = CompletableDeferred<DbConnection>()
            val ended = CompletableDeferred<Unit>()
            val conn = DbConnection.builder().withUri(uri).withModuleName(module)
                .onConnect { c, _, _ ->
                    val handle = c.subscriptionBuilder()
                        .onError { ended.completeExceptionally(IllegalStateException(it)) }
                        .subscribe("SELECT * FROM test_event")
                    handle.unsubscribeThen { ended.complete(Unit) }
                    connected.complete(c)
                }
                .onConnectError { connected.completeExceptionally(it) }
                .build()
            try {
                withTimeout(10_000) { connected.await(); ended.await() }
                conn.callReducer("emit_multiple_test_events")
                assertNull(conn.clientCache.getTable("test_event"))
            } finally {
                conn.disconnect()
            }
        }
    }

    @Test
    fun concurrentReducerRequestsCompleteIndependently() {
        if (!enabled) return
        runBlocking {
            val connected = CompletableDeferred<DbConnection>()
            val conn = DbConnection.builder().withUri(uri).withModuleName(module)
                .onConnect { c, _, _ -> connected.complete(c) }
                .onConnectError { connected.completeExceptionally(it) }
                .build()
            try {
                withTimeout(10_000) { connected.await() }
                val results = withTimeout(10_000) {
                    List(50) { async { conn.callReducer("noop") } }.awaitAll()
                }
                assertEquals(50, results.map { it.requestId }.toSet().size)
            } finally {
                conn.disconnect()
            }
        }
    }

    @Test
    fun overlappingSubscriptionsEmitOnePrimaryKeyUpdate() {
        if (!enabled) return
        runBlocking {
            val connected = CompletableDeferred<DbConnection>()
            val first = CompletableDeferred<Unit>()
            val second = CompletableDeferred<Unit>()
            val updated = CompletableDeferred<Unit>()
            val inserts = AtomicInteger()
            val updates = AtomicInteger()
            val id = System.nanoTime().toULong()
            val conn = DbConnection.builder().withUri(uri).withModuleName(module)
                .onConnect { c, _, _ ->
                    c.clientCache.registerPrimaryKey("test_item") { it.copyOfRange(0, 8) }
                    c.table("test_item").onInsert { inserts.incrementAndGet() }
                    c.table("test_item").onUpdate { _, _ ->
                        updates.incrementAndGet()
                        updated.complete(Unit)
                    }
                    c.subscriptionBuilder().onApplied { first.complete(Unit) }
                        .subscribe("SELECT * FROM test_item WHERE id = $id")
                    c.subscriptionBuilder().onApplied { second.complete(Unit) }
                        .subscribe("SELECT * FROM test_item WHERE id = $id")
                    connected.complete(c)
                }
                .onConnectError { connected.completeExceptionally(it) }
                .build()
            try {
                withTimeout(10_000) { connected.await(); first.await(); second.await() }
                fun args(value: ULong): ByteArray = BsatnWriter().apply {
                    writeU64(id)
                    writeU64(value)
                }.toByteArray()
                withTimeout(10_000) {
                    conn.callReducer("set_test_item", args(1uL))
                    conn.callReducer("set_test_item", args(2uL))
                    updated.await()
                }
                assertEquals(1, inserts.get())
                assertEquals(1, updates.get())
                assertEquals(1, conn.clientCache.getTable("test_item")?.count)
            } finally {
                conn.disconnect()
            }
        }
    }

    @Test
    fun rolledBackEventsAreNotDelivered() {
        if (!enabled) return
        runBlocking {
            val connected = CompletableDeferred<DbConnection>()
            val subscribed = CompletableDeferred<Unit>()
            val events = AtomicInteger()
            val conn = DbConnection.builder().withUri(uri).withModuleName(module)
                .onConnect { c, _, _ ->
                    c.table("test_event").onInsert { events.incrementAndGet() }
                    c.subscriptionBuilder().onApplied { subscribed.complete(Unit) }
                        .onError { subscribed.completeExceptionally(IllegalStateException(it)) }
                        .subscribe("SELECT * FROM test_event")
                    connected.complete(c)
                }
                .onConnectError { connected.completeExceptionally(it) }
                .build()
            try {
                withTimeout(10_000) { connected.await(); subscribed.await() }
                val result = withTimeout(10_000) { conn.callReducer("rollback_test_event") }
                assertIs<ReducerOutcome.Err>(result.outcome)
                withTimeout(10_000) { conn.callReducer("noop") }
                assertEquals(0, events.get())
            } finally {
                conn.disconnect()
            }
        }
    }

    @Test
    fun callbackFailureIsReportedBeforeReconnect() {
        if (!enabled) return
        runBlocking {
            val connected = CompletableDeferred<DbConnection>()
            val subscribed = CompletableDeferred<Unit>()
            val disconnected = CompletableDeferred<Throwable?>()
            val reconnected = CompletableDeferred<Unit>()
            var firstIdentity: Identity? = null
            val conn = DbConnection.builder().withUri(uri).withModuleName(module)
                .withReconnectPolicy(ReconnectPolicy(maxRetries = 1, initialDelayMs = 100, maxDelayMs = 100))
                .onConnect { c, identity, _ ->
                    firstIdentity = identity
                    c.table("test_event").onInsert { throw IllegalStateException("callback failure") }
                    c.subscriptionBuilder().onApplied { subscribed.complete(Unit) }
                        .onError { subscribed.completeExceptionally(IllegalStateException(it)) }
                        .subscribe("SELECT * FROM test_event")
                    connected.complete(c)
                }
                .onAutomaticReconnect { _, identity, _ ->
                    assertEquals(firstIdentity, identity)
                    reconnected.complete(Unit)
                }
                .onDisconnect { _, error -> disconnected.complete(error) }
                .onConnectError { connected.completeExceptionally(it) }
                .build()
            try {
                withTimeout(10_000) { connected.await(); subscribed.await() }
                val request = async { conn.callReducer("emit_multiple_test_events") }
                val error = withTimeout(10_000) { disconnected.await() }
                assertIs<IllegalStateException>(error)
                assertEquals("callback failure", error.message)
                withTimeout(10_000) { reconnected.await() }
                request.cancel()
            } finally {
                conn.disconnect()
            }
        }
    }

    @Test
    fun reconnectReconcilesOverlappingSubscriptionsAndCancellation() {
        if (!enabled) return
        runBlocking {
            val writerReady = CompletableDeferred<DbConnection>()
            val writer = DbConnection.builder().withUri(uri).withModuleName(module)
                .onConnect { c, _, _ -> writerReady.complete(c) }
                .onConnectError { writerReady.completeExceptionally(it) }.build()
            val base = System.nanoTime().toULong()
            fun args(id: ULong, value: ULong) = BsatnWriter().apply {
                writeU64(id)
                writeU64(value)
            }.toByteArray()
            fun idArgs(id: ULong) = BsatnWriter().apply { writeU64(id) }.toByteArray()
            val subscribed = CompletableDeferred<Unit>()
            val replayed = CompletableDeferred<Unit>()
            val disconnected = CompletableDeferred<Unit>()
            val ended = CompletableDeferred<Unit>()
            val allEnded = CompletableDeferred<Unit>()
            val replayError = CompletableDeferred<String>()
            val invalidEnded = CompletableDeferred<Unit>()
            val restored = CompletableDeferred<Unit>()
            val updates = AtomicInteger()
            val inserts = AtomicInteger()
            val deletes = AtomicInteger()
            val applied = AtomicInteger()
            val endCount = AtomicInteger()
            lateinit var cancelled: SubscriptionHandle
            var trigger = true
            withTimeout(10_000) {
                writerReady.await()
                writer.callReducer("set_test_item", args(base, 1u))
                writer.callReducer("set_test_item", args(base + 1u, 1u))
                writer.callReducer("set_test_item", args(base + 2u, 1u))
            }
            val conn = DbConnection.builder().withUri(uri).withModuleName(module)
                .withReconnectPolicy(ReconnectPolicy(initialDelayMs = 2000, maxDelayMs = 2000))
                .onConnect { c, _, _ ->
                    c.clientCache.registerPrimaryKey("test_item") { it.copyOfRange(0, 8) }
                    c.table("test_item").onInsert { inserts.incrementAndGet() }
                    c.table("test_item").onDelete { deletes.incrementAndGet() }
                    c.table("test_item").onUpdate { _, _ -> updates.incrementAndGet() }
                    c.table("test_event").onInsert {
                        if (trigger) {
                            trigger = false
                            throw IllegalStateException("trigger disconnect")
                        }
                    }
                    repeat(2) {
                        c.subscriptionBuilder().onApplied {
                            if (applied.incrementAndGet() == 3) subscribed.complete(Unit)
                            if (applied.get() == 5) replayed.complete(Unit)
                        }.onEnded {
                            if (endCount.incrementAndGet() == 2) allEnded.complete(Unit)
                        }.subscribe("SELECT * FROM test_item WHERE id >= $base AND id <= ${base + 3uL}")
                    }
                    cancelled = c.subscriptionBuilder().onApplied {
                        if (applied.incrementAndGet() == 3) subscribed.complete(Unit)
                    }.onEnded { ended.complete(Unit) }.subscribe("SELECT * FROM test_event")
                }
                .onDisconnect { _, _ -> disconnected.complete(Unit) }
                .onSubscriptionsRestored { c, _, _ ->
                    assertEquals(3, c.clientCache.getTable("test_item")?.count)
                    assertEquals(4, inserts.get())
                    assertEquals(1, updates.get())
                    assertEquals(1, deletes.get())
                    restored.complete(Unit)
                }
                .build()
            try {
                withTimeout(15_000) {
                    subscribed.await()
                    assertEquals(3, inserts.get())
                    writer.callReducer("emit_multiple_test_events")
                    disconnected.await()
                    cancelled.unsubscribe()
                    ended.await()
                    conn.subscriptionBuilder().onError { replayError.complete(it) }
                        .onEnded { invalidEnded.complete(Unit) }.subscribe("SELECT * FROM no_such_table")
                    writer.callReducer("set_test_item", args(base + 1u, 2u))
                    writer.callReducer("delete_test_item", idArgs(base + 2u))
                    writer.callReducer("set_test_item", args(base + 3u, 1u))
                    replayed.await()
                    replayError.await()
                    invalidEnded.await()
                    restored.await()
                    conn.callReducer("noop")
                    assertEquals(4, inserts.get())
                    assertEquals(1, updates.get())
                    assertEquals(1, deletes.get())
                    assertEquals(3, conn.clientCache.getTable("test_item")?.count)
                    assertTrue(cancelled.isEnded)
                    conn.unsubscribeAll()
                    allEnded.await()
                    assertEquals(0, conn.clientCache.getTable("test_item")?.count)
                }
            } finally {
                conn.disconnect()
                writer.disconnect()
            }
        }
    }

    @Test
    fun exhaustedReconnectEndsHandlesOnce() {
        if (!enabled) return
        runBlocking {
            val subscribed = CompletableDeferred<Unit>()
            val ended = CompletableDeferred<Unit>()
            val failed = CompletableDeferred<Throwable>()
            val endCount = AtomicInteger()
            lateinit var handle: SubscriptionHandle
            val conn = DbConnection.builder().withUri(uri).withModuleName(module)
                .withReconnectPolicy(ReconnectPolicy(maxRetries = 0))
                .onConnect { c, _, _ ->
                    c.table("test_event").onInsert { throw IllegalStateException("trigger disconnect") }
                    handle = c.subscriptionBuilder().onApplied { subscribed.complete(Unit) }
                        .onEnded { endCount.incrementAndGet(); ended.complete(Unit) }
                        .subscribe("SELECT * FROM test_event")
                }
                .onConnectError { failed.complete(it) }.build()
            try {
                withTimeout(10_000) {
                    subscribed.await()
                    val request = async { conn.callReducer("emit_multiple_test_events") }
                    ended.await()
                    failed.await()
                    request.cancel()
                    assertTrue(handle.isEnded)
                    assertEquals(1, endCount.get())
                }
            } finally {
                conn.disconnect()
            }
            assertEquals(1, endCount.get())
        }
    }

    @Test
    fun sameHandleSurvivesRepeatedReconnects() {
        if (!enabled) return
        runBlocking {
            val writerReady = CompletableDeferred<Unit>()
            val applied = Channel<Unit>(Channel.UNLIMITED)
            val lost = Channel<Unit>(Channel.UNLIMITED)
            val failures = AtomicInteger()
            lateinit var handle: SubscriptionHandle
            val writer = DbConnection.builder().withUri(uri).withModuleName(module)
                .onConnect { _, _, _ -> writerReady.complete(Unit) }.build()
            val conn = DbConnection.builder().withUri(uri).withModuleName(module)
                .withReconnectPolicy(ReconnectPolicy(maxRetries = 0, retryForever = true, initialDelayMs = 100, maxDelayMs = 100))
                .onConnect { c, _, _ ->
                    c.table("test_event").onInsert {
                        if (failures.incrementAndGet() <= 2) throw IllegalStateException("trigger disconnect")
                    }
                    handle = c.subscriptionBuilder().onApplied { applied.trySend(Unit).getOrThrow() }
                        .subscribe("SELECT * FROM test_event")
                }
                .onDisconnect { _, _ -> lost.trySend(Unit).getOrThrow() }.build()
            try {
                withTimeout(15_000) {
                    writerReady.await()
                    applied.receive()
                    repeat(2) {
                        writer.callReducer("emit_multiple_test_events")
                        lost.receive()
                        applied.receive()
                        assertTrue(handle.isActive)
                    }
                    writer.callReducer("emit_multiple_test_events")
                    conn.callReducer("noop")
                    assertTrue(handle.isActive)
                }
            } finally {
                conn.disconnect()
                writer.disconnect()
            }
        }
    }

    @Test
    fun cancellationDuringReplayEndsWithoutReapplying() {
        if (!enabled) return
        runBlocking {
            val subscribed = CompletableDeferred<Unit>()
            val ended = CompletableDeferred<Unit>()
            val count = AtomicInteger()
            val endCount = AtomicInteger()
            lateinit var handle: SubscriptionHandle
            val conn = DbConnection.builder().withUri(uri).withModuleName(module)
                .withReconnectPolicy(ReconnectPolicy(initialDelayMs = 100, maxDelayMs = 100))
                .onConnect { c, _, _ ->
                    c.table("test_event").onInsert { throw IllegalStateException("trigger disconnect") }
                    handle = c.subscriptionBuilder().onApplied {
                        count.incrementAndGet()
                        subscribed.complete(Unit)
                    }.onEnded {
                        endCount.incrementAndGet()
                        ended.complete(Unit)
                    }.subscribe("SELECT * FROM test_event")
                }
                .onAutomaticReconnect { _, _, _ -> handle.unsubscribe() }
                .build()
            try {
                withTimeout(10_000) {
                    subscribed.await()
                    val request = async { conn.callReducer("emit_multiple_test_events") }
                    ended.await()
                    request.cancel()
                    assertEquals(1, count.get())
                    assertEquals(1, endCount.get())
                    assertTrue(handle.isEnded)
                }
            } finally {
                conn.disconnect()
            }
        }
    }
}
