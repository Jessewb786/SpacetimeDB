package com.clockworklabs.spacetimedb

import kotlinx.atomicfu.locks.SynchronizedObject
import kotlinx.atomicfu.locks.synchronized

typealias InsertCallback = (ByteArray) -> Unit
typealias DeleteCallback = (ByteArray) -> Unit
typealias UpdateCallback = (oldRow: ByteArray, newRow: ByteArray) -> Unit

/**
 * Handle for observing row changes on a single table.
 *
 * Obtain via [DbConnection.table]. Register callbacks with [onInsert], [onDelete],
 * and [onUpdate]; remove them later with the returned [CallbackId].
 */
class TableHandle(val tableName: String) {
    private val lock = SynchronizedObject()
    private var nextId = 0
    private val insertCallbacks = mutableMapOf<Int, InsertCallback>()
    private val deleteCallbacks = mutableMapOf<Int, DeleteCallback>()
    private val updateCallbacks = mutableMapOf<Int, UpdateCallback>()

    fun onInsert(callback: InsertCallback): CallbackId = synchronized(lock) {
        val id = nextId++
        insertCallbacks[id] = callback
        CallbackId(id)
    }

    fun onDelete(callback: DeleteCallback): CallbackId = synchronized(lock) {
        val id = nextId++
        deleteCallbacks[id] = callback
        CallbackId(id)
    }

    fun onUpdate(callback: UpdateCallback): CallbackId = synchronized(lock) {
        val id = nextId++
        updateCallbacks[id] = callback
        CallbackId(id)
    }

    fun removeOnInsert(id: CallbackId) {
        synchronized(lock) { insertCallbacks.remove(id.value) }
    }

    fun removeOnDelete(id: CallbackId) {
        synchronized(lock) { deleteCallbacks.remove(id.value) }
    }

    fun removeOnUpdate(id: CallbackId) {
        synchronized(lock) { updateCallbacks.remove(id.value) }
    }

    internal fun fireInsert(row: ByteArray) {
        // Snapshot to allow callbacks to register/remove other callbacks safely
        for (cb in synchronized(lock) { insertCallbacks.values.toList() }) cb(row)
    }

    internal fun fireDelete(row: ByteArray) {
        for (cb in synchronized(lock) { deleteCallbacks.values.toList() }) cb(row)
    }

    internal fun fireUpdate(oldRow: ByteArray, newRow: ByteArray) {
        for (cb in synchronized(lock) { updateCallbacks.values.toList() }) cb(oldRow, newRow)
    }
}

/** Opaque identifier returned by callback registration methods. Used to remove the callback later. */
@kotlin.jvm.JvmInline
value class CallbackId(val value: Int)
