package com.clockworklabs.spacetimedb

import com.clockworklabs.spacetimedb.protocol.PersistentTableRows
import com.clockworklabs.spacetimedb.protocol.QueryRows
import com.clockworklabs.spacetimedb.protocol.QuerySetUpdate
import com.clockworklabs.spacetimedb.protocol.TableUpdateRows
import kotlinx.atomicfu.locks.SynchronizedObject
import kotlinx.atomicfu.locks.synchronized
import kotlin.concurrent.atomics.AtomicReference

class ClientCache {
    private val tables = AtomicReference<Map<String, TableCache>>(emptyMap())
    private val primaryKeys = AtomicReference<Map<String, (ByteArray) -> ByteArray>>(emptyMap())

    fun registerPrimaryKey(name: String, extract: (ByteArray) -> ByteArray) {
        while (true) {
            val current = primaryKeys.load()
            if (name in current) return
            if (primaryKeys.compareAndSet(current, current + (name to extract))) return
        }
    }

    fun getOrCreateTable(name: String): TableCache {
        while (true) {
            val current = tables.load()
            current[name]?.let { return it }
            val table = TableCache(name)
            if (tables.compareAndSet(current, current + (name to table))) return table
        }
    }

    fun getTable(name: String): TableCache? = tables.load()[name]

    fun tableNames(): Set<String> = tables.load().keys.toSet()

    internal fun clear() {
        tables.load().values.forEach { it.clear() }
    }

    internal fun reconcile(snapshots: List<QueryRows>): List<TableOperation> {
        val fresh = ClientCache()
        snapshots.forEach { fresh.applySubscribeRows(it) }
        val operations = mutableListOf<TableOperation>()
        for (name in tableNames() + fresh.tableNames()) {
            val cache = getOrCreateTable(name)
            val old = cache.allRows().associateBy { ByteArrayWrapper(it) }.toMutableMap()
            val replacement = fresh.getTable(name)
            val new = (replacement?.allRows() ?: emptyList()).associateBy { ByteArrayWrapper(it) }.toMutableMap()
            for (key in old.keys.toList()) if (new.remove(key) != null) old.remove(key)
            val extractor = primaryKeys.load()[name]
            if (extractor != null) {
                val oldByKey = old.entries.associateBy { ByteArrayWrapper(extractor(it.value)) }
                for ((wrapper, row) in new.toMap()) {
                    val previous = oldByKey[ByteArrayWrapper(extractor(row))]
                    if (previous != null && old.remove(previous.key) != null) {
                        new.remove(wrapper)
                        operations.add(TableOperation.Update(name, previous.value, row))
                    }
                }
            }
            old.values.forEach { operations.add(TableOperation.Delete(name, it)) }
            new.values.forEach { operations.add(TableOperation.Insert(name, it)) }
            cache.replace(replacement?.snapshot() ?: emptyMap())
        }
        return operations
    }

    fun applySubscribeRows(rows: QueryRows): List<TableOperation> {
        val operations = mutableListOf<TableOperation>()
        for (singleTable in rows.tables) {
            val tableName = singleTable.table.value
            val cache = getOrCreateTable(tableName)
            val decodedRows = singleTable.rows.decodeRows()
            for (row in decodedRows) {
                if (cache.insertRow(row)) {
                    operations.add(TableOperation.Insert(tableName, row))
                }
            }
        }
        return operations
    }

    fun applyUnsubscribeRows(rows: QueryRows): List<TableOperation> {
        val operations = mutableListOf<TableOperation>()
        for (singleTable in rows.tables) {
            val tableName = singleTable.table.value
            val cache = getTable(tableName) ?: continue
            val decodedRows = singleTable.rows.decodeRows()
            for (row in decodedRows) {
                if (cache.deleteRow(row)) operations.add(TableOperation.Delete(tableName, row))
            }
        }
        return operations
    }

    fun applyTransactionUpdate(querySets: List<QuerySetUpdate>): List<TableOperation> {
        val operations = mutableListOf<TableOperation>()
        val persistent = linkedMapOf<String, MutableList<PersistentTableRows>>()
        for (qsUpdate in querySets) {
            for (tableUpdate in qsUpdate.tables) {
                val tableName = tableUpdate.tableName.value
                for (rowUpdate in tableUpdate.rows) {
                    when (rowUpdate) {
                        is TableUpdateRows.PersistentTable -> {
                            persistent.getOrPut(tableName) { mutableListOf() }.add(rowUpdate.rows)
                        }
                        is TableUpdateRows.EventTable -> {
                            val decoded = rowUpdate.rows.events.decodeRows()
                            for (row in decoded) {
                                operations.add(TableOperation.EventInsert(tableName, row))
                            }
                        }
                    }
                }
            }
        }
        for ((tableName, rows) in persistent) {
            applyPersistentUpdate(getOrCreateTable(tableName), tableName, rows, operations)
        }
        return operations
    }

    private fun applyPersistentUpdate(
        cache: TableCache,
        tableName: String,
        rows: List<PersistentTableRows>,
        operations: MutableList<TableOperation>,
    ) {
        val inserted = linkedMapOf<ByteArrayWrapper, ByteArray>()
        val deleted = linkedMapOf<ByteArrayWrapper, ByteArray>()
        for (row in rows.flatMap { it.inserts.decodeRows() }) {
            val wrapper = ByteArrayWrapper(row)
            if (cache.insertRow(row)) inserted[wrapper] = row
        }
        for (row in rows.flatMap { it.deletes.decodeRows() }) {
            val wrapper = ByteArrayWrapper(row)
            if (cache.deleteRow(row)) {
                if (inserted.remove(wrapper) == null) deleted[wrapper] = row
            }
        }
        val key = primaryKeys.load()[tableName]
        if (key != null) {
            val deletedByKey = deleted.entries.associateBy { ByteArrayWrapper(key(it.value)) }
            for ((wrapper, row) in inserted.toMap()) {
                val old = deletedByKey[ByteArrayWrapper(key(row))]
                if (old != null && deleted.remove(old.key) != null) {
                    inserted.remove(wrapper)
                    operations.add(TableOperation.Update(tableName, old.value, row))
                }
            }
        }
        deleted.values.forEach { operations.add(TableOperation.Delete(tableName, it)) }
        inserted.values.forEach { operations.add(TableOperation.Insert(tableName, it)) }
    }
}

class TableCache(val name: String) {
    private val lock = SynchronizedObject()
    private val rows = mutableMapOf<ByteArrayWrapper, RowEntry>()

    val count: Int get() = synchronized(lock) { rows.size }

    fun insertRow(rowBytes: ByteArray): Boolean = synchronized(lock) {
        val key = ByteArrayWrapper(rowBytes)
        val existing = rows[key]
        rows[key] = if (existing == null) RowEntry(rowBytes, 1) else RowEntry(existing.data, existing.refCount + 1)
        existing == null
    }

    fun deleteRow(rowBytes: ByteArray): Boolean = synchronized(lock) {
        val key = ByteArrayWrapper(rowBytes)
        val existing = rows[key] ?: return@synchronized false
        val evicted = existing.refCount == 1
        if (evicted) rows.remove(key) else rows[key] = RowEntry(existing.data, existing.refCount - 1)
        evicted
    }

    internal fun clear() {
        synchronized(lock) { rows.clear() }
    }

    internal fun snapshot(): Map<ByteArrayWrapper, RowEntry> = synchronized(lock) { rows.toMap() }

    internal fun replace(snapshot: Map<ByteArrayWrapper, RowEntry>) = synchronized(lock) {
        rows.clear()
        rows.putAll(snapshot)
    }

    fun allRows(): List<ByteArray> = synchronized(lock) { rows.values.map { it.data } }

    fun containsRow(rowBytes: ByteArray): Boolean =
        synchronized(lock) { rows.containsKey(ByteArrayWrapper(rowBytes)) }
}

class RowEntry(val data: ByteArray, val refCount: Int)

sealed class TableOperation {
    data class Insert(val tableName: String, val row: ByteArray) : TableOperation()
    data class Delete(val tableName: String, val row: ByteArray) : TableOperation()
    data class Update(val tableName: String, val oldRow: ByteArray, val newRow: ByteArray) : TableOperation()
    data class EventInsert(val tableName: String, val row: ByteArray) : TableOperation()
}

class ByteArrayWrapper(val data: ByteArray) {
    override fun equals(other: Any?): Boolean =
        other is ByteArrayWrapper && data.contentEquals(other.data)

    override fun hashCode(): Int = data.contentHashCode()
}
