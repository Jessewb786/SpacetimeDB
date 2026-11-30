package com.clockworklabs.spacetimedb

import com.clockworklabs.spacetimedb.bsatn.BsatnRowList
import com.clockworklabs.spacetimedb.bsatn.BsatnReader
import com.clockworklabs.spacetimedb.bsatn.RowSizeHint
import com.clockworklabs.spacetimedb.protocol.EventTableRows
import com.clockworklabs.spacetimedb.protocol.PersistentTableRows
import com.clockworklabs.spacetimedb.protocol.QueryRows
import com.clockworklabs.spacetimedb.protocol.QuerySetId
import com.clockworklabs.spacetimedb.protocol.QuerySetUpdate
import com.clockworklabs.spacetimedb.protocol.RawIdentifier
import com.clockworklabs.spacetimedb.protocol.SingleTableRows
import com.clockworklabs.spacetimedb.protocol.TableUpdate
import com.clockworklabs.spacetimedb.protocol.TableUpdateRows
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertFalse
import kotlin.test.assertTrue

class ClientCacheTest {

    private fun rows(vararg rows: ByteArray): BsatnRowList =
        BsatnRowList(RowSizeHint.FixedSize(2u), rows.fold(byteArrayOf()) { a, b -> a + b })

    private fun update(name: String, querySet: UInt, rows: TableUpdateRows): QuerySetUpdate =
        QuerySetUpdate(QuerySetId(querySet), listOf(TableUpdate(RawIdentifier(name), listOf(rows))))

    @Test
    fun changedRowsWithSamePrimaryKeyProduceOneUpdate() {
        val cache = ClientCache()
        val old = byteArrayOf(1, 10)
        val new = byteArrayOf(1, 20)
        cache.registerPrimaryKey("items") { it.copyOfRange(0, 1) }
        cache.getOrCreateTable("items").insertRow(old)
        val result = cache.applyTransactionUpdate(listOf(
            update("items", 1u, TableUpdateRows.PersistentTable(PersistentTableRows(rows(new), rows(old))))
        ))
        assertEquals(1, result.size)
        val operation = result.single() as TableOperation.Update
        assertTrue(old.contentEquals(operation.oldRow))
        assertTrue(new.contentEquals(operation.newRow))
        assertEquals(1, cache.getTable("items")!!.count)
    }

    @Test
    fun overlappingSubscriptionsEmitOnlyActualCacheChanges() {
        val cache = ClientCache()
        val old = byteArrayOf(1, 10)
        val new = byteArrayOf(1, 20)
        val initial = QueryRows(listOf(SingleTableRows(RawIdentifier("items"), rows(old))))
        assertEquals(1, cache.applySubscribeRows(initial).size)
        assertTrue(cache.applySubscribeRows(initial).isEmpty())
        cache.registerPrimaryKey("items") { it.copyOfRange(0, 1) }
        val result = cache.applyTransactionUpdate(listOf(
            update("items", 1u, TableUpdateRows.PersistentTable(PersistentTableRows(rows(new), rows(old)))),
            update("items", 2u, TableUpdateRows.PersistentTable(PersistentTableRows(rows(new), rows(old)))),
        ))
        assertEquals(1, result.size)
        assertTrue(result.single() is TableOperation.Update)
        val current = QueryRows(listOf(SingleTableRows(RawIdentifier("items"), rows(new))))
        assertTrue(cache.applyUnsubscribeRows(current).isEmpty())
        assertTrue(cache.applyUnsubscribeRows(current).single() is TableOperation.Delete)
    }

    @Test
    fun repeatedEventsAreDeliveredWithoutCaching() {
        val cache = ClientCache()
        val row = byteArrayOf(1, 2)
        val event = update("events", 1u, TableUpdateRows.EventTable(EventTableRows(rows(row, row))))
        val result = cache.applyTransactionUpdate(listOf(event))
        assertEquals(2, result.size)
        assertTrue(result.all { it is TableOperation.EventInsert })
        assertEquals(null, cache.getTable("events"))
    }

    @Test
    fun differingPrimaryKeysRemainDeleteAndInsert() {
        val cache = ClientCache()
        val old = byteArrayOf(1, 10)
        val new = byteArrayOf(2, 20)
        cache.registerPrimaryKey("items") { it.copyOfRange(0, 1) }
        cache.getOrCreateTable("items").insertRow(old)
        val result = cache.applyTransactionUpdate(listOf(
            update("items", 1u, TableUpdateRows.PersistentTable(PersistentTableRows(rows(new), rows(old))))
        ))
        assertEquals(2, result.size)
        assertTrue(result[0] is TableOperation.Delete)
        assertTrue(result[1] is TableOperation.Insert)
    }

    @Test
    fun rowsWithoutPrimaryKeyRemainDeleteAndInsert() {
        val cache = ClientCache()
        val old = byteArrayOf(1, 10)
        val new = byteArrayOf(1, 20)
        cache.getOrCreateTable("items").insertRow(old)
        val result = cache.applyTransactionUpdate(listOf(
            update("items", 1u, TableUpdateRows.PersistentTable(PersistentTableRows(rows(new), rows(old))))
        ))
        assertEquals(2, result.size)
        assertTrue(result[0] is TableOperation.Delete)
        assertTrue(result[1] is TableOperation.Insert)
    }

    @Test
    fun rowBoundariesAllowReadersToIgnoreTrailingColumns() {
        val data = byteArrayOf(1, 11, 12, 2, 21, 22)
        val lists = listOf(
            BsatnRowList(RowSizeHint.FixedSize(3u), data),
            BsatnRowList(RowSizeHint.RowOffsets(listOf(0uL, 3uL)), data),
        )
        for (list in lists) {
            val knownColumns = list.decodeRows().map { BsatnReader(it).readU8().toInt() }
            assertEquals(listOf(1, 2), knownColumns)
        }
    }

    @Test
    fun insertAndCount() {
        val cache = TableCache("users")
        cache.insertRow(byteArrayOf(1, 2, 3))
        cache.insertRow(byteArrayOf(4, 5, 6))
        assertEquals(2, cache.count)
    }

    @Test
    fun duplicateInsertIncrementsRefCount() {
        val cache = TableCache("users")
        cache.insertRow(byteArrayOf(1, 2, 3))
        cache.insertRow(byteArrayOf(1, 2, 3))
        assertEquals(1, cache.count)
    }

    @Test
    fun deleteRemovesRow() {
        val cache = TableCache("users")
        cache.insertRow(byteArrayOf(1, 2, 3))
        assertTrue(cache.deleteRow(byteArrayOf(1, 2, 3)))
        assertEquals(0, cache.count)
    }

    @Test
    fun deleteNonexistentReturnsFalse() {
        val cache = TableCache("users")
        assertFalse(cache.deleteRow(byteArrayOf(1, 2, 3)))
    }

    @Test
    fun refCountedDelete() {
        val cache = TableCache("users")
        cache.insertRow(byteArrayOf(1, 2, 3))
        cache.insertRow(byteArrayOf(1, 2, 3))
        cache.deleteRow(byteArrayOf(1, 2, 3))
        assertEquals(1, cache.count)
        cache.deleteRow(byteArrayOf(1, 2, 3))
        assertEquals(0, cache.count)
    }

    @Test
    fun containsRow() {
        val cache = TableCache("users")
        cache.insertRow(byteArrayOf(10, 20))
        assertTrue(cache.containsRow(byteArrayOf(10, 20)))
        assertFalse(cache.containsRow(byteArrayOf(30, 40)))
    }

    @Test
    fun allRows() {
        val cache = TableCache("users")
        cache.insertRow(byteArrayOf(1))
        cache.insertRow(byteArrayOf(2))
        cache.insertRow(byteArrayOf(3))
        assertEquals(3, cache.allRows().size)
    }

    @Test
    fun clientCacheGetOrCreate() {
        val cc = ClientCache()
        val t1 = cc.getOrCreateTable("users")
        val t2 = cc.getOrCreateTable("users")
        assertTrue(t1 === t2)
    }

    @Test
    fun clientCacheTableNames() {
        val cc = ClientCache()
        cc.getOrCreateTable("users")
        cc.getOrCreateTable("messages")
        assertEquals(setOf("users", "messages"), cc.tableNames())
    }

    @Test
    fun tableHandleCallbacks() {
        val handle = TableHandle("users")
        var inserted: ByteArray? = null
        var deleted: ByteArray? = null
        var updatedOld: ByteArray? = null
        var updatedNew: ByteArray? = null

        handle.onInsert { row -> inserted = row }
        handle.onDelete { row -> deleted = row }
        handle.onUpdate { old, new -> updatedOld = old; updatedNew = new }

        handle.fireInsert(byteArrayOf(1, 2, 3))
        assertTrue(byteArrayOf(1, 2, 3).contentEquals(inserted!!))

        handle.fireDelete(byteArrayOf(4, 5, 6))
        assertTrue(byteArrayOf(4, 5, 6).contentEquals(deleted!!))

        handle.fireUpdate(byteArrayOf(1), byteArrayOf(2))
        assertTrue(byteArrayOf(1).contentEquals(updatedOld!!))
        assertTrue(byteArrayOf(2).contentEquals(updatedNew!!))
    }
}
