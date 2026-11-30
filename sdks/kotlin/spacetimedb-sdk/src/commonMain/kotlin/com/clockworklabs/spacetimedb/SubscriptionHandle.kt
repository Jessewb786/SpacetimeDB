package com.clockworklabs.spacetimedb

import com.clockworklabs.spacetimedb.protocol.QuerySetId
import kotlin.concurrent.atomics.AtomicReference

/** Lifecycle states of a subscription. */
enum class SubscriptionState {
    PENDING,
    ACTIVE,
    ENDED,
    CANCELLED,
}

/**
 * Represents an active subscription to one or more SQL queries.
 *
 * Created by [SubscriptionBuilder.subscribe]. Call [unsubscribe] to end it.
 */
class SubscriptionHandle internal constructor(
    private val connection: DbConnection,
    internal val onAppliedCallback: (() -> Unit)?,
    internal val onErrorCallback: ((String) -> Unit)?,
    internal val queries: List<String> = emptyList(),
    onEndedCallback: (() -> Unit)? = null,
) {
    internal var querySetId: QuerySetId? = null
    internal var requestId: UInt = 0u
    private val currentState = AtomicReference(SubscriptionState.PENDING)
    private val currentOnEnded = AtomicReference(onEndedCallback)
    internal var onEndedCallback: (() -> Unit)?
        get() = currentOnEnded.load()
        set(value) { currentOnEnded.store(value) }
    var state: SubscriptionState
        get() = currentState.load()
        internal set(value) { currentState.store(value) }

    internal fun markApplied(): Boolean =
        currentState.compareAndSet(SubscriptionState.PENDING, SubscriptionState.ACTIVE)

    internal fun finish(): (() -> Unit)? {
        state = SubscriptionState.ENDED
        return onEndedCallback
    }

    val isActive: Boolean get() = state == SubscriptionState.ACTIVE
    val isEnded: Boolean get() = state == SubscriptionState.ENDED

    fun unsubscribe() {
        unsubscribeInternal(null)
    }

    fun unsubscribeThen(onEnded: () -> Unit) {
        unsubscribeInternal(onEnded)
    }

    private fun unsubscribeInternal(onEnded: (() -> Unit)?) {
        connection.unsubscribe(this, onEnded)
    }
}
