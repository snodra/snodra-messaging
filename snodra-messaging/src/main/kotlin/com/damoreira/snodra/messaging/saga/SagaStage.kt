package com.damoreira.snodra.messaging.saga

import com.damoreira.snodra.messaging.MessageContext
import kotlin.reflect.KClass

/**
 * The second stage of local event dispatch: the saga runtime. [interested] says whether any saga type reacts to events
 * of [type] (so a record no ordinary handler wants is still processed); [process] hands the event to every interested
 * saga type, each in its own transaction. By contract [process] never throws for a failing saga handler: such an event
 * is parked in `saga_failures`, so the consumer moves on. [process] returns whether the event reached at
 * least one saga instance (an event a saga type already applied counts, and so does one it parked): false when no
 * instance matched, which the relay needs to know for a `SagaCommandFailed` nobody received.
 */
interface SagaStage {
    fun interested(type: String): Boolean
    fun process(type: String, payload: ByteArray, ctx: MessageContext): Boolean

    /** The event types some saga type reacts to (listed in the `default` processor's status). */
    fun eventTypes(): Set<String> = emptySet()

    /**
     * The class every [eventTypes] entry decodes to, per handler: the hub catalogue declares each consumed event type with the
     * version and schema of its class. **Required** when [eventTypes] is not empty: it must have an entry for every event type
     * listed there, or the service fails its startup naming the type (no contract can be declared for a type whose class is unknown).
     */
    fun eventClasses(): Map<String, List<SagaEventClass>> = emptyMap()

    /**
     * The version of the event type [type] as the sagas consume it (the version of the class of their handlers, which share one):
     * a record that names another version is skipped. Null when the stage does not say: it then takes every version.
     */
    fun eventVersion(type: String): Int? = null

    companion object {
        /** No sagas: not interested in anything. */
        val NONE: SagaStage = object : SagaStage {
            override fun interested(type: String) = false
            override fun process(type: String, payload: ByteArray, ctx: MessageContext) = false
            override fun toString() = "SagaStage.NONE"
        }
    }
}

/** One saga handler of an event type: the saga type [saga], the handler method [handler] and the class [klass] the payload decodes to. */
class SagaEventClass(val saga: String, val handler: String, val klass: KClass<*>)
