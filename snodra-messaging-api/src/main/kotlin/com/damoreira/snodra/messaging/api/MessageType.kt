package com.damoreira.snodra.messaging.api

/**
 * Stable wire name of a message, e.g. `@MessageType("orders.OrderPlaced")`, and the version of its contract.
 * The Kotlin class may be renamed or moved; the name must not change within a major version.
 *
 * A contract is the type name together with the payload [version] and the version of the response. Raise [version]
 * when the shape of the message changes in a way the services handling the old shape cannot read: the hub then keeps
 * both contracts side by side and routes each request by the versions it names. The version is a positive integer and
 * defaults to 1; a reply type without a `@MessageType` annotation has version 1.
 */
@Target(AnnotationTarget.CLASS)
@Retention(AnnotationRetention.RUNTIME)
@MustBeDocumented
annotation class MessageType(val value: String, val version: Int = 1)
