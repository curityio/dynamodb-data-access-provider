/*
 *  Copyright 2026 Curity AB
 *
 *  Licensed under the Apache License, Version 2.0 (the "License");
 *  you may not use this file except in compliance with the License.
 *  You may obtain a copy of the License at
 *
 *      http://www.apache.org/licenses/LICENSE-2.0
 *
 *  Unless required by applicable law or agreed to in writing, software
 *  distributed under the License is distributed on an "AS IS" BASIS,
 *  WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 *  See the License for the specific language governing permissions and
 *  limitations under the License.
 */

package io.curity.identityserver.plugin.dynamodb

import org.junit.jupiter.api.Assertions.assertDoesNotThrow
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertFalse
import org.junit.jupiter.api.Assertions.assertThrows
import org.junit.jupiter.api.Test
import software.amazon.awssdk.services.dynamodb.model.AttributeValue

/**
 * Verifies [primaryKeyOf] enforces DynamoDB's role-specific primary-key size limits (2048 bytes for a
 * partition/hash key, 1024 bytes for a sort/range key, UTF-8) before a key is sent to DynamoDB.
 */
class PrimaryKeyValidationTest {

    // --- partition (hash) key: 2048-byte limit ---

    @Test
    fun `a partition key at the 2048-byte limit is accepted`() {
        assertDoesNotThrow { primaryKeyOf(pair("pk", "A".repeat(2048))) }
    }

    @Test
    fun `a partition key one byte over the limit is rejected`() {
        val exception = assertThrows(IllegalArgumentException::class.java) {
            primaryKeyOf(pair("pk", "A".repeat(2049)))
        }
        assertSanitizedMessage(exception)
    }

    // --- sort (range) key: 1024-byte limit ---

    @Test
    fun `a sort key at the 1024-byte limit is accepted`() {
        assertDoesNotThrow { primaryKeyOf(pair("pk", "tenant"), pair("sk", "B".repeat(1024))) }
    }

    @Test
    fun `a sort key one byte over the limit is rejected`() {
        val exception = assertThrows(IllegalArgumentException::class.java) {
            primaryKeyOf(pair("pk", "tenant"), pair("sk", "B".repeat(1025)))
        }
        assertSanitizedMessage(exception)
    }

    @Test
    fun `a value between 1025 and 2048 bytes is valid as a partition key but not as a sort key`() {
        val value = "C".repeat(1500)
        // Allowed as a partition key (<= 2048) - mirrors DynamoDB, so it is not a breaking change.
        assertDoesNotThrow { primaryKeyOf(pair("pk", value)) }
        // Rejected as a sort key (> 1024) - DynamoDB would have rejected it too.
        assertThrows(IllegalArgumentException::class.java) {
            primaryKeyOf(pair("pk", "tenant"), pair("sk", value))
        }
    }

    // --- byte-based measurement and non-string keys ---

    @Test
    fun `the limit is measured in UTF-8 bytes, not characters`() {
        // "€" is 3 bytes in UTF-8, so 683 characters = 2049 bytes, over the 2048-byte partition limit.
        val multiByte = "€".repeat(683)
        assertFalse(multiByte.length > 2048)
        assertThrows(IllegalArgumentException::class.java) { primaryKeyOf(pair("pk", multiByte)) }
    }

    @Test
    fun `numeric keys are not size-checked`() {
        val number = AttributeValue.builder().n("12345").build()
        assertDoesNotThrow { primaryKeyOf("pk" to number) }
    }

    // --- the built map is unchanged for valid keys ---

    @Test
    fun `valid keys produce the expected map`() {
        val key = primaryKeyOf(pair("pk", "tenant"), pair("sk", "deviceId"))
        assertEquals(setOf("pk", "sk"), key.keys)
        assertEquals("tenant", key["pk"]!!.s())
        assertEquals("deviceId", key["sk"]!!.s())
    }

    private fun assertSanitizedMessage(exception: IllegalArgumentException) {
        // The message must not leak the data store name or AWS-originated text.
        assertFalse(exception.message!!.contains("DynamoDb", ignoreCase = true))
    }

    private fun pair(name: String, value: String): Pair<String, AttributeValue> =
        name to AttributeValue.builder().s(value).build()
}
