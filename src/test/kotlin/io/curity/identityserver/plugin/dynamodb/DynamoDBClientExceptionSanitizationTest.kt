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

import org.junit.jupiter.api.Assertions.assertInstanceOf
import org.junit.jupiter.api.Assertions.assertTrue
import org.junit.jupiter.api.Test
import se.curity.identityserver.sdk.alarm.ExternalServiceFailedAuthenticationAlarmException
import se.curity.identityserver.sdk.alarm.ExternalServiceFailedCommunicationAlarmException
import se.curity.identityserver.sdk.alarm.ExternalServiceFailedConnectionAlarmException
import software.amazon.awssdk.awscore.exception.AwsErrorDetails
import software.amazon.awssdk.services.dynamodb.model.DynamoDbException

class DynamoDBClientExceptionSanitizationTest {

    /**
     * Example AWS message text reported by the customer when sending an oversized `client_id`
     */
    private val awsTokens = listOf(
        "DynamoDb",
        "ValidationException",
        "2048",
        "Hash primary key values must be under 2048 bytes",
        AWS_REQUEST_ID
    )

    @Test
    fun `oversized key validation error is sanitized and propagated as a communication alarm`() {
        val awsException = dynamoDbException(
            errorCode = "ValidationException",
            statusCode = 400,
            message = "One or more parameter values were invalid: " +
                    "Hash primary key values must be under 2048 bytes, and the value provided is too long."
        )

        val sanitized = DynamoDBClient.sanitizedAlarmException(PLUGIN_ID, awsException)

        assertInstanceOf(ExternalServiceFailedCommunicationAlarmException::class.java, sanitized)
        assertSanitized(sanitized)
    }

    @Test
    fun `server side dynamodb error is sanitized and propagated as a connection alarm`() {
        val awsException = dynamoDbException(
            errorCode = "InternalServerError",
            statusCode = 500,
            message = "Internal server error reported by DynamoDb."
        )

        val sanitized = DynamoDBClient.sanitizedAlarmException(PLUGIN_ID, awsException)

        assertInstanceOf(ExternalServiceFailedConnectionAlarmException::class.java, sanitized)
        assertSanitized(sanitized)
    }

    @Test
    fun `unrecognized client error is sanitized and propagated as an authentication alarm`() {
        val awsException = dynamoDbException(
            errorCode = "UnrecognizedClientException",
            statusCode = 400,
            message = "The security token included in the request is invalid (DynamoDb)."
        )

        val sanitized = DynamoDBClient.sanitizedAlarmException(PLUGIN_ID, awsException)

        assertInstanceOf(ExternalServiceFailedAuthenticationAlarmException::class.java, sanitized)
        assertSanitized(sanitized)
    }

    /**
     * Mirrors how [se.curity.identityserver.web.RouteHandler] renders an error: it reads the message of
     * the root cause of the thrown exception into the response body. That message - and the whole cause
     * chain - must therefore be free of any AWS-originated text.
     */
    private fun assertSanitized(thrown: RuntimeException) {
        val causalChain = generateSequence<Throwable>(thrown) { it.cause }.toList()

        // The root cause is what RouteHandler renders, and it must be the AWS-free sanitized exception.
        assertInstanceOf(SanitizedDataSourceException::class.java, causalChain.last())

        // No link of the cause chain (message or class name) may leak AWS-originated text.
        causalChain.forEach { link ->
            assertTrue(awsTokens.none { link.message?.contains(it) == true },
                "Cause chain leaks AWS text in message: ${link.message}")
            assertTrue(awsTokens.none { link.javaClass.name.contains(it) },
                "Cause chain leaks AWS text in type: ${link.javaClass.name}")
        }
    }

    private fun dynamoDbException(errorCode: String, statusCode: Int, message: String): DynamoDbException =
        DynamoDbException.builder()
            .message(message)
            .statusCode(statusCode)
            .requestId(AWS_REQUEST_ID)
            .awsErrorDetails(
                AwsErrorDetails.builder()
                    .errorCode(errorCode)
                    .errorMessage(message)
                    .build()
            )
            .build() as DynamoDbException

    private companion object {
        const val PLUGIN_ID = "dynamodb-client-datasource"
        const val AWS_REQUEST_ID = "ABCD1234EFGH5678IJKL9012MNOP"
    }
}
