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

import com.sun.net.httpserver.HttpServer
import io.curity.identityserver.plugin.dynamodb.configuration.AWSRegion
import io.curity.identityserver.plugin.dynamodb.configuration.DynamoDBDataAccessProviderConfiguration
import io.curity.identityserver.plugin.dynamodb.configuration.DynamoDBDataAccessProviderConfiguration.AWSAccessMethod
import io.curity.identityserver.plugin.dynamodb.configuration.DynamoDBDataAccessProviderConfiguration.AWSAccessMethod.AWSProfile
import io.curity.identityserver.plugin.dynamodb.configuration.DynamoDBDataAccessProviderConfiguration.AWSAccessMethod.AccessKeyIdAndSecret
import org.junit.jupiter.api.AfterEach
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertThrows
import org.junit.jupiter.api.Assertions.assertTrue
import org.junit.jupiter.api.BeforeEach
import org.junit.jupiter.api.Test
import org.mockito.Mockito
import se.curity.identityserver.sdk.alarm.ExternalServiceFailedCommunicationAlarmException
import software.amazon.awssdk.services.dynamodb.model.AttributeValue
import software.amazon.awssdk.services.dynamodb.model.GetItemRequest
import java.net.InetSocketAddress
import java.time.Duration
import java.time.Instant
import java.util.Collections
import java.util.Optional
import java.util.concurrent.CountDownLatch
import java.util.concurrent.Executors
import java.util.concurrent.TimeUnit
import java.util.concurrent.atomic.AtomicInteger

/**
 * Verifies how the DynamoDB client obtains credentials through STS AssumeRole when a role ARN is configured.
 * Both STS and DynamoDB are served by a local server: STS is redirected via the SDK's service-specific endpoint
 * system property, DynamoDB via the plugin's endpoint override.
 */
class AssumeRoleTest {

    private val stsRequests = AtomicInteger()
    private val releaseHangingRequests = CountDownLatch(1)
    private val dynamoDBRequestSigners: MutableList<Signer> = Collections.synchronizedList(mutableListOf())
    private lateinit var server: HttpServer

    @Volatile
    private var hangSts = false

    /**
     * Inside the SDK's prefetch window (5 minutes before expiry), so every credentials resolution refreshes them.
     */
    @Volatile
    private var stsCredentialsLifetime: Duration = Duration.ofHours(1)

    private data class Signer(val accessKeyId: String?, val sessionToken: String?)

    @BeforeEach
    fun startServer() {
        server = HttpServer.create(InetSocketAddress("127.0.0.1", 0), 0)
        server.executor = Executors.newCachedThreadPool()
        // STS requests are sent to the root path, ignoring any path in the endpoint URL.
        server.createContext("/") { exchange ->
            exchange.use {
                val requestNumber = stsRequests.incrementAndGet()
                if (hangSts) {
                    releaseHangingRequests.await(30, TimeUnit.SECONDS)
                    return@use
                }
                val body = assumeRoleResponse(requestNumber, Instant.now().plus(stsCredentialsLifetime)).toByteArray()
                it.responseHeaders.add("Content-Type", "text/xml")
                it.sendResponseHeaders(200, body.size.toLong())
                it.responseBody.write(body)
            }
        }
        server.createContext("/dynamodb") { exchange ->
            exchange.use {
                val authorization = it.requestHeaders.getFirst("Authorization")
                dynamoDBRequestSigners += Signer(
                    authorization?.substringAfter("Credential=")?.substringBefore('/'),
                    it.requestHeaders.getFirst("X-Amz-Security-Token")
                )
                val body = "{}".toByteArray()
                it.responseHeaders.add("Content-Type", "application/x-amz-json-1.0")
                it.sendResponseHeaders(200, body.size.toLong())
                it.responseBody.write(body)
            }
        }
        server.start()
        System.setProperty(STS_ENDPOINT_PROPERTY, serverUrl())
    }

    @AfterEach
    fun stopServer() {
        System.clearProperty(STS_ENDPOINT_PROPERTY)
        releaseHangingRequests.countDown()
        server.stop(0)
    }

    @Test
    fun dynamoDBRequestsAreSignedWithAssumedRoleCredentials() {
        DynamoDBClient(assumeRoleConfig()).use { it.getItem(GET_ITEM) }

        assertEquals(listOf(Signer("ASIA1", "session-token-1")), dynamoDBRequestSigners)
        assertEquals(1, stsRequests.get())
    }

    @Test
    fun assumedRoleCredentialsAreRefreshedBeforeTheyExpire() {
        stsCredentialsLifetime = Duration.ofMinutes(2)

        DynamoDBClient(assumeRoleConfig()).use {
            it.getItem(GET_ITEM)
            it.getItem(GET_ITEM)
        }

        assertEquals(
            listOf(Signer("ASIA1", "session-token-1"), Signer("ASIA2", "session-token-2")),
            dynamoDBRequestSigners
        )
    }

    @Test
    fun assumeRoleHonoursConfiguredSocketTimeout() {
        hangSts = true
        val start = System.nanoTime()

        assertThrows(ExternalServiceFailedCommunicationAlarmException::class.java) {
            DynamoDBClient(assumeRoleConfig(socketTimeout = Optional.of(1L))).use { it.getItem(GET_ITEM) }
        }

        // Without the configured 1s socket timeout, the SDK default (30s per attempt) would apply.
        val elapsedSeconds = TimeUnit.NANOSECONDS.toSeconds(System.nanoTime() - start)
        assertTrue(elapsedSeconds < 25, "AssumeRole took ${elapsedSeconds}s, socket timeout not applied")
        assertTrue(stsRequests.get() >= 1)
        assertEquals(emptyList<Signer>(), dynamoDBRequestSigners)
    }

    private fun serverUrl() = "http://127.0.0.1:${server.address.port}"

    private fun assumeRoleConfig(
        socketTimeout: Optional<Long> = Optional.empty()
    ): DynamoDBDataAccessProviderConfiguration {
        val config = Mockito.mock(DynamoDBDataAccessProviderConfiguration::class.java)
        Mockito.`when`(config.getDynamodbAccessMethod()).thenReturn(
            object : AWSAccessMethod {
                override val accessKeyIdAndSecret = Optional.of<AccessKeyIdAndSecret>(
                    object : AccessKeyIdAndSecret {
                        override val accessKeyId = "AKIDEXAMPLE"
                        override val accessKeySecret = "secret"
                        override val awsRoleARN = Optional.of("arn:aws:iam::123456789012:role/dynamodb-role")
                    }
                )
                override val aWSProfile = Optional.empty<AWSProfile>()
                override val isEC2InstanceProfile = Optional.empty<Boolean>()
                override val webIdentityTokenFile = Optional.empty<AWSAccessMethod.WebIdentityTokenFileConfig>()
                override val defaultCredentialsProvider =
                    Optional.empty<AWSAccessMethod.DefaultCredentialsProviderConfig>()
            }
        )
        Mockito.`when`(config.getAwsRegion()).thenReturn(AWSRegion.eu_west_3)
        Mockito.`when`(config.getEndpointOverride()).thenReturn(Optional.of("${serverUrl()}/dynamodb"))
        Mockito.`when`(config.getSocketTimeout()).thenReturn(socketTimeout)
        return config
    }

    companion object {
        private const val STS_ENDPOINT_PROPERTY = "aws.endpointUrlSts"

        private val GET_ITEM: GetItemRequest = GetItemRequest.builder()
            .tableName("curity-test")
            .key(mapOf("id" to AttributeValue.fromS("1")))
            .build()

        private fun assumeRoleResponse(requestNumber: Int, expiration: Instant) =
            """<AssumeRoleResponse xmlns="https://sts.amazonaws.com/doc/2011-06-15/">
  <AssumeRoleResult>
    <Credentials>
      <AccessKeyId>ASIA$requestNumber</AccessKeyId>
      <SecretAccessKey>temporary-secret-$requestNumber</SecretAccessKey>
      <SessionToken>session-token-$requestNumber</SessionToken>
      <Expiration>$expiration</Expiration>
    </Credentials>
    <AssumedRoleUser>
      <AssumedRoleId>AROAEXAMPLE:curity-dynamodb-data-access</AssumedRoleId>
      <Arn>arn:aws:sts::123456789012:assumed-role/dynamodb-role/curity-dynamodb-data-access</Arn>
    </AssumedRoleUser>
  </AssumeRoleResult>
  <ResponseMetadata>
    <RequestId>c6104cbe-af31-11e0-8154-cbc7ccf896c7</RequestId>
  </ResponseMetadata>
</AssumeRoleResponse>"""
    }
}
