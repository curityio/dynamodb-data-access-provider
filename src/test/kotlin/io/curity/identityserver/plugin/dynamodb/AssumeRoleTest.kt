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
import org.mockito.ArgumentMatchers.any
import org.mockito.Mockito
import se.curity.identityserver.sdk.errors.ErrorCode
import se.curity.identityserver.sdk.service.ExceptionFactory
import java.net.InetSocketAddress
import java.util.Optional
import java.util.concurrent.CountDownLatch
import java.util.concurrent.Executors
import java.util.concurrent.TimeUnit
import java.util.concurrent.atomic.AtomicInteger

/**
 * Verifies that the STS client used for AssumeRole honours the HTTP settings configured for the plugin.
 * STS is redirected to a local server via the SDK's service-specific endpoint system property.
 */
class AssumeRoleTest {

    private val stsRequests = AtomicInteger()
    private val releaseHangingRequests = CountDownLatch(1)
    private lateinit var server: HttpServer

    @Volatile
    private var hang = false

    @BeforeEach
    fun startStsServer() {
        server = HttpServer.create(InetSocketAddress("127.0.0.1", 0), 0)
        server.executor = Executors.newCachedThreadPool()
        server.createContext("/") { exchange ->
            exchange.use {
                stsRequests.incrementAndGet()
                if (hang) {
                    releaseHangingRequests.await(30, TimeUnit.SECONDS)
                    return@use
                }
                val body = ASSUME_ROLE_RESPONSE.toByteArray()
                it.responseHeaders.add("Content-Type", "text/xml")
                it.sendResponseHeaders(200, body.size.toLong())
                it.responseBody.write(body)
            }
        }
        server.start()
        System.setProperty(STS_ENDPOINT_PROPERTY, "http://127.0.0.1:${server.address.port}")
    }

    @AfterEach
    fun stopStsServer() {
        System.clearProperty(STS_ENDPOINT_PROPERTY)
        releaseHangingRequests.countDown()
        server.stop(0)
    }

    @Test
    fun clientCanBeCreatedUsingAssumedRoleCredentials() {
        DynamoDBClient(assumeRoleConfig(socketTimeout = Optional.empty())).close()

        assertEquals(1, stsRequests.get())
    }

    @Test
    fun assumeRoleHonoursConfiguredSocketTimeout() {
        hang = true
        val start = System.nanoTime()

        assertThrows(StsFailedException::class.java) {
            DynamoDBClient(assumeRoleConfig(socketTimeout = Optional.of(1L)))
        }

        // Without the configured 1s socket timeout, the SDK default (30s per attempt) would apply.
        val elapsedSeconds = TimeUnit.NANOSECONDS.toSeconds(System.nanoTime() - start)
        assertTrue(elapsedSeconds < 15, "AssumeRole took ${elapsedSeconds}s, socket timeout not applied")
        assertTrue(stsRequests.get() >= 1)
    }

    private class StsFailedException : RuntimeException()

    private fun assumeRoleConfig(socketTimeout: Optional<Long>): DynamoDBDataAccessProviderConfiguration {
        val exceptionFactory = Mockito.mock(ExceptionFactory::class.java)
        Mockito.`when`(exceptionFactory.internalServerException(any(ErrorCode::class.java)))
            .thenReturn(StsFailedException())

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
        Mockito.`when`(config.getSocketTimeout()).thenReturn(socketTimeout)
        Mockito.`when`(config.getExceptionFactory()).thenReturn(exceptionFactory)
        return config
    }

    companion object {
        private const val STS_ENDPOINT_PROPERTY = "aws.endpointUrlSts"

        private const val ASSUME_ROLE_RESPONSE = """<AssumeRoleResponse xmlns="https://sts.amazonaws.com/doc/2011-06-15/">
  <AssumeRoleResult>
    <Credentials>
      <AccessKeyId>ASIAEXAMPLE</AccessKeyId>
      <SecretAccessKey>temporary-secret</SecretAccessKey>
      <SessionToken>session-token</SessionToken>
      <Expiration>2099-01-01T00:00:00Z</Expiration>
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
