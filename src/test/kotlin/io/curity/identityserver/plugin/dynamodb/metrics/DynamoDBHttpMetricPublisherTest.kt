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

package io.curity.identityserver.plugin.dynamodb.metrics

import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertTrue
import org.junit.jupiter.api.Test
import se.curity.identityserver.sdk.reporting.MeasurementId.CounterId
import se.curity.identityserver.sdk.reporting.MeasurementId.GaugeId
import se.curity.identityserver.sdk.reporting.MeasurementId.TimerId
import se.curity.identityserver.sdk.service.reporting.MetricsCollector
import software.amazon.awssdk.core.metrics.CoreMetric
import software.amazon.awssdk.http.HttpMetric
import software.amazon.awssdk.metrics.MetricCollection
import software.amazon.awssdk.metrics.MetricCollector
import java.time.Duration

/**
 * Verifies [DynamoDBHttpMetricPublisher] maps an AWS SDK `ApiCall` metric tree onto the
 * [MetricsCollector] measurements documented for the DynamoDB data source.
 */
class DynamoDBHttpMetricPublisherTest {
    private val metricsCollector = RecordingMetricsCollector()
    private val publisher = DynamoDBHttpMetricPublisher(metricsCollector, DATA_SOURCE_ID)

    @Test
    fun `a single-attempt call publishes every metric exactly once`() {
        publisher.publish(apiCall(duration = Duration.ofMillis(120), retries = 0, attempts = listOf(pool())))

        assertEquals(
            listOf(
                API_CALL,
                API_CALL_RETRIES,
                POOL_MAX_CONNECTIONS,
                POOL_LEASED_CONNECTIONS,
                POOL_AVAILABLE_CONNECTIONS,
                POOL_PENDING_ACQUIRES,
                POOL_CONNECTION_ACQUIRED
            ).sorted(),
            metricsCollector.recordedNames().sorted()
        )
    }

    @Test
    fun `every attempt of a retried call contributes a connection acquisition time`() {
        // The wait for a connection is measured per attempt, and a long wait is itself a cause of retries,
        // so no attempt's measurement may be dropped.
        publisher.publish(
            apiCall(
                retries = 2,
                attempts = listOf(
                    pool(acquireDuration = Duration.ofMillis(10)),
                    pool(acquireDuration = Duration.ofMillis(250)),
                    pool(acquireDuration = Duration.ofMillis(30))
                )
            )
        )

        assertEquals(
            listOf(Duration.ofMillis(10), Duration.ofMillis(250), Duration.ofMillis(30)),
            metricsCollector.durationsOf(POOL_CONNECTION_ACQUIRED)
        )
    }

    @Test
    fun `pool gauges of a retried call are taken from the last attempt only`() {
        publisher.publish(
            apiCall(
                retries = 2,
                attempts = listOf(
                    pool(max = 50, leased = 1, available = 49, pending = 0),
                    pool(max = 50, leased = 2, available = 48, pending = 5),
                    pool(max = 50, leased = 3, available = 47, pending = 9)
                )
            )
        )

        assertEquals(listOf(50.0), metricsCollector.valuesOf(POOL_MAX_CONNECTIONS))
        assertEquals(listOf(3.0), metricsCollector.valuesOf(POOL_LEASED_CONNECTIONS))
        assertEquals(listOf(47.0), metricsCollector.valuesOf(POOL_AVAILABLE_CONNECTIONS))
        assertEquals(listOf(9.0), metricsCollector.valuesOf(POOL_PENDING_ACQUIRES))
    }

    @Test
    fun `the retry counter is published for a call that was not retried`() {
        // Publishing zero keeps the series present from the first call, instead of appearing only
        // once something has failed.
        publisher.publish(apiCall(retries = 0))

        assertEquals(listOf(0.0), metricsCollector.valuesOf(API_CALL_RETRIES))
    }

    @Test
    fun `the retry counter is published with the number of retries the call needed`() {
        publisher.publish(apiCall(retries = 3))

        assertEquals(listOf(3.0), metricsCollector.valuesOf(API_CALL_RETRIES))
    }

    @Test
    fun `every measurement carries the data source id label`() {
        publisher.publish(apiCall(attempts = listOf(pool(), pool())))

        assertTrue(metricsCollector.recorded.isNotEmpty())
        metricsCollector.recorded.forEach { measurement ->
            assertEquals(mapOf("ds_id" to DATA_SOURCE_ID), measurement.labels, measurement.name)
        }
    }

    @Test
    fun `a call with no attempts publishes only the call-level metrics`() {
        // A call can fail before any attempt is made, e.g. while fetching credentials.
        publisher.publish(apiCall(attempts = emptyList()))

        assertEquals(listOf(API_CALL, API_CALL_RETRIES).sorted(), metricsCollector.recordedNames().sorted())
    }

    @Test
    fun `an attempt reporting no HTTP client metrics is skipped`() {
        publisher.publish(
            apiCall(
                retries = 1,
                attempts = listOf(null, pool(leased = 7, acquireDuration = Duration.ofMillis(40)))
            )
        )

        assertEquals(listOf(Duration.ofMillis(40)), metricsCollector.durationsOf(POOL_CONNECTION_ACQUIRED))
        assertEquals(listOf(7.0), metricsCollector.valuesOf(POOL_LEASED_CONNECTIONS))
    }

    /**
     * The pool state and connection acquisition time an attempt's `HttpClient` child reports.
     */
    private data class Pool(
        val max: Int,
        val leased: Int,
        val available: Int,
        val pending: Int,
        val acquireDuration: Duration
    )

    private fun pool(
        max: Int = 50,
        leased: Int = 1,
        available: Int = 49,
        pending: Int = 0,
        acquireDuration: Duration = Duration.ofMillis(5)
    ) = Pool(max, leased, available, pending, acquireDuration)

    /**
     * Builds the `ApiCall` -> `ApiCallAttempt` -> `HttpClient` tree the AWS SDK hands to a
     * [software.amazon.awssdk.metrics.MetricPublisher], using the SDK's own collector so the shape
     * matches what the runtime produces. A `null` entry in [attempts] is an attempt that reported no
     * HTTP client metrics.
     */
    private fun apiCall(
        duration: Duration = Duration.ofMillis(100),
        retries: Int = 0,
        attempts: List<Pool?> = listOf(pool())
    ): MetricCollection {
        val apiCall = MetricCollector.create("ApiCall")
        apiCall.reportMetric(CoreMetric.API_CALL_DURATION, duration)
        apiCall.reportMetric(CoreMetric.RETRY_COUNT, retries)

        attempts.forEach { pool ->
            val attempt = apiCall.createChild("ApiCallAttempt")
            if (pool != null) {
                attempt.createChild("HttpClient").apply {
                    reportMetric(HttpMetric.MAX_CONCURRENCY, pool.max)
                    reportMetric(HttpMetric.LEASED_CONCURRENCY, pool.leased)
                    reportMetric(HttpMetric.AVAILABLE_CONCURRENCY, pool.available)
                    reportMetric(HttpMetric.PENDING_CONCURRENCY_ACQUIRES, pool.pending)
                    reportMetric(HttpMetric.CONCURRENCY_ACQUIRE_DURATION, pool.acquireDuration)
                }
            }
        }

        return apiCall.collect()
    }

    private class RecordingMetricsCollector : MetricsCollector {
        val recorded = mutableListOf<Measurement>()

        override fun recordCounter(counterId: CounterId, labels: Map<String, String>, count: Double) {
            recorded += Measurement(counterId.name, labels, count)
        }

        override fun recordGauge(gaugeId: GaugeId, labels: Map<String, String>, value: Double) {
            recorded += Measurement(gaugeId.name, labels, value)
        }

        override fun recordTimer(timerId: TimerId, labels: Map<String, String>, duration: Duration) {
            recorded += Measurement(timerId.name, labels, duration)
        }

        fun recordedNames() = recorded.map { it.name }

        fun valuesOf(name: String) = recorded.filter { it.name == name }.map { it.value as Double }

        fun durationsOf(name: String) = recorded.filter { it.name == name }.map { it.value as Duration }
    }

    private data class Measurement(val name: String, val labels: Map<String, String>, val value: Any)

    private companion object {
        const val DATA_SOURCE_ID = "dynamo-data-source"

        const val PREFIX = "idsvr_datasource_dynamodb_http_"
        const val API_CALL = PREFIX + "api_call"
        const val API_CALL_RETRIES = PREFIX + "api_call_retries_total"
        const val POOL_MAX_CONNECTIONS = PREFIX + "pool_max_connections"
        const val POOL_LEASED_CONNECTIONS = PREFIX + "pool_leased_connections"
        const val POOL_AVAILABLE_CONNECTIONS = PREFIX + "pool_available_connections"
        const val POOL_PENDING_ACQUIRES = PREFIX + "pool_pending_acquires"
        const val POOL_CONNECTION_ACQUIRED = PREFIX + "pool_connection_acquired"
    }
}
