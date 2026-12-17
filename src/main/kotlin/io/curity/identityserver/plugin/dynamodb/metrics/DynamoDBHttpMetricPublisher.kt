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

import se.curity.identityserver.sdk.reporting.MeasurementId.CounterId
import se.curity.identityserver.sdk.reporting.MeasurementId.GaugeId
import se.curity.identityserver.sdk.reporting.MeasurementId.TimerId
import se.curity.identityserver.sdk.service.reporting.MetricsCollector
import software.amazon.awssdk.core.metrics.CoreMetric
import software.amazon.awssdk.http.HttpMetric
import software.amazon.awssdk.metrics.MetricCollection
import software.amazon.awssdk.metrics.MetricPublisher
import kotlin.streams.asSequence

/**
 * Bridges AWS SDK v2 metrics into Curity's [MetricsCollector].
 *
 * The AWS SDK emits a [MetricCollection] tree per API call:
 * ```
 * ApiCall
 *   ApiCallAttempt (one per attempt, including retries)
 *     HttpClient (one per HTTP request)
 * ```
 *
 * This publisher records:
 * - **Pool state** (gauges): max, leased, available, and pending connections — the key signal for connection pool exhaustion.
 * - **Connection acquisition time** (timer): how long a request waited to get a connection from the pool.
 * - **API call duration** (timer): total wall-clock time for the call including all retries.
 * - **Retry count** (counter): incremented when the SDK retried a request, indicating transient errors.
 */
class DynamoDBHttpMetricPublisher(
    private val metricsCollector: MetricsCollector,
    private val datasourceId: String
) : MetricPublisher {

    private val _labels = mapOf(DATA_SOURCE_ID_LABEL to datasourceId)

    override fun publish(collection: MetricCollection) {
        collection.metricValues(CoreMetric.API_CALL_DURATION).firstOrNull()
            ?.let { metricsCollector.recordTimer(API_CALL, _labels, it) }

        collection.metricValues(CoreMetric.RETRY_COUNT).firstOrNull()
            ?.let { metricsCollector.recordCounter(API_CALL_RETRIES, _labels, it.toDouble()) }

        val attempts = collection.childrenWithName("ApiCallAttempt")
            .asSequence()
            .mapNotNull {
                it.childrenWithName("HttpClient").toList().lastOrNull()
            }
            .toList()

        // Pool state gauges are recorded from the last attempt only, since gauges represent current state and earlier
        // attempts' values would just be overwritten.
        val lastAttempt = attempts.lastOrNull() ?: return

        lastAttempt.metricValues(HttpMetric.MAX_CONCURRENCY).firstOrNull()
            ?.let { metricsCollector.recordGauge(POOL_MAX_CONNECTIONS, _labels, it) }
        lastAttempt.metricValues(HttpMetric.LEASED_CONCURRENCY).firstOrNull()
            ?.let { metricsCollector.recordGauge(POOL_LEASED_CONNECTIONS, _labels, it) }
        lastAttempt.metricValues(HttpMetric.AVAILABLE_CONCURRENCY).firstOrNull()
            ?.let { metricsCollector.recordGauge(POOL_AVAILABLE_CONNECTIONS, _labels, it) }
        lastAttempt.metricValues(HttpMetric.PENDING_CONCURRENCY_ACQUIRES).firstOrNull()
            ?.let { metricsCollector.recordGauge(POOL_PENDING_ACQUIRES, _labels, it) }

        // Timer is recorded for each attempt, because long waits can lead to retries
        attempts.forEach { attempt ->
            attempt.metricValues(HttpMetric.CONCURRENCY_ACQUIRE_DURATION).firstOrNull()
                ?.let { metricsCollector.recordTimer(POOL_CONNECTION_ACQUIRED, _labels, it) }
        }
    }

    override fun close() {
        // Nothing to clean up — metricsCollector lifecycle is managed by the server.
    }

    companion object {
        private const val PREFIX = "idsvr_datasource_dynamodb_http_"
        private const val DATA_SOURCE_ID_LABEL = "ds_id"

        private val API_CALL = TimerId(
            PREFIX + "api_call",
            "Total duration of a DynamoDB API call, including all retries",
            DATA_SOURCE_ID_LABEL
        )
        private val API_CALL_RETRIES = CounterId(
            PREFIX + "api_call_retries_total",
            "Number of retry attempts made for DynamoDB API calls",
            DATA_SOURCE_ID_LABEL
        )
        private val POOL_MAX_CONNECTIONS = GaugeId(
            PREFIX + "pool_max_connections",
            "Maximum number of connections allowed in the HTTP connection pool",
            DATA_SOURCE_ID_LABEL
        )
        private val POOL_LEASED_CONNECTIONS = GaugeId(
            PREFIX + "pool_leased_connections",
            "Number of connections currently in use from the HTTP connection pool",
            DATA_SOURCE_ID_LABEL
        )
        private val POOL_AVAILABLE_CONNECTIONS = GaugeId(
            PREFIX + "pool_available_connections",
            "Number of idle connections available in the HTTP connection pool",
            DATA_SOURCE_ID_LABEL
        )
        private val POOL_PENDING_ACQUIRES = GaugeId(
            PREFIX + "pool_pending_acquires",
            "Number of requests currently waiting to acquire a connection from the HTTP connection pool",
            DATA_SOURCE_ID_LABEL
        )
        private val POOL_CONNECTION_ACQUIRED = TimerId(
            PREFIX + "pool_connection_acquired",
            "Time spent waiting to acquire a connection from the HTTP connection pool",
            DATA_SOURCE_ID_LABEL
        )
    }
}
