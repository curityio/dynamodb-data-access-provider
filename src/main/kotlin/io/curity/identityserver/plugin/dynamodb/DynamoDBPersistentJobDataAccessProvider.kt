/*
 * Copyright (C) 2026 Curity AB. All rights reserved.
 *
 * The contents of this file are the property of Curity AB.
 * You may not copy or use this file, in either source code
 * or executable form, except in compliance with terms
 * set by Curity AB.
 *
 * For further information, please contact Curity AB.
 */

package io.curity.identityserver.plugin.dynamodb

import io.curity.identityserver.plugin.dynamodb.configuration.DynamoDBDataAccessProviderConfiguration
import io.curity.identityserver.plugin.dynamodb.query.QueryHelper
import org.slf4j.LoggerFactory
import se.curity.identityserver.sdk.datasource.PersistentJobDataAccessProvider
import se.curity.identityserver.sdk.datasource.db.TableCapabilities
import se.curity.identityserver.sdk.datasource.errors.DataSourceCapabilityException
import se.curity.identityserver.sdk.datasource.pagination.PaginatedDataAccessResult
import se.curity.identityserver.sdk.datasource.pagination.PaginationRequest
import se.curity.identityserver.sdk.job.PersistentJob
import se.curity.identityserver.sdk.job.PersistentJobAttributes
import software.amazon.awssdk.services.dynamodb.model.AttributeValue
import software.amazon.awssdk.services.dynamodb.model.ConditionalCheckFailedException
import software.amazon.awssdk.services.dynamodb.model.DeleteItemRequest
import software.amazon.awssdk.services.dynamodb.model.GetItemRequest
import software.amazon.awssdk.services.dynamodb.model.PutItemRequest
import software.amazon.awssdk.services.dynamodb.model.QueryRequest
import software.amazon.awssdk.services.dynamodb.model.ResourceNotFoundException
import software.amazon.awssdk.services.dynamodb.model.ScanRequest
import software.amazon.awssdk.services.dynamodb.model.UpdateItemRequest
import java.time.Instant

class DynamoDBPersistentJobDataAccessProvider(
    private val _configuration: DynamoDBDataAccessProviderConfiguration,
    private val _dynamoDBClient: DynamoDBClient,
) : PersistentJobDataAccessProvider {

    private val _json = _configuration.getJsonHandler()

    object JobsTable : Table("curity-jobs") {
        val id = StringAttribute("id")
        val task = StringAttribute("task")
        val profileId = StringAttribute("profileId")
        val pluginId = StringAttribute("pluginId")
        val pluginType = StringAttribute("pluginType")
        val attributes = StringAttribute("attributes")
        val status = EnumAttribute.of<PersistentJob.Status>("status")
        val notBefore = NumberLongAttribute("notBefore")
        val created = NumberLongAttribute("created")
        val started = NumberLongAttribute("started")
        val completed = NumberLongAttribute("completed")
        val message = StringAttribute("message")
        val lastHeartbeat = NumberLongAttribute("lastHeartbeat")

        fun key(id: String) = primaryKeyOf(this.id.toNameValuePair(id))

        val statusCreatedIndex = PartitionAndSortIndex(
            "status-created-index",
            status,
            created
        )
    }

    override fun create(job: PersistentJob): PersistentJob {
        val item = toItem(job)
        val request = PutItemRequest.builder()
            .tableName(JobsTable.name(_configuration))
            .item(item)
            .conditionExpression("attribute_not_exists(${JobsTable.id})")
            .build()

        _dynamoDBClient.putItem(request)
        return job
    }

    override fun getById(id: String): PersistentJob? {
        val request = GetItemRequest.builder()
            .tableName(JobsTable.name(_configuration))
            .key(JobsTable.key(id))
            .consistentRead(true)
            .build()

        val response = _dynamoDBClient.getItem(request)
        if (!response.hasItem() || response.item().isEmpty()) {
            return null
        }
        return fromItem(response.item())
    }

    fun get(
        status: PersistentJob.Status?,
        pagination: PaginationRequest?
    ): PaginatedDataAccessResult<PersistentJob> {
        val pageSize = pagination?.count?.coerceAtMost(MAXIMUM_PAGE_SIZE) ?: DEFAULT_PAGE_SIZE

        val exclusiveStartKey = pagination?.cursor?.let { QueryHelper.getExclusiveStartKey(_json, it) }

        val result = if (status != null) {
            queryByStatus(status, pageSize, exclusiveStartKey)
        } else {
            scanAllJobs(pageSize, exclusiveStartKey)
        }

        val jobs = result.items.map(::fromItem)
        val nextCursor = QueryHelper.getEncodedCursor(_json, result.lastEvaluationKey)

        return PaginatedDataAccessResult(jobs, nextCursor)
    }

    private fun queryByStatus(
        status: PersistentJob.Status,
        pageSize: Int,
        exclusiveStartKey: Map<String, AttributeValue>?
    ): PartialListResult {
        val exprNames = mutableMapOf(JobsTable.status.toNamePair())
        val exprValues = mutableMapOf(JobsTable.status.toExpressionNameValuePair(status))

        val builder = QueryRequest.builder()
            .tableName(JobsTable.name(_configuration))
            .indexName(JobsTable.statusCreatedIndex.name)
            .keyConditionExpression("${JobsTable.status.hashName} = ${JobsTable.status.colonName}")


        builder.expressionAttributeNames(exprNames)
        builder.expressionAttributeValues(exprValues)

        return queryWithPagination(builder, pageSize, exclusiveStartKey, _dynamoDBClient) { item ->
            mapOf(
                JobsTable.id.toNameValuePair(JobsTable.id.from(item)),
                JobsTable.status.toNameValuePair(JobsTable.status.from(item)),
                JobsTable.created.toNameValuePair(JobsTable.created.from(item))
            )
        }
    }

    private fun scanAllJobs(
        pageSize: Int,
        exclusiveStartKey: Map<String, AttributeValue>?
    ): PartialListResult {
        val builder = ScanRequest.builder()
            .tableName(JobsTable.name(_configuration))
            .limit(pageSize)


        if (exclusiveStartKey != null) {
            builder.exclusiveStartKey(exclusiveStartKey)
        }

        val response = _dynamoDBClient.scan(builder.build())
        return PartialListResult(
            response.items(),
            if (response.hasLastEvaluatedKey() && response.lastEvaluatedKey().isNotEmpty())
                response.lastEvaluatedKey() else null
        )
    }

    override fun getAndStart(notBefore: Instant, maxJobs: Int): List<PersistentJob> {
        val limit = maxJobs.coerceAtMost(MAXIMUM_PAGE_SIZE)
        val now = Instant.now().epochSecond

        // Query GSI for CREATED jobs
        val queryBuilder = QueryRequest.builder()
            .tableName(JobsTable.name(_configuration))
            .indexName(JobsTable.statusCreatedIndex.name)
            .keyConditionExpression("${JobsTable.status.hashName} = ${JobsTable.status.colonName}")
            .filterExpression(notBeforeFilterExpression())
            .expressionAttributeNames(mapOf(
                JobsTable.status.toNamePair(),
                JobsTable.notBefore.toNamePair()
            ))
            .expressionAttributeValues(
                mapOf(
                    JobsTable.status.toExpressionNameValuePair(PersistentJob.Status.CREATED),
                    JobsTable.notBefore.toExpressionNameValuePair(notBefore.epochSecond)
                )
            )
            .limit(limit)

        val candidates = try {
            querySequence(queryBuilder.build(), _dynamoDBClient).take(limit).toList()
        } catch (e: Exception) {
            if (isMissingTableException(e)) {
                // Throw a DataSourceCapabilityException with whatever missing table capability, to notify
                // the caller this data source does not support Persistent Jobs.
                // This code is temporary and should be removed when Persistent Jobs is not opt-in anymore.
                throw DataSourceCapabilityException(
                    TableCapabilities.TableCapability.SORTING,
                    "Datasource does not support Persistent Jobs because \"jobs\" table is missing"
                )
            }
            throw e
        }

        val jobs = mutableListOf<PersistentJob>()
        for (candidate in candidates) {
            val jobId = JobsTable.id.from(candidate)
            try {
                val request = UpdateItemRequest.builder()
                    .tableName(JobsTable.name(_configuration))
                    .key(JobsTable.key(jobId))

                UpdateExpressionsBuilder().apply {
                    onlyIf(JobsTable.status, PersistentJob.Status.CREATED)
                    update(JobsTable.status, PersistentJob.Status.RUNNING)
                    update(JobsTable.started, now)
                    update(JobsTable.lastHeartbeat, now)
                }.applyTo(request)

                _dynamoDBClient.updateItem(request.build())

                // Fetch the updated item
                val updated = getById(jobId)
                if (updated != null) {
                    jobs.add(updated)
                }
            } catch (_: ConditionalCheckFailedException) {
                // Another node claimed this job, skip
                _logger.debug("Job {} was already claimed by another node", jobId)
            }
        }
        return jobs
    }

    override fun complete(id: String): Boolean {
        return try {
            val request = UpdateItemRequest.builder()
                .tableName(JobsTable.name(_configuration))
                .key(JobsTable.key(id))

            UpdateExpressionsBuilder().apply {
                onlyIfExists(JobsTable.id)
                update(JobsTable.status, PersistentJob.Status.COMPLETED)
                update(JobsTable.completed, Instant.now().epochSecond)
            }.applyTo(request)

            _dynamoDBClient.updateItem(request.build())
            true
        } catch (_: ConditionalCheckFailedException) {
            false
        }
    }

    override fun reset(id: String, attributes: PersistentJobAttributes, notBefore: Instant?): Boolean {
        return try {
            val request = UpdateItemRequest.builder()
                .tableName(JobsTable.name(_configuration))
                .key(JobsTable.key(id))

            UpdateExpressionsBuilder().apply {
                onlyIfExists(JobsTable.id)
                update(JobsTable.status, PersistentJob.Status.CREATED)
                update(JobsTable.attributes, _json.toJson(attributes.asMap()))
                if (notBefore != null) {
                    update(JobsTable.notBefore, notBefore.epochSecond)
                } else {
                    // a null notBefore clears any previous deferral, making the job immediately eligible
                    remove(JobsTable.notBefore)
                }
                remove(JobsTable.started)
                remove(JobsTable.completed)
                remove(JobsTable.lastHeartbeat)
            }.applyTo(request)

            _dynamoDBClient.updateItem(request.build())
            true
        } catch (_: ConditionalCheckFailedException) {
            false
        }
    }

    override fun fail(id: String, message: String): PersistentJob {
        val request = UpdateItemRequest.builder()
            .tableName(JobsTable.name(_configuration))
            .key(JobsTable.key(id))

        UpdateExpressionsBuilder().apply {
            onlyIfExists(JobsTable.id)
            update(JobsTable.status, PersistentJob.Status.FAILED)
            update(JobsTable.completed, Instant.now().epochSecond)
            update(JobsTable.message, message)
        }.applyTo(request)

        try {
            _dynamoDBClient.updateItem(request.build())
        } catch (_: ConditionalCheckFailedException) {
            throw IllegalArgumentException("Job not found: $id")
        }
        return getById(id)!!
    }

    override fun heartbeat(id: String, now: Instant) {
        val request = UpdateItemRequest.builder()
            .tableName(JobsTable.name(_configuration))
            .key(JobsTable.key(id))

        UpdateExpressionsBuilder().apply {
            onlyIfExists(JobsTable.id)
            update(JobsTable.lastHeartbeat, now.epochSecond)
        }.applyTo(request)

        _dynamoDBClient.updateItem(request.build())
    }

    override fun resetStale(heartbeatBefore: Instant, maxJobs: Int): List<PersistentJob> {
        val limit = maxJobs.coerceAtMost(MAXIMUM_PAGE_SIZE)

        // Query RUNNING jobs via the GSI. A stale job was necessarily created before the cutoff
        // (created <= started <= lastHeartbeat), so also bound the sort key — the query then never
        // reads recent RUNNING jobs only to discard them in the filter.
        val queryBuilder = QueryRequest.builder()
            .tableName(JobsTable.name(_configuration))
            .indexName(JobsTable.statusCreatedIndex.name)
            .keyConditionExpression(
                "${JobsTable.status.hashName} = ${JobsTable.status.colonName}" +
                        " AND ${JobsTable.created.hashName} < ${heartbeatCutoff.colonName}"
            )
            .filterExpression(staleHeartbeatExpression())
            .expressionAttributeNames(
                mapOf(
                    JobsTable.status.toNamePair(),
                    JobsTable.created.toNamePair(),
                    JobsTable.lastHeartbeat.toNamePair(),
                    JobsTable.started.toNamePair()
                )
            )
            .expressionAttributeValues(
                mapOf(
                    JobsTable.status.toExpressionNameValuePair(PersistentJob.Status.RUNNING),
                    heartbeatCutoff.toExpressionNameValuePair(heartbeatBefore.epochSecond)
                )
            )
            .limit(limit)

        val candidates = try {
            querySequence(queryBuilder.build(), _dynamoDBClient).take(limit).toList()
        } catch (e: Exception) {
            if (isMissingTableException(e)) {
                return emptyList()
            }
            throw e
        }

        val resetJobs = mutableListOf<PersistentJob>()
        for (candidate in candidates) {
            val jobId = JobsTable.id.from(candidate)
            try {
                val request = UpdateItemRequest.builder()
                    .tableName(JobsTable.name(_configuration))
                    .key(JobsTable.key(jobId))

                UpdateExpressionsBuilder().apply {
                    onlyIf(JobsTable.status, PersistentJob.Status.RUNNING)
                    // The GSI query is eventually consistent, so re-check staleness against the base-table item,
                    // in case the job heartbeated or was re-claimed since the query.
                    condition(
                        "(${staleHeartbeatExpression()})",
                        heartbeatCutoff.toExpressionNameValuePair(heartbeatBefore.epochSecond)
                    )
                    update(JobsTable.status, PersistentJob.Status.CREATED)
                    remove(JobsTable.started)
                    remove(JobsTable.lastHeartbeat)
                }.applyTo(request)

                _dynamoDBClient.updateItem(request.build())

                val updated = getById(jobId)
                if (updated != null) {
                    resetJobs.add(updated)
                }
            } catch (_: ConditionalCheckFailedException) {
                _logger.debug("Job {} was already updated by another node during stale reset", jobId)
            }
        }
        return resetJobs
    }

    override fun deleteCompleted(
        status: PersistentJob.Status, completedBefore: Instant, maxJobs: Int
    ): Int {
        val limit = maxJobs.coerceAtMost(MAXIMUM_PAGE_SIZE)

        // A job completed before the cutoff was necessarily created before it (created <= completed),
        // so also bound the sort key — the query never reads recent jobs only to discard them in the filter.
        val queryBuilder = QueryRequest.builder()
            .tableName(JobsTable.name(_configuration))
            .indexName(JobsTable.statusCreatedIndex.name)
            .keyConditionExpression(
                "${JobsTable.status.hashName} = ${JobsTable.status.colonName}" +
                        " AND ${JobsTable.created.hashName} < ${completedCutoff.colonName}"
            )
            .filterExpression(
                "attribute_exists(${JobsTable.completed.hashName})" +
                        " AND ${JobsTable.completed.hashName} < ${completedCutoff.colonName}"
            )
            .expressionAttributeNames(
                mapOf(
                    JobsTable.status.toNamePair(),
                    JobsTable.created.toNamePair(),
                    JobsTable.completed.toNamePair()
                )
            )
            .expressionAttributeValues(
                mapOf(
                    JobsTable.status.toExpressionNameValuePair(status),
                    completedCutoff.toExpressionNameValuePair(completedBefore.epochSecond)
                )
            )
            .limit(limit)

        val candidates = try {
            querySequence(queryBuilder.build(), _dynamoDBClient).take(limit).toList()
        } catch (e: Exception) {
            if (isMissingTableException(e)) {
                return 0
            }
            throw e
        }

        var deleted = 0
        for (candidate in candidates) {
            val jobId = JobsTable.id.from(candidate)
            try {
                val request = DeleteItemRequest.builder()
                    .tableName(JobsTable.name(_configuration))
                    .key(JobsTable.key(jobId))
                    .conditionExpression("${JobsTable.status.hashName} = ${JobsTable.status.colonName}")
                    .expressionAttributeNames(mapOf(JobsTable.status.toNamePair()))
                    .expressionAttributeValues(
                        mapOf(JobsTable.status.toExpressionNameValuePair(status))
                    )
                    .build()

                _dynamoDBClient.deleteItem(request)
                deleted++
            } catch (_: ConditionalCheckFailedException) {
                _logger.debug("Job {} status changed before cleanup delete", jobId)
            }
        }
        return deleted
    }

    // -- Item mapping --

    private fun toItem(job: PersistentJob): Map<String, AttributeValue> {
        val item = mutableMapOf<String, AttributeValue>()
        JobsTable.id.addTo(item, job.id)
        JobsTable.task.addTo(item, job.taskClassName)
        JobsTable.attributes.addTo(item, _json.toJson(job.attributes.asMap()))
        JobsTable.status.addTo(item, job.status)

        JobsTable.profileId.addToNullable(item, job.profileId)
        JobsTable.pluginId.addToNullable(item, job.pluginId)
        JobsTable.pluginType.addToNullable(item, job.pluginImplementationType)
        JobsTable.notBefore.addToNullable(item, job.notBefore?.epochSecond)
        JobsTable.created.addToNullable(item, job.created?.epochSecond)
        JobsTable.started.addToNullable(item, job.started?.epochSecond)
        JobsTable.completed.addToNullable(item, job.completed?.epochSecond)
        JobsTable.message.addToNullable(item, job.message)

        return item
    }

    private fun fromItem(item: DynamoDBItem): PersistentJob {
        val attributesJson = JobsTable.attributes.from(item)
        @Suppress("UNCHECKED_CAST")
        val attributesMap = _json.fromJson(attributesJson) as Map<String, Any>

        return PersistentJob.of(
            JobsTable.id.from(item),
            JobsTable.task.from(item),
            PersistentJobAttributes.fromMap(attributesMap),
            JobsTable.status.from(item),
            JobsTable.profileId.optionalFrom(item),
            JobsTable.pluginId.optionalFrom(item),
            JobsTable.pluginType.optionalFrom(item),
            JobsTable.notBefore.optionalFrom(item)?.let { Instant.ofEpochSecond(it) },
            Instant.ofEpochSecond(JobsTable.created.from(item)),
            JobsTable.started.optionalFrom(item)?.let { Instant.ofEpochSecond(it) },
            JobsTable.completed.optionalFrom(item)?.let { Instant.ofEpochSecond(it) },
            JobsTable.message.optionalFrom(item)
        )
    }


    companion object {
        private val _logger = LoggerFactory.getLogger(DynamoDBPersistentJobDataAccessProvider::class.java)

        // Not table attributes; only used as expression value placeholders for the respective cutoffs.
        private val heartbeatCutoff = NumberLongAttribute("heartbeatCutoff")
        private val completedCutoff = NumberLongAttribute("completedCutoff")

        private fun notBeforeFilterExpression(): String {
            return "attribute_not_exists(${JobsTable.notBefore.hashName}) OR ${JobsTable.notBefore.hashName} <= :notBefore"
        }

        private fun staleHeartbeatExpression(): String {
            return "(attribute_exists(${JobsTable.lastHeartbeat.hashName}) AND ${JobsTable.lastHeartbeat.hashName} < ${heartbeatCutoff.colonName})" +
                    " OR (attribute_not_exists(${JobsTable.lastHeartbeat.hashName}) AND ${JobsTable.started.hashName} < ${heartbeatCutoff.colonName})"
        }

        /**
         * Checks whether the given exception was caused by a missing DynamoDB table.
         * The underlying [ResourceNotFoundException] is wrapped (e.g. in an
         * ExternalServiceFailedCommunicationAlarmException by [DynamoDBClient]), so the whole
         * cause chain has to be walked.
         */
        private fun isMissingTableException(exception: Throwable): Boolean {
            var cause: Throwable? = exception
            while (cause != null) {
                if (cause is ResourceNotFoundException) {
                    return true
                }

                cause = cause.cause
            }

            return false
        }
    }
}
