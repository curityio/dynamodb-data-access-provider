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
import org.slf4j.LoggerFactory
import se.curity.identityserver.sdk.datasource.PersistentJobDataAccessProvider
import se.curity.identityserver.sdk.datasource.pagination.PaginatedDataAccessResult
import se.curity.identityserver.sdk.datasource.pagination.PaginationRequest
import se.curity.identityserver.sdk.job.PersistentJob
import se.curity.identityserver.sdk.job.PersistentJobAttributes
import se.curity.identityserver.sdk.service.ServerInformation
import software.amazon.awssdk.services.dynamodb.model.AttributeValue
import software.amazon.awssdk.services.dynamodb.model.ConditionalCheckFailedException
import software.amazon.awssdk.services.dynamodb.model.GetItemRequest
import software.amazon.awssdk.services.dynamodb.model.PutItemRequest
import software.amazon.awssdk.services.dynamodb.model.QueryRequest
import software.amazon.awssdk.services.dynamodb.model.UpdateItemRequest
import java.time.Instant
import java.util.Base64
import java.util.UUID

class DynamoDBPersistentJobDataAccessProvider(
    private val _configuration: DynamoDBDataAccessProviderConfiguration,
    private val _dynamoDBClient: DynamoDBClient,
    serverInformation: ServerInformation
) : PersistentJobDataAccessProvider {

    private val _json = _configuration.getJsonHandler()
    private val _nodeId = serverInformation.id

    object JobsTable : Table("curity-jobs") {
        val id = StringAttribute("id")
        val task = StringAttribute("task")
        val profileId = StringAttribute("profileId")
        val pluginId = StringAttribute("pluginId")
        val pluginType = StringAttribute("pluginType")
        val attributes = StringAttribute("attributes")
        val status = StringAttribute("status")
        val notBefore = NumberLongAttribute("notBefore")
        val created = NumberLongAttribute("created")
        val started = NumberLongAttribute("started")
        val completed = NumberLongAttribute("completed")
        val message = StringAttribute("message")
        val node = StringAttribute("node")
        val type = StringAttribute("_type")

        fun key(id: String) = mapOf(this.id.toNameValuePair(id))

        val statusCreatedIndex = PartitionAndSortIndex(
            "status-created-index",
            status,
            created
        )

        val typeCreatedIndex = PartitionAndSortIndex(
            "type-created-index",
            type,
            created
        )

        /** All expression attribute name mappings for reserved keywords */
        val allNameMappings: Map<String, String> = listOf(
            id, task, profileId, pluginId, pluginType, attributes,
            status, notBefore, created, started, completed, message, node, type
        ).associate { it.toNamePair() }
    }

    override fun create(job: PersistentJob): PersistentJob {
        validatePluginType(job.pluginImplementationType)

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

    override fun get(
        status: PersistentJob.Status?,
        notBefore: Instant?,
        pagination: PaginationRequest?
    ): PaginatedDataAccessResult<PersistentJob> {
        val pageSize = pagination?.count?.coerceAtMost(MAXIMUM_PAGE_SIZE) ?: DEFAULT_PAGE_SIZE

        val exclusiveStartKey = pagination?.cursor?.let { decodeCursor(it) }

        val result = if (status != null) {
            queryByStatus(status, notBefore, pageSize, exclusiveStartKey)
        } else {
            queryAllJobs(notBefore, pageSize, exclusiveStartKey)
        }

        val jobs = result.items.map(::fromItem)
        val nextCursor = result.lastEvaluationKey?.let { encodeCursor(it) }

        return PaginatedDataAccessResult(jobs, nextCursor)
    }

    private fun queryByStatus(
        status: PersistentJob.Status,
        notBefore: Instant?,
        pageSize: Int,
        exclusiveStartKey: Map<String, AttributeValue>?
    ): PartialListResult {
        val exprNames = mutableMapOf(JobsTable.status.toNamePair())
        val exprValues = mutableMapOf(JobsTable.status.toExpressionNameValuePair(status.name))

        val builder = QueryRequest.builder()
            .tableName(JobsTable.name(_configuration))
            .indexName(JobsTable.statusCreatedIndex.name)
            .keyConditionExpression("${JobsTable.status.hashName} = ${JobsTable.status.colonName}")

        if (notBefore != null) {
            builder.filterExpression(notBeforeFilterExpression())
            exprNames += JobsTable.notBefore.toNamePair()
            exprValues[":notBefore"] = NumberLongAttribute("notBefore").toAttrValue(notBefore.epochSecond)
        }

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

    private fun queryAllJobs(
        notBefore: Instant?,
        pageSize: Int,
        exclusiveStartKey: Map<String, AttributeValue>?
    ): PartialListResult {
        val exprNames = mutableMapOf(JobsTable.type.toNamePair())
        val exprValues = mutableMapOf(JobsTable.type.toExpressionNameValuePair(TYPE_VALUE))

        val builder = QueryRequest.builder()
            .tableName(JobsTable.name(_configuration))
            .indexName(JobsTable.typeCreatedIndex.name)
            .keyConditionExpression("${JobsTable.type.hashName} = ${JobsTable.type.colonName}")

        if (notBefore != null) {
            builder.filterExpression(notBeforeFilterExpression())
            exprNames += JobsTable.notBefore.toNamePair()
            exprValues[":notBefore"] = NumberLongAttribute("notBefore").toAttrValue(notBefore.epochSecond)
        }

        builder.expressionAttributeNames(exprNames)
        builder.expressionAttributeValues(exprValues)

        return queryWithPagination(builder, pageSize, exclusiveStartKey, _dynamoDBClient) { item ->
            mapOf(
                JobsTable.id.toNameValuePair(JobsTable.id.from(item)),
                JobsTable.type.toNameValuePair(TYPE_VALUE),
                JobsTable.created.toNameValuePair(JobsTable.created.from(item))
            )
        }
    }

    override fun getAndStart(notBefore: Instant, maxJobs: Int): List<PersistentJob> {
        val limit = maxJobs.coerceAtMost(MAXIMUM_PAGE_SIZE)
        val claimToken = "$_nodeId:${UUID.randomUUID()}"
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
                    JobsTable.status.toExpressionNameValuePair(PersistentJob.Status.CREATED.name),
                    ":notBefore" to NumberLongAttribute("notBefore").toAttrValue(notBefore.epochSecond)
                )
            )
            .limit(limit)

        val candidates = querySequence(queryBuilder.build(), _dynamoDBClient).take(limit).toList()

        val jobs = mutableListOf<PersistentJob>()
        for (candidate in candidates) {
            val jobId = JobsTable.id.from(candidate)
            try {
                val request = UpdateItemRequest.builder()
                    .tableName(JobsTable.name(_configuration))
                    .key(JobsTable.key(jobId))
                    .conditionExpression("${JobsTable.status.hashName} = ${JobsTable.status.colonName}")
                    .updateExpression(
                        "SET ${JobsTable.status.hashName} = :newStatus, " +
                                "${JobsTable.started.hashName} = :started, " +
                                "${JobsTable.node.hashName} = :node"
                    )
                    .expressionAttributeNames(mapOf(
                        JobsTable.status.toNamePair(),
                        JobsTable.started.toNamePair(),
                        JobsTable.node.toNamePair()
                    ))
                    .expressionAttributeValues(
                        mapOf(
                            JobsTable.status.toExpressionNameValuePair(PersistentJob.Status.CREATED.name),
                            ":newStatus" to StringAttribute("newStatus").toAttrValue(PersistentJob.Status.RUNNING.name),
                            ":started" to NumberLongAttribute("started").toAttrValue(now),
                            ":node" to StringAttribute("node").toAttrValue(claimToken)
                        )
                    )
                    .build()

                _dynamoDBClient.updateItem(request)

                // Fetch the updated item
                val updated = getById(jobId)
                if (updated != null) {
                    jobs.add(updated)
                }
            } catch (_: ConditionalCheckFailedException) {
                // Another node claimed this job, skip
                _logger.debug("Job {} was already claimed by another node", jobId)
            }
            if (jobs.size >= limit) break
        }
        return jobs
    }

    override fun complete(id: String): Boolean {
        return try {
            val request = UpdateItemRequest.builder()
                .tableName(JobsTable.name(_configuration))
                .key(JobsTable.key(id))
                .conditionExpression("attribute_exists(${JobsTable.id.hashName})")
                .updateExpression(
                    "SET ${JobsTable.status.hashName} = ${JobsTable.status.colonName}, " +
                            "${JobsTable.completed.hashName} = ${JobsTable.completed.colonName}"
                )
                .expressionAttributeNames(mapOf(
                    JobsTable.id.toNamePair(),
                    JobsTable.status.toNamePair(),
                    JobsTable.completed.toNamePair()
                ))
                .expressionAttributeValues(
                    mapOf(
                        JobsTable.status.toExpressionNameValuePair(PersistentJob.Status.COMPLETED.name),
                        JobsTable.completed.toExpressionNameValuePair(Instant.now().epochSecond)
                    )
                )
                .build()

            _dynamoDBClient.updateItem(request)
            true
        } catch (_: ConditionalCheckFailedException) {
            false
        }
    }

    override fun reset(id: String, attributes: PersistentJobAttributes): Boolean {
        return try {
            val request = UpdateItemRequest.builder()
                .tableName(JobsTable.name(_configuration))
                .key(JobsTable.key(id))
                .conditionExpression("attribute_exists(${JobsTable.id.hashName})")
                .updateExpression(
                    "SET ${JobsTable.status.hashName} = ${JobsTable.status.colonName}, " +
                            "${JobsTable.attributes.hashName} = ${JobsTable.attributes.colonName} " +
                            "REMOVE ${JobsTable.started.hashName}, ${JobsTable.completed.hashName}"
                )
                .expressionAttributeNames(mapOf(
                    JobsTable.id.toNamePair(),
                    JobsTable.status.toNamePair(),
                    JobsTable.attributes.toNamePair(),
                    JobsTable.started.toNamePair(),
                    JobsTable.completed.toNamePair()
                ))
                .expressionAttributeValues(
                    mapOf(
                        JobsTable.status.toExpressionNameValuePair(PersistentJob.Status.CREATED.name),
                        JobsTable.attributes.toExpressionNameValuePair(_json.toJson(attributes.asMap()))
                    )
                )
                .build()

            _dynamoDBClient.updateItem(request)
            true
        } catch (_: ConditionalCheckFailedException) {
            false
        }
    }

    override fun fail(id: String, message: String): PersistentJob {
        val request = UpdateItemRequest.builder()
            .tableName(JobsTable.name(_configuration))
            .key(JobsTable.key(id))
            .updateExpression(
                "SET ${JobsTable.status.hashName} = ${JobsTable.status.colonName}, " +
                        "${JobsTable.completed.hashName} = ${JobsTable.completed.colonName}, " +
                        "${JobsTable.message.hashName} = ${JobsTable.message.colonName}"
            )
            .expressionAttributeNames(mapOf(
                JobsTable.status.toNamePair(),
                JobsTable.completed.toNamePair(),
                JobsTable.message.toNamePair()
            ))
            .expressionAttributeValues(
                mapOf(
                    JobsTable.status.toExpressionNameValuePair(PersistentJob.Status.FAILED.name),
                    JobsTable.completed.toExpressionNameValuePair(Instant.now().epochSecond),
                    JobsTable.message.toExpressionNameValuePair(message)
                )
            )
            .build()

        _dynamoDBClient.updateItem(request)
        return getById(id)!!
    }

    // -- Item mapping --

    private fun toItem(job: PersistentJob): Map<String, AttributeValue> {
        val item = mutableMapOf<String, AttributeValue>()
        JobsTable.id.addTo(item, job.id)
        JobsTable.task.addTo(item, job.taskClassName)
        JobsTable.attributes.addTo(item, _json.toJson(job.attributes.asMap()))
        JobsTable.status.addTo(item, job.status.name)
        JobsTable.type.addTo(item, TYPE_VALUE)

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
            PersistentJob.Status.valueOf(JobsTable.status.from(item)),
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

    // -- Cursor helpers --

    private fun encodeCursor(lastEvaluatedKey: Map<String, AttributeValue>): String {
        val cursorMap = mutableMapOf<String, String>()
        for ((key, value) in lastEvaluatedKey) {
            cursorMap[key] = if (value.s() != null) "S:${value.s()}" else "N:${value.n()}"
        }
        val json = _json.toJson(cursorMap)
        return Base64.getEncoder().encodeToString(json.toByteArray())
    }

    private fun decodeCursor(cursor: String): Map<String, AttributeValue>? {
        return try {
            val decoded = String(Base64.getDecoder().decode(cursor))
            @Suppress("UNCHECKED_CAST")
            val map = _json.fromJson(decoded) as Map<String, String>
            map.mapValues { (_, v) ->
                if (v.startsWith("S:")) {
                    AttributeValue.builder().s(v.substring(2)).build()
                } else {
                    AttributeValue.builder().n(v.substring(2)).build()
                }
            }
        } catch (e: Exception) {
            _logger.warn("Invalid pagination cursor: {}", cursor, e)
            null
        }
    }

    companion object {
        private val _logger = LoggerFactory.getLogger(DynamoDBPersistentJobDataAccessProvider::class.java)

        private const val TYPE_VALUE = "JOB"
        private const val PLUGIN_TYPE_MAX_LENGTH = 128

        private fun validatePluginType(pluginType: String?) {
            if (pluginType != null && pluginType.length > PLUGIN_TYPE_MAX_LENGTH) {
                _logger.warn(
                    "Plugin implementation type '{}' exceeds max length of {} characters",
                    pluginType, PLUGIN_TYPE_MAX_LENGTH
                )
                throw IllegalArgumentException(
                    "Plugin implementation type '$pluginType' exceeds max length of $PLUGIN_TYPE_MAX_LENGTH characters"
                )
            }
        }

        private fun notBeforeFilterExpression(): String {
            return "attribute_not_exists(${JobsTable.notBefore.hashName}) OR ${JobsTable.notBefore.hashName} <= :notBefore"
        }
    }
}

