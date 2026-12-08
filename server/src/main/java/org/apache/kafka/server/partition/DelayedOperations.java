/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements. See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License. You may obtain a copy of the License at
 *
 *    http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package org.apache.kafka.server.partition;

import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.Uuid;
import org.apache.kafka.common.utils.Utils;
import org.apache.kafka.server.purgatory.DelayedDeleteRecords;
import org.apache.kafka.server.purgatory.DelayedFetch;
import org.apache.kafka.server.purgatory.DelayedOperation;
import org.apache.kafka.server.purgatory.DelayedOperationPurgatory;
import org.apache.kafka.server.purgatory.DelayedProduce;
import org.apache.kafka.server.purgatory.TopicPartitionOperationKey;
import org.apache.kafka.server.share.fetch.DelayedShareFetchPartitionKey;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.slf4j.event.Level;

import java.util.Optional;

/**
 * The delayed operations of a partition that may be completed when the state of the partition changes.
 */
public class DelayedOperations {

    private static final Logger LOG = LoggerFactory.getLogger(DelayedOperations.class);

    private final Optional<Uuid> topicId;
    private final TopicPartition topicPartition;
    private final DelayedOperationPurgatory<DelayedProduce> produce;
    private final DelayedOperationPurgatory<DelayedFetch> fetch;
    private final DelayedOperationPurgatory<DelayedDeleteRecords> deleteRecords;
    // TODO: DelayedShareFetch is still in the core module, so it can't be referenced here.
    // Change the type to DelayedOperationPurgatory<DelayedShareFetch> once it has moved to the server module.
    private final DelayedOperationPurgatory<? extends DelayedOperation> shareFetch;

    public DelayedOperations(Optional<Uuid> topicId,
                             TopicPartition topicPartition,
                             DelayedOperationPurgatory<DelayedProduce> produce,
                             DelayedOperationPurgatory<DelayedFetch> fetch,
                             DelayedOperationPurgatory<DelayedDeleteRecords> deleteRecords,
                             DelayedOperationPurgatory<? extends DelayedOperation> shareFetch) {
        this.topicId = topicId;
        this.topicPartition = topicPartition;
        this.produce = produce;
        this.fetch = fetch;
        this.deleteRecords = deleteRecords;
        this.shareFetch = shareFetch;
    }

    public void checkAndCompleteAll() {
        TopicPartitionOperationKey requestKey = new TopicPartitionOperationKey(topicPartition);
        Utils.swallow(LOG, Level.ERROR, () -> fetch.checkAndComplete(requestKey));
        Utils.swallow(LOG, Level.ERROR, () -> produce.checkAndComplete(requestKey));
        Utils.swallow(LOG, Level.ERROR, () -> deleteRecords.checkAndComplete(requestKey));
        topicId.ifPresent(id -> Utils.swallow(LOG, Level.ERROR, () -> shareFetch.checkAndComplete(
            new DelayedShareFetchPartitionKey(id, topicPartition.partition()))));
    }

    public int numDelayedDelete() {
        return deleteRecords.numDelayed();
    }
}
