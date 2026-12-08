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
import org.apache.kafka.server.purgatory.DelayedDeleteRecords;
import org.apache.kafka.server.purgatory.DelayedFetch;
import org.apache.kafka.server.purgatory.DelayedOperation;
import org.apache.kafka.server.purgatory.DelayedOperationPurgatory;
import org.apache.kafka.server.purgatory.DelayedProduce;
import org.apache.kafka.server.purgatory.TopicPartitionOperationKey;
import org.apache.kafka.server.share.fetch.DelayedShareFetchPartitionKey;

import org.junit.jupiter.api.Test;

import java.util.Optional;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

public class DelayedOperationsTest {

    private final TopicPartition topicPartition = new TopicPartition("topic", 3);
    private final TopicPartitionOperationKey requestKey = new TopicPartitionOperationKey(topicPartition);

    @SuppressWarnings("unchecked")
    private final DelayedOperationPurgatory<DelayedProduce> produce = mock(DelayedOperationPurgatory.class);
    @SuppressWarnings("unchecked")
    private final DelayedOperationPurgatory<DelayedFetch> fetch = mock(DelayedOperationPurgatory.class);
    @SuppressWarnings("unchecked")
    private final DelayedOperationPurgatory<DelayedDeleteRecords> deleteRecords = mock(DelayedOperationPurgatory.class);
    @SuppressWarnings("unchecked")
    private final DelayedOperationPurgatory<DelayedOperation> shareFetch = mock(DelayedOperationPurgatory.class);

    @Test
    public void testCheckAndCompleteAll() {
        Uuid topicId = Uuid.randomUuid();
        DelayedOperations delayedOperations = new DelayedOperations(Optional.of(topicId), topicPartition, produce, fetch, deleteRecords, shareFetch);

        delayedOperations.checkAndCompleteAll();

        verify(fetch).checkAndComplete(requestKey);
        verify(produce).checkAndComplete(requestKey);
        verify(deleteRecords).checkAndComplete(requestKey);
        verify(shareFetch).checkAndComplete(new DelayedShareFetchPartitionKey(topicId, topicPartition.partition()));
    }

    @Test
    public void testCheckAndCompleteAllWithoutTopicId() {
        DelayedOperations delayedOperations = new DelayedOperations(Optional.empty(), topicPartition, produce, fetch, deleteRecords, shareFetch);

        delayedOperations.checkAndCompleteAll();

        verify(fetch).checkAndComplete(requestKey);
        verify(produce).checkAndComplete(requestKey);
        verify(deleteRecords).checkAndComplete(requestKey);
        verify(shareFetch, never()).checkAndComplete(any());
    }

    @Test
    public void testCheckAndCompleteAllSwallowsExceptions() {
        Uuid topicId = Uuid.randomUuid();
        DelayedShareFetchPartitionKey shareFetchKey = new DelayedShareFetchPartitionKey(topicId, topicPartition.partition());
        when(fetch.checkAndComplete(requestKey)).thenThrow(new RuntimeException("uh oh"));
        when(produce.checkAndComplete(requestKey)).thenThrow(new RuntimeException("uh oh"));
        when(deleteRecords.checkAndComplete(requestKey)).thenThrow(new RuntimeException("uh oh"));
        when(shareFetch.checkAndComplete(shareFetchKey)).thenThrow(new RuntimeException("uh oh"));
        DelayedOperations delayedOperations = new DelayedOperations(Optional.of(topicId), topicPartition, produce, fetch, deleteRecords, shareFetch);

        delayedOperations.checkAndCompleteAll();

        verify(fetch).checkAndComplete(requestKey);
        verify(produce).checkAndComplete(requestKey);
        verify(deleteRecords).checkAndComplete(requestKey);
        verify(shareFetch).checkAndComplete(shareFetchKey);
    }

    @Test
    public void testNumDelayedDelete() {
        when(deleteRecords.numDelayed()).thenReturn(5);
        DelayedOperations delayedOperations = new DelayedOperations(Optional.empty(), topicPartition, produce, fetch, deleteRecords, shareFetch);

        assertEquals(5, delayedOperations.numDelayedDelete());
    }
}
