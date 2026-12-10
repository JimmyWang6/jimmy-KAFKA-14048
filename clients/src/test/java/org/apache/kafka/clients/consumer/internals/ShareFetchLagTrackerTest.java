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
package org.apache.kafka.clients.consumer.internals;

import org.apache.kafka.clients.ClientResponse;
import org.apache.kafka.clients.consumer.internals.NetworkClientDelegate.UnsentRequest;
import org.apache.kafka.common.Node;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.message.DescribeShareGroupOffsetsResponseData;
import org.apache.kafka.common.message.DescribeShareGroupOffsetsResponseData.DescribeShareGroupOffsetsResponseGroup;
import org.apache.kafka.common.message.DescribeShareGroupOffsetsResponseData.DescribeShareGroupOffsetsResponsePartition;
import org.apache.kafka.common.message.DescribeShareGroupOffsetsResponseData.DescribeShareGroupOffsetsResponseTopic;
import org.apache.kafka.common.requests.DescribeShareGroupOffsetsRequest;
import org.apache.kafka.common.requests.DescribeShareGroupOffsetsResponse;

import org.junit.jupiter.api.Test;

import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

class ShareFetchLagTrackerTest {
    private static final TopicPartition PARTITION_0 = new TopicPartition("topic", 0);
    private static final TopicPartition PARTITION_1 = new TopicPartition("topic", 1);
    private static final TopicPartition PARTITION_2 = new TopicPartition("topic", 2);
    private static final Node COORDINATOR = new Node(10, "localhost", 9092);

    private final ShareFetchLagTracker tracker = new ShareFetchLagTracker("group");
    private final Map<TopicPartition, Integer> candidates = new LinkedHashMap<>();

    ShareFetchLagTrackerTest() {
        candidates.put(PARTITION_0, 1);
        candidates.put(PARTITION_1, 2);
        candidates.put(PARTITION_2, 2);
    }

    @Test
    void aggregatesLagByBrokerAndRefreshesOncePerFetch() {
        UnsentRequest request = startRefresh(0);
        assertEquals(Optional.of(COORDINATOR), request.node());
        var builder = (DescribeShareGroupOffsetsRequest.Builder) request.requestBuilder();
        var group = builder.build(builder.latestAllowedVersion()).groups().get(0);
        assertEquals("group", group.groupId());
        assertEquals(List.of(0, 1, 2), group.topics().get(0).partitions());

        assertTrue(tracker.maybeRefresh(candidates, Optional.of(COORDINATOR), 1).orElseThrow().unsentRequests.isEmpty());
        complete(request, lag(0, 7), lag(1, 4), lag(2, 4));
        assertEquals(2, tracker.preferredBroker(candidates, 2).orElseThrow());

        complete(startRefresh(3), lag(0, 7), lag(1, 0), lag(2, 0));
        assertEquals(1, tracker.preferredBroker(candidates, 4).orElseThrow());
    }

    @Test
    void givesPositiveLagBrokerItsTurnAfterWaiting() {
        tracker.onFetchSent(1, 999);
        tracker.onFetchSent(2, 0);
        complete(startRefresh(1_000), lag(0, 100), lag(1, 1), lag(2, 0));
        assertEquals(2, tracker.preferredBroker(candidates, 1_001).orElseThrow());
    }

    @Test
    void keepsRotationForTiesAndFallsBackForUnknownOrZeroLag() {
        complete(startRefresh(0), lag(0, 5), lag(1, 3), lag(2, 2));
        assertEquals(1, tracker.preferredBroker(candidates, 1).orElseThrow());
        complete(startRefresh(2), lag(0, 1), lag(1, -1), lag(2, 0));
        assertFalse(tracker.preferredBroker(candidates, 3).isPresent());
        complete(startRefresh(4), lag(0, 0), lag(1, 0), lag(2, 0));
        assertFalse(tracker.preferredBroker(candidates, 5).isPresent());
    }

    @Test
    void doesNotWaitForExpiredLookupOrIssueAnotherWhileItIsPending() {
        UnsentRequest request = startRefresh(0);
        assertTrue(tracker.maybeRefresh(candidates, Optional.of(COORDINATOR), 101).isEmpty());
        assertFalse(tracker.preferredBroker(candidates, 101).isPresent());
        assertTrue(tracker.maybeRefresh(candidates, Optional.of(COORDINATOR), 102).isEmpty());

        complete(request, lag(0, 0), lag(1, 8), lag(2, 0));
        assertFalse(tracker.preferredBroker(candidates, 103).isPresent());
        assertEquals(1, tracker.maybeRefresh(candidates, Optional.of(COORDINATOR), 104).orElseThrow().unsentRequests.size());
    }

    @Test
    void skipsLookupForOneBrokerOrWithoutCoordinator() {
        assertTrue(tracker.maybeRefresh(Map.of(PARTITION_0, 1, PARTITION_1, 1), Optional.of(COORDINATOR), 0).isEmpty());
        assertTrue(tracker.maybeRefresh(candidates, Optional.empty(), 0).isEmpty());
    }

    private UnsentRequest startRefresh(long now) {
        var requests = tracker.maybeRefresh(candidates, Optional.of(COORDINATOR), now).orElseThrow().unsentRequests;
        assertEquals(1, requests.size());
        return requests.get(0);
    }

    private static DescribeShareGroupOffsetsResponsePartition lag(int partition, long lag) {
        return new DescribeShareGroupOffsetsResponsePartition().setPartitionIndex(partition).setLag(lag);
    }

    private static void complete(UnsentRequest request, DescribeShareGroupOffsetsResponsePartition... partitions) {
        var topic = new DescribeShareGroupOffsetsResponseTopic().setTopicName("topic").setPartitions(List.of(partitions));
        var group = new DescribeShareGroupOffsetsResponseGroup().setGroupId("group").setTopics(List.of(topic));
        var response = new DescribeShareGroupOffsetsResponse(
            new DescribeShareGroupOffsetsResponseData().setGroups(List.of(group)));
        ClientResponse clientResponse = mock(ClientResponse.class);
        when(clientResponse.responseBody()).thenReturn(response);
        request.future().complete(clientResponse);
    }
}
