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
import org.apache.kafka.clients.consumer.internals.NetworkClientDelegate.PollResult;
import org.apache.kafka.clients.consumer.internals.NetworkClientDelegate.UnsentRequest;
import org.apache.kafka.common.Node;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.message.DescribeShareGroupOffsetsRequestData;
import org.apache.kafka.common.message.DescribeShareGroupOffsetsRequestData.DescribeShareGroupOffsetsRequestGroup;
import org.apache.kafka.common.message.DescribeShareGroupOffsetsRequestData.DescribeShareGroupOffsetsRequestTopic;
import org.apache.kafka.common.protocol.Errors;
import org.apache.kafka.common.requests.DescribeShareGroupOffsetsRequest;
import org.apache.kafka.common.requests.DescribeShareGroupOffsetsResponse;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.OptionalInt;

/**
 * Gets a fresh lag snapshot before choosing a broker for a record-limit ShareFetch.
 * All methods are called from the consumer network thread.
 */
final class ShareFetchLagTracker {
    private static final long MAX_LOOKUP_WAIT_MS = 100;
    private static final long MAX_BROKER_WAIT_MS = 1_000;

    private final String groupId;
    private final Map<Integer, Long> lastFetchTimesMs = new HashMap<>();
    private UnsentRequest pendingLookup;
    private long lookupDeadlineMs;

    ShareFetchLagTracker(String groupId) {
        this.groupId = groupId;
    }

    Optional<PollResult> maybeRefresh(Map<TopicPartition, Integer> candidates,
                                      Optional<Node> coordinator,
                                      long currentTimeMs) {
        if (pendingLookup != null) {
            if (!pendingLookup.future().isDone() && currentTimeMs < lookupDeadlineMs) {
                return Optional.of(new PollResult(lookupDeadlineMs - currentTimeMs));
            }
            return Optional.empty();
        }

        if (coordinator.isEmpty() || candidates.values().stream().distinct().limit(2).count() < 2) {
            return Optional.empty();
        }

        Map<String, DescribeShareGroupOffsetsRequestTopic> topics = new HashMap<>();
        for (TopicPartition partition : candidates.keySet()) {
            topics.computeIfAbsent(partition.topic(), topic ->
                new DescribeShareGroupOffsetsRequestTopic().setTopicName(topic).setPartitions(new ArrayList<>()))
                .partitions().add(partition.partition());
        }

        var group = new DescribeShareGroupOffsetsRequestGroup()
            .setGroupId(groupId)
            .setTopics(new ArrayList<>(topics.values()));
        var request = new DescribeShareGroupOffsetsRequest.Builder(
            new DescribeShareGroupOffsetsRequestData().setGroups(List.of(group)));
        pendingLookup = new UnsentRequest(request, coordinator);
        lookupDeadlineMs = currentTimeMs + MAX_LOOKUP_WAIT_MS;
        return Optional.of(new PollResult(MAX_LOOKUP_WAIT_MS, List.of(pendingLookup)));
    }

    OptionalInt preferredBroker(Map<TopicPartition, Integer> candidates, long currentTimeMs) {
        Map<TopicPartition, Long> partitionLags = consumeCompletedLookup(currentTimeMs);
        if (partitionLags.isEmpty() || !partitionLags.keySet().containsAll(candidates.keySet())) {
            // Without lag for every candidate, fall back to the existing partition rotation.
            return OptionalInt.empty();
        }

        Map<Integer, Long> brokerLags = new LinkedHashMap<>();
        candidates.forEach((partition, broker) -> brokerLags.merge(
            broker, partitionLags.get(partition), (total, value) -> total + Math.min(value, Long.MAX_VALUE - total)));
        return selectBroker(brokerLags, currentTimeMs);
    }

    private Map<TopicPartition, Long> consumeCompletedLookup(long currentTimeMs) {
        if (pendingLookup == null || !pendingLookup.future().isDone()) {
            return Map.of();
        }

        UnsentRequest completedLookup = pendingLookup;
        pendingLookup = null;
        if (currentTimeMs >= lookupDeadlineMs || completedLookup.future().isCompletedExceptionally()) {
            return Map.of();
        }
        ClientResponse clientResponse = completedLookup.future().getNow(null);
        if (clientResponse == null || !(clientResponse.responseBody() instanceof DescribeShareGroupOffsetsResponse)) {
            return Map.of();
        }
        DescribeShareGroupOffsetsResponse response = (DescribeShareGroupOffsetsResponse) clientResponse.responseBody();
        if (response.throttleTimeMs() > 0 || response.hasGroupError(groupId)) {
            return Map.of();
        }
        return partitionLags(response);
    }

    private Map<TopicPartition, Long> partitionLags(DescribeShareGroupOffsetsResponse response) {
        Map<TopicPartition, Long> partitionLags = new HashMap<>();
        for (var group : response.data().groups()) {
            if (!groupId.equals(group.groupId())) {
                continue;
            }
            for (var topic : group.topics()) {
                for (var partition : topic.partitions()) {
                    if (partition.errorCode() == Errors.NONE.code() && partition.lag() >= 0) {
                        partitionLags.put(new TopicPartition(topic.topicName(), partition.partitionIndex()), partition.lag());
                    }
                }
            }
        }
        return partitionLags;
    }

    private OptionalInt selectBroker(Map<Integer, Long> brokerLags, long currentTimeMs) {
        int largestLagBroker = -1;
        long largestLag = 0;
        int longestWaitingBroker = -1;
        long longestWaitMs = -1;
        for (var entry : brokerLags.entrySet()) {
            int broker = entry.getKey();
            long lag = entry.getValue();
            long waitMs = currentTimeMs - lastFetchTimesMs.computeIfAbsent(broker, key -> currentTimeMs);
            if (lag == 0) {
                continue;
            }
            if (lag > largestLag) {
                largestLagBroker = broker;
                largestLag = lag;
            }
            if (waitMs >= MAX_BROKER_WAIT_MS && waitMs > longestWaitMs) {
                longestWaitingBroker = broker;
                longestWaitMs = waitMs;
            }
        }

        int preferredBroker = longestWaitingBroker == -1 ? largestLagBroker : longestWaitingBroker;
        return preferredBroker == -1 ? OptionalInt.empty() : OptionalInt.of(preferredBroker);
    }

    void onFetchSent(int broker, long currentTimeMs) {
        lastFetchTimesMs.put(broker, currentTimeMs);
    }
}
