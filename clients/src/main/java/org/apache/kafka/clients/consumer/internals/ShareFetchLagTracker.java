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
import org.apache.kafka.common.message.DescribeShareGroupOffsetsRequestData;
import org.apache.kafka.common.message.DescribeShareGroupOffsetsRequestData.DescribeShareGroupOffsetsRequestGroup;
import org.apache.kafka.common.message.DescribeShareGroupOffsetsRequestData.DescribeShareGroupOffsetsRequestTopic;
import org.apache.kafka.common.protocol.Errors;
import org.apache.kafka.common.requests.DescribeShareGroupOffsetsRequest;
import org.apache.kafka.common.requests.DescribeShareGroupOffsetsResponse;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;

/**
 * Refreshes lag alongside record-limit ShareFetch requests and uses the most recent completed lookup.
 * All methods are called from the consumer network thread.
 */
final class ShareFetchLagTracker {
    private final String groupId;
    private Set<TopicPartition> latestZeroLagPartitions = Set.of();
    private UnsentRequest pendingLookup;

    ShareFetchLagTracker(String groupId) {
        this.groupId = groupId;
    }

    Optional<UnsentRequest> maybeRefresh(Map<TopicPartition, Integer> candidates, Optional<Node> coordinator) {
        if (pendingLookup != null || coordinator.isEmpty() || !hasMultipleBrokers(candidates)) {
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
        return Optional.of(pendingLookup);
    }

    Set<TopicPartition> zeroLagPartitions(Map<TopicPartition, Integer> candidates) {
        if (pendingLookup != null && pendingLookup.future().isDone()) {
            latestZeroLagPartitions = consumeCompletedLookup();
        }
        // Keep the normal last-resort fetch when the snapshot reports all partitions empty.
        if (latestZeroLagPartitions.isEmpty() || !hasMultipleBrokers(candidates)
            || latestZeroLagPartitions.containsAll(candidates.keySet())) {
            return Set.of();
        }
        return latestZeroLagPartitions;
    }

    private static boolean hasMultipleBrokers(Map<TopicPartition, Integer> candidates) {
        return candidates.values().stream().distinct().limit(2).count() == 2;
    }

    private Set<TopicPartition> consumeCompletedLookup() {
        UnsentRequest completedLookup = pendingLookup;
        pendingLookup = null;
        if (completedLookup.future().isCompletedExceptionally()) {
            return Set.of();
        }
        ClientResponse clientResponse = completedLookup.future().getNow(null);
        if (clientResponse == null || !(clientResponse.responseBody() instanceof DescribeShareGroupOffsetsResponse)) {
            return Set.of();
        }
        DescribeShareGroupOffsetsResponse response = (DescribeShareGroupOffsetsResponse) clientResponse.responseBody();
        if (response.throttleTimeMs() > 0 || response.hasGroupError(groupId)) {
            return Set.of();
        }
        return zeroLagPartitions(response);
    }

    private Set<TopicPartition> zeroLagPartitions(DescribeShareGroupOffsetsResponse response) {
        Set<TopicPartition> zeroLagPartitions = new HashSet<>();
        for (var group : response.data().groups()) {
            if (!groupId.equals(group.groupId())) {
                continue;
            }
            for (var topic : group.topics()) {
                for (var partition : topic.partitions()) {
                    if (partition.errorCode() == Errors.NONE.code() && partition.lag() == 0) {
                        zeroLagPartitions.add(new TopicPartition(topic.topicName(), partition.partitionIndex()));
                    }
                }
            }
        }
        return zeroLagPartitions;
    }
}
