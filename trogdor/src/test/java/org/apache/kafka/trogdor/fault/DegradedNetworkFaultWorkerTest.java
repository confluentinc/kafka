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

package org.apache.kafka.trogdor.fault;

import org.apache.kafka.common.internals.KafkaFutureImpl;
import org.apache.kafka.common.utils.MockScheduler;
import org.apache.kafka.common.utils.MockTime;
import org.apache.kafka.trogdor.basic.BasicNode;
import org.apache.kafka.trogdor.basic.BasicPlatform;
import org.apache.kafka.trogdor.basic.BasicTopology;
import org.apache.kafka.trogdor.common.CapturingCommandRunner;
import org.apache.kafka.trogdor.common.Node;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.TreeMap;

import static org.junit.jupiter.api.Assertions.assertEquals;

@Timeout(value = 120)
public class DegradedNetworkFaultWorkerTest {

    private static final String NODE = "node01";

    private static List<String> runWorker(int latencyMs, int rateLimitKbit) throws Exception {
        TreeMap<String, Node> nodes = new TreeMap<>();
        nodes.put(NODE, new BasicNode(NODE, "localhost", Collections.emptyMap(), Collections.emptySet()));
        CapturingCommandRunner runner = new CapturingCommandRunner();
        BasicPlatform platform = new BasicPlatform(NODE, new BasicTopology(nodes),
            new MockScheduler(new MockTime()), runner);

        DegradedNetworkFaultWorker worker = new DegradedNetworkFaultWorker("fault",
            Collections.singletonMap(NODE, new DegradedNetworkFaultSpec.NodeDegradeSpec("eth0", latencyMs, rateLimitKbit)));
        worker.start(platform, status -> { }, new KafkaFutureImpl<>());
        worker.stop(platform);
        return runner.lines(NODE);
    }

    @Test
    public void testLatencyOnly() throws Exception {
        assertEquals(Arrays.asList(
            "sudo tc qdisc add dev eth0 root handle 1:0 netem delay 50ms 7ms distribution paretonormal",
            "sudo tc qdisc del dev eth0 root"
        ), runWorker(50, 0));
    }

    @Test
    public void testRateLimitOnly() throws Exception {
        assertEquals(Arrays.asList(
            "sudo tc qdisc add dev eth0 root handle 1:0 tbf rate 1000000kbit burst 1mbit latency 500ms",
            "sudo tc qdisc del dev eth0 root"
        ), runWorker(0, 1000000));
    }

    @Test
    public void testLatencyAndRateLimitUseSingleNetemQdisc() throws Exception {
        // A single netem qdisc applies both, so jitter cannot reorder packets (no tbf child qdisc).
        assertEquals(Arrays.asList(
            "sudo tc qdisc add dev eth0 root handle 1:0 netem delay 50ms 7ms distribution paretonormal " +
                "rate 1000000kbit limit 45834",
            "sudo tc qdisc del dev eth0 root"
        ), runWorker(50, 1000000));
    }

    @Test
    public void testNoLatencyOrRateLimitRunsOnlyCleanup() throws Exception {
        assertEquals(Arrays.asList("sudo tc qdisc del dev eth0 root"), runWorker(0, 0));
    }

    @Test
    public void testNetemLimitPackets() {
        // 1 Gbit/s held for 50 ms of delay plus 500 ms of queueing, in 1500 byte packets.
        assertEquals(45834, DegradedNetworkFaultWorker.netemLimitPackets(1000000, 50));
        // Slow links never go below netem's default limit.
        assertEquals(1000, DegradedNetworkFaultWorker.netemLimitPackets(1000, 50));
        // Large values do not overflow.
        assertEquals(Integer.MAX_VALUE, DegradedNetworkFaultWorker.netemLimitPackets(Integer.MAX_VALUE, Integer.MAX_VALUE));
    }
}
