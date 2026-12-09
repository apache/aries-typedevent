/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements.  See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License.  You may obtain a copy of the License at
 *
 *      http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package org.apache.aries.typedevent.bus.impl;

import java.io.IOException;
import java.nio.file.Path;
import java.util.Arrays;
import java.util.LinkedHashSet;
import java.util.concurrent.TimeUnit;

import org.apache.aries.typedevent.perf.workload.EventStream;
import org.apache.aries.typedevent.perf.workload.MatchBin;
import org.apache.aries.typedevent.perf.workload.Scenario;
import org.apache.aries.typedevent.perf.workload.ScenarioData;
import org.apache.aries.typedevent.perf.workload.SmallEvent;
import org.apache.aries.typedevent.perf.workload.TopicStat;
import org.apache.aries.typedevent.perf.workload.WorkloadException;
import org.openjdk.jmh.annotations.Benchmark;
import org.openjdk.jmh.annotations.BenchmarkMode;
import org.openjdk.jmh.annotations.Level;
import org.openjdk.jmh.annotations.Mode;
import org.openjdk.jmh.annotations.OutputTimeUnit;
import org.openjdk.jmh.annotations.Param;
import org.openjdk.jmh.annotations.Scope;
import org.openjdk.jmh.annotations.Setup;
import org.openjdk.jmh.annotations.State;
import org.openjdk.jmh.annotations.TearDown;

/**
 * End-to-end cost of an event, handlers notified included. In {@code serial} mode the
 * benchmark thread publishes and runs the batch itself: the sum of the publisher and
 * delivery work. In {@code pipeline} mode a separate thread runs the batches, as the bus
 * delivery thread does, and the publisher waits when the backlog is full: the time per
 * event is that of the slower of the two threads.
 */
@State(Scope.Benchmark)
@BenchmarkMode(Mode.AverageTime)
@OutputTimeUnit(TimeUnit.NANOSECONDS)
public class DeliveryBenchmark {

    // Small, so that the batches left at the end of an iteration do not distort it
    private static final long MAX_BACKLOG = 64;

    @Param("H1000_W90_mix-base_pre-base_d4_f1_ef0_u0")
    public String scenario;

    @Param("P25_50")
    public String bin;

    @Param("90")
    public int concentrationPercent;

    @Param({ "serial", "pipeline" })
    public String mode;

    private BusHarness harness;
    private String[] topics;
    private SmallEvent[] events;
    private int next;
    private boolean pipeline;
    private long published;

    @Setup(Level.Trial)
    public void setUp() throws IOException {
        final Scenario parsed = Scenario.parse(scenario);
        final Path directory = Path.of(System.getProperty(MatchingBenchmark.DATA_DIRECTORY_PROPERTY, "target/e1-data"));
        final ScenarioData data = ScenarioData.read(directory, parsed, concentrationPercent / 100.0);
        if (data == null) {
            throw new WorkloadException("No current scenario data for " + scenario + " at concentration "
                    + concentrationPercent + "% in " + directory);
        }
        final MatchBin matchBin = MatchBin.valueOf(bin);
        if (data.topics(matchBin).size() < ScenarioData.MIN_TOPICS_PER_BIN) {
            throw new WorkloadException("Bin " + bin + " is not reachable for " + scenario);
        }
        final TopicStat[] stream = EventStream.sample(data.topics(matchBin), parsed.seed() + matchBin.ordinal());
        topics = Arrays.stream(stream).map(TopicStat::topic).toArray(String[]::new);
        events = new SmallEvent[topics.length];
        Arrays.setAll(events, SmallEvent::of);

        harness = new BusHarness(data.population());
        harness.verify(new LinkedHashSet<>(Arrays.asList(topics)), data.population());
        pipeline = "pipeline".equals(mode);
        if (pipeline) {
            harness.startDelivering();
        }
    }

    @Benchmark
    public void deliver() {
        final int i = next;
        next = (i + 1) & (EventStream.SIZE - 1);
        if (pipeline) {
            while (published - harness.delivered() >= MAX_BACKLOG) {
                Thread.onSpinWait();
            }
            harness.deliver(topics[i], events[i]);
            published++;
        } else {
            harness.deliverAndNotify(topics[i], events[i]);
        }
    }

    @TearDown(Level.Trial)
    public void tearDown() {
        harness.close();
    }
}
