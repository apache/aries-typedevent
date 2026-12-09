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

package org.apache.aries.typedevent.perf.workload;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;

/**
 * The topics that events are published on.
 * <p>
 * The subscribed tree uses one letter per level (a3/b5/c0/d7). Events are sent
 * to every topic of depth 2 or more. A second, small tree with other letters
 * (p1/q0/r1/s0) is never named by a handler filter, so that events matching no
 * handler exist even when shallow wildcards cover the whole subscribed tree.
 */
public final class TopicTree {

    /** The number of leaf topics that "hot" exact filters choose from */
    public static final int HOT_EXACT_TOPICS = 2;

    private static final char SUBSCRIBED_BASE = 'a';
    private static final char UNSUBSCRIBED_BASE = 'p';
    private static final int UNSUBSCRIBED_FANOUT = 2;

    private final int depth;
    private final int fanout;
    private final List<String> leaves = new ArrayList<>();
    private final List<String> interior = new ArrayList<>();
    private final List<String> unsubscribed = new ArrayList<>();

    public TopicTree(final int depth, final int fanout) {
        if (depth < 4 || depth > 8 || fanout < 2) {
            throw new WorkloadException("Unsupported topic tree depth " + depth + " or fan-out " + fanout);
        }
        this.depth = depth;
        this.fanout = fanout;
        build("", 0, SUBSCRIBED_BASE, fanout, leaves, interior);
        build("", 0, UNSUBSCRIBED_BASE, UNSUBSCRIBED_FANOUT, unsubscribed, unsubscribed);
    }

    private void build(final String parent, final int level, final char base, final int width,
            final List<String> leafTarget, final List<String> interiorTarget) {
        for (int i = 0; i < width; i++) {
            final String segment = segment(base, level, i);
            final String topic = parent.isEmpty() ? segment : parent + "/" + segment;
            final int topicDepth = level + 1;
            if (topicDepth == depth) {
                leafTarget.add(topic);
            } else {
                if (topicDepth >= 2) {
                    interiorTarget.add(topic);
                }
                build(topic, level + 1, base, width, leafTarget, interiorTarget);
            }
        }
    }

    private static String segment(final char base, final int level, final int index) {
        return (char) (base + level) + Integer.toString(index);
    }

    /**
     * A segment of the subscribed tree
     *
     * @param level the level, from 0
     * @param index the index at that level, from 0 to fan-out - 1
     * @return the segment
     */
    public String segment(final int level, final int index) {
        return segment(SUBSCRIBED_BASE, level, index);
    }

    /**
     * A leaf of the hot subtree, the one whose path is all zeros up to the leaf
     *
     * @param index the leaf index, below {@link #HOT_EXACT_TOPICS}
     * @return the topic
     */
    public String hotLeaf(final int index) {
        final StringBuilder sb = new StringBuilder();
        for (int level = 0; level < depth - 1; level++) {
            sb.append(segment(level, 0)).append('/');
        }
        return sb.append(segment(depth - 1, index)).toString();
    }

    public int depth() {
        return depth;
    }

    public int fanout() {
        return fanout;
    }

    public List<String> leaves() {
        return Collections.unmodifiableList(leaves);
    }

    public List<String> interior() {
        return Collections.unmodifiableList(interior);
    }

    /**
     * Every topic that events may be sent to, subscribed tree first
     *
     * @return the topics
     */
    public List<String> allTopics() {
        final List<String> all = new ArrayList<>(interior.size() + leaves.size() + unsubscribed.size());
        all.addAll(interior);
        all.addAll(leaves);
        all.addAll(unsubscribed);
        return all;
    }

    /**
     * Whether a topic is above leaf level
     *
     * @param topic a topic of this tree
     * @return true if the topic has fewer segments than the tree depth
     */
    public boolean isInterior(final String topic) {
        return topic.chars().filter(c -> c == '/').count() + 1 < depth;
    }
}
