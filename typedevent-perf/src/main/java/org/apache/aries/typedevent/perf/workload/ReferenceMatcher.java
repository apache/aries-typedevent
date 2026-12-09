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

import java.util.regex.Pattern;

/**
 * Topic matching written from the specification text (157.4.3), and not from
 * the Aries implementation, so that it can check the implementation
 */
public final class ReferenceMatcher {

    private ReferenceMatcher() {
    }

    /**
     * Compile a topic filter to a regular expression
     * <p>
     * A "+" token matches exactly one non-empty token. A final "*" token
     * matches one or more tokens, so "foo/*" does not match "foo". A filter of
     * only "*" matches every topic.
     *
     * @param filter a valid topic filter
     * @return a pattern that matches the whole topic
     */
    public static Pattern compile(final String filter) {
        if ("*".equals(filter)) {
            return Pattern.compile(".+");
        }
        final String[] tokens = filter.split("/", -1);
        final StringBuilder sb = new StringBuilder();
        for (int i = 0; i < tokens.length; i++) {
            if (i > 0) {
                sb.append('/');
            }
            final String token = tokens[i];
            if ("+".equals(token)) {
                sb.append("[^/]+");
            } else if ("*".equals(token) && i == tokens.length - 1) {
                sb.append(".+");
            } else {
                sb.append(Pattern.quote(token));
            }
        }
        return Pattern.compile(sb.toString());
    }

    /**
     * Test one topic against one filter
     *
     * @param filter a valid topic filter
     * @param topic  a topic name
     * @return true if the filter matches the topic
     */
    public static boolean matches(final String filter, final String topic) {
        return compile(filter).matcher(topic).matches();
    }
}
