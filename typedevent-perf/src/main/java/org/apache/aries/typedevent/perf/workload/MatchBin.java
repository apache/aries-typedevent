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

/**
 * Events grouped by the share of registered handlers that they match. An event
 * that matches exactly one handler has its own bin, whatever the share.
 */
public enum MatchBin {
    NONE, ONE, P0_1, P1_10, P10_25, P25_50, P50_75, P75_100;

    /**
     * The bin of an event
     *
     * @param matched  the number of handlers that the event matches
     * @param handlers the number of registered handlers
     * @return the bin
     */
    public static MatchBin of(final int matched, final int handlers) {
        if (matched == 0) {
            return NONE;
        }
        if (matched == 1) {
            return ONE;
        }
        final double percent = matched * 100.0 / handlers;
        if (percent <= 1) {
            return P0_1;
        } else if (percent <= 10) {
            return P1_10;
        } else if (percent <= 25) {
            return P10_25;
        } else if (percent <= 50) {
            return P25_50;
        } else if (percent <= 75) {
            return P50_75;
        }
        return P75_100;
    }
}
