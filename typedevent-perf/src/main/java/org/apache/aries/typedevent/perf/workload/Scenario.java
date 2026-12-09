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

import java.util.Locale;

/**
 * One handler population cell of experiment E1. The identifier is used as a
 * JMH parameter, so a scenario must round trip through {@link #id()} and
 * {@link #parse(String)}.
 *
 * @param handlers           the number of registered handlers
 * @param wildcardPercent    the share of handlers whose filters are wildcards
 * @param mix                the kinds of wildcard used
 * @param prefix             the literal prefix depth of the wildcard filters
 * @param depth              the depth of the topic tree
 * @param filtersPerHandler  the number of topic filters of each handler
 * @param eventFilterPercent the share of handlers with an LDAP event filter
 * @param unhandled          whether an unhandled event handler is registered
 */
public record Scenario(int handlers, int wildcardPercent, Mix mix, PrefixProfile prefix, int depth,
        int filtersPerHandler, int eventFilterPercent, boolean unhandled) {

    /**
     * Probabilities of a wildcard filter being single level (foo/+/bar), multi
     * level (foo/*) or both (foo/+/bar/*)
     */
    public enum Mix {
        BASE(0.5, 0.3), SINGLE(1, 0), MULTI(0, 1);

        final double single;
        final double multi;

        Mix(double single, double multi) {
            this.single = single;
            this.multi = multi;
        }
    }

    /**
     * Probabilities of a wildcard filter having 0, 1, 2 or 3 literal segments
     * before its first wildcard
     */
    public enum PrefixProfile {
        BASE(0.1, 0.3, 0.4, 0.2), SHALLOW(0.5, 0.2, 0.2, 0.1), DEEP(0, 0, 0, 1);

        final double[] weights;

        PrefixProfile(double... weights) {
            this.weights = weights;
        }
    }

    public Scenario {
        if (handlers < 1 || wildcardPercent < 0 || wildcardPercent > 100 || depth < 4 || filtersPerHandler < 1
                || eventFilterPercent < 0 || eventFilterPercent > 100) {
            throw new WorkloadException("Invalid scenario parameters");
        }
    }

    /**
     * The base scenario for a number of handlers and a wildcard share
     *
     * @param handlers        the number of registered handlers
     * @param wildcardPercent the share of handlers whose filters are wildcards
     * @return the scenario
     */
    public static Scenario base(final int handlers, final int wildcardPercent) {
        return new Scenario(handlers, wildcardPercent, Mix.BASE, PrefixProfile.BASE, 4, 1, 0, false);
    }

    /**
     * The identifier, for example H1000_W90_mix-base_pre-base_d4_f1_ef0_u0
     *
     * @return the identifier
     */
    public String id() {
        return String.format(Locale.ROOT, "H%d_W%d_mix-%s_pre-%s_d%d_f%d_ef%d_u%d", handlers, wildcardPercent,
                mix.name().toLowerCase(Locale.ROOT), prefix.name().toLowerCase(Locale.ROOT), depth,
                filtersPerHandler, eventFilterPercent, unhandled ? 1 : 0);
    }

    /**
     * Read a scenario from its identifier
     *
     * @param id the identifier, as returned by {@link #id()}
     * @return the scenario
     */
    public static Scenario parse(final String id) {
        final String[] parts = id.split("_");
        if (parts.length != 8) {
            throw new WorkloadException("Invalid scenario identifier " + id);
        }
        try {
            return new Scenario(Integer.parseInt(parts[0].substring(1)), Integer.parseInt(parts[1].substring(1)),
                    Mix.valueOf(parts[2].substring(4).toUpperCase(Locale.ROOT)),
                    PrefixProfile.valueOf(parts[3].substring(4).toUpperCase(Locale.ROOT)),
                    Integer.parseInt(parts[4].substring(1)), Integer.parseInt(parts[5].substring(1)),
                    Integer.parseInt(parts[6].substring(2)), "u1".equals(parts[7]));
        } catch (RuntimeException e) {
            throw new WorkloadException("Invalid scenario identifier " + id, e);
        }
    }

    /**
     * The fan-out of the topic tree: 8 for depth 4 (4096 leaves), 4 for deeper
     * trees so that their size stays comparable
     *
     * @return the fan-out
     */
    public int fanout() {
        return depth <= 4 ? 8 : 4;
    }

    /**
     * The seed of every random choice made for this scenario
     *
     * @return the seed
     */
    public long seed() {
        return id().hashCode();
    }
}
