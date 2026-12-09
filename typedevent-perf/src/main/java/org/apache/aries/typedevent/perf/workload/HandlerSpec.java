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

import java.util.List;

/**
 * One handler to register
 *
 * @param id          the handler index, from 0; the service id is id + 1
 * @param filters     the topic filters, without duplicates
 * @param wildcard    whether the filters are wildcards
 * @param hot         whether the filters were placed in the hot subtree
 * @param eventFilter whether the handler has an LDAP event filter
 */
public record HandlerSpec(int id, List<String> filters, boolean wildcard, boolean hot, boolean eventFilter) {

    /** Matches every generated event, so that it adds cost without changing the matched set */
    public static final String EVENT_FILTER = "(value>=0)";
}
