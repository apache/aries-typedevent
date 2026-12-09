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

import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import org.junit.jupiter.api.Test;

/**
 * The examples of the specification, section 157.4.3
 */
class ReferenceMatcherTest {

    @Test
    void singleLevelWildcard() {
        assertTrue(ReferenceMatcher.matches("foo/+/foobar", "foo/bar/foobar"));
        assertTrue(ReferenceMatcher.matches("foo/+/foobar", "foo/baz/foobar"));
        assertFalse(ReferenceMatcher.matches("foo/+/foobar", "foo/foobar"));
        assertFalse(ReferenceMatcher.matches("foo/+/foobar", "foo/bar/foobar/baz"));
    }

    @Test
    void singleLevelWildcardAlone() {
        assertTrue(ReferenceMatcher.matches("+", "foo"));
        assertFalse(ReferenceMatcher.matches("+", "foo/bar"));
    }

    @Test
    void multiLevelWildcard() {
        assertTrue(ReferenceMatcher.matches("foo/*", "foo/bar"));
        assertTrue(ReferenceMatcher.matches("foo/*", "foo/baz"));
        assertTrue(ReferenceMatcher.matches("foo/*", "foo/bar/baz"));
        assertFalse(ReferenceMatcher.matches("foo/*", "foo"));
        assertFalse(ReferenceMatcher.matches("foo/*", "foobar/fizzbuzz"));
        assertTrue(ReferenceMatcher.matches("*", "foo/bar"));
    }

    @Test
    void bothWildcards() {
        assertTrue(ReferenceMatcher.matches("a/+/c/*", "a/b/c/d"));
        assertTrue(ReferenceMatcher.matches("a/+/c/*", "a/x/c/d/e"));
        assertFalse(ReferenceMatcher.matches("a/+/c/*", "a/b/c"));
        assertFalse(ReferenceMatcher.matches("a/+/c/*", "a/b/x/d"));
    }

    @Test
    void literalCharactersAreNotPatterns() {
        assertFalse(ReferenceMatcher.matches("a.b/c", "aXb/c"));
    }
}
