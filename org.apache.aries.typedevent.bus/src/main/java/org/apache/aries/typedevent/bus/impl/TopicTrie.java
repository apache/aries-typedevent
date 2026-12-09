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

import java.util.ArrayList;
import java.util.List;
import java.util.function.Consumer;

/**
 * The wildcard selectors in a tree of topic tokens. A node has a child for each
 * literal token, one for the single-level wildcard, and up to two buckets: the
 * selectors that end at the node, and those that end with a multi-level
 * wildcard after it. Matching walks the tokens of the topic and only follows
 * branches that can match, so selectors that cannot match are never visited.
 * Every selector in a bucket has the same topic filter, so the buckets found
 * only need their event filters tested.
 * <p>
 * Access and mutation must be synchronized on the bus lock.
 */
final class TopicTrie<T> {

    /**
     * Literal children by token. Open addressing on String.hashCode, so that a
     * token can be looked up as a region of the topic without creating a String.
     */
    private static final class Children<T> {
        private String[] keys = new String[4];
        private Node<T>[] values = newNodes(4);
        private int size;

        @SuppressWarnings("unchecked")
        private static <T> Node<T>[] newNodes(int n) {
            return new Node[n];
        }

        Node<T> get(String topic, int start, int end) {
            int hash = 0;
            for (int i = start; i < end; i++) {
                hash = 31 * hash + topic.charAt(i);
            }
            int length = end - start;
            int mask = keys.length - 1;
            for (int i = spread(hash) & mask;; i = (i + 1) & mask) {
                String key = keys[i];
                if (key == null) {
                    return null;
                }
                if (key.length() == length && topic.regionMatches(start, key, 0, length)) {
                    return values[i];
                }
            }
        }

        Node<T> get(String token) {
            return get(token, 0, token.length());
        }

        Node<T> computeIfAbsent(String token) {
            Node<T> node = get(token);
            if (node == null) {
                node = new Node<>();
                put(token, node);
            }
            return node;
        }

        void remove(String token) {
            // Rebuild rather than shift entries: removal only happens on unregistration
            String[] oldKeys = keys;
            Node<T>[] oldValues = values;
            keys = new String[oldKeys.length];
            values = newNodes(oldKeys.length);
            size = 0;
            for (int i = 0; i < oldKeys.length; i++) {
                if (oldKeys[i] != null && !oldKeys[i].equals(token)) {
                    put(oldKeys[i], oldValues[i]);
                }
            }
        }

        boolean isEmpty() {
            return size == 0;
        }

        void forEach(Consumer<Node<T>> action) {
            for (Node<T> node : values) {
                if (node != null) {
                    action.accept(node);
                }
            }
        }

        private void put(String token, Node<T> node) {
            if ((size + 1) * 2 > keys.length) {
                String[] oldKeys = keys;
                Node<T>[] oldValues = values;
                keys = new String[oldKeys.length * 2];
                values = newNodes(oldKeys.length * 2);
                size = 0;
                for (int i = 0; i < oldKeys.length; i++) {
                    if (oldKeys[i] != null) {
                        put(oldKeys[i], oldValues[i]);
                    }
                }
            }
            int mask = keys.length - 1;
            int i = spread(token.hashCode()) & mask;
            while (keys[i] != null) {
                i = (i + 1) & mask;
            }
            keys[i] = token;
            values[i] = node;
            size++;
        }

        private static int spread(int hash) {
            return hash ^ (hash >>> 16);
        }
    }

    private static final class Node<T> {
        private Children<T> children;
        private Node<T> singleLevel;
        /** Selectors ending here: topics with exactly the tokens of the path */
        private HandlerBucket<T> terminal;
        /** Selectors ending with "/*" here, or a bare "*" at the root */
        private HandlerBucket<T> multiLevel;

        boolean isEmpty() {
            return (children == null || children.isEmpty()) && singleLevel == null
                    && terminal == null && multiLevel == null;
        }
    }

    private final Node<T> root = new Node<>();

    /**
     * @param selector a wildcard selector
     * @return the bucket for the selector, created if needed
     */
    HandlerBucket<T> bucket(EventSelector selector) {
        String[] tokens = filterTokens(selector);
        Node<T> node = root;
        for (String token : tokens) {
            if ("+".equals(token)) {
                if (node.singleLevel == null) {
                    node.singleLevel = new Node<>();
                }
                node = node.singleLevel;
            } else {
                if (node.children == null) {
                    node.children = new Children<>();
                }
                node = node.children.computeIfAbsent(token);
            }
        }
        if (isMultiLevel(selector)) {
            if (node.multiLevel == null) {
                node.multiLevel = new HandlerBucket<>();
            }
            return node.multiLevel;
        }
        if (node.terminal == null) {
            node.terminal = new HandlerBucket<>();
        }
        return node.terminal;
    }

    /**
     * @param selector a wildcard selector
     * @return the bucket for the selector, or null if there is none
     */
    HandlerBucket<T> existing(EventSelector selector) {
        Node<T> node = find(filterTokens(selector));
        if (node == null) {
            return null;
        }
        return isMultiLevel(selector) ? node.multiLevel : node.terminal;
    }

    /**
     * Remove the bucket of the selector if it holds no handler, and the nodes
     * left with nothing below them
     *
     * @param selector a wildcard selector
     */
    void removeIfEmpty(EventSelector selector) {
        removeIfEmpty(root, filterTokens(selector), 0, isMultiLevel(selector));
    }

    private boolean removeIfEmpty(Node<T> node, String[] tokens, int i, boolean multiLevel) {
        if (i == tokens.length) {
            if (multiLevel && node.multiLevel != null && node.multiLevel.isEmpty()) {
                node.multiLevel = null;
            } else if (!multiLevel && node.terminal != null && node.terminal.isEmpty()) {
                node.terminal = null;
            }
        } else if ("+".equals(tokens[i])) {
            if (node.singleLevel != null && removeIfEmpty(node.singleLevel, tokens, i + 1, multiLevel)) {
                node.singleLevel = null;
            }
        } else if (node.children != null) {
            Node<T> child = node.children.get(tokens[i]);
            if (child != null && removeIfEmpty(child, tokens, i + 1, multiLevel)) {
                node.children.remove(tokens[i]);
            }
        }
        return node != root && node.isEmpty();
    }

    /**
     * Find the buckets whose selectors match the topic. The topic is walked by
     * token offsets, and the list is only created when a bucket is found.
     *
     * @param topic the topic of the event
     * @return the buckets, or null if there are none
     */
    List<HandlerBucket<T>> collect(String topic) {
        return collect(root, topic, 0, null);
    }

    /** {@code start} is the offset of the next token, or past the end when there is none */
    private List<HandlerBucket<T>> collect(Node<T> node, String topic, int start, List<HandlerBucket<T>> out) {
        int length = topic.length();
        if (start > length) {
            return node.terminal == null ? out : add(out, node.terminal);
        }
        // A multi-level wildcard needs at least one more token, which there is
        if (node.multiLevel != null) {
            out = add(out, node.multiLevel);
        }
        int end = topic.indexOf('/', start);
        if (end < 0) {
            end = length;
        }
        if (node.children != null) {
            Node<T> child = node.children.get(topic, start, end);
            if (child != null) {
                out = collect(child, topic, end + 1, out);
            }
        }
        if (node.singleLevel != null) {
            out = collect(node.singleLevel, topic, end + 1, out);
        }
        return out;
    }

    private static <T> List<HandlerBucket<T>> add(List<HandlerBucket<T>> out, HandlerBucket<T> bucket) {
        if (out == null) {
            out = new ArrayList<>(4);
        }
        out.add(bucket);
        return out;
    }

    void forEachBucket(Consumer<HandlerBucket<T>> action) {
        forEachBucket(root, action);
    }

    private void forEachBucket(Node<T> node, Consumer<HandlerBucket<T>> action) {
        if (node.terminal != null) {
            action.accept(node.terminal);
        }
        if (node.multiLevel != null) {
            action.accept(node.multiLevel);
        }
        if (node.children != null) {
            node.children.forEach(c -> forEachBucket(c, action));
        }
        if (node.singleLevel != null) {
            forEachBucket(node.singleLevel, action);
        }
    }

    private Node<T> find(String[] tokens) {
        Node<T> node = root;
        for (int i = 0; node != null && i < tokens.length; i++) {
            node = "+".equals(tokens[i]) ? node.singleLevel
                    : node.children == null ? null : node.children.get(tokens[i]);
        }
        return node;
    }

    private static boolean isMultiLevel(EventSelector selector) {
        return selector.getTopicFilter().endsWith("*");
    }

    /** The tokens of the filter before any trailing multi-level wildcard */
    private static String[] filterTokens(EventSelector selector) {
        String filter = selector.getTopicFilter();
        if ("*".equals(filter)) {
            return new String[0];
        }
        if (filter.endsWith("/*")) {
            filter = filter.substring(0, filter.length() - 2);
        }
        return filter.split("/");
    }
}
