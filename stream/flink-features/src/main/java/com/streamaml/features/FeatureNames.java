package com.streamaml.features;

import java.io.BufferedReader;
import java.io.IOException;
import java.io.InputStream;
import java.io.InputStreamReader;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

/**
 * The ordered feature names of spec version 1. The list is not retyped in Java: the build copies
 * {@code features/feature_names_v1.txt} onto the classpath, so Python, Spark and Flink read one file
 * (features/expand.py generates it from spec.yaml).
 */
public final class FeatureNames {

    public static final int SPEC_VERSION = 1;
    private static final String RESOURCE = "/feature_names_v1.txt";
    private static final List<String> V1 = load();
    private static final Map<String, Integer> INDEX = index(V1);

    private FeatureNames() {}

    /** All names, in vector order. Unmodifiable. */
    public static List<String> v1() {
        return V1;
    }

    /** Position of {@code name} in the vector; throws for an unknown name. */
    public static int indexOf(String name) {
        Integer i = INDEX.get(name);
        if (i == null) {
            throw new IllegalArgumentException("unknown feature name: " + name);
        }
        return i;
    }

    private static List<String> load() {
        try (InputStream in = FeatureNames.class.getResourceAsStream(RESOURCE)) {
            if (in == null) {
                throw new IllegalStateException(RESOURCE + " is not on the classpath");
            }
            BufferedReader reader = new BufferedReader(new InputStreamReader(in, StandardCharsets.UTF_8));
            List<String> names = new ArrayList<>();
            String line;
            while ((line = reader.readLine()) != null) {
                String name = line.strip();
                if (!name.isEmpty()) {
                    names.add(name);
                }
            }
            return Collections.unmodifiableList(names);
        } catch (IOException e) {
            throw new IllegalStateException("cannot read " + RESOURCE, e);
        }
    }

    private static Map<String, Integer> index(List<String> names) {
        Map<String, Integer> map = new HashMap<>();
        for (int i = 0; i < names.size(); i++) {
            if (map.put(names.get(i), i) != null) {
                throw new IllegalStateException("duplicate feature name " + names.get(i));
            }
        }
        return map;
    }
}
