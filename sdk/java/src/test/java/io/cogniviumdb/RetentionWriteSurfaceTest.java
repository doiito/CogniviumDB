package io.cogniviumdb;

import java.lang.reflect.Method;

/** Run against the actual old SDK before implementation, without missing-type compiler errors. */
public final class RetentionWriteSurfaceTest {
    private RetentionWriteSurfaceTest() {}
    public static void main(String[] arguments) {
        for (String name : new String[] {"registerRetentionGeneration", "buildRetentionGeneration", "failRetentionGeneration"}) {
            boolean found = false;
            for (Method method : CogniviumClient.class.getMethods()) {
                found |= name.equals(method.getName());
            }
            if (!found) { throw new AssertionError("missing explicit management method " + name); }
        }
        System.out.println("PASS management-public-surface");
    }
}
