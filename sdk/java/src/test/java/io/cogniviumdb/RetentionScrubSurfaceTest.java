package io.cogniviumdb;

import java.lang.reflect.Method;

/** Positive public-surface contract also executed against the actual old classes. */
public final class RetentionScrubSurfaceTest {
    private RetentionScrubSurfaceTest() {}
    public static void main(String[] arguments) {
        int count = 0;
        for (Method method : CogniviumClient.class.getMethods()) {
            if ("scrubRetentionGeneration".equals(method.getName())) { count++; }
        }
        if (count != 6) { throw new AssertionError("missing six explicit fresh scrub overloads"); }
        System.out.println("PASS scrub-public-surface");
    }
}
