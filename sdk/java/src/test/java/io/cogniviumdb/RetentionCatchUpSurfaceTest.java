package io.cogniviumdb;

import java.lang.reflect.Method;

/** Also run against the actual unchanged pre-implementation classes. */
public final class RetentionCatchUpSurfaceTest {
    private RetentionCatchUpSurfaceTest() {}
    public static void main(String[] arguments) {
        String[] names = {"catchUpRetentionGeneration", "retentionCatchUpStatus", "advanceRetentionCatchUpSession",
            "activateRetentionCatchUpSession", "rollbackRetentionCatchUpSession", "refreshRetentionCatchUpSession", "cancelRetentionCatchUpSession"};
        int[] expected = {2, 2, 2, 2, 2, 2, 2};
        for (int index = 0; index < names.length; index++) {
            int count = 0;
            for (Method method : CogniviumClient.class.getMethods()) {
                if (names[index].equals(method.getName())) { count++; }
            }
            if (count != expected[index]) { throw new AssertionError("missing explicit catch-up overloads: " + names[index]); }
        }
        System.out.println("PASS catch-up-public-surface");
    }
}
