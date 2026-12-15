package io.cogniviumdb;

import java.lang.reflect.Method;

/** Reflection counterexample runs against the actual old classes. */
public final class RetentionSwitchSurfaceTest {
    private RetentionSwitchSurfaceTest() {}
    public static void main(String[] arguments) {
        for (String name : new String[] {"activateRetentionGeneration", "rollbackRetentionGeneration"}) {
            int overloads = 0;
            for (Method method : CogniviumClient.class.getMethods()) {
                if (name.equals(method.getName())) { overloads++; }
            }
            if (overloads != 4) { throw new AssertionError("missing four explicit switch overloads: " + name); }
        }
        System.out.println("PASS switch-public-surface");
    }
}
