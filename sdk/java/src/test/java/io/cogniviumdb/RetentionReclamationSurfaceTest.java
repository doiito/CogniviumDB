package io.cogniviumdb;

import java.lang.reflect.Method;

/** The same positive contract must fail against the previous public Client. */
public final class RetentionReclamationSurfaceTest {
    private RetentionReclamationSurfaceTest() {}
    public static void main(String[] arguments) {
        for (String name : new String[] {"planRetentionReclamation", "reclaimRetentionGenerations", "discardFailedRetentionGenerations"}) {
            int count = 0;
            for (Method method : CogniviumClient.class.getMethods()) {
                if (name.equals(method.getName())) { count++; }
            }
            if (count != 2) { throw new AssertionError("missing two explicit overloads: " + name); }
        }
        System.out.println("PASS reclamation-public-surface");
    }
}
