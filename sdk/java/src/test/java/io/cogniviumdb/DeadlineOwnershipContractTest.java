package io.cogniviumdb;

import java.net.Socket;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import static io.cogniviumdb.TransportTestSupport.*;

public final class DeadlineOwnershipContractTest {
    private DeadlineOwnershipContractTest() {}
    public static void main(String[] arguments) throws Exception {
        check("deadline-aborts-raw-not-tls-wrapper", () -> ownership(false));
        check("cancel-aborts-raw-not-tls-wrapper", () -> ownership(true));
        check("finished-guard-does-not-close-reused-socket", () -> {
            Probe raw = new Probe(); Probe wrapper = new Probe();
            try (TransportDeadline guard = new TransportDeadline(System.nanoTime() + 30000000L)) {
                guard.attach(raw); guard.attach(wrapper); guard.finish(); Thread.sleep(50L);
                equal(0,raw.closes.get()); equal(0,wrapper.closes.get());
            }
        });
    }
    private static void ownership(boolean cancel) throws Exception {
        Probe raw = new Probe(); Probe wrapper = new Probe();
        try (TransportDeadline guard = new TransportDeadline(System.nanoTime() + 30000000L)) {
            guard.attach(raw); guard.attach(wrapper);
            if (cancel) { guard.cancel(); }
            if (!raw.closed.await(300L,TimeUnit.MILLISECONDS)) {
                throw new AssertionError("underlying TCP was not aborted; wrapper closes=" + wrapper.closes.get());
            }
            equal(1,raw.closes.get()); equal(0,wrapper.closes.get());
        }
    }
    private static final class Probe extends Socket {
        final AtomicInteger closes = new AtomicInteger(); final CountDownLatch closed = new CountDownLatch(1);
        @Override public void shutdownInput() { /* Provider wrapper may have locks; never rely on these. */ }
        @Override public void shutdownOutput() { /* Ditto. */ }
        @Override public void close() { closes.incrementAndGet(); closed.countDown(); }
    }
}
