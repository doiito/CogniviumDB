package io.cogniviumdb;

import java.io.IOException;

/** A client-owned, thread-safe transport. Never retry, redirect or negotiate authentication.
 * Implementations must honor the request's absolute deadline and response byte limit. */
public interface HttpTransport extends AutoCloseable {
    TransportResponse exchange(TransportRequest request) throws IOException, ClientException;

    /** Idempotently release idle resources and cancel in-flight exchanges. */
    @Override void close();
}
