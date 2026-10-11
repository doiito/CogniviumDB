package io.cogniviumdb;

/** Successful revocation and actual ownership release, not rollback of a commit. */
public final class RetentionCatchUpCancelled {
    RetentionCatchUpCancelled() {}
    public boolean released() { return true; }
}
