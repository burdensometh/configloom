package configloom.store;

import configloom.release.Revision;

import java.io.IOException;

/**
 * Append-only durable sink for committed revisions. Implementations differ in how much
 * material each frame repeats, never in commit semantics: once append returns, the
 * revision is forced to storage and survives a process cut.
 */
public interface RevisionLog {
    void append(Revision revision) throws IOException;
}
