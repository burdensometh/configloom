package configloom.store;

import java.nio.file.Files;
import java.nio.file.Path;

/**
 * On-disk storage generation of a data root. V1 keeps the full tenant material in every
 * revision frame; V2 stores scope layers once and references them by content digest.
 */
public enum StoreLayout {
    V1,
    V2;

    /**
     * Determines the layout of an existing data directory, or null when the directory holds
     * no format signal at all and may be initialized as either generation. The v2 commit
     * marker wins over every other file because it is only written after the v2 journals are
     * durable. A v1 journal without its marker belongs to a v1 initialization that stopped
     * early; v2 journals without their marker belong to an interrupted v2 initialization.
     */
    public static StoreLayout detect(Path directory) {
        if (Files.exists(directory.resolve("storage.v2"))) return V2;
        if (Files.exists(directory.resolve("storage.v1"))) return V1;
        if (Files.exists(directory.resolve("revisions.v1.log"))) return V1;
        if (Files.exists(directory.resolve("revisions.v2.log"))) return V2;
        if (Files.exists(directory.resolve("layers.v2.log"))) return V2;
        return null;
    }

    public String property() {
        return name().toLowerCase(java.util.Locale.ROOT);
    }
}
