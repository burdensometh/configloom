package configloom;

import configloom.catalog.ContextKey;
import configloom.catalog.TenantKey;
import configloom.release.StorageAudit;

import java.io.IOException;
import java.nio.file.Path;

public final class StorageMain {
    private StorageMain() {}

    public static void main(String[] args) {
        try {
            if (args.length == 0 || args[0].equals("--help")) {
                System.out.print("""
                        java -cp build/configloom.jar configloom.StorageMain verify PROPERTIES [DATA_PATH]
                        java -cp build/configloom.jar configloom.StorageMain document PROPERTIES DATA_PATH TENANT ENV APP REVISION
                        java -cp build/configloom.jar configloom.StorageMain migrate PROPERTIES [DATA_PATH]
                        """);
                return;
            }
            System.out.println(Json.stringify(execute(args)));
        } catch (Problem | IllegalArgumentException usage) {
            System.err.println(usage.getMessage());
            System.exit(2);
        } catch (IOException failure) {
            System.err.println(failure.getMessage());
            System.exit(1);
        }
    }

    private static Object execute(String[] args) throws IOException {
        return switch (args[0]) {
            case "verify" -> {
                if (args.length < 2 || args.length > 3) throw new IllegalArgumentException("invalid verify arguments");
                yield StorageAudit.verify(settings(args)).json();
            }
            case "document" -> {
                if (args.length != 7) throw new IllegalArgumentException("invalid document arguments");
                var context = new ContextKey(new TenantKey(args[3]), args[4], args[5]);
                long revision = Long.parseLong(args[6]);
                if (revision < 0) throw new IllegalArgumentException("negative revision");
                yield StorageAudit.document(settings(args), context, revision).json();
            }
            case "migrate" -> {
                if (args.length < 2 || args.length > 3) throw new IllegalArgumentException("invalid migrate arguments");
                yield configloom.release.StorageMigration.migrate(settings(args), Boundary.NONE).json();
            }
            default -> throw new IllegalArgumentException("unknown storage command");
        };
    }

    private static Settings settings(String[] args) throws IOException {
        Settings source = Settings.load(Path.of(args[1]));
        return args.length == 2 ? source : new Settings(source.host(), source.port(), Path.of(args[2]), source.catalog(),
                source.bodyLimit(), source.documentLimit(), source.workerLimit(), source.waiterLimit(), source.pollLimitMs());
    }
}
