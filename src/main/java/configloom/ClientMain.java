package configloom;

import configloom.catalog.ContextKey;
import configloom.catalog.TenantKey;
import configloom.Json;
import configloom.observe.SubscriberKey;
import configloom.store.AppliedFile;
import configloom.transport.ConfigClient;
import configloom.transport.WatchingClient;

import java.net.URI;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Arrays;
import java.util.Map;

public final class ClientMain {
    private ClientMain() {}

    public static void main(String[] args) {
        try {
            run(args);
        } catch (ConfigClient.Rejected rejected) {
            System.err.println(Json.stringify(Json.object("error", rejected.code(), "status", rejected.status(),
                    "message", rejected.getMessage(), "detail", rejected.detail())));
            System.exit(1);
        } catch (IllegalArgumentException bad) {
            System.err.println(bad.getMessage());
            System.exit(2);
        } catch (InterruptedException interrupted) {
            Thread.currentThread().interrupt();
            System.exit(130);
        } catch (java.io.IOException failure) {
            System.err.println(failure.getMessage());
            System.exit(1);
        }
    }

    private static void run(String[] args) throws java.io.IOException, InterruptedException {
        if (args.length == 0 || args[0].equals("--help")) {
            System.out.print("""
                    java -cp build/configloom.jar configloom.ClientMain ORIGIN COMMAND [ARGS]
                      health | metrics
                      head TENANT
                      history TENANT FROM LIMIT
                      draft TENANT BASE EDIT_ARRAY_JSON_FILE
                      preview TENANT DRAFT
                      activate TENANT EXPECTED_HEAD REQUEST_KEY DRAFT
                      revoke TENANT EXPECTED_HEAD REQUEST_KEY TARGET
                      get TENANT ENV APP [REVISION]
                      explain TENANT ENV APP KEY [REVISION]
                      state TENANT SUBSCRIBER
                      watch-once TENANT ENV APP SUBSCRIBER APPLIED_FILE [WAIT_MS]
                      watch-catch-up TENANT ENV APP SUBSCRIBER APPLIED_FILE ORIGIN [WAIT_MS]
                    """);
            return;
        }
        if (args.length < 2) throw new IllegalArgumentException("expected ORIGIN and COMMAND");
        try (var client = new ConfigClient(URI.create(args[0]))) {
            String[] rest = Arrays.copyOfRange(args, 2, args.length);
            Object result = execute(client, args[1], rest);
            System.out.println(Json.stringify(result));
        }
    }

    private static Object execute(ConfigClient client, String op, String[] args)
            throws java.io.IOException, InterruptedException {
        return switch (op) {
            case "health", "metrics" -> {
                arity(args, 0, 0);
                yield op.equals("health") ? client.health() : client.metrics();
            }
            case "head" -> {
                arity(args, 1, 1);
                yield Json.object("head", client.head(tenant(args)));
            }
            case "history" -> {
                arity(args, 3, 3);
                yield client.history(tenant(args), number(args[1]), Math.toIntExact(number(args[2])))
                        .stream().map(value -> value.json()).toList();
            }
            case "draft" -> {
                arity(args, 3, 3);
                try (var source = Files.newInputStream(Path.of(args[2]))) {
                    byte[] edits = source.readNBytes(4 * 1024 * 1024 + 1);
                    if (edits.length > 4 * 1024 * 1024) throw new IllegalArgumentException("edit file too large");
                    String draft = client.draft(tenant(args), number(args[1]), Json.array(Json.parse(edits)));
                    yield Json.object("draft", draft);
                }
            }
            case "preview" -> {
                arity(args, 2, 2);
                yield client.preview(tenant(args), args[1]);
            }
            case "activate", "revoke" -> {
                arity(args, 4, 4);
                var result = op.equals("activate")
                        ? client.publish(tenant(args), number(args[1]), args[2], args[3])
                        : client.revoke(tenant(args), number(args[1]), args[2], number(args[3]));
                yield Json.object("activation", result.activation().json(), "replayed", result.replayed());
            }
            case "get" -> {
                arity(args, 3, 4);
                yield client.effective(context(args), args.length == 4 ? number(args[3]) : null, null)
                        .document().orElseThrow().json();
            }
            case "explain" -> {
                arity(args, 4, 5);
                yield client.explain(context(args), args.length == 5 ? number(args[4]) : null, args[3]);
            }
            case "state" -> {
                arity(args, 2, 2);
                yield client.state(new SubscriberKey(tenant(args), args[1])).json();
            }
            case "watch-once" -> {
                arity(args, 5, 6);
                yield watch(client, args);
            }
            case "watch-catch-up" -> {
                arity(args, 6, 7);
                yield watch(client, args, number(args[5]), args.length == 7 ? number(args[6]) : 0);
            }
            default -> throw new IllegalArgumentException("unknown command " + op);
        };
    }

    private static Map<String, Object> watch(ConfigClient client, String[] args)
            throws java.io.IOException, InterruptedException {
        var context = context(args);
        var key = new SubscriberKey(context.tenant(), args[3]);
        var file = new AppliedFile(Path.of(args[4]), key, context);
        var watcher = new WatchingClient(client, key, context, file);
        var result = watcher.applyNext(args.length == 6 ? number(args[5]) : 0);
        return watchResult(result);
    }

    private static Map<String, Object> watch(ConfigClient client, String[] args, long origin, long waitMs)
            throws java.io.IOException, InterruptedException {
        var context = context(args);
        var key = new SubscriberKey(context.tenant(), args[3]);
        var file = new AppliedFile(Path.of(args[4]), key, context);
        var watcher = WatchingClient.catchUp(client, key, context, file, origin);
        return watchResult(watcher.applyNext(waitMs));
    }

    private static Map<String, Object> watchResult(java.util.Optional<WatchingClient.Applied> result) {
        if (result.isEmpty()) return Json.object("status", "unchanged");
        var applied = result.orElseThrow();
        return Json.object("status", "applied", "localWrite", applied.changedLocalSnapshot(),
                "offer", applied.delivery().offer().json(), "cursor", applied.receipt().cursor().json());
    }

    private static TenantKey tenant(String[] args) {
        return new TenantKey(args[0]);
    }

    private static ContextKey context(String[] args) {
        return new ContextKey(tenant(args), args[1], args[2]);
    }

    private static void arity(String[] args, int minimum, int maximum) {
        if (args.length < minimum || args.length > maximum) throw new IllegalArgumentException("wrong arguments; use --help");
    }

    private static long number(String argument) {
        long number = Long.parseLong(argument);
        if (number < 0) throw new IllegalArgumentException("expected nonnegative decimal integer");
        return number;
    }
}
