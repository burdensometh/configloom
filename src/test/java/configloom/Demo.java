package configloom;

import configloom.catalog.Scope;
import configloom.observe.SubscriberKey;
import configloom.store.AppliedFile;
import configloom.transport.ConfigClient;
import configloom.transport.WatchingClient;

import java.net.URI;
import java.nio.file.Path;
import java.util.List;

import static configloom.Support.*;

public final class Demo {
    private Demo() {}

    public static void main(String[] args) throws Exception {
        URI origin = URI.create(args[0]);
        URI left = URI.create(args[1]);
        URI right = URI.create(args[2]);
        Path files = Path.of(args[3]);
        var east = new SubscriberKey(EAST, "api");
        var west = new SubscriberKey(WEST, "api");
        var eastLocal = new AppliedFile(files.resolve("east.json"), east, API);
        var westLocal = new AppliedFile(files.resolve("west.json"), west, WEST_API);
        ConfigClient.Delivery offered;
        try (var admin = new ConfigClient(origin); var frontA = new ConfigClient(left);
             var frontB = new ConfigClient(right)) {
            var first = publish(admin, EAST, 0, "new-east", edit(Scope.tenant(), "timeout", 10),
                    edit(Scope.environment("prod"), "timeout", 20), template(Scope.tenant(), "timeout.text", "ms={{timeout}}"),
                    edit(Scope.tenant(), "flag", true), operation(Scope.application(API), "flag", "MASK"));
            var other = publish(admin, WEST, 0, "new-west", edit(Scope.tenant(), "timeout", 45));
            System.out.printf("activated east=%d west=%d%n", first.activation().revision(), other.activation().revision());
            new WatchingClient(frontA, east, API, eastLocal).applyNext(0).orElseThrow();
            new WatchingClient(frontB, west, WEST_API, westLocal).applyNext(0).orElseThrow();
            equal(45L, Json.integer(value(westLocal.read().document(), "timeout")));
            equal(false, field(eastLocal.read().document(), "flag").get("present"));

            publish(admin, EAST, 1, "same-value", edit(Scope.application(API), "timeout", 20));
            try (var disconnected = new ConfigClient(left)) {
                offered = disconnected.poll(east, 0).orElseThrow();
                check(eastLocal.apply(offered), "expected local apply before disconnect");
                System.out.printf("applied-before-ack revision=%d source=%s token=%s%n", offered.offer().revision(),
                        winner(offered.document(), "timeout"), offered.offer().token());
            }
            publish(admin, EAST, 2, "offline", edit(Scope.tenant(), "mode", "maintenance"));
            var receipt = admin.revoke(EAST, 3, "back", 1);
            equal(4L, receipt.activation().revision());
            reject("HEAD_CHANGED", () -> admin.revoke(EAST, 2, "stale", 1));
            System.out.printf("revoke revision=%d target=%d while applied-cursor=%d%n",
                    receipt.activation().revision(), receipt.activation().targetRevision(),
                    admin.state(east).cursor().applied().revision());

            var watcher = new WatchingClient(frontB, east, API, eastLocal);
            var replay = watcher.applyNext(0).orElseThrow();
            equal(offered.offer(), replay.delivery().offer());
            equal(false, replay.changedLocalSnapshot());
            var follow = watcher.applyNext(0).orElseThrow();
            equal(4L, follow.delivery().offer().revision());
            equal("ENVIRONMENT", winner(follow.delivery().document(), "timeout"));
            check(watcher.applyNext(0).isEmpty(), "expected current snapshot");
            check(frontB.poll(west, 0).isEmpty(), "tenant state crossed");
            System.out.printf("reconnected offer=%d then=%d current-value=%d source=%s west-cursor=%d%n",
                    replay.delivery().offer().revision(), follow.delivery().offer().revision(),
                    Json.integer(value(follow.delivery().document(), "timeout")),
                    winner(follow.delivery().document(), "timeout"), frontB.state(west).cursor().applied().revision());

            var contracted = admin.registerContract(EAST, List.of(
                    rule(Scope.tenant(), "timeout", "REQUIRED", "NUMBER", 1, 1000)));
            var contractBody = Json.map(contracted.get("contract"));
            System.out.printf("contract version=%s rules=%d replayed=%s%n",
                    contractBody.get("version"), Json.array(contractBody.get("rules")).size(), contracted.get("replayed"));
            String excessive = admin.draft(EAST, 4, List.of(edit(Scope.environment("prod"), "timeout", 5000)));
            var denied = Json.map(Json.array(admin.preview(EAST, excessive).get("issues")).getFirst());
            var detail = Json.map(denied.get("explanation"));
            System.out.printf("contract-denied context=%s code=%s actual=%s source=%s%n",
                    Json.map(denied.get("context")).get("app"), detail.get("code"),
                    Json.stringify(detail.get("actual")),
                    Json.string(Json.map(Json.map(Json.map(detail.get("source")).get("winner")).get("scope")).get("kind")));
            reject("CONTRACT_VIOLATION", () -> admin.publish(EAST, 4, "excessive", excessive));
            equal(4L, admin.head(EAST));
            var bounded = publish(admin, EAST, 4, "bounded", edit(Scope.environment("prod"), "timeout", 30));
            System.out.printf("contract-adjudicated revision=%d contractVersion=%d%n",
                    bounded.activation().revision(), bounded.activation().contract().version());
        }
        System.out.println("DEMO PASS");
    }
}
