package configloom;

import java.io.IOException;

@FunctionalInterface
public interface Boundary {
    enum Point {
        AFTER_OVERLAY,
        REVISION_BEFORE_FORCE,
        REVISION_AFTER_FORCE,
        CONTRACT_BEFORE_FORCE,
        CONTRACT_AFTER_FORCE,
        HEAD_BEFORE_NOTIFY,
        OFFER_AFTER_DURABLE,
        REGISTER_BEFORE_REPLACE,
        REGISTER_AFTER_REPLACE,
        ACK_BEFORE_REPLACE,
        ACK_AFTER_REPLACE,
        POLL_BEFORE_WAIT
    }

    Boundary NONE = point -> {};

    void at(Point point) throws IOException;
}
