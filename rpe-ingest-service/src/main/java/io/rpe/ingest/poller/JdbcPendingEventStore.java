package io.rpe.ingest.poller;

import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Repository;
import org.springframework.transaction.support.TransactionTemplate;

import java.sql.Timestamp;
import java.time.Instant;
import java.util.List;
import java.util.function.Consumer;

/**
 * PostgreSQL side of the poller. {@code pg_try_advisory_xact_lock} is released automatically at commit or
 * rollback, so a crashed instance cannot leave the lock held; a second instance simply skips the cycle.
 */
@Repository
public class JdbcPendingEventStore implements PendingEventStore {

    /**
     * Arbitrary constant; must stay unique among advisory locks taken on this database.
     */
    private static final long PUBLISHER_LOCK_KEY = 7_331_001L;

    private static final String SCAN = """
            SELECT id, account_id, payload::text AS payload, received_at, traceparent, tracestate
            FROM ingest.inbox
            WHERE status = 'PENDING' AND received_at <= ?
            ORDER BY received_at, id
            LIMIT ?
            """;

    private static final String MARK = """
            UPDATE ingest.inbox SET status = 'PUBLISHED', published_at = ?
            WHERE id = ? AND status = 'PENDING'
            """;

    /**
     * min() is an O(1) probe of the partial index; count() is O(backlog), hence the poller's throttle.
     */
    private static final String STATS = """
            SELECT count(*) AS pending, min(received_at) AS oldest
            FROM ingest.inbox
            WHERE status = 'PENDING'
            """;

    private final JdbcTemplate jdbc;
    private final TransactionTemplate tx;

    public JdbcPendingEventStore(JdbcTemplate jdbc, TransactionTemplate tx) {
        this.jdbc = jdbc;
        this.tx = tx;
    }

    @Override
    public PendingStats pendingStats() {
        return jdbc.queryForObject(STATS, (rs, n) -> {
            Timestamp oldest = rs.getTimestamp("oldest");
            return new PendingStats(rs.getLong("pending"), oldest == null ? null : oldest.toInstant());
        });
    }

    @Override
    public boolean inPublisherTransaction(Consumer<Batch> work) {
        return Boolean.TRUE.equals(tx.execute(status -> {
            Boolean locked =
                    jdbc.queryForObject("SELECT pg_try_advisory_xact_lock(?)", Boolean.class, PUBLISHER_LOCK_KEY);
            if (!Boolean.TRUE.equals(locked)) {
                return false;
            }
            work.accept(new Batch() {
                @Override
                public List<PendingEvent> next(Instant cutoff, int limit) {
                    return jdbc.query(SCAN,
                            (rs, n) -> new PendingEvent(rs.getLong("id"),
                                    rs.getString("account_id"),
                                    rs.getString("payload"),
                                    rs.getTimestamp("received_at").toInstant(),
                                    rs.getString("traceparent"),
                                    rs.getString("tracestate")),
                            Timestamp.from(cutoff),
                            limit);
                }

                @Override
                public void markPublished(long id, Instant publishedAt) {
                    int rows = jdbc.update(MARK, Timestamp.from(publishedAt), id);
                    if (rows != 1) {
                        // Invariant break: only this poller moves PENDING rows under the lock
                        throw new IllegalStateException("inbox row " + id + " not PENDING at mark; rows=" + rows);
                    }
                }
            });
            return true;
        }));
    }
}
