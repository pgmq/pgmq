SET LOCAL search_path = pg_catalog, pg_temp;

CREATE OR REPLACE FUNCTION pgmq.read(
    queue_name TEXT,
    vt INTEGER,
    qty INTEGER,
    conditional JSONB DEFAULT '{}'
)
RETURNS SETOF pgmq.message_record AS $$
DECLARE
    sql TEXT;
    qtable TEXT := pgmq.format_table_name(queue_name, 'q'::pg_catalog.text);
BEGIN
    sql := FORMAT(
        $QUERY$
        WITH cte AS
        (
            SELECT msg_id
            FROM pgmq.%I
            -- Check the vt index once. Keep the ordered claim independent
            -- of how many visible rows the planner expects.
            WHERE EXISTS (SELECT 1 FROM pgmq.%1$I WHERE vt <= $2)
              AND vt <= clock_timestamp() AND CASE
                WHEN %L != '{}'::jsonb THEN (message @> %2$L)::integer
                ELSE 1
            END = 1
            ORDER BY msg_id ASC
            LIMIT $1
            FOR UPDATE SKIP LOCKED
        )
        UPDATE pgmq.%I m
        SET
            last_read_at = clock_timestamp(),
            vt = clock_timestamp() + %L,
            read_ct = read_ct + 1
        FROM cte
        WHERE m.msg_id = cte.msg_id
        RETURNING m.msg_id, m.read_ct, m.enqueued_at, m.last_read_at, m.vt, m.message, m.headers;
        $QUERY$,
        qtable, conditional, qtable, pg_catalog.make_interval(secs => vt)
    );
    RETURN QUERY EXECUTE sql USING qty, clock_timestamp();
END;
$$ LANGUAGE plpgsql SET search_path = pg_catalog, pg_temp;
