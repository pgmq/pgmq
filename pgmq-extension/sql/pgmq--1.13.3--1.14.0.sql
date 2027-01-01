-- Extension scripts normally run with pgmq before pg_catalog. A queue creator
-- can add functions in pgmq, so keep the upgrade itself on a trusted path.
SET LOCAL search_path = pg_catalog, pg_temp;

-- Add pgmq.read_with_vt_lower_bound() and the pgmq.vt_lower_bound() helper: an opt-in
-- read that reads messages with the lowest vt first and ignores messages with a vt below a
-- caller-supplied bound. Existing functions are unchanged.

-- read_with_vt_lower_bound
-- reads a number of messages from a queue, setting a visibility timeout on them,
-- while ignoring every message whose vt is older than vt_lower_bound.
CREATE FUNCTION pgmq.read_with_vt_lower_bound(
    queue_name TEXT,
    vt INTEGER,
    qty INTEGER,
    vt_lower_bound TIMESTAMP WITH TIME ZONE,
    conditional JSONB DEFAULT '{}'
)
RETURNS SETOF pgmq.message_record AS $$
DECLARE
    sql TEXT;
    qtable TEXT := pgmq.format_table_name(queue_name, 'q'::pg_catalog.text);
    partitioned BOOLEAN;
BEGIN
    -- a NULL bound would match no rows, which looks like an empty queue
    IF vt_lower_bound IS NULL THEN
        RAISE EXCEPTION 'vt_lower_bound must not be NULL, use pgmq.read() to read without a lower bound';
    END IF;

    -- pg_catalog rather than pgmq.meta, so a consumer role does not need access to pgmq.meta
    SELECT c.relkind = 'p' INTO partitioned
    FROM pg_catalog.pg_class c
    JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace
    WHERE n.nspname = 'pgmq' AND c.relname = qtable;
    IF partitioned THEN
        RAISE EXCEPTION 'pgmq.read_with_vt_lower_bound does not support partitioned queues, use pgmq.read()';
    END IF;

    -- $3 is clock_timestamp() taken once per call. As a parameter the planner can use it as an
    -- index condition. Inline clock_timestamp() is volatile (filter only) and now() is the transaction start.
    sql := FORMAT(
        $QUERY$
        WITH cte AS
        (
            SELECT msg_id
            FROM pgmq.%I
            WHERE vt >= $2 AND vt <= $3 AND CASE
                WHEN %L != '{}'::jsonb THEN (message @> %2$L)::integer
                ELSE 1
            END = 1
            ORDER BY vt ASC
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
    RETURN QUERY EXECUTE sql USING qty, vt_lower_bound, clock_timestamp();
END;
$$ LANGUAGE plpgsql SET search_path = pg_catalog, pg_temp;

-- vt_lower_bound
-- computes a vt_lower_bound for pgmq.read_with_vt_lower_bound():
--   LEAST(min(vt) of the queue, clock_timestamp()) - margin
CREATE FUNCTION pgmq.vt_lower_bound(queue_name TEXT, margin INTERVAL)
RETURNS TIMESTAMP WITH TIME ZONE AS $$
DECLARE
    qtable TEXT := pgmq.format_table_name(queue_name, 'q'::pg_catalog.text);
    min_vt TIMESTAMP WITH TIME ZONE;
BEGIN
    IF margin IS NULL OR margin < INTERVAL '0' THEN
        RAISE EXCEPTION 'margin must not be NULL or negative';
    END IF;

    EXECUTE FORMAT('SELECT min(vt) FROM pgmq.%I', qtable) INTO min_vt;
    RETURN LEAST(min_vt, clock_timestamp()) - margin;
END;
$$ LANGUAGE plpgsql SET search_path = pg_catalog, pg_temp;
