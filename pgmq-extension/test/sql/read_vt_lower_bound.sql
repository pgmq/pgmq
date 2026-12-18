-- pgmq.read_with_vt_lower_bound() and pgmq.vt_lower_bound()
-- Unlike pgmq.read(), which picks the lowest msg_id first, the bounded read picks the lowest vt first
-- and skips every message whose vt is below the bound.

-- Stabilize output and ensure clean extension state
SET client_min_messages = warning;
DROP EXTENSION IF EXISTS pgmq CASCADE;
CREATE EXTENSION pgmq;
RESET client_min_messages;

-- Fixture used for several queues: three visible messages whose msg_id order and vt order differ
--   msg_id 1: vt 1 minute ago, msg_id 2: vt 3 minutes ago, msg_id 3: vt 2 minutes ago
SELECT pgmq.create('vt_bound_std');
SELECT pgmq.send('vt_bound_std', '{"n": 1}', clock_timestamp() - interval '1 minute');
SELECT pgmq.send('vt_bound_std', '{"n": 2}', clock_timestamp() - interval '3 minutes');
SELECT pgmq.send('vt_bound_std', '{"n": 3}', clock_timestamp() - interval '2 minutes');

SELECT pgmq.create('vt_bound_q');
SELECT pgmq.send('vt_bound_q', '{"n": 1}', clock_timestamp() - interval '1 minute');
SELECT pgmq.send('vt_bound_q', '{"n": 2}', clock_timestamp() - interval '3 minutes');
SELECT pgmq.send('vt_bound_q', '{"n": 3}', clock_timestamp() - interval '2 minutes');

-- THE DIFFERENCE FROM read(): read() picks the lowest msg_id first, the bounded read picks the lowest vt first
SELECT msg_id FROM pgmq.read('vt_bound_std', 30, 1);
SELECT msg_id FROM pgmq.read_with_vt_lower_bound('vt_bound_q', 30, 1, clock_timestamp() - interval '1 hour');
SELECT msg_id FROM pgmq.read_with_vt_lower_bound('vt_bound_q', 30, 1, clock_timestamp() - interval '1 hour');
SELECT msg_id FROM pgmq.read_with_vt_lower_bound('vt_bound_q', 30, 1, clock_timestamp() - interval '1 hour');

-- the vt set by those reads is 30 seconds ahead, so the messages are invisible again
SELECT count(*) FROM pgmq.read_with_vt_lower_bound('vt_bound_q', 30, 3, clock_timestamp() - interval '1 hour');
SELECT pgmq.drop_queue('vt_bound_std');
SELECT pgmq.drop_queue('vt_bound_q');

-- the returned rows have the same shape and bookkeeping as read()
SELECT pgmq.create('vt_bound_rec');
SELECT pgmq.send('vt_bound_rec', '{"n": 1}', '{"h": 1}', clock_timestamp() - interval '1 minute');
SELECT msg_id, read_ct, enqueued_at <= clock_timestamp() AS enqueued, last_read_at <= clock_timestamp() AS last_read,
       vt > clock_timestamp() + interval '25 seconds' AS vt_set, message, headers
  FROM pgmq.read_with_vt_lower_bound('vt_bound_rec', 30, 1, clock_timestamp() - interval '1 hour');
SELECT pgmq.drop_queue('vt_bound_rec');

-- a visible message with vt below the bound is not returned, until the bound is lowered
SELECT pgmq.create('vt_bound_cut');
SELECT pgmq.send('vt_bound_cut', '{"n": 1}', clock_timestamp() - interval '1 minute');
SELECT pgmq.send('vt_bound_cut', '{"n": 2}', clock_timestamp() - interval '3 minutes');
SELECT pgmq.send('vt_bound_cut', '{"n": 3}', clock_timestamp() - interval '2 minutes');

-- bound at 150 seconds ago: msg_id 2 (vt 3 minutes ago) is skipped
SELECT msg_id FROM pgmq.read_with_vt_lower_bound('vt_bound_cut', 0, 10, clock_timestamp() - interval '150 seconds')
 ORDER BY msg_id;
-- still there, still unread
SELECT msg_id, read_ct FROM pgmq.q_vt_bound_cut WHERE vt < clock_timestamp() - interval '150 seconds';
-- lower the bound and it is read
SELECT msg_id, read_ct FROM pgmq.read_with_vt_lower_bound('vt_bound_cut', 30, 10, clock_timestamp() - interval '10 minutes')
 WHERE message = '{"n": 2}';

-- qty limits the result, oldest vt first
SELECT pgmq.send('vt_bound_cut', '{"n": 4}', clock_timestamp() - interval '4 minutes');
SELECT msg_id FROM pgmq.read_with_vt_lower_bound('vt_bound_cut', 0, 1, clock_timestamp() - interval '1 hour');
SELECT pgmq.drop_queue('vt_bound_cut');

-- messages that are not visible yet are not returned, whatever the bound
SELECT pgmq.create('vt_bound_future');
SELECT pgmq.send('vt_bound_future', '{"n": 1}', 60);
SELECT count(*) FROM pgmq.read_with_vt_lower_bound('vt_bound_future', 30, 10, clock_timestamp() - interval '1 hour');
SELECT pgmq.drop_queue('vt_bound_future');

-- a message sent earlier in the same transaction is visible: the upper end of the scan is the time of
-- the call, not now() (the start of the transaction)
SELECT pgmq.create('vt_bound_txn');
BEGIN;
SELECT pg_sleep(0.01) AS slept \gset
SELECT pgmq.send('vt_bound_txn', '{"n": 1}');
SELECT msg_id FROM pgmq.read_with_vt_lower_bound('vt_bound_txn', 30, 1, clock_timestamp() - interval '1 hour');
COMMIT;
SELECT pgmq.drop_queue('vt_bound_txn');

-- conditional filtering works as in read()
SELECT pgmq.create('vt_bound_cond');
SELECT pgmq.send('vt_bound_cond', '{"kind": "a"}', clock_timestamp() - interval '2 minutes');
SELECT pgmq.send('vt_bound_cond', '{"kind": "b"}', clock_timestamp() - interval '1 minute');
SELECT message FROM pgmq.read_with_vt_lower_bound('vt_bound_cond', 30, 10, clock_timestamp() - interval '1 hour', '{"kind": "b"}');
SELECT pgmq.drop_queue('vt_bound_cond');

-- vt_lower_bound is required
DO $$
BEGIN
    PERFORM * FROM pgmq.read_with_vt_lower_bound('vt_bound_none', 30, 1, NULL);
EXCEPTION WHEN raise_exception THEN
    RAISE NOTICE '%', SQLERRM;
END
$$;

-- partitioned queues are not supported, they have no vt index
SET client_min_messages = warning;
CREATE EXTENSION IF NOT EXISTS pg_partman;
RESET client_min_messages;
SELECT pgmq.create_partitioned('vt_bound_part');
DO $$
BEGIN
    PERFORM * FROM pgmq.read_with_vt_lower_bound('vt_bound_part', 30, 1, clock_timestamp() - interval '1 hour');
EXCEPTION WHEN raise_exception THEN
    RAISE NOTICE '%', SQLERRM;
END
$$;
SELECT pgmq.drop_queue('vt_bound_part');

-- a consumer role with access to its queue table only, and not to pgmq.meta, can read like with read()
SELECT pgmq.create('vt_bound_role');
SELECT pgmq.send('vt_bound_role', '{"n": 1}', clock_timestamp() - interval '1 minute');
CREATE ROLE pgmq_test_vt_bound_consumer;
GRANT USAGE ON SCHEMA pgmq TO pgmq_test_vt_bound_consumer;
GRANT SELECT, UPDATE ON pgmq.q_vt_bound_role TO pgmq_test_vt_bound_consumer;
SET ROLE pgmq_test_vt_bound_consumer;
SELECT msg_id FROM pgmq.read_with_vt_lower_bound('vt_bound_role', 30, 1, clock_timestamp() - interval '1 hour');
RESET ROLE;
SELECT pgmq.drop_queue('vt_bound_role');
REVOKE USAGE ON SCHEMA pgmq FROM pgmq_test_vt_bound_consumer;
DROP ROLE pgmq_test_vt_bound_consumer;

-- pgmq.vt_lower_bound(): an empty queue gives now - margin
SELECT pgmq.create('vt_bound_helper');
SELECT pgmq.vt_lower_bound('vt_bound_helper', '1 minute')
       BETWEEN clock_timestamp() - interval '65 seconds' AND clock_timestamp() - interval '55 seconds' AS empty_queue;

-- the lowest vt of the queue minus the margin
SELECT pgmq.send('vt_bound_helper', '{"n": 1}', clock_timestamp() - interval '10 minutes');
SELECT pgmq.send('vt_bound_helper', '{"n": 2}', clock_timestamp() - interval '5 minutes');
SELECT min(vt) AS min_vt FROM pgmq.q_vt_bound_helper \gset
SELECT pgmq.vt_lower_bound('vt_bound_helper', '1 minute') = :'min_vt'::timestamptz - interval '1 minute' AS lowest_vt_minus_margin;

-- a bound from the helper reads the oldest message
SELECT message FROM pgmq.read_with_vt_lower_bound('vt_bound_helper', 30, 1, pgmq.vt_lower_bound('vt_bound_helper', '1 minute'));
SELECT pgmq.drop_queue('vt_bound_helper');

-- the lowest vt is capped at now, so delayed messages do not hide messages sent later
SELECT pgmq.create('vt_bound_delayed');
SELECT pgmq.send('vt_bound_delayed', '{"n": 1}', 3600);
SELECT pgmq.vt_lower_bound('vt_bound_delayed', '1 minute')
       BETWEEN clock_timestamp() - interval '65 seconds' AND clock_timestamp() - interval '55 seconds' AS capped_at_now;
SELECT pgmq.send('vt_bound_delayed', '{"n": 2}');
SELECT message FROM pgmq.read_with_vt_lower_bound('vt_bound_delayed', 30, 10, pgmq.vt_lower_bound('vt_bound_delayed', '1 minute'));
SELECT pgmq.drop_queue('vt_bound_delayed');

-- the margin must not be NULL or negative
DO $$
BEGIN
    PERFORM pgmq.vt_lower_bound('vt_bound_none', NULL);
EXCEPTION WHEN raise_exception THEN
    RAISE NOTICE '%', SQLERRM;
END
$$;
DO $$
BEGIN
    PERFORM pgmq.vt_lower_bound('vt_bound_none', '-1 minute');
EXCEPTION WHEN raise_exception THEN
    RAISE NOTICE '%', SQLERRM;
END
$$;
