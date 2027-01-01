# Conditional Reads

`pgmq.read` and `pgmq.read_with_poll` take an optional `conditional jsonb` argument. Only messages whose `message` contains that JSON are read. All other messages are left alone.

This feature is marked experimental in the [function reference](api/sql/functions.md#read) and may change in a later release. The examples on this page were run on PGMQ 1.13.2 with Postgres 16, on a standard (non-partitioned) queue.

## Setup

```sql
select pgmq.create('orders');
```

```sql
select * from pgmq.send_batch('orders', array[
  '{"type": "invoice", "customer": "acme", "tags": ["paid", "eu"]}',
  '{"type": "refund", "customer": "acme"}',
  '{"type": "invoice", "customer": "globex", "tags": ["eu"]}',
  '{"type": "invoice", "customer": "acme", "tags": ["draft"]}',
  '{"type": "refund", "customer": "globex"}',
  '{"type": "invoice", "customer": "initech", "shipping": {"country": "TR"}, "total": 120}'
]::jsonb[]);
```

```text
 send_batch
------------
          1
          2
          3
          4
          5
          6
(6 rows)
```

## Reading with a filter

Read up to 10 invoices and hide them for 30 seconds:

```sql
select msg_id, read_ct, message
from pgmq.read('orders', 30, 10, '{"type": "invoice"}')
order by msg_id;
```

```text
 msg_id | read_ct |                                         message
--------+---------+-----------------------------------------------------------------------------------------
      1 |       1 | {"tags": ["paid", "eu"], "type": "invoice", "customer": "acme"}
      3 |       1 | {"tags": ["eu"], "type": "invoice", "customer": "globex"}
      4 |       1 | {"tags": ["draft"], "type": "invoice", "customer": "acme"}
      6 |       1 | {"type": "invoice", "total": 120, "customer": "initech", "shipping": {"country": "TR"}}
(4 rows)
```

The refunds were not touched:

```sql
select msg_id, read_ct, vt > clock_timestamp() as hidden
from pgmq.q_orders
order by msg_id;
```

```text
 msg_id | read_ct | hidden
--------+---------+--------
      1 |       1 | t
      2 |       0 | f
      3 |       1 | t
      4 |       1 | t
      5 |       0 | f
      6 |       1 | t
(6 rows)
```

What the filter does:

- Messages that do not match keep their `read_ct` and `vt`. Other consumers can read them.
- A message that matches is hidden for `vt` seconds from every consumer, whatever filter they use.
- `qty` counts matching messages only. Asking for 2 invoices returns the 2 oldest visible invoices, even when refunds sit between them.
- Matching messages are picked by ascending `msg_id`. The rows of one call are not guaranteed to come back in that order, so sort the result if you need it.
- The filter is matched against `message` only. It never looks at `headers`.
- A message that no reader's filter matches stays in the queue until a reader with a matching filter, or with no filter, takes it.

## What matches

The filter uses jsonb containment (the Postgres `@>` operator). The table shows which messages from the setup above each filter reads.

| Filter | Reads msg_id | Note |
| :--- | :--- | :--- |
| `{"customer": "acme", "type": "refund"}` | 2 | Every key must match |
| `{"tags": ["eu"]}` | 1, 3 | The message array must contain every filter element |
| `{"tags": ["eu", "paid"]}` | 1 | Element order does not matter |
| `{"tags": []}` | 1, 3, 4 | Any message that has an array under `tags` |
| `{"shipping": {"country": "TR"}}` | 6 | Nested objects match by containment |
| `{"total": 120}` | 6 | |
| `{"total": "120"}` | none | The JSON type must match: a string is not a number |
| `{"tags": "eu"}` | none | Under a key, a string does not match an array |
| `{"trace": "x"}` | none | The key is absent |
| `[]` | none | An array filter never matches an object message. |
| `{}` | 1, 2, 3, 4, 5, 6 | No filtering |
| `NULL` | 1, 2, 3, 4, 5, 6 | No filtering |

`{}` and `NULL` read everything. If your code builds the filter, check it is not one of these before you call `read`.

## Long polling with a filter

`read_with_poll` applies the filter on every poll. It returns as soon as one poll reads a matching message. Messages that do not match never end the wait. With no match, it returns no rows after `max_poll_seconds`.

```sql
select msg_id, message
from pgmq.read_with_poll('orders', 30, 1, 5, 100, '{"type": "refund"}');
```

```text
 msg_id |                message
--------+----------------------------------------
      2 | {"type": "refund", "customer": "acme"}
(1 row)
```

Name the arguments to skip the ones you do not need. This call waits one second and finds nothing:

```sql
select msg_id
from pgmq.read_with_poll('orders', 30, 1, max_poll_seconds => 1, conditional => '{"type": "quote"}');
```

```text
 msg_id
--------
(0 rows)
```

## Indexes

Only `read` and `read_with_poll` take a filter. The FIFO reads (`read_grouped` and its variants) do not.

Both functions run the same statement: scan the queue table in `msg_id` order, skip rows that are hidden or do not match, and stop after `qty` rows. The filter is checked row by row, so the cost grows with the number of non-matching messages ahead of the matches.

Take a queue of 100,000 messages in which every 1,000th message is a `signup` and the rest are `click`:

```sql
select pgmq.create('events');
```

```sql
select count(*) from (
  select pgmq.send_batch('events', array_agg(
    jsonb_build_object('kind', case when g % 1000 = 0 then 'signup' else 'click' end, 'n', g)
  )) from generate_series(1, 100000) g
) s;
```

```text
 count
--------
 100000
(1 row)
```

```sql
analyze pgmq.q_events;
```

This is the statement `read` runs for `'{"kind": "signup"}'`, with the filter written in:

```sql
explain (analyze, costs off, timing off, summary off)
select msg_id from pgmq.q_events
where vt <= clock_timestamp() and (message @> '{"kind": "signup"}')::integer = 1
order by msg_id limit 10
for update skip locked;
```

```text
                                                   QUERY PLAN
-----------------------------------------------------------------------------------------------------------------
 Limit (actual rows=10 loops=1)
   ->  LockRows (actual rows=10 loops=1)
         ->  Index Scan using q_events_pkey on q_events (actual rows=10 loops=1)
               Filter: ((vt <= clock_timestamp()) AND (((message @> '{"kind": "signup"}'::jsonb))::integer = 1))
               Rows Removed by Filter: 9990
(5 rows)
```

Finding 10 signups took a walk over 10,000 rows. The usual indexes do not change this plan:

- A GIN index on `message`, with either `jsonb_ops` or `jsonb_path_ops`.
- A btree index on `(message->>'kind')`.
- A partial index with `where message @> '{"kind": "signup"}'`.

The filter inside `read` is wrapped in `(...)::integer = 1`, so the planner cannot match it to these indexes. A partial index whose predicate is written the same way is matched:

```sql
create index events_signup_idx on pgmq.q_events (msg_id)
where ((message @> '{"kind": "signup"}'::jsonb)::integer = 1);
```

```sql
analyze pgmq.q_events;
```

```sql
explain (analyze, costs off, timing off, summary off)
select msg_id from pgmq.q_events
where vt <= clock_timestamp() and (message @> '{"kind": "signup"}')::integer = 1
order by msg_id limit 10
for update skip locked;
```

```text
                                                   QUERY PLAN
-----------------------------------------------------------------------------------------------------------------
 Limit (actual rows=10 loops=1)
   ->  LockRows (actual rows=10 loops=1)
         ->  Index Scan using events_signup_idx on q_events (actual rows=10 loops=1)
               Filter: ((vt <= clock_timestamp()) AND (((message @> '{"kind": "signup"}'::jsonb))::integer = 1))
(4 rows)
```

`pgmq.read('events', 30, 10, '{"kind": "signup"}')` uses this index too. Limits of this approach:

- The index serves one filter value. Write the filter in the index the same way you pass it to `read`, and create one index per filter you use often.
- It pays off when the filter is selective and the matches are spread through a large queue. For a filter that matches most messages, the plain scan already stops early.
- The `::integer = 1` form is how `read` is written today, not a documented interface. After you upgrade PGMQ, run the `explain` again to check that the index is still used.
- If a consumer always wants the same slice of a large queue, sending that slice to its own queue (see [Topic Routing](topics.md)) leaves no other messages to skip.
