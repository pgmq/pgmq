//! Shared SQL query strings.

// Note: the `language=PostgreSQL` comment allows JetBrains IDEs to provide inline syntax
// highlighting for the string content. See: https://www.jetbrains.com/help/idea/using-language-injections.html#use-language-injection-comments

// language=PostgreSQL
pub(crate) const CREATE: &str = r#"SELECT pgmq.create(queue_name=>$1)"#;

// language=PostgreSQL
pub(crate) const CREATE_UNLOGGED: &str = r#"SELECT pgmq.create_unlogged(queue_name=>$1)"#;

// language=PostgreSQL
pub(crate) const CREATE_PARTITIONED: &str = r#"SELECT pgmq.create_partitioned(queue_name=>$1, partition_interval=>$2, retention_interval=>$3)"#;

// language=PostgreSQL
pub(crate) const CONVERT_ARCHIVE_PARTITIONED: &str = r#"SELECT pgmq.convert_archive_partitioned(table_name=>$1, partition_interval=>$2, retention_interval=>$3)"#;

// language=PostgreSQL
pub(crate) const SEND: &str =
    r#"SELECT pgmq.send(queue_name=>$1, msg=>$2, headers=>$3, delay=>$4)"#;

// language=PostgreSQL
pub(crate) const SEND_BATCH: &str =
    r#"SELECT pgmq.send_batch(queue_name=>$1, msgs=>$2, headers=>$3, delay=>$4)"#;

// language=PostgreSQL
pub(crate) const READ: &str = r#"SELECT "msg_id", "read_ct", "enqueued_at", "last_read_at", "vt", "message", "headers" FROM pgmq.read(queue_name=>$1, vt=>$2, qty=>$3)"#;

// language=PostgreSQL
pub(crate) const POP: &str = r#"SELECT "msg_id", "read_ct", "enqueued_at", "last_read_at", "vt", "message", "headers" FROM pgmq.pop(queue_name=>$1, qty=>$2)"#;

// language=PostgreSQL
pub(crate) const ARCHIVE: &str = r#"SELECT pgmq.archive(queue_name=>$1, msg_ids=>$2)"#;

// language=PostgreSQL
pub(crate) const DELETE: &str = r#"SELECT pgmq.delete(queue_name=>$1, msg_ids=>$2)"#;

// language=PostgreSQL
pub(crate) const SET_VT: &str = r#"SELECT "msg_id", "read_ct", "enqueued_at", "last_read_at", "vt", "message", "headers" FROM pgmq.set_vt(queue_name=>$1, msg_ids=>$2, vt=>$3)"#;

// language=PostgreSQL
pub(crate) const CREATE_FIFO_INDEX: &str = r#"SELECT pgmq.create_fifo_index(queue_name=>$1)"#;

// language=PostgreSQL
pub(crate) const CREATE_FIFO_INDEXES_ALL: &str = r#"SELECT pgmq.create_fifo_indexes_all()"#;

// language=PostgreSQL
pub(crate) const READ_GROUPED: &str = r#"SELECT "msg_id", "read_ct", "enqueued_at", "last_read_at", "vt", "message", "headers" FROM pgmq.read_grouped(queue_name=>$1, vt=>$2, qty=>$3)"#;

// language=PostgreSQL
pub(crate) const READ_GROUPED_HEAD: &str = r#"SELECT "msg_id", "read_ct", "enqueued_at", "last_read_at", "vt", "message", "headers" FROM pgmq.read_grouped_head(queue_name=>$1, vt=>$2, qty=>$3)"#;

// language=PostgreSQL
pub(crate) const READ_GROUPED_RR: &str = r#"SELECT "msg_id", "read_ct", "enqueued_at", "last_read_at", "vt", "message", "headers" FROM pgmq.read_grouped_rr(queue_name=>$1, vt=>$2, qty=>$3)"#;

// language=PostgreSQL
pub(crate) const BIND_TOPIC: &str = r#"SELECT pgmq.bind_topic(pattern=>$1, queue_name=>$2)"#;

// language=PostgreSQL
pub(crate) const UNBIND_TOPIC: &str = r#"SELECT pgmq.unbind_topic(pattern=>$1, queue_name=>$2)"#;

// language=PostgreSQL
pub(crate) const LIST_TOPIC_BINDINGS: &str = r#"SELECT "pattern", "queue_name", "bound_at", "compiled_regex" FROM pgmq.list_topic_bindings(queue_name=>$1)"#;

// language=PostgreSQL
pub(crate) const LIST_TOPIC_BINDINGS_ALL: &str = r#"SELECT "pattern", "queue_name", "bound_at", "compiled_regex" FROM pgmq.list_topic_bindings()"#;

// language=PostgreSQL
pub(crate) const SEND_TOPIC: &str =
    r#"SELECT pgmq.send_topic(routing_key=>$1, msg=>$2, headers=>$3, delay=>$4)"#;

// language=PostgreSQL
pub(crate) const SEND_BATCH_TOPIC: &str = r#"SELECT "queue_name", "msg_id" FROM pgmq.send_batch_topic(routing_key=>$1, msgs=>$2, headers=>$3, delay=>$4)"#;

// language=PostgreSQL
pub(crate) const ENABLE_NOTIFY_INSERT: &str =
    r#"SELECT pgmq.enable_notify_insert(queue_name=>$1, throttle_interval_ms=>$2)"#;

// language=PostgreSQL
pub(crate) const UPDATE_NOTIFY_INSERT: &str =
    r#"SELECT pgmq.update_notify_insert(queue_name=>$1, throttle_interval_ms=>$2)"#;

// language=PostgreSQL
pub(crate) const DISABLE_NOTIFY_INSERT: &str =
    r#"SELECT pgmq.disable_notify_insert(queue_name=>$1)"#;

// language=PostgreSQL
pub(crate) const LIST_NOTIFY_INSERT_THROTTLES: &str = r#"SELECT "queue_name", "throttle_interval_ms", "last_notified_at" FROM pgmq.list_notify_insert_throttles()"#;

// language=PostgreSQL
pub(crate) const LIST_QUEUES: &str =
    r#"SELECT "queue_name", "is_partitioned", "is_unlogged", "created_at" FROM pgmq.list_queues()"#;

// language=PostgreSQL
pub(crate) const QUEUE_METADATA: &str = r#"SELECT "pgmq"."meta"."queue_name", "pgmq"."meta"."is_partitioned", "pgmq"."meta"."is_unlogged", "pgmq"."meta"."created_at" FROM "pgmq"."meta" WHERE ("pgmq"."meta"."queue_name" = $1)"#;

// language=PostgreSQL
pub(crate) const ACQUIRE_QUEUE_LOCK: &str = r#"SELECT pgmq.acquire_queue_lock(queue_name=>$1)"#;

// language=PostgreSQL
pub(crate) const PURGE_QUEUE: &str = r#"SELECT pgmq.purge_queue(queue_name=>$1)"#;

// language=PostgreSQL
pub(crate) const DROP_QUEUE: &str = r#"SELECT pgmq.drop_queue(queue_name=>$1)"#;

// language=PostgreSQL
pub(crate) const METRICS: &str = r#"SELECT "queue_name", "queue_length", "newest_msg_age_sec", "oldest_msg_age_sec", "total_messages", "scrape_time", "queue_visible_length", "default_partition_length" FROM pgmq.metrics(queue_name=>$1)"#;

// language=PostgreSQL
pub(crate) const METRICS_ALL: &str = r#"SELECT "queue_name", "queue_length", "newest_msg_age_sec", "oldest_msg_age_sec", "total_messages", "scrape_time", "queue_visible_length", "default_partition_length" FROM pgmq.metrics_all()"#;

// language=PostgreSQL
pub(crate) const READ_WITH_POLL: &str = r#"SELECT "msg_id", "read_ct", "enqueued_at", "last_read_at", "vt", "message", "headers" FROM pgmq.read_with_poll(queue_name=>$1, vt=>$2, qty=>$3, max_poll_seconds=>$4, poll_interval_ms=>$5)"#;

// language=PostgreSQL
pub(crate) const READ_GROUPED_WITH_POLL: &str = r#"SELECT "msg_id", "read_ct", "enqueued_at", "last_read_at", "vt", "message", "headers" FROM pgmq.read_grouped_with_poll(queue_name=>$1, vt=>$2, qty=>$3, max_poll_seconds=>$4, poll_interval_ms=>$5)"#;

// language=PostgreSQL
pub(crate) const READ_GROUPED_RR_WITH_POLL: &str = r#"SELECT "msg_id", "read_ct", "enqueued_at", "last_read_at", "vt", "message", "headers" FROM pgmq.read_grouped_rr_with_poll(queue_name=>$1, vt=>$2, qty=>$3, max_poll_seconds=>$4, poll_interval_ms=>$5)"#;

// language=PostgreSQL
pub(crate) const READ_GROUPED_HEAD_WITH_POLL: &str = r#"SELECT "msg_id", "read_ct", "enqueued_at", "last_read_at", "vt", "message", "headers" FROM pgmq.read_grouped_head_with_poll(queue_name=>$1, vt=>$2, qty=>$3, max_poll_seconds=>$4, poll_interval_ms=>$5)"#;
