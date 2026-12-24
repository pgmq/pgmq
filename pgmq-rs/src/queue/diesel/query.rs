//! Extracted Diesel SQL query functions. Can be used by both diesel and diesel-async.
use crate::queue::diesel::sql::types::queue_record::PGMQueueMetaWrapper;
use crate::queue::diesel::sql::{
    pgmq_acquire_queue_lock, pgmq_archive, pgmq_bind_topic, pgmq_convert_archive_partitioned,
    pgmq_create, pgmq_create_fifo_index, pgmq_create_fifo_indexes_all, pgmq_create_partitioned,
    pgmq_create_unlogged, pgmq_delete, pgmq_disable_notify_insert, pgmq_drop_queue,
    pgmq_enable_notify_insert, pgmq_list_notify_insert_throttles, pgmq_list_queues,
    pgmq_list_topic_bindings, pgmq_list_topic_bindings_all, pgmq_metrics, pgmq_metrics_all,
    pgmq_pop, pgmq_purge_queue, pgmq_read, pgmq_read_grouped, pgmq_read_grouped_head,
    pgmq_read_grouped_head_with_poll, pgmq_read_grouped_rr, pgmq_read_grouped_rr_with_poll,
    pgmq_read_grouped_with_poll, pgmq_read_with_poll, pgmq_send, pgmq_send_batch,
    pgmq_send_batch_topic, pgmq_send_topic, pgmq_set_vt, pgmq_unbind_topic,
    pgmq_update_notify_insert,
};
use crate::types::{
    InsertNotificationThrottleInterval, ListNotifyInsertThrottlesRow, ListTopicBindingsRow,
    PollInterval, PollTimeout, QueueMetrics, QueueName, SendBatchTopicRow, VisibilityTimeoutOffset,
};
use crate::Message;
use diesel::dsl::select;
use diesel::helper_types::AsSelect;
use diesel::pg::Pg;
use diesel::{ExpressionMethods, QueryDsl, SelectableHelper};

#[diesel::dsl::auto_type(no_type_alias)]
pub fn create_query(queue_name: QueueName<'_>) -> _ {
    let queue_name: &str = *queue_name;
    select(pgmq_create(queue_name))
}

#[diesel::dsl::auto_type(no_type_alias)]
pub fn create_unlogged_query(queue_name: QueueName<'_>) -> _ {
    let queue_name: &str = *queue_name;
    select(pgmq_create_unlogged(queue_name))
}

#[diesel::dsl::auto_type(no_type_alias)]
pub fn create_partitioned_query<'q, 'p, 'r>(
    queue_name: QueueName<'q>,
    partition_interval: &'p str,
    retention_interval: &'r str,
) -> _ {
    let queue_name: &'q str = *queue_name;
    select(pgmq_create_partitioned(
        queue_name,
        partition_interval,
        retention_interval,
    ))
}

#[diesel::dsl::auto_type(no_type_alias)]
pub fn convert_archive_partitioned_query<'q, 'p, 'r>(
    queue_name: QueueName<'q>,
    partition_interval: &'p str,
    retention_interval: &'r str,
) -> _ {
    let queue_name: &'q str = *queue_name;
    select(pgmq_convert_archive_partitioned(
        queue_name,
        partition_interval,
        retention_interval,
    ))
}

#[diesel::dsl::auto_type(no_type_alias)]
pub fn send_query(
    queue_name: QueueName<'_>,
    message: serde_json::Value,
    headers: serde_json::Value,
    delay: VisibilityTimeoutOffset,
) -> _ {
    let queue_name: &str = *queue_name;
    let delay: i32 = *delay;
    select(pgmq_send(queue_name, message, headers, delay))
}

#[diesel::dsl::auto_type(no_type_alias)]
pub fn send_batch_query(
    queue_name: QueueName<'_>,
    messages: Vec<serde_json::Value>,
    headers: Option<Vec<serde_json::Value>>,
    delay: VisibilityTimeoutOffset,
) -> _ {
    let queue_name: &str = *queue_name;
    let delay: i32 = *delay;
    select(pgmq_send_batch(queue_name, messages, headers, delay))
}

#[diesel::dsl::auto_type(no_type_alias)]
pub fn read_query<T, H>(
    queue_name: QueueName<'_>,
    visibility_timeout: VisibilityTimeoutOffset,
    quantity: i32,
) -> _ {
    let queue_name: &str = *queue_name;
    let visibility_timeout: i32 = *visibility_timeout;
    let selection: AsSelect<Message<T, H>, Pg> = Message::<T, H>::as_select();
    pgmq_read(queue_name, visibility_timeout, quantity).select(selection)
}

#[diesel::dsl::auto_type(no_type_alias)]
pub fn pop_query<T, H>(queue_name: QueueName<'_>, quantity: i32) -> _ {
    let queue_name: &str = *queue_name;
    let selection: AsSelect<Message<T, H>, Pg> = Message::<T, H>::as_select();
    pgmq_pop(queue_name, quantity).select(selection)
}

#[diesel::dsl::auto_type(no_type_alias)]
pub fn archive_query<'q, 'm>(queue_name: QueueName<'q>, msg_ids: &'m [i64]) -> _ {
    let queue_name: &'q str = *queue_name;
    select(pgmq_archive(queue_name, msg_ids))
}

#[diesel::dsl::auto_type(no_type_alias)]
pub fn delete_query<'q, 'm>(queue_name: QueueName<'q>, msg_ids: &'m [i64]) -> _ {
    let queue_name: &'q str = *queue_name;
    select(pgmq_delete(queue_name, msg_ids))
}

#[diesel::dsl::auto_type(no_type_alias)]
pub fn set_vt_query<'q, 'm, T, H>(
    queue_name: QueueName<'q>,
    msg_ids: &'m [i64],
    visibility_timeout: VisibilityTimeoutOffset,
) -> _ {
    let queue_name: &'q str = *queue_name;
    let visibility_timeout: i32 = *visibility_timeout;
    let selection: AsSelect<Message<T, H>, Pg> = Message::<T, H>::as_select();
    pgmq_set_vt(queue_name, msg_ids, visibility_timeout).select(selection)
}

#[diesel::dsl::auto_type(no_type_alias)]
pub fn create_fifo_index_query(queue_name: QueueName<'_>) -> _ {
    let queue_name: &str = *queue_name;
    select(pgmq_create_fifo_index(queue_name))
}

#[diesel::dsl::auto_type(no_type_alias)]
pub fn create_fifo_indexes_all_query() -> _ {
    select(pgmq_create_fifo_indexes_all())
}

#[diesel::dsl::auto_type(no_type_alias)]
pub fn read_grouped_query<T, H>(
    queue_name: QueueName<'_>,
    visibility_timeout: VisibilityTimeoutOffset,
    quantity: i32,
) -> _ {
    let queue_name: &str = *queue_name;
    let visibility_timeout: i32 = *visibility_timeout;
    let selection: AsSelect<Message<T, H>, Pg> = Message::<T, H>::as_select();
    pgmq_read_grouped(queue_name, visibility_timeout, quantity).select(selection)
}

#[diesel::dsl::auto_type(no_type_alias)]
pub fn read_grouped_head_query<T, H>(
    queue_name: QueueName<'_>,
    visibility_timeout: VisibilityTimeoutOffset,
    quantity: i32,
) -> _ {
    let queue_name: &str = *queue_name;
    let visibility_timeout: i32 = *visibility_timeout;
    let selection: AsSelect<Message<T, H>, Pg> = Message::<T, H>::as_select();
    pgmq_read_grouped_head(queue_name, visibility_timeout, quantity).select(selection)
}

#[diesel::dsl::auto_type(no_type_alias)]
pub fn read_grouped_rr_query<T, H>(
    queue_name: QueueName<'_>,
    visibility_timeout: VisibilityTimeoutOffset,
    quantity: i32,
) -> _ {
    let queue_name: &str = *queue_name;
    let visibility_timeout: i32 = *visibility_timeout;
    let selection: AsSelect<Message<T, H>, Pg> = Message::<T, H>::as_select();
    pgmq_read_grouped_rr(queue_name, visibility_timeout, quantity).select(selection)
}

#[diesel::dsl::auto_type(no_type_alias)]
pub fn bind_topic_query<'p, 'q>(pattern: &'p str, queue_name: QueueName<'q>) -> _ {
    let queue_name: &'q str = *queue_name;
    select(pgmq_bind_topic(pattern, queue_name))
}

#[diesel::dsl::auto_type(no_type_alias)]
pub fn unbind_topic_query<'p, 'q>(pattern: &'p str, queue_name: QueueName<'q>) -> _ {
    let queue_name: &'q str = *queue_name;
    select(pgmq_unbind_topic(pattern, queue_name))
}

#[diesel::dsl::auto_type(no_type_alias)]
pub fn list_topic_bindings_query(queue_name: QueueName<'_>) -> _ {
    let queue_name: &str = *queue_name;
    let selection: AsSelect<ListTopicBindingsRow, Pg> = ListTopicBindingsRow::as_select();
    pgmq_list_topic_bindings(queue_name).select(selection)
}

#[diesel::dsl::auto_type(no_type_alias)]
pub fn list_topic_bindings_all_query() -> _ {
    let selection: AsSelect<ListTopicBindingsRow, Pg> = ListTopicBindingsRow::as_select();
    pgmq_list_topic_bindings_all().select(selection)
}

#[diesel::dsl::auto_type(no_type_alias)]
pub fn send_topic_query(
    routing_key: &str,
    message: serde_json::Value,
    headers: serde_json::Value,
    delay: VisibilityTimeoutOffset,
) -> _ {
    let delay: i32 = *delay;
    select(pgmq_send_topic(routing_key, message, headers, delay))
}

#[diesel::dsl::auto_type(no_type_alias)]
pub fn send_batch_topic_query<'a, 'b, 'c>(
    routing_key: &'a str,
    messages: &'b [serde_json::Value],
    headers: Option<&'c [serde_json::Value]>,
    delay: VisibilityTimeoutOffset,
) -> _ {
    let delay: i32 = *delay;
    let selection: AsSelect<SendBatchTopicRow, Pg> = SendBatchTopicRow::as_select();
    pgmq_send_batch_topic(routing_key, messages, headers, delay).select(selection)
}

#[diesel::dsl::auto_type(no_type_alias)]
pub fn enable_notify_insert_query(
    queue_name: QueueName<'_>,
    throttle_interval: InsertNotificationThrottleInterval,
) -> _ {
    let queue_name: &str = *queue_name;
    let throttle_interval: i32 = *throttle_interval;
    select(pgmq_enable_notify_insert(queue_name, throttle_interval))
}

#[diesel::dsl::auto_type(no_type_alias)]
pub fn update_notify_insert_query(
    queue_name: QueueName<'_>,
    throttle_interval: InsertNotificationThrottleInterval,
) -> _ {
    let queue_name: &str = *queue_name;
    let throttle_interval: i32 = *throttle_interval;
    select(pgmq_update_notify_insert(queue_name, throttle_interval))
}

#[diesel::dsl::auto_type(no_type_alias)]
pub fn disable_notify_insert_query(queue_name: QueueName<'_>) -> _ {
    let queue_name: &str = *queue_name;
    select(pgmq_disable_notify_insert(queue_name))
}

#[diesel::dsl::auto_type(no_type_alias)]
pub fn list_notify_insert_throttles_query() -> _ {
    let selection: AsSelect<ListNotifyInsertThrottlesRow, Pg> =
        ListNotifyInsertThrottlesRow::as_select();
    pgmq_list_notify_insert_throttles().select(selection)
}

#[diesel::dsl::auto_type(no_type_alias)]
pub fn list_queues_query() -> _ {
    let selection: AsSelect<PGMQueueMetaWrapper, Pg> = PGMQueueMetaWrapper::as_select();
    pgmq_list_queues().select(selection)
}

#[diesel::dsl::auto_type(no_type_alias)]
pub fn queue_metadata_query(queue_name: QueueName<'_>) -> _ {
    let queue_name: &str = *queue_name;
    crate::queue::diesel::schema::meta::table
        .filter(crate::queue::diesel::schema::meta::queue_name.eq(queue_name))
}

#[diesel::dsl::auto_type(no_type_alias)]
pub fn acquire_queue_lock_query(queue_name: QueueName<'_>) -> _ {
    let queue_name: &str = *queue_name;
    select(pgmq_acquire_queue_lock(queue_name))
}

#[diesel::dsl::auto_type(no_type_alias)]
pub fn purge_queue_query(queue_name: QueueName<'_>) -> _ {
    let queue_name: &str = *queue_name;
    select(pgmq_purge_queue(queue_name))
}

#[diesel::dsl::auto_type(no_type_alias)]
pub fn drop_queue_query(queue_name: QueueName<'_>) -> _ {
    let queue_name: &str = *queue_name;
    select(pgmq_drop_queue(queue_name))
}

#[diesel::dsl::auto_type(no_type_alias)]
pub fn metrics_query(queue_name: QueueName<'_>) -> _ {
    let queue_name: &str = *queue_name;
    let selection: AsSelect<QueueMetrics, Pg> = QueueMetrics::as_select();
    pgmq_metrics(queue_name).select(selection)
}

#[diesel::dsl::auto_type(no_type_alias)]
pub fn metrics_all_query() -> _ {
    let selection: AsSelect<QueueMetrics, Pg> = QueueMetrics::as_select();
    pgmq_metrics_all().select(selection)
}

#[diesel::dsl::auto_type(no_type_alias)]
pub fn read_with_poll_query<T, H>(
    queue_name: QueueName<'_>,
    visibility_timeout: VisibilityTimeoutOffset,
    quantity: i32,
    poll_timeout: PollTimeout,
    poll_interval: PollInterval,
) -> _ {
    let queue_name: &str = *queue_name;
    let visibility_timeout: i32 = *visibility_timeout;
    let poll_timeout: i32 = *poll_timeout;
    let poll_interval: i32 = *poll_interval;
    let selection: AsSelect<Message<T, H>, Pg> = Message::<T, H>::as_select();
    pgmq_read_with_poll(
        queue_name,
        visibility_timeout,
        quantity,
        poll_timeout,
        poll_interval,
    )
    .select(selection)
}

#[diesel::dsl::auto_type(no_type_alias)]
pub fn read_grouped_with_poll_query<T, H>(
    queue_name: QueueName<'_>,
    visibility_timeout: VisibilityTimeoutOffset,
    quantity: i32,
    poll_timeout: PollTimeout,
    poll_interval: PollInterval,
) -> _ {
    let queue_name: &str = *queue_name;
    let visibility_timeout: i32 = *visibility_timeout;
    let poll_timeout: i32 = *poll_timeout;
    let poll_interval: i32 = *poll_interval;
    let selection: AsSelect<Message<T, H>, Pg> = Message::<T, H>::as_select();
    pgmq_read_grouped_with_poll(
        queue_name,
        visibility_timeout,
        quantity,
        poll_timeout,
        poll_interval,
    )
    .select(selection)
}

#[diesel::dsl::auto_type(no_type_alias)]
pub fn read_grouped_rr_with_poll_query<T, H>(
    queue_name: QueueName<'_>,
    visibility_timeout: VisibilityTimeoutOffset,
    quantity: i32,
    poll_timeout: PollTimeout,
    poll_interval: PollInterval,
) -> _ {
    let queue_name: &str = *queue_name;
    let visibility_timeout: i32 = *visibility_timeout;
    let poll_timeout: i32 = *poll_timeout;
    let poll_interval: i32 = *poll_interval;
    let selection: AsSelect<Message<T, H>, Pg> = Message::<T, H>::as_select();
    pgmq_read_grouped_rr_with_poll(
        queue_name,
        visibility_timeout,
        quantity,
        poll_timeout,
        poll_interval,
    )
    .select(selection)
}

#[diesel::dsl::auto_type(no_type_alias)]
pub fn read_grouped_head_with_poll_query<T, H>(
    queue_name: QueueName<'_>,
    visibility_timeout: VisibilityTimeoutOffset,
    quantity: i32,
    poll_timeout: PollTimeout,
    poll_interval: PollInterval,
) -> _ {
    let queue_name: &str = *queue_name;
    let visibility_timeout: i32 = *visibility_timeout;
    let poll_timeout: i32 = *poll_timeout;
    let poll_interval: i32 = *poll_interval;
    let selection: AsSelect<Message<T, H>, Pg> = Message::<T, H>::as_select();
    pgmq_read_grouped_head_with_poll(
        queue_name,
        visibility_timeout,
        quantity,
        poll_timeout,
        poll_interval,
    )
    .select(selection)
}

/// These tests detect changes in the SQL generated by each query. Changes to the generated SQL may
/// be allowed, but should be audited and explicitly accepted.
///
/// The generated SQL for each query is stored in a snapshot file. See <https://docs.rs/insta> for
/// more details.
#[cfg(test)]
mod test_sql {
    use crate::queue::sql::{
        ACQUIRE_QUEUE_LOCK, ARCHIVE, BIND_TOPIC, CONVERT_ARCHIVE_PARTITIONED, CREATE,
        CREATE_FIFO_INDEX, CREATE_FIFO_INDEXES_ALL, CREATE_PARTITIONED, CREATE_UNLOGGED, DELETE,
        DISABLE_NOTIFY_INSERT, DROP_QUEUE, ENABLE_NOTIFY_INSERT, LIST_NOTIFY_INSERT_THROTTLES,
        LIST_QUEUES, LIST_TOPIC_BINDINGS, LIST_TOPIC_BINDINGS_ALL, METRICS, METRICS_ALL, POP,
        PURGE_QUEUE, QUEUE_METADATA, READ, READ_GROUPED, READ_GROUPED_HEAD,
        READ_GROUPED_HEAD_WITH_POLL, READ_GROUPED_RR, READ_GROUPED_RR_WITH_POLL,
        READ_GROUPED_WITH_POLL, READ_WITH_POLL, SEND, SEND_BATCH, SEND_BATCH_TOPIC, SEND_TOPIC,
        SET_VT, UNBIND_TOPIC, UPDATE_NOTIFY_INSERT,
    };
    use diesel::debug_query;
    use diesel::pg::Pg;

    #[test]
    fn create_query() {
        let query_string =
            debug_query::<Pg, _>(&super::create_query("queue".try_into().unwrap())).to_string();
        assert!(query_string.contains(CREATE));
        assert_eq!(
            query_string,
            r#"SELECT pgmq.create(queue_name=>$1) -- binds: ["queue"]"#
        )
    }

    #[test]
    fn create_unlogged_query() {
        let query_string =
            debug_query::<Pg, _>(&super::create_unlogged_query("queue".try_into().unwrap()))
                .to_string();
        assert!(query_string.contains(CREATE_UNLOGGED));
        assert_eq!(
            query_string,
            r#"SELECT pgmq.create_unlogged(queue_name=>$1) -- binds: ["queue"]"#
        );
    }

    #[test]
    fn create_partitioned_query() {
        let query_string = debug_query::<Pg, _>(&super::create_partitioned_query(
            "queue".try_into().unwrap(),
            "1000",
            "10000",
        ))
        .to_string();
        assert!(query_string.contains(CREATE_PARTITIONED));
        assert_eq!(
            query_string,
            r#"SELECT pgmq.create_partitioned(queue_name=>$1, partition_interval=>$2, retention_interval=>$3) -- binds: ["queue", "1000", "10000"]"#
        );
    }

    #[test]
    fn convert_archive_partitioned_query() {
        let query_string = debug_query::<Pg, _>(&super::convert_archive_partitioned_query(
            "queue".try_into().unwrap(),
            "1000",
            "10000",
        ))
        .to_string();
        assert!(query_string.contains(CONVERT_ARCHIVE_PARTITIONED));
        assert_eq!(
            query_string,
            r#"SELECT pgmq.convert_archive_partitioned(table_name=>$1, partition_interval=>$2, retention_interval=>$3) -- binds: ["queue", "1000", "10000"]"#
        );
    }

    #[test]
    fn send_query() {
        let query_string = debug_query::<Pg, _>(&super::send_query(
            "queue".try_into().unwrap(),
            serde_json::Value::Null,
            serde_json::Value::Null,
            0.into(),
        ))
        .to_string();
        assert!(query_string.contains(SEND));
        assert_eq!(
            query_string,
            r#"SELECT pgmq.send(queue_name=>$1, msg=>$2, headers=>$3, delay=>$4) -- binds: ["queue", Null, Null, 0]"#
        );
    }

    #[test]
    fn send_batch_query() {
        let query_string = debug_query::<Pg, _>(&super::send_batch_query(
            "queue".try_into().unwrap(),
            vec![serde_json::Value::Null],
            Some(vec![serde_json::Value::Null]),
            0.into(),
        ))
        .to_string();
        assert!(query_string.contains(SEND_BATCH));
        assert_eq!(
            query_string,
            r#"SELECT pgmq.send_batch(queue_name=>$1, msgs=>$2, headers=>$3, delay=>$4) -- binds: ["queue", [Null], Some([Null]), 0]"#
        );
    }

    #[test]
    fn read_query() {
        let query_string = debug_query::<Pg, _>(&super::read_query::<
            serde_json::Value,
            serde_json::Value,
        >(
            "queue".try_into().unwrap(), 10.into(), 1
        ))
        .to_string();
        assert!(query_string.contains(READ));
        assert_eq!(
            query_string,
            r#"SELECT "msg_id", "read_ct", "enqueued_at", "last_read_at", "vt", "message", "headers" FROM pgmq.read(queue_name=>$1, vt=>$2, qty=>$3) -- binds: ["queue", 10, 1]"#
        );
    }

    #[test]
    fn pop_query() {
        let query_string = debug_query::<Pg, _>(&super::pop_query::<
            serde_json::Value,
            serde_json::Value,
        >("queue".try_into().unwrap(), 1))
        .to_string();
        assert!(query_string.contains(POP));
        assert_eq!(
            query_string,
            r#"SELECT "msg_id", "read_ct", "enqueued_at", "last_read_at", "vt", "message", "headers" FROM pgmq.pop(queue_name=>$1, qty=>$2) -- binds: ["queue", 1]"#
        );
    }

    #[test]
    fn archive_query() {
        let query_string =
            debug_query::<Pg, _>(&super::archive_query("queue".try_into().unwrap(), &[1]))
                .to_string();
        assert!(query_string.contains(ARCHIVE));
        assert_eq!(
            query_string,
            r#"SELECT pgmq.archive(queue_name=>$1, msg_ids=>$2) -- binds: ["queue", [1]]"#
        );
    }

    #[test]
    fn delete_query() {
        let query_string =
            debug_query::<Pg, _>(&super::delete_query("queue".try_into().unwrap(), &[1]))
                .to_string();
        assert!(query_string.contains(DELETE));
        assert_eq!(
            query_string,
            r#"SELECT pgmq.delete(queue_name=>$1, msg_ids=>$2) -- binds: ["queue", [1]]"#
        );
    }

    #[test]
    fn set_vt_query() {
        let query_string = debug_query::<Pg, _>(&super::set_vt_query::<
            serde_json::Value,
            serde_json::Value,
        >(
            "queue".try_into().unwrap(), &[1], 10.into()
        ))
        .to_string();
        assert!(query_string.contains(SET_VT));
        assert_eq!(
            query_string,
            r#"SELECT "msg_id", "read_ct", "enqueued_at", "last_read_at", "vt", "message", "headers" FROM pgmq.set_vt(queue_name=>$1, msg_ids=>$2, vt=>$3) -- binds: ["queue", [1], 10]"#
        );
    }

    #[test]
    fn create_fifo_index_query() {
        let query_string =
            debug_query::<Pg, _>(&super::create_fifo_index_query("queue".try_into().unwrap()))
                .to_string();
        assert!(query_string.contains(CREATE_FIFO_INDEX));
        assert_eq!(
            query_string,
            r#"SELECT pgmq.create_fifo_index(queue_name=>$1) -- binds: ["queue"]"#
        );
    }

    #[test]
    fn create_fifo_indexes_all_query() {
        let query_string =
            debug_query::<Pg, _>(&super::create_fifo_indexes_all_query()).to_string();
        assert!(query_string.contains(CREATE_FIFO_INDEXES_ALL));
        assert_eq!(
            query_string,
            r#"SELECT pgmq.create_fifo_indexes_all() -- binds: []"#
        );
    }

    #[test]
    fn read_grouped_query() {
        let query_string =
            debug_query::<Pg, _>(&super::read_grouped_query::<
                serde_json::Value,
                serde_json::Value,
            >("queue".try_into().unwrap(), 10.into(), 1))
            .to_string();
        assert!(query_string.contains(READ_GROUPED));
        assert_eq!(
            query_string,
            r#"SELECT "msg_id", "read_ct", "enqueued_at", "last_read_at", "vt", "message", "headers" FROM pgmq.read_grouped(queue_name=>$1, vt=>$2, qty=>$3) -- binds: ["queue", 10, 1]"#
        );
    }

    #[test]
    fn read_grouped_head_query() {
        let query_string =
            debug_query::<Pg, _>(&super::read_grouped_head_query::<
                serde_json::Value,
                serde_json::Value,
            >("queue".try_into().unwrap(), 10.into(), 1))
            .to_string();
        assert!(query_string.contains(READ_GROUPED_HEAD));
        assert_eq!(
            query_string,
            r#"SELECT "msg_id", "read_ct", "enqueued_at", "last_read_at", "vt", "message", "headers" FROM pgmq.read_grouped_head(queue_name=>$1, vt=>$2, qty=>$3) -- binds: ["queue", 10, 1]"#
        );
    }

    #[test]
    fn read_grouped_rr_query() {
        let query_string =
            debug_query::<Pg, _>(&super::read_grouped_rr_query::<
                serde_json::Value,
                serde_json::Value,
            >("queue".try_into().unwrap(), 10.into(), 1))
            .to_string();
        assert!(query_string.contains(READ_GROUPED_RR));
        assert_eq!(
            query_string,
            r#"SELECT "msg_id", "read_ct", "enqueued_at", "last_read_at", "vt", "message", "headers" FROM pgmq.read_grouped_rr(queue_name=>$1, vt=>$2, qty=>$3) -- binds: ["queue", 10, 1]"#
        );
    }

    #[test]
    fn bind_topic_query() {
        let query_string = debug_query::<Pg, _>(&super::bind_topic_query(
            "pattern",
            "queue".try_into().unwrap(),
        ))
        .to_string();
        assert!(query_string.contains(BIND_TOPIC));
        assert_eq!(
            query_string,
            r#"SELECT pgmq.bind_topic(pattern=>$1, queue_name=>$2) -- binds: ["pattern", "queue"]"#
        );
    }

    #[test]
    fn unbind_topic_query() {
        let query_string = debug_query::<Pg, _>(&super::unbind_topic_query(
            "pattern",
            "queue".try_into().unwrap(),
        ))
        .to_string();
        assert!(query_string.contains(UNBIND_TOPIC));
        assert_eq!(
            query_string,
            r#"SELECT pgmq.unbind_topic(pattern=>$1, queue_name=>$2) -- binds: ["pattern", "queue"]"#
        );
    }

    #[test]
    fn list_topic_bindings_query() {
        let query_string = debug_query::<Pg, _>(&super::list_topic_bindings_query(
            "queue".try_into().unwrap(),
        ))
        .to_string();
        assert!(query_string.contains(LIST_TOPIC_BINDINGS));
        assert_eq!(
            query_string,
            r#"SELECT "pattern", "queue_name", "bound_at", "compiled_regex" FROM pgmq.list_topic_bindings(queue_name=>$1) -- binds: ["queue"]"#
        );
    }

    #[test]
    fn list_topic_bindings_all_query() {
        let query_string =
            debug_query::<Pg, _>(&super::list_topic_bindings_all_query()).to_string();
        assert!(query_string.contains(LIST_TOPIC_BINDINGS_ALL));
        assert_eq!(
            query_string,
            r#"SELECT "pattern", "queue_name", "bound_at", "compiled_regex" FROM pgmq.list_topic_bindings() -- binds: []"#
        );
    }

    #[test]
    fn send_topic_query() {
        let query_string = debug_query::<Pg, _>(&super::send_topic_query(
            "pattern",
            serde_json::Value::Null,
            serde_json::Value::Null,
            0.into(),
        ))
        .to_string();
        assert!(query_string.contains(SEND_TOPIC));
        assert_eq!(
            query_string,
            r#"SELECT pgmq.send_topic(routing_key=>$1, msg=>$2, headers=>$3, delay=>$4) -- binds: ["pattern", Null, Null, 0]"#
        );
    }

    #[test]
    fn send_batch_topic_query() {
        let query_string = debug_query::<Pg, _>(&super::send_batch_topic_query(
            "pattern",
            &[serde_json::Value::Null],
            None,
            0.into(),
        ))
        .to_string();
        assert!(query_string.contains(SEND_BATCH_TOPIC));
        assert_eq!(
            query_string,
            r#"SELECT "queue_name", "msg_id" FROM pgmq.send_batch_topic(routing_key=>$1, msgs=>$2, headers=>$3, delay=>$4) -- binds: ["pattern", [Null], None, 0]"#
        );
    }

    #[test]
    fn enable_notify_insert_query() {
        let query_string = debug_query::<Pg, _>(&super::enable_notify_insert_query(
            "queue".try_into().unwrap(),
            100.into(),
        ))
        .to_string();
        assert!(query_string.contains(ENABLE_NOTIFY_INSERT));
        assert_eq!(
            query_string,
            r#"SELECT pgmq.enable_notify_insert(queue_name=>$1, throttle_interval_ms=>$2) -- binds: ["queue", 100]"#
        );
    }

    #[test]
    fn update_notify_insert_query() {
        let query_string = debug_query::<Pg, _>(&super::update_notify_insert_query(
            "queue".try_into().unwrap(),
            100.into(),
        ))
        .to_string();
        assert!(query_string.contains(UPDATE_NOTIFY_INSERT));
        assert_eq!(
            query_string,
            r#"SELECT pgmq.update_notify_insert(queue_name=>$1, throttle_interval_ms=>$2) -- binds: ["queue", 100]"#
        );
    }

    #[test]
    fn disable_notify_insert_query() {
        let query_string = debug_query::<Pg, _>(&super::disable_notify_insert_query(
            "queue".try_into().unwrap(),
        ))
        .to_string();
        assert!(query_string.contains(DISABLE_NOTIFY_INSERT));
        assert_eq!(
            query_string,
            r#"SELECT pgmq.disable_notify_insert(queue_name=>$1) -- binds: ["queue"]"#
        );
    }

    #[test]
    fn list_notify_insert_throttles_query() {
        let query_string =
            debug_query::<Pg, _>(&super::list_notify_insert_throttles_query()).to_string();
        assert!(query_string.contains(LIST_NOTIFY_INSERT_THROTTLES));
        assert_eq!(
            query_string,
            r#"SELECT "queue_name", "throttle_interval_ms", "last_notified_at" FROM pgmq.list_notify_insert_throttles() -- binds: []"#
        );
    }

    #[test]
    fn list_queues_query() {
        let query_string = debug_query::<Pg, _>(&super::list_queues_query()).to_string();
        assert!(query_string.contains(LIST_QUEUES));
        assert_eq!(
            query_string,
            r#"SELECT "queue_name", "is_partitioned", "is_unlogged", "created_at" FROM pgmq.list_queues() -- binds: []"#
        );
    }

    #[test]
    fn queue_metadata_query() {
        let query_string =
            debug_query::<Pg, _>(&super::queue_metadata_query("queue".try_into().unwrap()))
                .to_string();
        assert!(query_string.contains(QUEUE_METADATA));
        assert_eq!(
            query_string,
            r#"SELECT "pgmq"."meta"."queue_name", "pgmq"."meta"."is_partitioned", "pgmq"."meta"."is_unlogged", "pgmq"."meta"."created_at" FROM "pgmq"."meta" WHERE ("pgmq"."meta"."queue_name" = $1) -- binds: ["queue"]"#
        );
    }

    #[test]
    fn acquire_queue_lock_query() {
        let query_string = debug_query::<Pg, _>(&super::acquire_queue_lock_query(
            "queue".try_into().unwrap(),
        ))
        .to_string();
        assert!(query_string.contains(ACQUIRE_QUEUE_LOCK));
        assert_eq!(
            query_string,
            r#"SELECT pgmq.acquire_queue_lock(queue_name=>$1) -- binds: ["queue"]"#
        );
    }

    #[test]
    fn purge_queue_query() {
        let query_string =
            debug_query::<Pg, _>(&super::purge_queue_query("queue".try_into().unwrap()))
                .to_string();
        assert!(query_string.contains(PURGE_QUEUE));
        assert_eq!(
            query_string,
            r#"SELECT pgmq.purge_queue(queue_name=>$1) -- binds: ["queue"]"#
        );
    }

    #[test]
    fn drop_queue_query() {
        let query_string =
            debug_query::<Pg, _>(&super::drop_queue_query("queue".try_into().unwrap())).to_string();
        assert!(query_string.contains(DROP_QUEUE));
        assert_eq!(
            query_string,
            r#"SELECT pgmq.drop_queue(queue_name=>$1) -- binds: ["queue"]"#
        );
    }

    #[test]
    fn metrics_query() {
        let query_string =
            debug_query::<Pg, _>(&super::metrics_query("queue".try_into().unwrap())).to_string();
        assert!(query_string.contains(METRICS));
        assert_eq!(
            query_string,
            r#"SELECT "queue_name", "queue_length", "newest_msg_age_sec", "oldest_msg_age_sec", "total_messages", "scrape_time", "queue_visible_length", "default_partition_length" FROM pgmq.metrics(queue_name=>$1) -- binds: ["queue"]"#
        );
    }

    #[test]
    fn metrics_all_query() {
        let query_string = debug_query::<Pg, _>(&super::metrics_all_query()).to_string();
        assert!(query_string.contains(METRICS_ALL));
        assert_eq!(
            query_string,
            r#"SELECT "queue_name", "queue_length", "newest_msg_age_sec", "oldest_msg_age_sec", "total_messages", "scrape_time", "queue_visible_length", "default_partition_length" FROM pgmq.metrics_all() -- binds: []"#
        );
    }

    #[test]
    fn read_with_poll_query() {
        let query_string = debug_query::<Pg, _>(&super::read_with_poll_query::<
            serde_json::Value,
            serde_json::Value,
        >(
            "queue".try_into().unwrap(),
            10.into(),
            1,
            1.into(),
            250.into(),
        ))
        .to_string();
        assert!(query_string.contains(READ_WITH_POLL));
        assert_eq!(
            query_string,
            r#"SELECT "msg_id", "read_ct", "enqueued_at", "last_read_at", "vt", "message", "headers" FROM pgmq.read_with_poll(queue_name=>$1, vt=>$2, qty=>$3, max_poll_seconds=>$4, poll_interval_ms=>$5) -- binds: ["queue", 10, 1, 1, 250]"#
        );
    }

    #[test]
    fn read_grouped_with_poll_query() {
        let query_string = debug_query::<Pg, _>(&super::read_grouped_with_poll_query::<
            serde_json::Value,
            serde_json::Value,
        >(
            "queue".try_into().unwrap(),
            10.into(),
            1,
            1.into(),
            250.into(),
        ))
        .to_string();
        assert!(query_string.contains(READ_GROUPED_WITH_POLL));
        assert_eq!(
            query_string,
            r#"SELECT "msg_id", "read_ct", "enqueued_at", "last_read_at", "vt", "message", "headers" FROM pgmq.read_grouped_with_poll(queue_name=>$1, vt=>$2, qty=>$3, max_poll_seconds=>$4, poll_interval_ms=>$5) -- binds: ["queue", 10, 1, 1, 250]"#
        );
    }

    #[test]
    fn read_grouped_rr_with_poll_query() {
        let query_string = debug_query::<Pg, _>(&super::read_grouped_rr_with_poll_query::<
            serde_json::Value,
            serde_json::Value,
        >(
            "queue".try_into().unwrap(),
            10.into(),
            1,
            1.into(),
            250.into(),
        ))
        .to_string();
        assert!(query_string.contains(READ_GROUPED_RR_WITH_POLL));
        assert_eq!(
            query_string,
            r#"SELECT "msg_id", "read_ct", "enqueued_at", "last_read_at", "vt", "message", "headers" FROM pgmq.read_grouped_rr_with_poll(queue_name=>$1, vt=>$2, qty=>$3, max_poll_seconds=>$4, poll_interval_ms=>$5) -- binds: ["queue", 10, 1, 1, 250]"#
        );
    }

    #[test]
    fn read_grouped_head_with_poll_query() {
        let query_string = debug_query::<Pg, _>(&super::read_grouped_head_with_poll_query::<
            serde_json::Value,
            serde_json::Value,
        >(
            "queue".try_into().unwrap(),
            10.into(),
            1,
            1.into(),
            250.into(),
        ))
        .to_string();
        assert!(query_string.contains(READ_GROUPED_HEAD_WITH_POLL));
        assert_eq!(
            query_string,
            r#"SELECT "msg_id", "read_ct", "enqueued_at", "last_read_at", "vt", "message", "headers" FROM pgmq.read_grouped_head_with_poll(queue_name=>$1, vt=>$2, qty=>$3, max_poll_seconds=>$4, poll_interval_ms=>$5) -- binds: ["queue", 10, 1, 1, 250]"#
        );
    }
}

/// These tests ensure that each query is safe to store in the prepared statement cache, which
/// is important for performance.
#[cfg(test)]
mod cached_tests {
    use diesel::connection::statement_cache::QueryFragmentForCachedStatement;
    use diesel::pg::Pg;

    #[test]
    fn create_query() {
        assert!(
            super::create_query("queue".try_into().unwrap())
                .is_safe_to_cache_prepared(&Pg)
                .unwrap(),
            "Should be safe to cache"
        );
    }

    #[test]
    fn create_unlogged_query() {
        assert!(
            super::create_unlogged_query("queue".try_into().unwrap())
                .is_safe_to_cache_prepared(&Pg)
                .unwrap(),
            "Should be safe to cache"
        );
    }

    #[test]
    fn create_partitioned_query() {
        assert!(
            super::create_partitioned_query("queue".try_into().unwrap(), "1000", "10000")
                .is_safe_to_cache_prepared(&Pg)
                .unwrap(),
            "Should be safe to cache"
        );
    }

    #[test]
    fn convert_archive_partitioned_query() {
        assert!(
            super::convert_archive_partitioned_query("queue".try_into().unwrap(), "1000", "10000")
                .is_safe_to_cache_prepared(&Pg)
                .unwrap(),
            "Should be safe to cache"
        );
    }

    #[test]
    fn send_query() {
        assert!(
            super::send_query(
                "queue".try_into().unwrap(),
                serde_json::Value::Null,
                serde_json::Value::Null,
                0.into()
            )
            .is_safe_to_cache_prepared(&Pg)
            .unwrap(),
            "Should be safe to cache"
        );
    }

    #[test]
    fn send_batch_query() {
        assert!(
            super::send_batch_query(
                "queue".try_into().unwrap(),
                vec![serde_json::Value::Null],
                Some(vec![serde_json::Value::Null]),
                0.into()
            )
            .is_safe_to_cache_prepared(&Pg)
            .unwrap(),
            "Should be safe to cache"
        );
    }

    #[test]
    fn read_query() {
        assert!(
            super::read_query::<serde_json::Value, serde_json::Value>(
                "queue".try_into().unwrap(),
                10.into(),
                1
            )
            .is_safe_to_cache_prepared(&Pg)
            .unwrap(),
            "Should be safe to cache"
        );
    }

    #[test]
    fn pop_query() {
        assert!(
            super::pop_query::<serde_json::Value, serde_json::Value>(
                "queue".try_into().unwrap(),
                1
            )
            .is_safe_to_cache_prepared(&Pg)
            .unwrap(),
            "Should be safe to cache"
        );
    }

    #[test]
    fn archive_query() {
        assert!(
            super::archive_query("queue".try_into().unwrap(), &[1])
                .is_safe_to_cache_prepared(&Pg)
                .unwrap(),
            "Should be safe to cache"
        );
    }

    #[test]
    fn delete_query() {
        assert!(
            super::delete_query("queue".try_into().unwrap(), &[1])
                .is_safe_to_cache_prepared(&Pg)
                .unwrap(),
            "Should be safe to cache"
        );
    }

    #[test]
    fn set_vt_query() {
        assert!(
            super::set_vt_query::<serde_json::Value, serde_json::Value>(
                "queue".try_into().unwrap(),
                &[1],
                10.into()
            )
            .is_safe_to_cache_prepared(&Pg)
            .unwrap(),
            "Should be safe to cache"
        );
    }

    #[test]
    fn create_fifo_index_query() {
        assert!(
            super::create_fifo_index_query("queue".try_into().unwrap())
                .is_safe_to_cache_prepared(&Pg)
                .unwrap(),
            "Should be safe to cache"
        );
    }

    #[test]
    fn create_fifo_indexes_all_query() {
        assert!(
            super::create_fifo_indexes_all_query()
                .is_safe_to_cache_prepared(&Pg)
                .unwrap(),
            "Should be safe to cache"
        );
    }

    #[test]
    fn read_grouped_query() {
        assert!(
            super::read_grouped_query::<serde_json::Value, serde_json::Value>(
                "queue".try_into().unwrap(),
                10.into(),
                1
            )
            .is_safe_to_cache_prepared(&Pg)
            .unwrap(),
            "Should be safe to cache"
        );
    }

    #[test]
    fn read_grouped_head_query() {
        assert!(
            super::read_grouped_head_query::<serde_json::Value, serde_json::Value>(
                "queue".try_into().unwrap(),
                10.into(),
                1
            )
            .is_safe_to_cache_prepared(&Pg)
            .unwrap(),
            "Should be safe to cache"
        );
    }

    #[test]
    fn read_grouped_rr_query() {
        assert!(
            super::read_grouped_rr_query::<serde_json::Value, serde_json::Value>(
                "queue".try_into().unwrap(),
                10.into(),
                1
            )
            .is_safe_to_cache_prepared(&Pg)
            .unwrap(),
            "Should be safe to cache"
        );
    }

    #[test]
    fn bind_topic_query() {
        assert!(
            super::bind_topic_query("pattern", "queue".try_into().unwrap())
                .is_safe_to_cache_prepared(&Pg)
                .unwrap(),
            "Should be safe to cache"
        );
    }

    #[test]
    fn unbind_topic_query() {
        assert!(
            super::unbind_topic_query("pattern", "queue".try_into().unwrap())
                .is_safe_to_cache_prepared(&Pg)
                .unwrap(),
            "Should be safe to cache"
        );
    }

    #[test]
    fn list_topic_bindings_query() {
        assert!(
            super::list_topic_bindings_query("queue".try_into().unwrap())
                .is_safe_to_cache_prepared(&Pg)
                .unwrap(),
            "Should be safe to cache"
        );
    }

    #[test]
    fn list_topic_bindings_all_query() {
        assert!(
            super::list_topic_bindings_all_query()
                .is_safe_to_cache_prepared(&Pg)
                .unwrap(),
            "Should be safe to cache"
        );
    }

    #[test]
    fn send_topic_query() {
        assert!(
            super::send_topic_query(
                "pattern",
                serde_json::Value::Null,
                serde_json::Value::Null,
                0.into()
            )
            .is_safe_to_cache_prepared(&Pg)
            .unwrap(),
            "Should be safe to cache"
        );
    }

    #[test]
    fn send_batch_topic_query() {
        assert!(
            super::send_batch_topic_query("pattern", &[serde_json::Value::Null], None, 0.into())
                .is_safe_to_cache_prepared(&Pg)
                .unwrap(),
            "Should be safe to cache"
        );
    }

    #[test]
    fn enable_notify_insert_query() {
        assert!(
            super::enable_notify_insert_query("queue".try_into().unwrap(), 100.into())
                .is_safe_to_cache_prepared(&Pg)
                .unwrap(),
            "Should be safe to cache"
        );
    }

    #[test]
    fn update_notify_insert_query() {
        assert!(
            super::update_notify_insert_query("queue".try_into().unwrap(), 100.into())
                .is_safe_to_cache_prepared(&Pg)
                .unwrap(),
            "Should be safe to cache"
        );
    }

    #[test]
    fn disable_notify_insert_query() {
        assert!(
            super::disable_notify_insert_query("queue".try_into().unwrap())
                .is_safe_to_cache_prepared(&Pg)
                .unwrap(),
            "Should be safe to cache"
        );
    }

    #[test]
    fn list_notify_insert_throttles_query() {
        assert!(
            super::list_notify_insert_throttles_query()
                .is_safe_to_cache_prepared(&Pg)
                .unwrap(),
            "Should be safe to cache"
        );
    }

    #[test]
    fn list_queues_query() {
        assert!(
            super::list_queues_query()
                .is_safe_to_cache_prepared(&Pg)
                .unwrap(),
            "Should be safe to cache"
        );
    }

    #[test]
    fn queue_metadata_query() {
        assert!(
            super::queue_metadata_query("queue".try_into().unwrap())
                .is_safe_to_cache_prepared(&Pg)
                .unwrap(),
            "Should be safe to cache"
        );
    }

    #[test]
    fn acquire_queue_lock_query() {
        assert!(
            super::acquire_queue_lock_query("queue".try_into().unwrap())
                .is_safe_to_cache_prepared(&Pg)
                .unwrap(),
            "Should be safe to cache"
        );
    }

    #[test]
    fn purge_queue_query() {
        assert!(
            super::purge_queue_query("queue".try_into().unwrap())
                .is_safe_to_cache_prepared(&Pg)
                .unwrap(),
            "Should be safe to cache"
        );
    }

    #[test]
    fn drop_queue_query() {
        assert!(
            super::drop_queue_query("queue".try_into().unwrap())
                .is_safe_to_cache_prepared(&Pg)
                .unwrap(),
            "Should be safe to cache"
        );
    }

    #[test]
    fn metrics_query() {
        assert!(
            super::metrics_query("queue".try_into().unwrap())
                .is_safe_to_cache_prepared(&Pg)
                .unwrap(),
            "Should be safe to cache"
        );
    }

    #[test]
    fn metrics_all_query() {
        assert!(
            super::metrics_all_query()
                .is_safe_to_cache_prepared(&Pg)
                .unwrap(),
            "Should be safe to cache"
        );
    }

    #[test]
    fn read_with_poll_query() {
        assert!(
            super::read_with_poll_query::<serde_json::Value, serde_json::Value>(
                "queue".try_into().unwrap(),
                10.into(),
                1,
                1.into(),
                250.into()
            )
            .is_safe_to_cache_prepared(&Pg)
            .unwrap(),
            "Should be safe to cache"
        );
    }

    #[test]
    fn read_grouped_with_poll_query() {
        assert!(
            super::read_grouped_with_poll_query::<serde_json::Value, serde_json::Value>(
                "queue".try_into().unwrap(),
                10.into(),
                1,
                1.into(),
                250.into()
            )
            .is_safe_to_cache_prepared(&Pg)
            .unwrap(),
            "Should be safe to cache"
        );
    }

    #[test]
    fn read_grouped_rr_with_poll_query() {
        assert!(
            super::read_grouped_rr_with_poll_query::<serde_json::Value, serde_json::Value>(
                "queue".try_into().unwrap(),
                10.into(),
                1,
                1.into(),
                250.into()
            )
            .is_safe_to_cache_prepared(&Pg)
            .unwrap(),
            "Should be safe to cache"
        );
    }

    #[test]
    fn read_grouped_head_with_poll_query() {
        assert!(
            super::read_grouped_head_with_poll_query::<serde_json::Value, serde_json::Value>(
                "queue".try_into().unwrap(),
                10.into(),
                1,
                1.into(),
                250.into()
            )
            .is_safe_to_cache_prepared(&Pg)
            .unwrap(),
            "Should be safe to cache"
        );
    }
}
