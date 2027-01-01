//! Diesel SQL type and function definitions for the `pgmq` extension.

mod functions;
pub(crate) mod types;

use crate::queue::diesel::sql::types::list_notify_insert_throttles_row::schema::list_notify_insert_throttles_row;
use crate::queue::diesel::sql::types::list_topic_bindings_row::schema::list_topic_bindings_row;
use crate::queue::diesel::sql::types::message_record::schema::message_record;
use crate::queue::diesel::sql::types::metrics_result::schema::metrics_result;
use crate::queue::diesel::sql::types::queue_record::schema::queue_record;
use crate::queue::diesel::sql::types::send_batch_topic_row::schema::send_batch_topic_row;
use diesel::prelude::*;
use diesel::sql_types::{Array, BigInt, Integer, Jsonb, Nullable, Text};

#[declare_sql_function(named_parameters = true)]
extern "SQL" {
    #[sql_name = "pgmq.create"]
    fn pgmq_create(queue_name: Text);

    #[sql_name = "pgmq.create_unlogged"]
    fn pgmq_create_unlogged(queue_name: Text);

    #[sql_name = "pgmq.create_partitioned"]
    fn pgmq_create_partitioned(
        queue_name: Text,
        partition_interval: Text,
        retention_interval: Text,
    );

    #[sql_name = "pgmq.convert_archive_partitioned"]
    fn pgmq_convert_archive_partitioned(
        table_name: Text,
        partition_interval: Text,
        retention_interval: Text,
    );

    #[sql_name = "pgmq.send"]
    fn pgmq_send(queue_name: Text, msg: Jsonb, headers: Jsonb, delay: Integer) -> BigInt;

    #[sql_name = "pgmq.send_batch"]
    fn pgmq_send_batch(
        queue_name: Text,
        msgs: Array<Jsonb>,
        headers: Nullable<Array<Jsonb>>,
        delay: Integer,
    ) -> BigInt;

    #[sql_name = "pgmq.read"]
    fn pgmq_read(queue_name: Text, vt: Integer, qty: Integer) -> message_record;

    #[sql_name = "pgmq.pop"]
    fn pgmq_pop(queue_name: Text, qty: Integer) -> message_record;

    #[sql_name = "pgmq.archive"]
    fn pgmq_archive(queue_name: Text, msg_ids: Array<BigInt>) -> BigInt;

    #[sql_name = "pgmq.delete"]
    fn pgmq_delete(queue_name: Text, msg_ids: Array<BigInt>) -> BigInt;

    #[sql_name = "pgmq.set_vt"]
    fn pgmq_set_vt(queue_name: Text, msg_ids: Array<BigInt>, vt: Integer) -> message_record;

    #[sql_name = "pgmq.create_fifo_index"]
    fn pgmq_create_fifo_index(queue_name: Text);

    #[sql_name = "pgmq.create_fifo_indexes_all"]
    fn pgmq_create_fifo_indexes_all();

    #[sql_name = "pgmq.read_grouped"]
    fn pgmq_read_grouped(queue_name: Text, vt: Integer, qty: Integer) -> message_record;

    #[sql_name = "pgmq.read_grouped_head"]
    fn pgmq_read_grouped_head(queue_name: Text, vt: Integer, qty: Integer) -> message_record;

    #[sql_name = "pgmq.read_grouped_rr"]
    fn pgmq_read_grouped_rr(queue_name: Text, vt: Integer, qty: Integer) -> message_record;

    #[sql_name = "pgmq.bind_topic"]
    fn pgmq_bind_topic(pattern: Text, queue_name: Text);

    #[sql_name = "pgmq.unbind_topic"]
    fn pgmq_unbind_topic(pattern: Text, queue_name: Text);

    #[sql_name = "pgmq.list_topic_bindings"]
    fn pgmq_list_topic_bindings(queue_name: Text) -> list_topic_bindings_row;

    #[sql_name = "pgmq.list_topic_bindings"]
    fn pgmq_list_topic_bindings_all() -> list_topic_bindings_row;

    #[sql_name = "pgmq.send_topic"]
    fn pgmq_send_topic(routing_key: Text, msg: Jsonb, headers: Jsonb, delay: Integer) -> Integer;

    #[sql_name = "pgmq.send_batch_topic"]
    fn pgmq_send_batch_topic(
        routing_key: Text,
        msgs: Array<Jsonb>,
        headers: Nullable<Array<Jsonb>>,
        delay: Integer,
    ) -> send_batch_topic_row;

    #[sql_name = "pgmq.enable_notify_insert"]
    fn pgmq_enable_notify_insert(queue_name: Text, throttle_interval_ms: Integer);

    #[sql_name = "pgmq.update_notify_insert"]
    fn pgmq_update_notify_insert(queue_name: Text, throttle_interval_ms: Integer);

    #[sql_name = "pgmq.disable_notify_insert"]
    fn pgmq_disable_notify_insert(queue_name: Text);

    #[sql_name = "pgmq.list_notify_insert_throttles"]
    fn pgmq_list_notify_insert_throttles() -> list_notify_insert_throttles_row;

    #[sql_name = "pgmq.list_queues"]
    fn pgmq_list_queues() -> queue_record;

    #[sql_name = "pgmq.acquire_queue_lock"]
    fn pgmq_acquire_queue_lock(queue_name: Text);

    #[sql_name = "pgmq.purge_queue"]
    fn pgmq_purge_queue(queue_name: Text) -> BigInt;

    #[sql_name = "pgmq.drop_queue"]
    fn pgmq_drop_queue(queue_name: Text);

    #[sql_name = "pgmq.metrics"]
    fn pgmq_metrics(queue_name: Text) -> metrics_result;

    #[sql_name = "pgmq.metrics_all"]
    fn pgmq_metrics_all() -> metrics_result;

    #[sql_name = "pgmq.read_with_poll"]
    fn pgmq_read_with_poll(
        queue_name: Text,
        vt: Integer,
        qty: Integer,
        max_poll_seconds: Integer,
        poll_interval_ms: Integer,
    ) -> message_record;

    #[sql_name = "pgmq.read_grouped_with_poll"]
    fn pgmq_read_grouped_with_poll(
        queue_name: Text,
        vt: Integer,
        qty: Integer,
        max_poll_seconds: Integer,
        poll_interval_ms: Integer,
    ) -> message_record;

    #[sql_name = "pgmq.read_grouped_rr_with_poll"]
    fn pgmq_read_grouped_rr_with_poll(
        queue_name: Text,
        vt: Integer,
        qty: Integer,
        max_poll_seconds: Integer,
        poll_interval_ms: Integer,
    ) -> message_record;

    #[sql_name = "pgmq.read_grouped_head_with_poll"]
    fn pgmq_read_grouped_head_with_poll(
        queue_name: Text,
        vt: Integer,
        qty: Integer,
        max_poll_seconds: Integer,
        poll_interval_ms: Integer,
    ) -> message_record;
}
