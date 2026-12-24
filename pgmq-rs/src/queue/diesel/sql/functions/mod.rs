//! Manual trait implementations for PGMQ's Diesel SQL functions that are required in order to
//! support selecting fields from the functions.

// Todo: There's an in-progress proposal to add support for selecting from a SQL function to
//  diesel itself. However, it's taking a while for the proposal to be completed, so for now we
//  manually implement the required traits. Once the proposal is completed, this entire `mod` will
//  not be needed. Relevant proposal: <https://github.com/diesel-rs/diesel/discussions/5262>

mod list_notify_insert_throttles;
mod list_queues;
mod list_topic_bindings;
mod list_topic_bindings_all;
mod metrics;
mod metrics_all;
mod pop;
mod read;
mod read_grouped;
mod read_grouped_head;
mod read_grouped_head_with_poll;
mod read_grouped_rr;
mod read_grouped_rr_with_poll;
mod read_grouped_with_poll;
mod read_with_poll;
mod send_batch_topic;
mod set_vt;

pub(crate) trait Function {
    type Return;
}
