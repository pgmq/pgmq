//! Manual column type and trait implementations for PGMQ's Diesel SQL function return types
//! that are required in order to support selecting fields from the functions.

// Todo: There's an in-progress proposal to add support for selecting from a SQL function to
//  diesel itself. However, it's taking a while for the proposal to be completed, so for now we
//  manually implement the required column types and traits. Once the proposal is completed, this
//  entire `mod` will not be needed.
//  Relevant proposal: <https://github.com/diesel-rs/diesel/discussions/5262>

pub(crate) mod list_notify_insert_throttles_row;
pub(crate) mod list_topic_bindings_row;
pub(crate) mod message_record;
pub(crate) mod metrics_result;
pub(crate) mod queue_record;
pub(crate) mod send_batch_topic_row;

use crate::private::Sealed;
use diesel::expression::ValidGrouping;
use diesel::sql_types::SqlType;
use diesel::SelectableExpression;

#[allow(private_bounds)]
pub trait CompositeType: SqlType + Sized + Sealed {
    type AllFields: SelectableExpression<Self> + ValidGrouping<()>;
    fn all_fields() -> Self::AllFields;
}
