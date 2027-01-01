use crate::queue::diesel::sql::functions::Function;
use crate::queue::diesel::sql::pgmq_send_batch_topic_utils;
use crate::queue::diesel::sql::types::send_batch_topic_row::schema::send_batch_topic_row;
use crate::queue::diesel::sql::types::CompositeType;
use diesel::query_builder::AsQuery;
use diesel::query_source::QueryRelation;
use diesel::{Expression, QuerySource};

impl<A: Copy, B: Copy, C: Copy, D: Copy> QuerySource
    for pgmq_send_batch_topic_utils::pgmq_send_batch_topic<A, B, C, D>
{
    type FromClause = Self;
    type DefaultSelection = <send_batch_topic_row as CompositeType>::AllFields;

    fn from_clause(&self) -> Self::FromClause {
        *self
    }

    fn default_selection(&self) -> Self::DefaultSelection {
        <send_batch_topic_row as CompositeType>::all_fields()
    }
}

impl<A: Copy, B: Copy, C: Copy, D: Copy> AsQuery
    for pgmq_send_batch_topic_utils::pgmq_send_batch_topic<A, B, C, D>
{
    type SqlType = <<send_batch_topic_row as CompositeType>::AllFields as Expression>::SqlType;
    type Query = diesel::internal::table_macro::SelectStatement<
        diesel::internal::table_macro::FromClause<Self>,
    >;

    fn as_query(self) -> Self::Query {
        diesel::internal::table_macro::SelectStatement::simple(self)
    }
}

impl<A: Copy, B: Copy, C: Copy, D: Copy> QueryRelation
    for pgmq_send_batch_topic_utils::pgmq_send_batch_topic<A, B, C, D>
{
    type AllColumns = <send_batch_topic_row as CompositeType>::AllFields;

    fn all_columns() -> Self::AllColumns {
        <send_batch_topic_row as CompositeType>::all_fields()
    }
}

impl<A: Copy, B: Copy, C: Copy, D: Copy> Function
    for pgmq_send_batch_topic_utils::pgmq_send_batch_topic<A, B, C, D>
{
    type Return = send_batch_topic_row;
}
