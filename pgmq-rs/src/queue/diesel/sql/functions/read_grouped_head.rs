use crate::queue::diesel::sql::functions::Function;
use crate::queue::diesel::sql::pgmq_read_grouped_head_utils::pgmq_read_grouped_head;
use crate::queue::diesel::sql::types::message_record::schema::message_record;
use crate::queue::diesel::sql::types::CompositeType;
use diesel::query_builder::AsQuery;
use diesel::query_source::QueryRelation;
use diesel::{Expression, QuerySource};

impl<A: Copy, B: Copy, C: Copy> QuerySource for pgmq_read_grouped_head<A, B, C> {
    type FromClause = Self;
    type DefaultSelection = <message_record as CompositeType>::AllFields;

    fn from_clause(&self) -> Self::FromClause {
        *self
    }

    fn default_selection(&self) -> Self::DefaultSelection {
        <message_record as CompositeType>::all_fields()
    }
}

impl<A: Copy, B: Copy, C: Copy> AsQuery for pgmq_read_grouped_head<A, B, C> {
    type SqlType = <<message_record as CompositeType>::AllFields as Expression>::SqlType;
    type Query = diesel::internal::table_macro::SelectStatement<
        diesel::internal::table_macro::FromClause<Self>,
    >;

    fn as_query(self) -> Self::Query {
        diesel::internal::table_macro::SelectStatement::simple(self)
    }
}

impl<A: Copy, B: Copy, C: Copy> QueryRelation for pgmq_read_grouped_head<A, B, C> {
    type AllColumns = <message_record as CompositeType>::AllFields;

    fn all_columns() -> Self::AllColumns {
        <message_record as CompositeType>::all_fields()
    }
}

impl<A: Copy, B: Copy, C: Copy> Function for pgmq_read_grouped_head<A, B, C> {
    type Return = message_record;
}
