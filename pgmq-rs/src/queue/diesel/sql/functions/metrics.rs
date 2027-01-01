use crate::queue::diesel::sql::functions::Function;
use crate::queue::diesel::sql::pgmq_metrics_utils::pgmq_metrics;
use crate::queue::diesel::sql::types::metrics_result::schema::metrics_result;
use crate::queue::diesel::sql::types::CompositeType;
use diesel::query_builder::AsQuery;
use diesel::query_source::QueryRelation;
use diesel::{Expression, QuerySource};

impl<A: Copy> QuerySource for pgmq_metrics<A> {
    type FromClause = Self;
    type DefaultSelection = <metrics_result as CompositeType>::AllFields;

    fn from_clause(&self) -> Self::FromClause {
        *self
    }

    fn default_selection(&self) -> Self::DefaultSelection {
        <metrics_result as CompositeType>::all_fields()
    }
}

impl<A: Copy> AsQuery for pgmq_metrics<A> {
    type SqlType = <<metrics_result as CompositeType>::AllFields as Expression>::SqlType;
    type Query = diesel::internal::table_macro::SelectStatement<
        diesel::internal::table_macro::FromClause<Self>,
    >;

    fn as_query(self) -> Self::Query {
        diesel::internal::table_macro::SelectStatement::simple(self)
    }
}

impl<A: Copy> QueryRelation for pgmq_metrics<A> {
    type AllColumns = <metrics_result as CompositeType>::AllFields;

    fn all_columns() -> Self::AllColumns {
        <metrics_result as CompositeType>::all_fields()
    }
}

impl<A: Copy> Function for pgmq_metrics<A> {
    type Return = metrics_result;
}
