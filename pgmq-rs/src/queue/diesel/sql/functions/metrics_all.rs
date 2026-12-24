use crate::queue::diesel::sql::functions::Function;
use crate::queue::diesel::sql::pgmq_metrics_all_utils::pgmq_metrics_all;
use crate::queue::diesel::sql::types::metrics_result::schema::metrics_result;
use crate::queue::diesel::sql::types::CompositeType;
use diesel::query_builder::AsQuery;
use diesel::query_source::QueryRelation;
use diesel::{Expression, QuerySource};

impl QuerySource for pgmq_metrics_all {
    type FromClause = Self;
    type DefaultSelection = <metrics_result as CompositeType>::AllFields;

    fn from_clause(&self) -> Self::FromClause {
        *self
    }

    fn default_selection(&self) -> Self::DefaultSelection {
        <metrics_result as CompositeType>::all_fields()
    }
}

impl AsQuery for pgmq_metrics_all {
    type SqlType = <<metrics_result as CompositeType>::AllFields as Expression>::SqlType;
    type Query = diesel::internal::table_macro::SelectStatement<
        diesel::internal::table_macro::FromClause<Self>,
    >;

    fn as_query(self) -> Self::Query {
        diesel::internal::table_macro::SelectStatement::simple(self)
    }
}

impl QueryRelation for pgmq_metrics_all {
    type AllColumns = <metrics_result as CompositeType>::AllFields;

    fn all_columns() -> Self::AllColumns {
        <metrics_result as CompositeType>::all_fields()
    }
}

impl Function for pgmq_metrics_all {
    type Return = metrics_result;
}
