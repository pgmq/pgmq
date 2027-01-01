use crate::queue::diesel::sql::functions::Function;
use crate::queue::diesel::sql::pgmq_list_queues_utils::pgmq_list_queues;
use crate::queue::diesel::sql::types::queue_record::schema::queue_record;
use crate::queue::diesel::sql::types::CompositeType;
use diesel::query_builder::AsQuery;
use diesel::query_source::QueryRelation;
use diesel::{Expression, QuerySource};

impl QuerySource for pgmq_list_queues {
    type FromClause = Self;
    type DefaultSelection = <queue_record as CompositeType>::AllFields;

    fn from_clause(&self) -> Self::FromClause {
        *self
    }

    fn default_selection(&self) -> Self::DefaultSelection {
        <queue_record as CompositeType>::all_fields()
    }
}

impl AsQuery for pgmq_list_queues {
    type SqlType = <<queue_record as CompositeType>::AllFields as Expression>::SqlType;
    type Query = diesel::internal::table_macro::SelectStatement<
        diesel::internal::table_macro::FromClause<Self>,
    >;

    fn as_query(self) -> Self::Query {
        diesel::internal::table_macro::SelectStatement::simple(self)
    }
}

impl QueryRelation for pgmq_list_queues {
    type AllColumns = <queue_record as CompositeType>::AllFields;

    fn all_columns() -> Self::AllColumns {
        <queue_record as CompositeType>::all_fields()
    }
}

impl Function for pgmq_list_queues {
    type Return = queue_record;
}
