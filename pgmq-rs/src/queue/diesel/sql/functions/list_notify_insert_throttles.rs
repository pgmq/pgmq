use crate::queue::diesel::sql::functions::Function;
use crate::queue::diesel::sql::pgmq_list_notify_insert_throttles_utils::pgmq_list_notify_insert_throttles;
use crate::queue::diesel::sql::types::list_notify_insert_throttles_row::schema::list_notify_insert_throttles_row;
use crate::queue::diesel::sql::types::CompositeType;
use diesel::query_builder::AsQuery;
use diesel::query_source::QueryRelation;
use diesel::{Expression, QuerySource};

impl QuerySource for pgmq_list_notify_insert_throttles {
    type FromClause = Self;
    type DefaultSelection = <list_notify_insert_throttles_row as CompositeType>::AllFields;

    fn from_clause(&self) -> Self::FromClause {
        *self
    }

    fn default_selection(&self) -> Self::DefaultSelection {
        <list_notify_insert_throttles_row as CompositeType>::all_fields()
    }
}

impl AsQuery for pgmq_list_notify_insert_throttles {
    type SqlType =
        <<list_notify_insert_throttles_row as CompositeType>::AllFields as Expression>::SqlType;
    type Query = diesel::internal::table_macro::SelectStatement<
        diesel::internal::table_macro::FromClause<Self>,
    >;

    fn as_query(self) -> Self::Query {
        diesel::internal::table_macro::SelectStatement::simple(self)
    }
}

impl QueryRelation for pgmq_list_notify_insert_throttles {
    type AllColumns = <list_notify_insert_throttles_row as CompositeType>::AllFields;

    fn all_columns() -> Self::AllColumns {
        <list_notify_insert_throttles_row as CompositeType>::all_fields()
    }
}

impl Function for pgmq_list_notify_insert_throttles {
    type Return = list_notify_insert_throttles_row;
}
