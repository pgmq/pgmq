use crate::queue::diesel::sql::functions::Function;
use crate::queue::diesel::sql::pgmq_list_topic_bindings_utils::pgmq_list_topic_bindings;
use crate::queue::diesel::sql::types::list_topic_bindings_row::schema::list_topic_bindings_row;
use crate::queue::diesel::sql::types::CompositeType;
use diesel::query_builder::AsQuery;
use diesel::query_source::QueryRelation;
use diesel::{Expression, QuerySource};

impl<A: Copy> QuerySource for pgmq_list_topic_bindings<A> {
    type FromClause = Self;
    type DefaultSelection = <list_topic_bindings_row as CompositeType>::AllFields;

    fn from_clause(&self) -> Self::FromClause {
        *self
    }

    fn default_selection(&self) -> Self::DefaultSelection {
        <list_topic_bindings_row as CompositeType>::all_fields()
    }
}

impl<A: Copy> AsQuery for pgmq_list_topic_bindings<A> {
    type SqlType = <<list_topic_bindings_row as CompositeType>::AllFields as Expression>::SqlType;
    type Query = diesel::internal::table_macro::SelectStatement<
        diesel::internal::table_macro::FromClause<Self>,
    >;

    fn as_query(self) -> Self::Query {
        diesel::internal::table_macro::SelectStatement::simple(self)
    }
}

impl<A: Copy> QueryRelation for pgmq_list_topic_bindings<A> {
    type AllColumns = <list_topic_bindings_row as CompositeType>::AllFields;

    fn all_columns() -> Self::AllColumns {
        <list_topic_bindings_row as CompositeType>::all_fields()
    }
}

impl<A: Copy> Function for pgmq_list_topic_bindings<A> {
    type Return = list_topic_bindings_row;
}
