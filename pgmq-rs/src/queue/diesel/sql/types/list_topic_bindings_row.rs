//! Diesel type definitions/implementations for the type returned by `pgmq.list_topic_bindings`.

use crate::queue::diesel::sql::types::CompositeType;
use crate::types::ListTopicBindingsRow;
use diesel::pg::Pg;
use diesel::Selectable;

impl Selectable<Pg> for ListTopicBindingsRow {
    type SelectExpression = <schema::list_topic_bindings_row as CompositeType>::AllFields;

    fn construct_selection() -> Self::SelectExpression {
        <schema::list_topic_bindings_row as CompositeType>::all_fields()
    }
}

#[allow(non_camel_case_types, non_upper_case_globals, dead_code)]
pub(crate) mod schema {
    use crate::private::Sealed;
    use crate::queue::diesel::sql::types::CompositeType;
    use diesel::{Expression, SqlType};

    #[derive(Debug, Copy, Clone, SqlType)]
    pub struct list_topic_bindings_row;

    impl Sealed for list_topic_bindings_row {}

    impl CompositeType for list_topic_bindings_row {
        type AllFields = AllFields;

        fn all_fields() -> Self::AllFields {
            all_fields
        }
    }
    pub type AllFields = (
        columns::pattern,
        columns::queue_name,
        columns::bound_at,
        columns::compiled_regex,
    );
    pub const all_fields: AllFields = (
        columns::pattern,
        columns::queue_name,
        columns::bound_at,
        columns::compiled_regex,
    );
    pub type SqlType = <AllFields as Expression>::SqlType;

    pub mod columns {
        use crate::queue::diesel::sql::functions::Function;
        use diesel::backend::Backend;
        use diesel::expression::ValidGrouping;
        use diesel::query_builder::{AstPass, QueryFragment};
        use diesel::sql_types::{Text, Timestamptz};
        use diesel::{AppearsOnTable, Expression, QueryId, QueryResult, SelectableExpression};

        #[derive(QueryId)]
        pub struct pattern;
        #[derive(QueryId)]
        pub struct queue_name;
        #[derive(QueryId)]
        pub struct bound_at;
        #[derive(QueryId)]
        pub struct compiled_regex;

        impl Expression for pattern {
            type SqlType = Text;
        }
        impl Expression for queue_name {
            type SqlType = Text;
        }
        impl Expression for bound_at {
            type SqlType = Timestamptz;
        }
        impl Expression for compiled_regex {
            type SqlType = Text;
        }

        impl<DB> QueryFragment<DB> for pattern
        where
            DB: Backend,
        {
            fn walk_ast<'b>(&'b self, mut pass: AstPass<'_, 'b, DB>) -> QueryResult<()> {
                pass.push_identifier("pattern")
            }
        }
        impl<DB> QueryFragment<DB> for queue_name
        where
            DB: Backend,
        {
            fn walk_ast<'b>(&'b self, mut pass: AstPass<'_, 'b, DB>) -> QueryResult<()> {
                pass.push_identifier("queue_name")
            }
        }
        impl<DB> QueryFragment<DB> for bound_at
        where
            DB: Backend,
        {
            fn walk_ast<'b>(&'b self, mut pass: AstPass<'_, 'b, DB>) -> QueryResult<()> {
                pass.push_identifier("bound_at")
            }
        }
        impl<DB> QueryFragment<DB> for compiled_regex
        where
            DB: Backend,
        {
            fn walk_ast<'b>(&'b self, mut pass: AstPass<'_, 'b, DB>) -> QueryResult<()> {
                pass.push_identifier("compiled_regex")
            }
        }

        impl ValidGrouping<()> for pattern {
            type IsAggregate = diesel::expression::is_aggregate::No;
        }
        impl ValidGrouping<()> for queue_name {
            type IsAggregate = diesel::expression::is_aggregate::No;
        }
        impl ValidGrouping<()> for bound_at {
            type IsAggregate = diesel::expression::is_aggregate::No;
        }
        impl ValidGrouping<()> for compiled_regex {
            type IsAggregate = diesel::expression::is_aggregate::No;
        }

        impl AppearsOnTable<super::list_topic_bindings_row> for pattern {}
        impl AppearsOnTable<super::list_topic_bindings_row> for queue_name {}
        impl AppearsOnTable<super::list_topic_bindings_row> for bound_at {}
        impl AppearsOnTable<super::list_topic_bindings_row> for compiled_regex {}

        impl SelectableExpression<super::list_topic_bindings_row> for pattern {}
        impl SelectableExpression<super::list_topic_bindings_row> for queue_name {}
        impl SelectableExpression<super::list_topic_bindings_row> for bound_at {}
        impl SelectableExpression<super::list_topic_bindings_row> for compiled_regex {}

        impl<F> AppearsOnTable<F> for pattern where F: Function<Return = super::list_topic_bindings_row> {}
        impl<F> AppearsOnTable<F> for queue_name where F: Function<Return = super::list_topic_bindings_row> {}
        impl<F> AppearsOnTable<F> for bound_at where F: Function<Return = super::list_topic_bindings_row> {}
        impl<F> AppearsOnTable<F> for compiled_regex where
            F: Function<Return = super::list_topic_bindings_row>
        {
        }

        impl<F> SelectableExpression<F> for pattern where
            F: Function<Return = super::list_topic_bindings_row>
        {
        }
        impl<F> SelectableExpression<F> for queue_name where
            F: Function<Return = super::list_topic_bindings_row>
        {
        }
        impl<F> SelectableExpression<F> for bound_at where
            F: Function<Return = super::list_topic_bindings_row>
        {
        }
        impl<F> SelectableExpression<F> for compiled_regex where
            F: Function<Return = super::list_topic_bindings_row>
        {
        }
    }
}
