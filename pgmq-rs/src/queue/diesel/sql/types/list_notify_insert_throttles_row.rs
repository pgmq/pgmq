//! Diesel type definitions/implementations for the type returned by `pgmq.list_notify_insert_throttles`.

use crate::queue::diesel::sql::types::CompositeType;
use crate::types::ListNotifyInsertThrottlesRow;
use diesel::pg::Pg;
use diesel::Selectable;

impl Selectable<Pg> for ListNotifyInsertThrottlesRow {
    type SelectExpression = <schema::list_notify_insert_throttles_row as CompositeType>::AllFields;

    fn construct_selection() -> Self::SelectExpression {
        <schema::list_notify_insert_throttles_row as CompositeType>::all_fields()
    }
}

#[allow(non_camel_case_types, non_upper_case_globals, dead_code)]
pub(crate) mod schema {
    use crate::private::Sealed;
    use crate::queue::diesel::sql::types::CompositeType;
    use diesel::{Expression, SqlType};

    #[derive(Debug, Copy, Clone, SqlType)]
    pub struct list_notify_insert_throttles_row;

    impl Sealed for list_notify_insert_throttles_row {}

    impl CompositeType for list_notify_insert_throttles_row {
        type AllFields = AllFields;

        fn all_fields() -> Self::AllFields {
            all_fields
        }
    }
    pub type AllFields = (
        columns::queue_name,
        columns::throttle_interval_ms,
        columns::last_notified_at,
    );
    pub const all_fields: AllFields = (
        columns::queue_name,
        columns::throttle_interval_ms,
        columns::last_notified_at,
    );
    pub type SqlType = <AllFields as Expression>::SqlType;

    pub mod columns {
        use crate::queue::diesel::sql::functions::Function;
        use diesel::backend::Backend;
        use diesel::expression::ValidGrouping;
        use diesel::query_builder::{AstPass, QueryFragment};
        use diesel::sql_types::{Integer, Text, Timestamptz};
        use diesel::{AppearsOnTable, Expression, QueryId, QueryResult, SelectableExpression};

        #[derive(QueryId)]
        pub struct queue_name;
        #[derive(QueryId)]
        pub struct throttle_interval_ms;
        #[derive(QueryId)]
        pub struct last_notified_at;

        impl Expression for queue_name {
            type SqlType = Text;
        }
        impl Expression for throttle_interval_ms {
            type SqlType = Integer;
        }
        impl Expression for last_notified_at {
            type SqlType = Timestamptz;
        }

        impl<DB> QueryFragment<DB> for queue_name
        where
            DB: Backend,
        {
            fn walk_ast<'b>(&'b self, mut pass: AstPass<'_, 'b, DB>) -> QueryResult<()> {
                pass.push_identifier("queue_name")
            }
        }
        impl<DB> QueryFragment<DB> for throttle_interval_ms
        where
            DB: Backend,
        {
            fn walk_ast<'b>(&'b self, mut pass: AstPass<'_, 'b, DB>) -> QueryResult<()> {
                pass.push_identifier("throttle_interval_ms")
            }
        }
        impl<DB> QueryFragment<DB> for last_notified_at
        where
            DB: Backend,
        {
            fn walk_ast<'b>(&'b self, mut pass: AstPass<'_, 'b, DB>) -> QueryResult<()> {
                pass.push_identifier("last_notified_at")
            }
        }

        impl ValidGrouping<()> for queue_name {
            type IsAggregate = diesel::expression::is_aggregate::No;
        }
        impl ValidGrouping<()> for throttle_interval_ms {
            type IsAggregate = diesel::expression::is_aggregate::No;
        }
        impl ValidGrouping<()> for last_notified_at {
            type IsAggregate = diesel::expression::is_aggregate::No;
        }

        impl AppearsOnTable<super::list_notify_insert_throttles_row> for queue_name {}
        impl AppearsOnTable<super::list_notify_insert_throttles_row> for throttle_interval_ms {}
        impl AppearsOnTable<super::list_notify_insert_throttles_row> for last_notified_at {}

        impl SelectableExpression<super::list_notify_insert_throttles_row> for queue_name {}
        impl SelectableExpression<super::list_notify_insert_throttles_row> for throttle_interval_ms {}
        impl SelectableExpression<super::list_notify_insert_throttles_row> for last_notified_at {}

        impl<F> AppearsOnTable<F> for queue_name where
            F: Function<Return = super::list_notify_insert_throttles_row>
        {
        }
        impl<F> AppearsOnTable<F> for throttle_interval_ms where
            F: Function<Return = super::list_notify_insert_throttles_row>
        {
        }
        impl<F> AppearsOnTable<F> for last_notified_at where
            F: Function<Return = super::list_notify_insert_throttles_row>
        {
        }

        impl<F> SelectableExpression<F> for queue_name where
            F: Function<Return = super::list_notify_insert_throttles_row>
        {
        }
        impl<F> SelectableExpression<F> for throttle_interval_ms where
            F: Function<Return = super::list_notify_insert_throttles_row>
        {
        }
        impl<F> SelectableExpression<F> for last_notified_at where
            F: Function<Return = super::list_notify_insert_throttles_row>
        {
        }
    }
}
