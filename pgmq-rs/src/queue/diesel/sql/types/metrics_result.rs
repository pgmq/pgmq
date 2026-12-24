//! Diesel type definitions/implementations for the `pgmq.metrics_result` SQL type.

use crate::queue::diesel::sql::types::CompositeType;
use crate::types::QueueMetrics;
use diesel::pg::Pg;
use diesel::Selectable;

impl Selectable<Pg> for QueueMetrics {
    type SelectExpression = <schema::metrics_result as CompositeType>::AllFields;

    fn construct_selection() -> Self::SelectExpression {
        <schema::metrics_result as CompositeType>::all_fields()
    }
}

#[allow(non_camel_case_types, non_upper_case_globals, dead_code)]
pub(crate) mod schema {
    use crate::private::Sealed;
    use crate::queue::diesel::sql::types::CompositeType;
    use diesel::{Expression, SqlType};

    #[derive(Debug, Copy, Clone, SqlType)]
    pub struct metrics_result;

    impl Sealed for metrics_result {}

    impl CompositeType for metrics_result {
        type AllFields = AllFields;

        fn all_fields() -> Self::AllFields {
            all_fields
        }
    }
    pub type AllFields = (
        columns::queue_name,
        columns::queue_length,
        columns::newest_msg_age_sec,
        columns::oldest_msg_age_sec,
        columns::total_messages,
        columns::scrape_time,
        columns::queue_visible_length,
        columns::default_partition_length,
    );
    pub const all_fields: AllFields = (
        columns::queue_name,
        columns::queue_length,
        columns::newest_msg_age_sec,
        columns::oldest_msg_age_sec,
        columns::total_messages,
        columns::scrape_time,
        columns::queue_visible_length,
        columns::default_partition_length,
    );
    pub type SqlType = <AllFields as Expression>::SqlType;

    pub mod columns {
        use crate::queue::diesel::sql::functions::Function;
        use diesel::backend::Backend;
        use diesel::expression::ValidGrouping;
        use diesel::query_builder::{AstPass, QueryFragment};
        use diesel::sql_types::{BigInt, Integer, Nullable, Text, Timestamptz};
        use diesel::{AppearsOnTable, Expression, QueryId, QueryResult, SelectableExpression};

        #[derive(QueryId)]
        pub struct queue_name;
        #[derive(QueryId)]
        pub struct queue_length;
        #[derive(QueryId)]
        pub struct newest_msg_age_sec;
        #[derive(QueryId)]
        pub struct oldest_msg_age_sec;
        #[derive(QueryId)]
        pub struct total_messages;
        #[derive(QueryId)]
        pub struct scrape_time;
        #[derive(QueryId)]
        pub struct queue_visible_length;
        #[derive(QueryId)]
        pub struct default_partition_length;

        impl Expression for queue_name {
            type SqlType = Text;
        }
        impl Expression for queue_length {
            type SqlType = BigInt;
        }
        impl Expression for newest_msg_age_sec {
            type SqlType = Nullable<Integer>;
        }
        impl Expression for oldest_msg_age_sec {
            type SqlType = Nullable<Integer>;
        }
        impl Expression for total_messages {
            type SqlType = BigInt;
        }
        impl Expression for scrape_time {
            type SqlType = Timestamptz;
        }
        impl Expression for queue_visible_length {
            type SqlType = BigInt;
        }
        impl Expression for default_partition_length {
            type SqlType = Nullable<BigInt>;
        }

        impl<DB> QueryFragment<DB> for queue_name
        where
            DB: Backend,
        {
            fn walk_ast<'b>(&'b self, mut pass: AstPass<'_, 'b, DB>) -> QueryResult<()> {
                pass.push_identifier("queue_name")
            }
        }
        impl<DB> QueryFragment<DB> for queue_length
        where
            DB: Backend,
        {
            fn walk_ast<'b>(&'b self, mut pass: AstPass<'_, 'b, DB>) -> QueryResult<()> {
                pass.push_identifier("queue_length")
            }
        }
        impl<DB> QueryFragment<DB> for newest_msg_age_sec
        where
            DB: Backend,
        {
            fn walk_ast<'b>(&'b self, mut pass: AstPass<'_, 'b, DB>) -> QueryResult<()> {
                pass.push_identifier("newest_msg_age_sec")
            }
        }
        impl<DB> QueryFragment<DB> for oldest_msg_age_sec
        where
            DB: Backend,
        {
            fn walk_ast<'b>(&'b self, mut pass: AstPass<'_, 'b, DB>) -> QueryResult<()> {
                pass.push_identifier("oldest_msg_age_sec")
            }
        }
        impl<DB> QueryFragment<DB> for total_messages
        where
            DB: Backend,
        {
            fn walk_ast<'b>(&'b self, mut pass: AstPass<'_, 'b, DB>) -> QueryResult<()> {
                pass.push_identifier("total_messages")
            }
        }
        impl<DB> QueryFragment<DB> for scrape_time
        where
            DB: Backend,
        {
            fn walk_ast<'b>(&'b self, mut pass: AstPass<'_, 'b, DB>) -> QueryResult<()> {
                pass.push_identifier("scrape_time")
            }
        }
        impl<DB> QueryFragment<DB> for queue_visible_length
        where
            DB: Backend,
        {
            fn walk_ast<'b>(&'b self, mut pass: AstPass<'_, 'b, DB>) -> QueryResult<()> {
                pass.push_identifier("queue_visible_length")
            }
        }
        impl<DB> QueryFragment<DB> for default_partition_length
        where
            DB: Backend,
        {
            fn walk_ast<'b>(&'b self, mut pass: AstPass<'_, 'b, DB>) -> QueryResult<()> {
                pass.push_identifier("default_partition_length")
            }
        }

        impl ValidGrouping<()> for queue_name {
            type IsAggregate = diesel::expression::is_aggregate::No;
        }
        impl ValidGrouping<()> for queue_length {
            type IsAggregate = diesel::expression::is_aggregate::No;
        }
        impl ValidGrouping<()> for newest_msg_age_sec {
            type IsAggregate = diesel::expression::is_aggregate::No;
        }
        impl ValidGrouping<()> for oldest_msg_age_sec {
            type IsAggregate = diesel::expression::is_aggregate::No;
        }
        impl ValidGrouping<()> for total_messages {
            type IsAggregate = diesel::expression::is_aggregate::No;
        }
        impl ValidGrouping<()> for scrape_time {
            type IsAggregate = diesel::expression::is_aggregate::No;
        }
        impl ValidGrouping<()> for queue_visible_length {
            type IsAggregate = diesel::expression::is_aggregate::No;
        }
        impl ValidGrouping<()> for default_partition_length {
            type IsAggregate = diesel::expression::is_aggregate::No;
        }

        impl AppearsOnTable<super::metrics_result> for queue_name {}
        impl AppearsOnTable<super::metrics_result> for queue_length {}
        impl AppearsOnTable<super::metrics_result> for newest_msg_age_sec {}
        impl AppearsOnTable<super::metrics_result> for oldest_msg_age_sec {}
        impl AppearsOnTable<super::metrics_result> for total_messages {}
        impl AppearsOnTable<super::metrics_result> for scrape_time {}
        impl AppearsOnTable<super::metrics_result> for queue_visible_length {}
        impl AppearsOnTable<super::metrics_result> for default_partition_length {}

        impl SelectableExpression<super::metrics_result> for queue_name {}
        impl SelectableExpression<super::metrics_result> for queue_length {}
        impl SelectableExpression<super::metrics_result> for newest_msg_age_sec {}
        impl SelectableExpression<super::metrics_result> for oldest_msg_age_sec {}
        impl SelectableExpression<super::metrics_result> for total_messages {}
        impl SelectableExpression<super::metrics_result> for scrape_time {}
        impl SelectableExpression<super::metrics_result> for queue_visible_length {}
        impl SelectableExpression<super::metrics_result> for default_partition_length {}

        impl<F> AppearsOnTable<F> for queue_name where F: Function<Return = super::metrics_result> {}
        impl<F> AppearsOnTable<F> for queue_length where F: Function<Return = super::metrics_result> {}
        impl<F> AppearsOnTable<F> for newest_msg_age_sec where F: Function<Return = super::metrics_result> {}
        impl<F> AppearsOnTable<F> for oldest_msg_age_sec where F: Function<Return = super::metrics_result> {}
        impl<F> AppearsOnTable<F> for total_messages where F: Function<Return = super::metrics_result> {}
        impl<F> AppearsOnTable<F> for scrape_time where F: Function<Return = super::metrics_result> {}
        impl<F> AppearsOnTable<F> for queue_visible_length where F: Function<Return = super::metrics_result> {}
        impl<F> AppearsOnTable<F> for default_partition_length where
            F: Function<Return = super::metrics_result>
        {
        }

        impl<F> SelectableExpression<F> for queue_name where F: Function<Return = super::metrics_result> {}
        impl<F> SelectableExpression<F> for queue_length where F: Function<Return = super::metrics_result> {}
        impl<F> SelectableExpression<F> for newest_msg_age_sec where
            F: Function<Return = super::metrics_result>
        {
        }
        impl<F> SelectableExpression<F> for oldest_msg_age_sec where
            F: Function<Return = super::metrics_result>
        {
        }
        impl<F> SelectableExpression<F> for total_messages where F: Function<Return = super::metrics_result> {}
        impl<F> SelectableExpression<F> for scrape_time where F: Function<Return = super::metrics_result> {}
        impl<F> SelectableExpression<F> for queue_visible_length where
            F: Function<Return = super::metrics_result>
        {
        }
        impl<F> SelectableExpression<F> for default_partition_length where
            F: Function<Return = super::metrics_result>
        {
        }
    }
}
