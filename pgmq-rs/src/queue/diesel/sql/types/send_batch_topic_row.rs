//! Diesel type definitions/implementations for the type returned by `pgmq.send_batch_topic`.

use crate::queue::diesel::sql::types::CompositeType;
use crate::types::SendBatchTopicRow;
use diesel::pg::Pg;
use diesel::Selectable;

impl Selectable<Pg> for SendBatchTopicRow {
    type SelectExpression = <schema::send_batch_topic_row as CompositeType>::AllFields;

    fn construct_selection() -> Self::SelectExpression {
        <schema::send_batch_topic_row as CompositeType>::all_fields()
    }
}

#[allow(non_camel_case_types, non_upper_case_globals, dead_code)]
pub(crate) mod schema {
    use crate::private::Sealed;
    use crate::queue::diesel::sql::types::CompositeType;
    use diesel::{Expression, SqlType};

    #[derive(Debug, Copy, Clone, SqlType)]
    pub struct send_batch_topic_row;

    impl Sealed for send_batch_topic_row {}

    impl CompositeType for send_batch_topic_row {
        type AllFields = AllFields;

        fn all_fields() -> Self::AllFields {
            all_fields
        }
    }
    pub type AllFields = (columns::queue_name, columns::msg_id);
    pub const all_fields: AllFields = (columns::queue_name, columns::msg_id);
    pub type SqlType = <AllFields as Expression>::SqlType;

    pub mod columns {
        use crate::queue::diesel::sql::functions::Function;
        use diesel::backend::Backend;
        use diesel::expression::ValidGrouping;
        use diesel::query_builder::{AstPass, QueryFragment};
        use diesel::sql_types::{BigInt, Text};
        use diesel::{AppearsOnTable, Expression, QueryId, QueryResult, SelectableExpression};

        #[derive(QueryId)]
        pub struct queue_name;
        #[derive(QueryId)]
        pub struct msg_id;

        impl Expression for queue_name {
            type SqlType = Text;
        }
        impl Expression for msg_id {
            type SqlType = BigInt;
        }

        impl<DB> QueryFragment<DB> for queue_name
        where
            DB: Backend,
        {
            fn walk_ast<'b>(&'b self, mut pass: AstPass<'_, 'b, DB>) -> QueryResult<()> {
                pass.push_identifier("queue_name")
            }
        }
        impl<DB> QueryFragment<DB> for msg_id
        where
            DB: Backend,
        {
            fn walk_ast<'b>(&'b self, mut pass: AstPass<'_, 'b, DB>) -> QueryResult<()> {
                pass.push_identifier("msg_id")
            }
        }

        impl ValidGrouping<()> for queue_name {
            type IsAggregate = diesel::expression::is_aggregate::No;
        }
        impl ValidGrouping<()> for msg_id {
            type IsAggregate = diesel::expression::is_aggregate::No;
        }

        impl AppearsOnTable<super::send_batch_topic_row> for queue_name {}
        impl AppearsOnTable<super::send_batch_topic_row> for msg_id {}

        impl SelectableExpression<super::send_batch_topic_row> for queue_name {}
        impl SelectableExpression<super::send_batch_topic_row> for msg_id {}

        impl<F> AppearsOnTable<F> for queue_name where F: Function<Return = super::send_batch_topic_row> {}
        impl<F> AppearsOnTable<F> for msg_id where F: Function<Return = super::send_batch_topic_row> {}

        impl<F> SelectableExpression<F> for queue_name where
            F: Function<Return = super::send_batch_topic_row>
        {
        }
        impl<F> SelectableExpression<F> for msg_id where F: Function<Return = super::send_batch_topic_row> {}
    }
}
