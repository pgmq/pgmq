//! Diesel type definitions/implementations for the `pgmq.queue_record` SQL type.

use crate::queue::diesel::sql::types::CompositeType;
use crate::types::PGMQueueMeta;
use diesel::pg::Pg;
use diesel::{Queryable, Selectable};
use std::convert::Infallible;

/// Tuple representing the Rust types corresponding to the `pgmq.meta` table columns
type PGMQueueMetaTuple =
    <PGMQueueMeta as Queryable<crate::queue::diesel::schema::meta::SqlType, Pg>>::Row;

/*
For some reason, implementing `From` results in the following compilation error in `queue/rust_postgres/mod.rs`:

   "conflicting implementations of trait `TryFrom<tokio_postgres::Row>` for type `PGMQueueMeta`"

However, implementing `TryFrom` does not trigger the error.
*/
#[allow(clippy::infallible_try_from)]
impl TryFrom<PGMQueueMetaTuple> for PGMQueueMeta {
    type Error = Infallible;

    fn try_from(
        (queue_name, is_partitioned, is_unlogged, created_at): PGMQueueMetaTuple,
    ) -> Result<Self, Self::Error> {
        Ok(Self {
            queue_name,
            is_partitioned,
            is_unlogged,
            created_at,
        })
    }
}

/// Wrapper around the main [`PGMQueueMeta`] because in order to select from a SQL function we need
/// to omit the `"schema"."table".` prefix that's added for each field defined in
/// [`crate::queue::diesel::schema::meta::columns`]. This wrapper allows us to provide different
/// columns/fields that omit the `"schema"."table".` via custom [`Selectable`] and [`Queryable`]
/// implementations.
pub(crate) struct PGMQueueMetaWrapper(pub(crate) PGMQueueMeta);

impl Selectable<Pg> for PGMQueueMetaWrapper {
    type SelectExpression = <schema::queue_record as CompositeType>::AllFields;

    fn construct_selection() -> Self::SelectExpression {
        <schema::queue_record as CompositeType>::all_fields()
    }
}

impl Queryable<schema::SqlType, Pg> for PGMQueueMetaWrapper {
    type Row = PGMQueueMetaTuple;

    fn build(row: Self::Row) -> diesel::deserialize::Result<Self> {
        Ok(Self(row.try_into()?))
    }
}

#[allow(non_camel_case_types, non_upper_case_globals, dead_code)]
pub(crate) mod schema {
    use crate::private::Sealed;
    use diesel::{Expression, SqlType};

    #[derive(Debug, Copy, Clone, SqlType)]
    #[diesel(postgres_type(schema = "pgmq", name = "queue_record"))]
    pub struct queue_record;

    impl Sealed for queue_record {}

    impl crate::queue::diesel::sql::types::CompositeType for queue_record {
        type AllFields = AllFields;

        fn all_fields() -> Self::AllFields {
            all_fields
        }
    }

    pub type AllFields = (
        columns::queue_name,
        columns::is_partitioned,
        columns::is_unlogged,
        columns::created_at,
    );
    pub const all_fields: AllFields = (
        columns::queue_name,
        columns::is_partitioned,
        columns::is_unlogged,
        columns::created_at,
    );
    pub type SqlType = <AllFields as Expression>::SqlType;

    pub(crate) mod columns {
        use crate::queue::diesel::sql::functions::Function;
        use diesel::backend::Backend;
        use diesel::expression::ValidGrouping;
        use diesel::query_builder::{AstPass, QueryFragment};
        use diesel::sql_types::{Bool, Text, Timestamptz};
        use diesel::{AppearsOnTable, Expression, QueryId, QueryResult, SelectableExpression};

        #[derive(QueryId)]
        pub struct queue_name;
        #[derive(QueryId)]
        pub struct is_partitioned;
        #[derive(QueryId)]
        pub struct is_unlogged;
        #[derive(QueryId)]
        pub struct created_at;

        impl Expression for queue_name {
            type SqlType = Text;
        }
        impl Expression for is_partitioned {
            type SqlType = Bool;
        }
        impl Expression for is_unlogged {
            type SqlType = Bool;
        }
        impl Expression for created_at {
            type SqlType = Timestamptz;
        }

        impl<DB> QueryFragment<DB> for queue_name
        where
            DB: Backend,
        {
            #[allow(non_snake_case)]
            fn walk_ast<'b>(&'b self, mut pass: AstPass<'_, 'b, DB>) -> QueryResult<()> {
                pass.push_identifier("queue_name")
            }
        }
        impl<DB> QueryFragment<DB> for is_partitioned
        where
            DB: Backend,
        {
            fn walk_ast<'b>(&'b self, mut pass: AstPass<'_, 'b, DB>) -> QueryResult<()> {
                pass.push_identifier("is_partitioned")
            }
        }
        impl<DB> QueryFragment<DB> for is_unlogged
        where
            DB: Backend,
        {
            fn walk_ast<'b>(&'b self, mut pass: AstPass<'_, 'b, DB>) -> QueryResult<()> {
                pass.push_identifier("is_unlogged")
            }
        }
        impl<DB> QueryFragment<DB> for created_at
        where
            DB: Backend,
        {
            fn walk_ast<'b>(&'b self, mut pass: AstPass<'_, 'b, DB>) -> QueryResult<()> {
                pass.push_identifier("created_at")
            }
        }

        impl ValidGrouping<()> for queue_name {
            type IsAggregate = diesel::expression::is_aggregate::No;
        }
        impl ValidGrouping<()> for is_partitioned {
            type IsAggregate = diesel::expression::is_aggregate::No;
        }
        impl ValidGrouping<()> for is_unlogged {
            type IsAggregate = diesel::expression::is_aggregate::No;
        }
        impl ValidGrouping<()> for created_at {
            type IsAggregate = diesel::expression::is_aggregate::No;
        }

        impl AppearsOnTable<super::queue_record> for queue_name {}
        impl AppearsOnTable<super::queue_record> for is_partitioned {}
        impl AppearsOnTable<super::queue_record> for is_unlogged {}
        impl AppearsOnTable<super::queue_record> for created_at {}

        impl SelectableExpression<super::queue_record> for queue_name {}
        impl SelectableExpression<super::queue_record> for is_partitioned {}
        impl SelectableExpression<super::queue_record> for is_unlogged {}
        impl SelectableExpression<super::queue_record> for created_at {}

        impl<F> AppearsOnTable<F> for queue_name where F: Function<Return = super::queue_record> {}
        impl<F> AppearsOnTable<F> for is_partitioned where F: Function<Return = super::queue_record> {}
        impl<F> AppearsOnTable<F> for is_unlogged where F: Function<Return = super::queue_record> {}
        impl<F> AppearsOnTable<F> for created_at where F: Function<Return = super::queue_record> {}

        impl<F> SelectableExpression<F> for queue_name where F: Function<Return = super::queue_record> {}
        impl<F> SelectableExpression<F> for is_partitioned where F: Function<Return = super::queue_record> {}
        impl<F> SelectableExpression<F> for is_unlogged where F: Function<Return = super::queue_record> {}
        impl<F> SelectableExpression<F> for created_at where F: Function<Return = super::queue_record> {}
    }
}
