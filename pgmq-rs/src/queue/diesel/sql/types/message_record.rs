//! Diesel type definitions/implementations for the `pgmq.message_record` SQL type.

use crate::queue::diesel::sql::types::CompositeType;
use crate::Message;
use chrono::{DateTime, Utc};
use diesel::pg::Pg;
use diesel::{Queryable, Selectable};

/// Tuple containing the types of the fields in the [`Message`] struct, except for the `message`
/// and `headers` fields, which use `serde_json::Value` directly  instead of generic type parameters.
/// The `message` and `headers` fields are mapped to the required generic types in [`TryFrom`] below.
type MessageTuple = (
    i64,
    i32,
    DateTime<Utc>,
    Option<DateTime<Utc>>,
    DateTime<Utc>,
    serde_json::Value,
    Option<serde_json::Value>,
);

impl<T, H> TryFrom<MessageTuple> for Message<T, H>
where
    T: for<'de> serde::Deserialize<'de>,
    H: for<'de> serde::Deserialize<'de>,
{
    type Error = serde_json::Error;

    fn try_from(value: MessageTuple) -> Result<Self, Self::Error> {
        Ok(Self {
            msg_id: value.0,
            read_ct: value.1,
            enqueued_at: value.2,
            last_read_at: value.3,
            vt: value.4,
            message: T::deserialize(value.5)?,
            headers: {
                if let Some(headers) = value.6 {
                    Some(H::deserialize(headers)?)
                } else {
                    None
                }
            },
        })
    }
}

impl<T, H> Selectable<Pg> for Message<T, H> {
    type SelectExpression = <schema::message_record as CompositeType>::AllFields;

    fn construct_selection() -> Self::SelectExpression {
        <schema::message_record as CompositeType>::all_fields()
    }
}

/*
Note: We need to manually implement `Queryable` because the derive macro doesn't seem to work
with generic type parameters. Specifically, if we try using the derive macro and a custom
`#[diesel(deserialize_as = ...)]` attribute, we end up with a compilation error when we try to
implement `From` and/or `Into`:
    - `From`: error[E0210]: type parameter `T` must be covered by another type when it appears before the first local type
    - `Into`: error[E0119]: conflicting implementations of trait `Into<_>` for type `JsonField<_>`
 */
impl<T, H> Queryable<schema::SqlType, Pg> for Message<T, H>
where
    T: for<'de> serde::Deserialize<'de>,
    H: for<'de> serde::Deserialize<'de>,
{
    type Row = MessageTuple;

    fn build(row: Self::Row) -> diesel::deserialize::Result<Self> {
        Ok(row.try_into()?)
    }
}

#[allow(non_camel_case_types, non_upper_case_globals, dead_code)]
pub(crate) mod schema {
    use crate::private::Sealed;
    use diesel::{Expression, SqlType};

    #[derive(Debug, Copy, Clone, SqlType)]
    #[diesel(postgres_type(schema = "pgmq", name = "message_record"))]
    pub struct message_record;

    impl Sealed for message_record {}

    impl crate::queue::diesel::sql::types::CompositeType for message_record {
        type AllFields = AllFields;

        fn all_fields() -> Self::AllFields {
            all_fields
        }
    }

    pub type AllFields = (
        columns::msg_id,
        columns::read_ct,
        columns::enqueued_at,
        columns::last_read_at,
        columns::vt,
        columns::message,
        columns::headers,
    );
    pub const all_fields: AllFields = (
        columns::msg_id,
        columns::read_ct,
        columns::enqueued_at,
        columns::last_read_at,
        columns::vt,
        columns::message,
        columns::headers,
    );
    pub type SqlType = <AllFields as Expression>::SqlType;

    pub(crate) mod columns {
        use crate::queue::diesel::sql::functions::Function;
        use diesel::backend::Backend;
        use diesel::expression::ValidGrouping;
        use diesel::query_builder::{AstPass, QueryFragment};
        use diesel::sql_types::{BigInt, Integer, Jsonb, Nullable, Timestamptz};
        use diesel::{AppearsOnTable, Expression, QueryId, QueryResult, SelectableExpression};

        #[derive(QueryId)]
        pub struct msg_id;
        #[derive(QueryId)]
        pub struct read_ct;
        #[derive(QueryId)]
        pub struct enqueued_at;
        #[derive(QueryId)]
        pub struct last_read_at;
        #[derive(QueryId)]
        pub struct vt;
        #[derive(QueryId)]
        pub struct message;
        #[derive(QueryId)]
        pub struct headers;

        impl Expression for msg_id {
            type SqlType = BigInt;
        }
        impl Expression for read_ct {
            type SqlType = Integer;
        }
        impl Expression for enqueued_at {
            type SqlType = Timestamptz;
        }
        impl Expression for last_read_at {
            type SqlType = Nullable<Timestamptz>;
        }
        impl Expression for vt {
            type SqlType = Timestamptz;
        }
        impl Expression for message {
            type SqlType = Jsonb;
        }
        impl Expression for headers {
            type SqlType = Nullable<Jsonb>;
        }

        impl<DB> QueryFragment<DB> for msg_id
        where
            DB: Backend,
        {
            #[allow(non_snake_case)]
            fn walk_ast<'b>(&'b self, mut pass: AstPass<'_, 'b, DB>) -> QueryResult<()> {
                pass.push_identifier("msg_id")
            }
        }
        impl<DB> QueryFragment<DB> for read_ct
        where
            DB: Backend,
        {
            fn walk_ast<'b>(&'b self, mut pass: AstPass<'_, 'b, DB>) -> QueryResult<()> {
                pass.push_identifier("read_ct")
            }
        }
        impl<DB> QueryFragment<DB> for enqueued_at
        where
            DB: Backend,
        {
            fn walk_ast<'b>(&'b self, mut pass: AstPass<'_, 'b, DB>) -> QueryResult<()> {
                pass.push_identifier("enqueued_at")
            }
        }
        impl<DB> QueryFragment<DB> for last_read_at
        where
            DB: Backend,
        {
            fn walk_ast<'b>(&'b self, mut pass: AstPass<'_, 'b, DB>) -> QueryResult<()> {
                pass.push_identifier("last_read_at")
            }
        }
        impl<DB> QueryFragment<DB> for vt
        where
            DB: Backend,
        {
            fn walk_ast<'b>(&'b self, mut pass: AstPass<'_, 'b, DB>) -> QueryResult<()> {
                pass.push_identifier("vt")
            }
        }
        impl<DB> QueryFragment<DB> for message
        where
            DB: Backend,
        {
            fn walk_ast<'b>(&'b self, mut pass: AstPass<'_, 'b, DB>) -> QueryResult<()> {
                pass.push_identifier("message")
            }
        }
        impl<DB> QueryFragment<DB> for headers
        where
            DB: Backend,
        {
            fn walk_ast<'b>(&'b self, mut pass: AstPass<'_, 'b, DB>) -> QueryResult<()> {
                pass.push_identifier("headers")
            }
        }

        impl ValidGrouping<()> for msg_id {
            type IsAggregate = diesel::expression::is_aggregate::No;
        }
        impl ValidGrouping<()> for read_ct {
            type IsAggregate = diesel::expression::is_aggregate::No;
        }
        impl ValidGrouping<()> for enqueued_at {
            type IsAggregate = diesel::expression::is_aggregate::No;
        }
        impl ValidGrouping<()> for last_read_at {
            type IsAggregate = diesel::expression::is_aggregate::No;
        }
        impl ValidGrouping<()> for vt {
            type IsAggregate = diesel::expression::is_aggregate::No;
        }
        impl ValidGrouping<()> for message {
            type IsAggregate = diesel::expression::is_aggregate::No;
        }
        impl ValidGrouping<()> for headers {
            type IsAggregate = diesel::expression::is_aggregate::No;
        }

        impl AppearsOnTable<super::message_record> for msg_id {}
        impl AppearsOnTable<super::message_record> for read_ct {}
        impl AppearsOnTable<super::message_record> for enqueued_at {}
        impl AppearsOnTable<super::message_record> for last_read_at {}
        impl AppearsOnTable<super::message_record> for vt {}
        impl AppearsOnTable<super::message_record> for message {}
        impl AppearsOnTable<super::message_record> for headers {}

        impl SelectableExpression<super::message_record> for msg_id {}
        impl SelectableExpression<super::message_record> for read_ct {}
        impl SelectableExpression<super::message_record> for enqueued_at {}
        impl SelectableExpression<super::message_record> for last_read_at {}
        impl SelectableExpression<super::message_record> for vt {}
        impl SelectableExpression<super::message_record> for message {}
        impl SelectableExpression<super::message_record> for headers {}

        impl<F> AppearsOnTable<F> for msg_id where F: Function<Return = super::message_record> {}
        impl<F> AppearsOnTable<F> for read_ct where F: Function<Return = super::message_record> {}
        impl<F> AppearsOnTable<F> for enqueued_at where F: Function<Return = super::message_record> {}
        impl<F> AppearsOnTable<F> for last_read_at where F: Function<Return = super::message_record> {}
        impl<F> AppearsOnTable<F> for vt where F: Function<Return = super::message_record> {}
        impl<F> AppearsOnTable<F> for message where F: Function<Return = super::message_record> {}
        impl<F> AppearsOnTable<F> for headers where F: Function<Return = super::message_record> {}

        impl<F> SelectableExpression<F> for msg_id where F: Function<Return = super::message_record> {}
        impl<F> SelectableExpression<F> for read_ct where F: Function<Return = super::message_record> {}
        impl<F> SelectableExpression<F> for enqueued_at where F: Function<Return = super::message_record> {}
        impl<F> SelectableExpression<F> for last_read_at where F: Function<Return = super::message_record> {}
        impl<F> SelectableExpression<F> for vt where F: Function<Return = super::message_record> {}
        impl<F> SelectableExpression<F> for message where F: Function<Return = super::message_record> {}
        impl<F> SelectableExpression<F> for headers where F: Function<Return = super::message_record> {}
    }
}
