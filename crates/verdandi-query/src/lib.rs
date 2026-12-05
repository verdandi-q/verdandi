pub mod agg;
#[cfg(feature = "duckdb")]
pub mod engine;
pub mod meta;
pub mod writer;

pub use agg::{
    Agg, AggError, Cell, ColumnKind, Field, FieldMap, Out, Param, Plan, Sketch, SketchWire, Slot,
    Sum, Values, Window, layout, parse_aggs, parse_group, select, values,
};
#[cfg(feature = "duckdb")]
pub use engine::{Engine, QueryError};
pub use meta::{FileMeta, Source, read as read_meta};
pub use writer::{LeafStats, Row, Stats, StreamStats, Written, write};

pub fn version() -> &'static str {
    env!("CARGO_PKG_VERSION")
}
