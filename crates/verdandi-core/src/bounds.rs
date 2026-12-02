use crate::filter::Scalar;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Kind {
    Bool,
    Int,
    Float,
    Text,
}

#[derive(Clone, Copy, Debug, PartialEq)]
pub enum Bound<'a> {
    Missing,
    Scalar {
        kind: Kind,
        min: Scalar<'a>,
        max: Scalar<'a>,
    },
    Unknown,
}

pub trait Bounds {
    fn field(&self, path: &[&str]) -> Bound<'_>;
}
