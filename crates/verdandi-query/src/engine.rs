use std::path::Path;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use duckdb::types::{Decimal, Value};
use duckdb::{Connection, InterruptHandle, ToSql};
use tokio::sync::{OwnedSemaphorePermit, Semaphore};

use crate::agg::{Out, Param, Plan};

const THREADS: usize = 2;
const MEMORY_LIMIT: &str = "512MB";
const INTERRUPT_GRACE: Duration = Duration::from_secs(5);

pub struct Engine {
    conn: Arc<Mutex<Connection>>,
    interrupt: Arc<InterruptHandle>,
    slot: Arc<Semaphore>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum QueryError {
    Busy,
    Timeout,
    Failed(String),
    Closed,
}

impl Engine {
    pub fn open(scratch: &Path) -> Result<Engine, QueryError> {
        std::fs::create_dir_all(scratch).map_err(failed)?;
        let directory = scratch
            .to_str()
            .ok_or_else(|| QueryError::Failed("scratch path is not UTF-8".to_owned()))?;
        let conn = Connection::open_in_memory().map_err(failed)?;
        let batch = format!(
            "SET threads={THREADS};\nSET memory_limit='{MEMORY_LIMIT}';\nSET temp_directory='{}';",
            directory.replace('\'', "''")
        );
        conn.execute_batch(&batch).map_err(failed)?;
        let interrupt = conn.interrupt_handle();
        Ok(Engine {
            conn: Arc::new(Mutex::new(conn)),
            interrupt,
            slot: Arc::new(Semaphore::new(1)),
        })
    }

    pub async fn run(&self, plan: Plan, budget: Duration) -> Result<Vec<Vec<Out>>, QueryError> {
        let permit = self
            .slot
            .clone()
            .try_acquire_owned()
            .map_err(|_| QueryError::Busy)?;
        let conn = Arc::clone(&self.conn);
        let mut task = tokio::task::spawn_blocking(move || {
            let _permit: OwnedSemaphorePermit = permit;
            query(&conn, &plan)
        });
        match tokio::time::timeout(budget, &mut task).await {
            Ok(joined) => joined.map_err(failed)?,
            Err(_) => {
                self.interrupt.interrupt();
                let _ = tokio::time::timeout(INTERRUPT_GRACE, &mut task).await;
                Err(QueryError::Timeout)
            }
        }
    }
}

fn query(conn: &Mutex<Connection>, plan: &Plan) -> Result<Vec<Vec<Out>>, QueryError> {
    let conn = conn
        .lock()
        .map_err(|_| QueryError::Failed("the query engine lock is poisoned".to_owned()))?;
    let mut statement = conn.prepare(&plan.sql).map_err(failed)?;
    let columns = statement.column_count();
    let values: Vec<Value> = plan.params.iter().map(to_value).collect();
    let bound: Vec<&dyn ToSql> = values.iter().map(|value| value as &dyn ToSql).collect();
    let mut rows = statement.query(bound.as_slice()).map_err(failed)?;
    let mut out = Vec::new();
    while let Some(row) = rows.next().map_err(failed)? {
        let mut row_out = Vec::with_capacity(columns);
        for index in 0..columns {
            let value: Value = row.get(index).map_err(failed)?;
            row_out.push(to_out(value)?);
        }
        out.push(row_out);
    }
    Ok(out)
}

fn to_value(param: &Param) -> Value {
    match param {
        Param::Text(text) => Value::Text(text.clone()),
        Param::Int(value) => Value::BigInt(*value),
        Param::Float(value) => Value::Double(*value),
        Param::Bool(value) => Value::Boolean(*value),
    }
}

fn to_out(value: Value) -> Result<Out, QueryError> {
    Ok(match value {
        Value::Null => Out::Null,
        Value::Boolean(value) => Out::Bool(value),
        Value::TinyInt(value) => Out::Int(i64::from(value)),
        Value::SmallInt(value) => Out::Int(i64::from(value)),
        Value::Int(value) => Out::Int(i64::from(value)),
        Value::BigInt(value) => Out::Int(value),
        Value::UTinyInt(value) => Out::Int(i64::from(value)),
        Value::USmallInt(value) => Out::Int(i64::from(value)),
        Value::UInt(value) => Out::Int(i64::from(value)),
        Value::UBigInt(value) => Out::Int(
            i64::try_from(value)
                .map_err(|_| QueryError::Failed("integer out of range".to_owned()))?,
        ),
        Value::HugeInt(value) => Out::Big(value),
        Value::UHugeInt(value) => Out::Big(
            i128::try_from(value)
                .map_err(|_| QueryError::Failed("integer out of range".to_owned()))?,
        ),
        Value::Float(value) => Out::Float(f64::from(value)),
        Value::Double(value) => Out::Float(value),
        Value::Decimal(value) => Out::Float(decimal(value)),
        Value::Text(value) => Out::Text(value),
        _ => return Err(QueryError::Failed("unsupported column type".to_owned())),
    })
}

fn decimal(value: Decimal) -> f64 {
    value.value() as f64 / 10f64.powi(i32::from(value.scale()))
}

fn failed(error: impl std::fmt::Display) -> QueryError {
    QueryError::Failed(error.to_string())
}
