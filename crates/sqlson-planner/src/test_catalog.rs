//! In-memory catalog used by planner tests.

use std::sync::Arc;

use sqlson_types::{Batch, BatchStream, Catalog, DataType, Error, Field, Result, Schema};

pub(crate) struct TestCatalog {
    schemas: Vec<(String, Arc<Schema>)>,
}

impl TestCatalog {
    pub(crate) fn sales() -> Self {
        let sales = Schema::new(vec![
            Field::qualified("sales", "region", DataType::Utf8, true),
            Field::qualified("sales", "amount", DataType::Float64, true),
            Field::qualified("sales", "units", DataType::Int64, true),
        ]);
        let regions = Schema::new(vec![
            Field::qualified("regions", "code", DataType::Utf8, true),
            Field::qualified("regions", "name", DataType::Utf8, true),
        ]);
        Self {
            schemas: vec![
                ("sales".to_string(), Arc::new(sales)),
                ("regions".to_string(), Arc::new(regions)),
            ],
        }
    }
}

impl Catalog for TestCatalog {
    fn table_schema(&self, table: &str) -> Result<Arc<Schema>> {
        self.schemas
            .iter()
            .find(|(name, _)| name == table)
            .map(|(_, schema)| Arc::clone(schema))
            .ok_or_else(|| Error::semantic(format!("unknown table '{table}'")))
    }

    fn table_names(&self) -> Result<Vec<String>> {
        Ok(self.schemas.iter().map(|(name, _)| name.clone()).collect())
    }

    fn scan(&self, _table: &str, _projection: &[usize]) -> Result<Box<dyn BatchStream>> {
        Ok(Box::new(std::iter::empty::<Result<Batch>>()))
    }
}
