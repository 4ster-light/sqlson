//! In-memory catalog used by planner tests.

use std::sync::Arc;

use sqlson_types::{
    Batch, BatchStream, Catalog, ColumnStatistics, DataType, Error, Field, Result, Schema,
    TableStatistics,
};

pub(crate) struct TestCatalog {
    schemas: Vec<(String, Arc<Schema>)>,
    row_counts: Vec<(String, u64)>,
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
        let products = Schema::new(vec![
            Field::qualified("products", "product", DataType::Utf8, true),
            Field::qualified("products", "category", DataType::Utf8, true),
        ]);
        Self {
            schemas: vec![
                ("sales".to_string(), Arc::new(sales)),
                ("regions".to_string(), Arc::new(regions)),
                ("products".to_string(), Arc::new(products)),
            ],
            row_counts: Vec::new(),
        }
    }

    pub(crate) fn with_prices() -> Self {
        let mut catalog = Self::sales();
        let prices = Schema::new(vec![
            Field::qualified("prices", "unit_price", DataType::Decimal, true),
            Field::qualified("prices", "label", DataType::Utf8, true),
        ]);
        catalog
            .schemas
            .push(("prices".to_string(), Arc::new(prices)));
        catalog
    }

    pub(crate) fn with_row_counts(mut self, rows: &[(&str, u64)]) -> Self {
        self.row_counts = rows
            .iter()
            .map(|(table, count)| ((*table).to_string(), *count))
            .collect();
        self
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

    fn table_statistics(&self, table: &str) -> Result<Option<TableStatistics>> {
        let schema = self
            .schemas
            .iter()
            .find(|(name, _)| name == table)
            .map(|(_, schema)| schema)
            .ok_or_else(|| Error::semantic(format!("unknown table '{table}'")))?;
        Ok(self
            .row_counts
            .iter()
            .find(|(name, _)| name == table)
            .map(|(_, row_count)| TableStatistics {
                row_count: usize::try_from(*row_count).unwrap_or(usize::MAX),
                columns: vec![
                    ColumnStatistics {
                        null_count: 0,
                        min: None,
                        max: None,
                    };
                    schema.len()
                ],
            }))
    }

    fn scan(&self, _table: &str, _projection: &[usize]) -> Result<Box<dyn BatchStream>> {
        Ok(Box::new(std::iter::empty::<Result<Batch>>()))
    }
}
