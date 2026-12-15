use super::*;

#[derive(Debug, Default)]
pub(crate) struct CatalogState {
    pub index_catalog: Arc<IndexCatalog>,
    pub retention_catalog: Arc<cognivium_retention_catalog::RetentionCatalog>,
    pub statistics: StatisticsCatalog,
}
