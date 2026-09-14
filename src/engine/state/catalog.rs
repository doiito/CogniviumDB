use super::*;

#[derive(Debug, Default)]
pub(crate) struct CatalogState {
    pub index_catalog: IndexCatalog,
    pub retention_catalog: cognivium_retention_catalog::RetentionCatalog,
    pub statistics: StatisticsCatalog,
}
