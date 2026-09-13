use super::*;

#[derive(Debug, Default)]
pub(crate) struct CatalogState {
    pub index_catalog: IndexCatalog,
    pub statistics: StatisticsCatalog,
}
