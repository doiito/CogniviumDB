use std::cmp::Ordering;
use std::collections::{BTreeMap, BTreeSet};

use cognivium_common::{Result, StableError};
use cognivium_graph_analytics_api::GraphOrdinalRange;
use cognivium_types::TenantId;

use crate::format_v2::vertices::VertexIdentity;
use crate::range::vertices::{
    VertexIdentityVisitor, VertexRangeReader, VertexReadBudget, VertexReadReceipt,
};

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct TenantSpan {
    pub(crate) tenant: TenantId,
    pub(crate) range: GraphOrdinalRange,
}

impl TenantSpan {
    pub(crate) fn rows(&self) -> u64 {
        u64::from(self.range.last - self.range.first) + 1
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct TenantCatalog {
    pub(crate) tenants: u64,
    pub(crate) vertices: u64,
    targeted: BTreeMap<String, TenantSpan>,
}

impl TenantCatalog {
    pub(crate) fn require(&self, tenant: &str) -> Result<&TenantSpan> {
        self.targeted.get(tenant).ok_or_else(|| {
            StableError::new(
                "INVALID_GRAPH_ANALYTICS_JOB",
                "job tenant has no visible graph vertices",
            )
        })
    }
}

pub(crate) fn build_tenant_catalog(
    vertices: &VertexRangeReader,
    targets: &BTreeSet<String>,
    budget: VertexReadBudget,
) -> Result<(TenantCatalog, VertexReadReceipt)> {
    let mut visitor = CatalogVisitor {
        targets,
        prior_ordinal: None,
        current: None,
        tenants: 0,
        vertices: 0,
        targeted: BTreeMap::new(),
    };
    let receipt = if vertices.root().vertices == 0 {
        VertexReadReceipt::default()
    } else {
        vertices.scan(budget, &mut visitor)?
    };
    visitor.finish_current()?;
    if visitor.vertices != vertices.root().vertices
        || receipt.matched_records != vertices.root().vertices
        || visitor.targeted.len() > targets.len()
    {
        return Err(corrupt("tenant catalog differs from vertex root"));
    }
    Ok((
        TenantCatalog {
            tenants: visitor.tenants,
            vertices: visitor.vertices,
            targeted: visitor.targeted,
        },
        receipt,
    ))
}

pub(crate) fn resolve_vertex_ordinals(
    vertices: &VertexRangeReader,
    span: &TenantSpan,
    names: &BTreeSet<String>,
    budget: VertexReadBudget,
) -> Result<(BTreeMap<String, u32>, VertexReadReceipt)> {
    if names.is_empty() {
        return Ok((BTreeMap::new(), VertexReadReceipt::default()));
    }
    let mut visitor = NameVisitor {
        tenant: span.tenant.as_str(),
        names,
        ordinals: BTreeMap::new(),
    };
    let receipt =
        vertices.scan_ordinal_range(span.range.first, span.range.last, budget, &mut visitor)?;
    if visitor.ordinals.len() != names.len() {
        return Err(StableError::new(
            "INVALID_GRAPH_ANALYTICS_JOB",
            "configured graph vertex is absent from the job tenant",
        ));
    }
    Ok((visitor.ordinals, receipt))
}

pub(crate) fn for_each_tenant_span(
    vertices: &VertexRangeReader,
    budget: VertexReadBudget,
    visit: &mut dyn FnMut(TenantSpan) -> Result<()>,
) -> Result<VertexReadReceipt> {
    if vertices.root().vertices == 0 {
        return Ok(VertexReadReceipt::default());
    }
    let mut visitor = SpanVisitor {
        prior_ordinal: None,
        current: None,
        visit,
    };
    let receipt = vertices.scan(budget, &mut visitor)?;
    visitor.finish_current()?;
    if receipt.matched_records != vertices.root().vertices {
        return Err(corrupt("tenant span walk differs from vertex root"));
    }
    Ok(receipt)
}

#[derive(Debug)]
struct CurrentTenant {
    tenant: String,
    first: u32,
    last: u32,
}

#[derive(Debug)]
struct CatalogVisitor<'a> {
    targets: &'a BTreeSet<String>,
    prior_ordinal: Option<u32>,
    current: Option<CurrentTenant>,
    tenants: u64,
    vertices: u64,
    targeted: BTreeMap<String, TenantSpan>,
}

impl CatalogVisitor<'_> {
    fn finish_current(&mut self) -> Result<()> {
        let Some(current) = self.current.take() else {
            return Ok(());
        };
        self.tenants = self
            .tenants
            .checked_add(1)
            .ok_or_else(|| limit("tenant catalog count overflows"))?;
        if self.targets.contains(&current.tenant) {
            let tenant = TenantId::parse(&current.tenant)
                .map_err(|_| corrupt("vertex tenant identity is invalid"))?;
            let span = TenantSpan {
                tenant,
                range: GraphOrdinalRange::new(current.first, current.last)?,
            };
            if self.targeted.insert(current.tenant, span).is_some() {
                return Err(corrupt("vertex tenant appears in multiple ordinal spans"));
            }
        }
        Ok(())
    }
}

impl VertexIdentityVisitor for CatalogVisitor<'_> {
    fn visit(&mut self, identity: &VertexIdentity) -> Result<()> {
        let expected = self
            .prior_ordinal
            .map(|ordinal| {
                ordinal
                    .checked_add(1)
                    .ok_or_else(|| corrupt("vertex ordinal sequence overflows"))
            })
            .transpose()?
            .unwrap_or(0);
        if identity.ordinal != expected {
            return Err(corrupt("vertex ordinals are not contiguous during catalog"));
        }
        self.vertices = self
            .vertices
            .checked_add(1)
            .ok_or_else(|| limit("tenant catalog vertex count overflows"))?;
        self.prior_ordinal = Some(identity.ordinal);
        match self.current.as_mut() {
            Some(current) if current.tenant == identity.tenant => {
                current.last = identity.ordinal;
            }
            Some(current) => {
                if canonical_cmp(&current.tenant, &identity.tenant) != Ordering::Less {
                    return Err(corrupt("vertex tenants are not in canonical order"));
                }
                self.finish_current()?;
                self.current = Some(CurrentTenant {
                    tenant: identity.tenant.clone(),
                    first: identity.ordinal,
                    last: identity.ordinal,
                });
            }
            None => {
                self.current = Some(CurrentTenant {
                    tenant: identity.tenant.clone(),
                    first: identity.ordinal,
                    last: identity.ordinal,
                });
            }
        }
        Ok(())
    }
}

#[derive(Debug)]
struct NameVisitor<'a> {
    tenant: &'a str,
    names: &'a BTreeSet<String>,
    ordinals: BTreeMap<String, u32>,
}

struct SpanVisitor<'a> {
    prior_ordinal: Option<u32>,
    current: Option<CurrentTenant>,
    visit: &'a mut dyn FnMut(TenantSpan) -> Result<()>,
}

impl std::fmt::Debug for SpanVisitor<'_> {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("SpanVisitor")
            .field("prior_ordinal", &self.prior_ordinal)
            .field("current", &self.current)
            .finish_non_exhaustive()
    }
}

impl SpanVisitor<'_> {
    fn finish_current(&mut self) -> Result<()> {
        let Some(current) = self.current.take() else {
            return Ok(());
        };
        (self.visit)(TenantSpan {
            tenant: TenantId::parse(&current.tenant)
                .map_err(|_| corrupt("vertex tenant identity is invalid"))?,
            range: GraphOrdinalRange::new(current.first, current.last)?,
        })
    }
}

impl VertexIdentityVisitor for SpanVisitor<'_> {
    fn visit(&mut self, identity: &VertexIdentity) -> Result<()> {
        let expected = self
            .prior_ordinal
            .map(|ordinal| {
                ordinal
                    .checked_add(1)
                    .ok_or_else(|| corrupt("vertex ordinal sequence overflows"))
            })
            .transpose()?
            .unwrap_or(0);
        if identity.ordinal != expected {
            return Err(corrupt(
                "vertex ordinals are not contiguous during span walk",
            ));
        }
        self.prior_ordinal = Some(identity.ordinal);
        match self.current.as_mut() {
            Some(current) if current.tenant == identity.tenant => {
                current.last = identity.ordinal;
            }
            Some(current) => {
                if canonical_cmp(&current.tenant, &identity.tenant) != Ordering::Less {
                    return Err(corrupt("vertex tenants are not in canonical order"));
                }
                self.finish_current()?;
                self.current = Some(CurrentTenant {
                    tenant: identity.tenant.clone(),
                    first: identity.ordinal,
                    last: identity.ordinal,
                });
            }
            None => {
                self.current = Some(CurrentTenant {
                    tenant: identity.tenant.clone(),
                    first: identity.ordinal,
                    last: identity.ordinal,
                });
            }
        }
        Ok(())
    }
}

impl VertexIdentityVisitor for NameVisitor<'_> {
    fn visit(&mut self, identity: &VertexIdentity) -> Result<()> {
        if identity.tenant != self.tenant {
            return Err(corrupt("targeted vertex range crosses tenant identity"));
        }
        if self.names.contains(&identity.vertex)
            && self
                .ordinals
                .insert(identity.vertex.clone(), identity.ordinal)
                .is_some()
        {
            return Err(corrupt("targeted vertex identity is duplicated"));
        }
        Ok(())
    }
}

fn canonical_cmp(left: &str, right: &str) -> Ordering {
    left.len()
        .cmp(&right.len())
        .then_with(|| left.as_bytes().cmp(right.as_bytes()))
}

fn corrupt(message: impl Into<String>) -> StableError {
    StableError::new("GRAPH_ANALYTICS_TENANT_CATALOG_CORRUPT", message)
}

fn limit(message: impl Into<String>) -> StableError {
    StableError::new("GRAPH_ANALYTICS_LIMIT", message)
}

#[cfg(test)]
mod tests {
    use std::io;
    use std::sync::Arc;

    use cognivium_index_api::{ArtifactByteSource, ArtifactFileEmitter};
    use cognivium_page_codec::{PageCodecKey, PageCodecRuntime};

    use super::*;
    use crate::format_v2::envelope::{FileKind, FileSpec};
    use crate::format_v2::file::{
        DecodedPage, DecodedPageSource, DecodedPageSourceFactory, PagePlacement, V2FileEmitter,
    };
    use crate::format_v2::page::PageKind;
    use crate::format_v2::vertices::{
        VertexRoot, VertexRoute, encode_data_page, encode_root, ordinal_fence,
    };

    #[derive(Debug)]
    struct Bytes(Vec<u8>);

    impl ArtifactByteSource for Bytes {
        fn len(&self) -> u64 {
            self.0.len() as u64
        }

        fn read_exact_at(&self, offset: u64, output: &mut [u8]) -> io::Result<()> {
            let start = offset as usize;
            let end = start + output.len();
            output.copy_from_slice(
                self.0
                    .get(start..end)
                    .ok_or_else(|| io::Error::new(io::ErrorKind::UnexpectedEof, "range"))?,
            );
            Ok(())
        }
    }

    #[derive(Debug, Clone)]
    struct VertexFactory(Vec<VertexIdentity>);

    #[derive(Debug)]
    struct VertexSource {
        records: Vec<VertexIdentity>,
        phase: u8,
        route: Option<VertexRoute>,
    }

    impl DecodedPageSourceFactory for VertexFactory {
        fn open(&self) -> Result<Box<dyn DecodedPageSource>> {
            Ok(Box::new(VertexSource {
                records: self.0.clone(),
                phase: 0,
                route: None,
            }))
        }
    }

    impl DecodedPageSource for VertexSource {
        fn next_page(&mut self) -> Result<Option<DecodedPage>> {
            match self.phase {
                0 => {
                    self.phase = 1;
                    Ok(Some(DecodedPage {
                        kind: PageKind::Data,
                        record_count: self.records.len() as u32,
                        first_fence: ordinal_fence(self.records[0].ordinal),
                        last_fence: ordinal_fence(self.records[self.records.len() - 1].ordinal),
                        payload: encode_data_page(&self.records, 32 * 1024)?,
                    }))
                }
                1 => {
                    let route = self
                        .route
                        .ok_or_else(|| corrupt("test vertex route is absent"))?;
                    self.phase = 2;
                    Ok(Some(DecodedPage {
                        kind: PageKind::Root,
                        record_count: 0,
                        first_fence: [0; 32],
                        last_fence: [0; 32],
                        payload: encode_root(
                            &VertexRoot {
                                vertices: self.records.len() as u64,
                                routes: vec![route],
                            },
                            64 * 1024,
                        )?,
                    }))
                }
                _ => Ok(None),
            }
        }

        fn record_placement(&mut self, page: &DecodedPage, placement: PagePlacement) -> Result<()> {
            if page.kind == PageKind::Data {
                self.route = Some(VertexRoute {
                    first_ordinal: self.records[0].ordinal,
                    last_ordinal: self.records[self.records.len() - 1].ordinal,
                    page_id: placement.page_id,
                    offset: placement.offset,
                    span_bytes: placement.span_bytes as u32,
                    record_count: self.records.len() as u32,
                });
            }
            Ok(())
        }
    }

    fn reader() -> VertexRangeReader {
        let records = vec![
            identity(0, "a", "v0"),
            identity(1, "bb", "v1"),
            identity(2, "bb", "v2"),
        ];
        let spec = FileSpec {
            kind: FileKind::Vertices,
            page_payload_bytes: 32 * 1024,
            default_codec: PageCodecKey::raw(),
            snapshot: 5,
            config_digest: [9; 32],
        };
        let runtime = PageCodecRuntime::isolated_with_builtins();
        let mut emitter =
            V2FileEmitter::new(spec, Box::new(VertexFactory(records)), runtime.clone()).unwrap();
        let mut bytes = Vec::new();
        emitter.emit(&mut bytes).unwrap();
        VertexRangeReader::open(Arc::new(Bytes(bytes)), spec, runtime, 256 * 1024, 64 * 1024)
            .unwrap()
            .0
    }

    fn identity(ordinal: u32, tenant: &str, vertex: &str) -> VertexIdentity {
        VertexIdentity {
            ordinal,
            tenant: tenant.to_owned(),
            vertex: vertex.to_owned(),
        }
    }

    #[test]
    fn catalog_retains_only_targeted_spans_and_requires_canonical_order() {
        let targets = BTreeSet::from(["bb".to_owned()]);
        let mut visitor = CatalogVisitor {
            targets: &targets,
            prior_ordinal: None,
            current: None,
            tenants: 0,
            vertices: 0,
            targeted: BTreeMap::new(),
        };
        for value in [
            identity(0, "a", "v0"),
            identity(1, "bb", "v1"),
            identity(2, "bb", "v2"),
        ] {
            visitor.visit(&value).unwrap();
        }
        visitor.finish_current().unwrap();
        assert_eq!(visitor.tenants, 2);
        assert_eq!(visitor.vertices, 3);
        let span = visitor.targeted.get("bb").unwrap();
        assert_eq!(span.range, GraphOrdinalRange::new(1, 2).unwrap());
        assert!(!visitor.targeted.contains_key("a"));

        let mut invalid = CatalogVisitor {
            targets: &targets,
            prior_ordinal: None,
            current: None,
            tenants: 0,
            vertices: 0,
            targeted: BTreeMap::new(),
        };
        invalid.visit(&identity(0, "bb", "v0")).unwrap();
        assert!(invalid.visit(&identity(1, "a", "v1")).is_err());
    }

    #[test]
    fn name_resolution_rejects_cross_tenant_and_duplicates() {
        let names = BTreeSet::from(["v".to_owned()]);
        let mut visitor = NameVisitor {
            tenant: "tenant",
            names: &names,
            ordinals: BTreeMap::new(),
        };
        visitor.visit(&identity(0, "tenant", "v")).unwrap();
        assert!(visitor.visit(&identity(1, "tenant", "v")).is_err());
        let mut cross = NameVisitor {
            tenant: "tenant",
            names: &names,
            ordinals: BTreeMap::new(),
        };
        assert!(cross.visit(&identity(0, "other", "v")).is_err());
    }

    #[test]
    fn routed_catalog_and_target_resolution_read_only_required_vertex_pages() {
        let reader = reader();
        let budget = VertexReadBudget {
            maximum_pages: 2,
            maximum_decoded_bytes: 64 * 1024,
            maximum_records: 3,
        };
        let (catalog, receipt) =
            build_tenant_catalog(&reader, &BTreeSet::from(["bb".to_owned()]), budget).unwrap();
        assert_eq!(catalog.tenants, 2);
        assert_eq!(catalog.vertices, 3);
        assert_eq!(receipt.file.checked_pages, 1);
        let span = catalog.require("bb").unwrap();
        assert_eq!(span.rows(), 2);
        let (ordinals, targeted) =
            resolve_vertex_ordinals(&reader, span, &BTreeSet::from(["v2".to_owned()]), budget)
                .unwrap();
        assert_eq!(ordinals["v2"], 2);
        assert_eq!(targeted.matched_records, 2);
        assert_eq!(targeted.file.checked_pages, 1);
        let mut spans = Vec::new();
        let walked = for_each_tenant_span(&reader, budget, &mut |span| {
            spans.push(span);
            Ok(())
        })
        .unwrap();
        assert_eq!(walked.matched_records, 3);
        assert_eq!(spans.len(), 2);
        assert_eq!(spans[0].tenant.as_str(), "a");
        assert_eq!(spans[1].range, GraphOrdinalRange::new(1, 2).unwrap());
    }
}
