use std::fmt::Debug;
use std::io::{self, Write};
use std::sync::Arc;

use cognivium_common::{Result, StableError, io_errors::stable_io_error as map_io_error};
use cognivium_index_api::{ArtifactByteSource, ArtifactFileEmitter};
use cognivium_page_codec::{PageCodecDecoderPool, PageCodecEncoderPool, PageCodecRuntime};

use super::envelope::{
    FILE_FOOTER_BYTES, FILE_HEADER_BYTES, FileFooter, FileHeader, FileLayout, FileSpec,
};
use super::extent::{ExtentReadReceipt, ExtentReader};
use super::page::{EncodedPage, PAGE_HEADER_BYTES, PageHeader, PageKind, decode_page};
use super::{corrupt, limit};

const PAGE_CHAIN_DOMAIN: &[u8] = b"cognivium.graph-analytics.v2-page-chain\0";

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct DecodedPage {
    pub(crate) kind: PageKind,
    pub(crate) record_count: u32,
    pub(crate) first_fence: [u8; 32],
    pub(crate) last_fence: [u8; 32],
    pub(crate) payload: Vec<u8>,
}

pub(crate) trait DecodedPageSource: Debug {
    fn next_page(&mut self) -> Result<Option<DecodedPage>>;

    fn record_placement(&mut self, _page: &DecodedPage, _placement: PagePlacement) -> Result<()> {
        Ok(())
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct PagePlacement {
    pub(crate) page_id: u64,
    pub(crate) offset: u64,
    pub(crate) span_bytes: u64,
}

pub(crate) trait DecodedPageSourceFactory: Debug + Send + Sync {
    fn open(&self) -> Result<Box<dyn DecodedPageSource>>;
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct V2FilePlan {
    pub(crate) header: FileHeader,
    pub(crate) file_bytes: u64,
    pub(crate) root_digest: [u8; 32],
    pub(crate) page_chain_digest: [u8; 32],
}

#[derive(Debug)]
pub(crate) struct V2FileEmitter {
    factory: Box<dyn DecodedPageSourceFactory>,
    codecs: PageCodecRuntime,
    plan: V2FilePlan,
}

impl V2FileEmitter {
    pub(crate) fn new(
        spec: FileSpec,
        factory: Box<dyn DecodedPageSourceFactory>,
        codecs: PageCodecRuntime,
    ) -> Result<Self> {
        spec.validate()?;
        codecs.registry().require(spec.default_codec)?;
        let mut encoders = PageCodecEncoderPool::with_runtime(codecs.clone());
        encoders.prepare(spec.default_codec, spec.page_payload_bytes as usize)?;
        let source = factory.open()?;
        let summary = consume_pages(spec, source, &mut encoders, None)?;
        let header = FileHeader {
            spec,
            layout: summary.layout,
        };
        header.encode()?;
        Ok(Self {
            factory,
            codecs,
            plan: V2FilePlan {
                header,
                file_bytes: summary.file_bytes,
                root_digest: summary.root_digest,
                page_chain_digest: summary.page_chain_digest,
            },
        })
    }

    pub(crate) const fn plan(&self) -> V2FilePlan {
        self.plan
    }
}

impl ArtifactFileEmitter for V2FileEmitter {
    fn maximum_bytes(&self) -> u64 {
        self.plan.file_bytes
    }

    fn emit(&mut self, output: &mut dyn Write) -> Result<()> {
        let spec = self.plan.header.spec;
        let header = self.plan.header.encode()?;
        write_all(output, &header)?;
        let mut content = blake3::Hasher::new();
        content.update(&header);
        let mut encoders = PageCodecEncoderPool::with_runtime(self.codecs.clone());
        encoders.prepare(spec.default_codec, spec.page_payload_bytes as usize)?;
        let source = self.factory.open()?;
        let observed = consume_pages(spec, source, &mut encoders, Some((output, &mut content)))?;
        if observed.layout != self.plan.header.layout
            || observed.file_bytes != self.plan.file_bytes
            || observed.root_digest != self.plan.root_digest
            || observed.page_chain_digest != self.plan.page_chain_digest
        {
            return Err(contract(
                "v2 page source changed between planning and serialization",
            ));
        }
        let footer = FileFooter {
            spec,
            layout: observed.layout,
            file_bytes: observed.file_bytes,
            root_digest: observed.root_digest,
            content_digest: *content.finalize().as_bytes(),
        }
        .encode()?;
        write_all(output, &footer)
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct PageScanSummary {
    layout: FileLayout,
    file_bytes: u64,
    root_digest: [u8; 32],
    page_chain_digest: [u8; 32],
}

fn consume_pages(
    spec: FileSpec,
    mut source: Box<dyn DecodedPageSource>,
    encoders: &mut PageCodecEncoderPool,
    mut output: Option<(&mut dyn Write, &mut blake3::Hasher)>,
) -> Result<PageScanSummary> {
    let mut current = source
        .next_page()?
        .ok_or_else(|| contract("v2 file requires at least one root page"))?;
    let mut offset = FILE_HEADER_BYTES as u64;
    let mut page_id = 0_u64;
    let mut record_count = 0_u64;
    let mut decoded_bytes = 0_u64;
    let mut root_offset = None;
    let mut root_pages = 0_u32;
    let mut root_decoded_bytes = 0_u64;
    let mut root_hasher = blake3::Hasher::new();
    let mut page_chain = blake3::Hasher::new();
    page_chain.update(PAGE_CHAIN_DOMAIN);
    let mut previous_kind = current.kind;
    let mut previous_fence: Option<(PageKind, [u8; 32])> = None;

    loop {
        let next = if current.kind == PageKind::Root {
            source.next_page()?
        } else {
            None
        };
        let terminal = current.kind == PageKind::Root && next.is_none();
        if current.kind < previous_kind {
            return Err(contract("v2 page kinds are not phase ordered"));
        }
        previous_kind = current.kind;
        if current.first_fence != [0; 32] {
            if previous_fence
                .is_some_and(|(kind, fence)| kind == current.kind && current.first_fence < fence)
            {
                return Err(contract("v2 page fences regress within one phase"));
            }
            previous_fence = Some((current.kind, current.last_fence));
        } else {
            previous_fence = None;
        }
        if current.kind == PageKind::Root {
            root_offset.get_or_insert(offset);
            root_pages = root_pages
                .checked_add(1)
                .ok_or_else(|| limit("v2 root page count overflow"))?;
            root_decoded_bytes = add(root_decoded_bytes, current.payload.len() as u64)?;
            root_hasher.update(&current.payload);
        } else if root_offset.is_some() {
            return Err(contract("v2 non-root page follows the root phase"));
        }
        if current.kind == PageKind::Data {
            record_count = add(record_count, u64::from(current.record_count))?;
        }
        decoded_bytes = add(decoded_bytes, current.payload.len() as u64)?;
        let encoded = EncodedPage::build(
            spec,
            current.kind,
            page_id,
            offset,
            terminal,
            current.record_count,
            current.first_fence,
            current.last_fence,
            &current.payload,
            encoders,
        )?;
        let wire = encoded.wire_bytes(spec)?;
        let placement = PagePlacement {
            page_id,
            offset,
            span_bytes: wire.len() as u64,
        };
        page_chain.update(&wire);
        if let Some((writer, content)) = output.as_mut() {
            write_all(&mut **writer, &wire)?;
            content.update(&wire);
        }
        source.record_placement(&current, placement)?;
        offset = add(offset, wire.len() as u64)?;
        page_id = add(page_id, 1)?;
        if current.kind == PageKind::Root {
            match next {
                Some(page) => current = page,
                None => break,
            }
        } else {
            current = source
                .next_page()?
                .ok_or_else(|| contract("v2 data or directory phase ended without a root page"))?;
        }
    }
    let root_offset = root_offset.ok_or_else(|| contract("v2 file has no root page"))?;
    let root_span = offset
        .checked_sub(root_offset)
        .ok_or_else(|| contract("v2 root offset exceeds footer offset"))?;
    let file_bytes = add(offset, FILE_FOOTER_BYTES as u64)?;
    let root_digest = *root_hasher.finalize().as_bytes();
    let layout = FileLayout {
        root_page_count: root_pages,
        root_offset,
        root_encoded_span_bytes: root_span,
        root_decoded_bytes,
        record_count,
        page_count: page_id,
        total_decoded_page_bytes: decoded_bytes,
    }
    .validate()?;
    Ok(PageScanSummary {
        layout,
        file_bytes,
        root_digest,
        page_chain_digest: *page_chain.finalize().as_bytes(),
    })
}

#[derive(Debug)]
pub(crate) struct V2FileReader {
    source: Arc<dyn ArtifactByteSource>,
    pub(crate) header: FileHeader,
    pub(crate) footer: FileFooter,
    footer_offset: u64,
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub(crate) struct V2ReadReceipt {
    pub(crate) range: ExtentReadReceipt,
    pub(crate) checked_pages: u64,
    pub(crate) encoded_page_bytes: u64,
    pub(crate) decoded_page_bytes: u64,
    pub(crate) records: u64,
}

impl V2ReadReceipt {
    pub(crate) fn checked_add(self, other: Self) -> Result<Self> {
        Ok(Self {
            range: ExtentReadReceipt {
                logical_reads: add(self.range.logical_reads, other.range.logical_reads)?,
                backend_reads: add(self.range.backend_reads, other.range.backend_reads)?,
                backend_bytes: add(self.range.backend_bytes, other.range.backend_bytes)?,
            },
            checked_pages: add(self.checked_pages, other.checked_pages)?,
            encoded_page_bytes: add(self.encoded_page_bytes, other.encoded_page_bytes)?,
            decoded_page_bytes: add(self.decoded_page_bytes, other.decoded_page_bytes)?,
            records: add(self.records, other.records)?,
        })
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct PageReadRoute {
    pub(crate) page_id: u64,
    pub(crate) offset: u64,
    pub(crate) span_bytes: u32,
}

pub(crate) trait DecodedPageVisitor: Debug {
    fn visit(&mut self, header: PageHeader, decoded: &[u8]) -> Result<()>;
}

impl V2FileReader {
    pub(crate) fn open(source: Arc<dyn ArtifactByteSource>, expected: FileSpec) -> Result<Self> {
        expected.validate()?;
        let file_bytes = source.len();
        let footer_offset = file_bytes
            .checked_sub(FILE_FOOTER_BYTES as u64)
            .ok_or_else(|| corrupt("v2 graph file is shorter than its footer"))?;
        let header = FileHeader::parse(&read_exact::<FILE_HEADER_BYTES>(&*source, 0)?)?;
        if header.spec != expected {
            return Err(corrupt(
                "v2 graph file specification differs from descriptor",
            ));
        }
        let footer = FileFooter::parse(
            &read_exact::<FILE_FOOTER_BYTES>(&*source, footer_offset)?,
            header,
            file_bytes,
        )?;
        let root_end = header
            .layout
            .root_offset
            .checked_add(header.layout.root_encoded_span_bytes)
            .ok_or_else(|| corrupt("v2 graph root range overflow"))?;
        if root_end != footer_offset {
            return Err(corrupt("v2 graph root range does not end at footer"));
        }
        Ok(Self {
            source,
            header,
            footer,
            footer_offset,
        })
    }

    pub(crate) fn verify_all(
        &self,
        codecs: PageCodecRuntime,
        extent_bytes: u32,
    ) -> Result<V2ReadReceipt> {
        let mut ranges = ExtentReader::new(
            &*self.source,
            self.footer_offset,
            self.header.spec.page_payload_bytes,
            extent_bytes,
        )?;
        let header_bytes = ranges.read(0, FILE_HEADER_BYTES)?;
        if FileHeader::parse(&header_bytes)? != self.header {
            return Err(corrupt("v2 graph header changed before full readback"));
        }
        let mut content = blake3::Hasher::new();
        content.update(&header_bytes);
        let mut root = blake3::Hasher::new();
        let mut decoders = PageCodecDecoderPool::with_runtime(codecs);
        let mut offset = FILE_HEADER_BYTES as u64;
        let mut pages = 0_u64;
        let mut records = 0_u64;
        let mut decoded_total = 0_u64;
        let mut root_pages = 0_u32;
        let mut root_decoded = 0_u64;
        let mut observed_root_offset = None;
        let mut previous_kind = PageKind::Data;
        let mut previous_fence: Option<(PageKind, [u8; 32])> = None;

        while offset < self.footer_offset {
            let header_bytes = ranges.read(offset, PAGE_HEADER_BYTES)?;
            let header = PageHeader::parse(
                &header_bytes,
                self.header.spec,
                pages,
                offset,
                self.footer_offset,
            )?;
            if header.kind < previous_kind {
                return Err(corrupt("v2 graph page kinds regress during readback"));
            }
            previous_kind = header.kind;
            if header.first_fence != [0; 32] {
                if previous_fence
                    .is_some_and(|(kind, fence)| kind == header.kind && header.first_fence < fence)
                {
                    return Err(corrupt("v2 graph page fences regress during readback"));
                }
                previous_fence = Some((header.kind, header.last_fence));
            } else {
                previous_fence = None;
            }
            let payload_offset = add(offset, PAGE_HEADER_BYTES as u64)?;
            let maximum_encoded = decoders
                .runtime()
                .registry()
                .require(header.codec)?
                .maximum_encoded_bytes(header.decoded_bytes as usize)?;
            if header.encoded_bytes as usize > maximum_encoded {
                return Err(corrupt(
                    "v2 encoded page exceeds codec bound before payload read",
                ));
            }
            let payload = ranges.read(payload_offset, header.encoded_bytes as usize)?;
            content.update(&header_bytes);
            content.update(&payload);
            let decoded = decode_page(header, &payload, self.header.spec, &mut decoders)?;
            if header.kind == PageKind::Root {
                observed_root_offset.get_or_insert(offset);
                root_pages = root_pages
                    .checked_add(1)
                    .ok_or_else(|| corrupt("v2 graph root page count overflow"))?;
                root_decoded = add(root_decoded, decoded.len() as u64)?;
                root.update(&decoded);
            } else if observed_root_offset.is_some() {
                return Err(corrupt(
                    "v2 graph non-root page follows root during readback",
                ));
            }
            if header.kind == PageKind::Data {
                records = add(records, u64::from(header.record_count))?;
            }
            decoded_total = add(decoded_total, decoded.len() as u64)?;
            pages = add(pages, 1)?;
            offset = add(payload_offset, u64::from(header.encoded_bytes))?;
        }
        if offset != self.footer_offset
            || observed_root_offset != Some(self.header.layout.root_offset)
            || root_pages != self.header.layout.root_page_count
            || root_decoded != self.header.layout.root_decoded_bytes
            || pages != self.header.layout.page_count
            || records != self.header.layout.record_count
            || decoded_total != self.header.layout.total_decoded_page_bytes
            || root.finalize().as_bytes() != &self.footer.root_digest
            || content.finalize().as_bytes() != &self.footer.content_digest
        {
            return Err(corrupt("v2 graph full readback summary differs"));
        }
        Ok(V2ReadReceipt {
            range: ranges.receipt(),
            checked_pages: pages,
            encoded_page_bytes: self
                .footer_offset
                .checked_sub(FILE_HEADER_BYTES as u64)
                .and_then(|bytes| {
                    pages
                        .checked_mul(PAGE_HEADER_BYTES as u64)
                        .and_then(|headers| bytes.checked_sub(headers))
                })
                .ok_or_else(|| corrupt("v2 encoded page metric underflow"))?,
            decoded_page_bytes: decoded_total,
            records,
        })
    }

    #[allow(clippy::too_many_arguments)]
    pub(crate) fn read_data_routes(
        &self,
        codecs: PageCodecRuntime,
        extent_bytes: u32,
        routes: &[PageReadRoute],
        maximum_pages: u64,
        maximum_decoded_bytes: u64,
        visitor: &mut dyn DecodedPageVisitor,
    ) -> Result<V2ReadReceipt> {
        if routes.len() as u64 > maximum_pages {
            return Err(limit("v2 routed read exceeds page budget"));
        }
        validate_read_routes(routes, self.header.layout.root_offset)?;
        let mut ranges = ExtentReader::new(
            &*self.source,
            self.header.layout.root_offset,
            self.header.spec.page_payload_bytes,
            extent_bytes,
        )?;
        let mut decoders = PageCodecDecoderPool::with_runtime(codecs);
        let mut encoded_bytes = 0_u64;
        let mut decoded_bytes = 0_u64;
        let mut records = 0_u64;
        for route in routes {
            let header_bytes = ranges.read(route.offset, PAGE_HEADER_BYTES)?;
            let header = PageHeader::parse(
                &header_bytes,
                self.header.spec,
                route.page_id,
                route.offset,
                self.footer_offset,
            )?;
            let observed_span = (PAGE_HEADER_BYTES as u64)
                .checked_add(u64::from(header.encoded_bytes))
                .ok_or_else(|| corrupt("v2 routed page span overflow"))?;
            if header.kind != PageKind::Data
                || header.first_fence == [0; 32]
                || header.last_fence == [0; 32]
                || observed_span != u64::from(route.span_bytes)
            {
                return Err(corrupt("v2 routed data page shape differs from root"));
            }
            decoded_bytes = add(decoded_bytes, u64::from(header.decoded_bytes))?;
            if decoded_bytes > maximum_decoded_bytes {
                return Err(limit("v2 routed read exceeds decoded byte budget"));
            }
            let codec = decoders.runtime().registry().require(header.codec)?;
            if header.encoded_bytes as usize
                > codec.maximum_encoded_bytes(header.decoded_bytes as usize)?
            {
                return Err(corrupt(
                    "v2 routed page exceeds codec bound before payload read",
                ));
            }
            let payload = ranges.read(
                add(route.offset, PAGE_HEADER_BYTES as u64)?,
                header.encoded_bytes as usize,
            )?;
            let decoded = decode_page(header, &payload, self.header.spec, &mut decoders)?;
            visitor.visit(header, &decoded)?;
            encoded_bytes = add(encoded_bytes, u64::from(header.encoded_bytes))?;
            records = add(records, u64::from(header.record_count))?;
        }
        Ok(V2ReadReceipt {
            range: ranges.receipt(),
            checked_pages: routes.len() as u64,
            encoded_page_bytes: encoded_bytes,
            decoded_page_bytes: decoded_bytes,
            records,
        })
    }

    pub(crate) fn read_root(
        &self,
        codecs: PageCodecRuntime,
        extent_bytes: u32,
        maximum_root_bytes: u32,
    ) -> Result<(Vec<u8>, V2ReadReceipt)> {
        if !(64 * 1024..=64 * 1024 * 1024).contains(&maximum_root_bytes)
            || self.header.layout.root_decoded_bytes > u64::from(maximum_root_bytes)
        {
            return Err(limit("v2 root exceeds configured resident bound"));
        }
        let capacity = usize::try_from(self.header.layout.root_decoded_bytes)
            .map_err(|_| limit("v2 root size exceeds address space"))?;
        let mut decoded_root = Vec::new();
        decoded_root
            .try_reserve_exact(capacity)
            .map_err(|_| limit("v2 root allocation failed"))?;
        let mut ranges = ExtentReader::new(
            &*self.source,
            self.footer_offset,
            self.header.spec.page_payload_bytes,
            extent_bytes,
        )?;
        let mut decoders = PageCodecDecoderPool::with_runtime(codecs);
        let mut offset = self.header.layout.root_offset;
        let mut page_id = self
            .header
            .layout
            .page_count
            .checked_sub(u64::from(self.header.layout.root_page_count))
            .ok_or_else(|| corrupt("v2 root page id range underflow"))?;
        let mut encoded_bytes = 0_u64;
        for _ in 0..self.header.layout.root_page_count {
            let header_bytes = ranges.read(offset, PAGE_HEADER_BYTES)?;
            let header = PageHeader::parse(
                &header_bytes,
                self.header.spec,
                page_id,
                offset,
                self.footer_offset,
            )?;
            if header.kind != PageKind::Root
                || header.first_fence != [0; 32]
                || header.last_fence != [0; 32]
            {
                return Err(corrupt("v2 root page kind or fence differs"));
            }
            let maximum_encoded = decoders
                .runtime()
                .registry()
                .require(header.codec)?
                .maximum_encoded_bytes(header.decoded_bytes as usize)?;
            if header.encoded_bytes as usize > maximum_encoded {
                return Err(corrupt(
                    "v2 root page exceeds codec bound before payload read",
                ));
            }
            let payload_offset = add(offset, PAGE_HEADER_BYTES as u64)?;
            let payload = ranges.read(payload_offset, header.encoded_bytes as usize)?;
            let decoded = decode_page(header, &payload, self.header.spec, &mut decoders)?;
            if decoded_root
                .len()
                .checked_add(decoded.len())
                .is_none_or(|bytes| bytes > capacity)
            {
                return Err(corrupt("v2 root pages exceed declared decoded bytes"));
            }
            decoded_root.extend_from_slice(&decoded);
            encoded_bytes = add(encoded_bytes, u64::from(header.encoded_bytes))?;
            offset = add(payload_offset, u64::from(header.encoded_bytes))?;
            page_id = add(page_id, 1)?;
        }
        if offset != self.footer_offset
            || decoded_root.len() != capacity
            || blake3::hash(&decoded_root).as_bytes() != &self.footer.root_digest
        {
            return Err(corrupt("v2 root readback summary differs"));
        }
        Ok((
            decoded_root,
            V2ReadReceipt {
                range: ranges.receipt(),
                checked_pages: u64::from(self.header.layout.root_page_count),
                encoded_page_bytes: encoded_bytes,
                decoded_page_bytes: self.header.layout.root_decoded_bytes,
                records: 0,
            },
        ))
    }
}

fn validate_read_routes(routes: &[PageReadRoute], root_offset: u64) -> Result<()> {
    let mut previous: Option<&PageReadRoute> = None;
    for route in routes {
        let end = route
            .offset
            .checked_add(u64::from(route.span_bytes))
            .ok_or_else(|| corrupt("v2 routed page physical range overflow"))?;
        if route.offset < FILE_HEADER_BYTES as u64
            || route.span_bytes <= PAGE_HEADER_BYTES as u32
            || end > root_offset
            || previous.is_some_and(|prior| {
                prior.page_id.checked_add(1) != Some(route.page_id)
                    || prior.offset.checked_add(u64::from(prior.span_bytes)) != Some(route.offset)
            })
        {
            return Err(corrupt("v2 routed pages are not a contiguous data range"));
        }
        previous = Some(route);
    }
    Ok(())
}

fn read_exact<const N: usize>(source: &dyn ArtifactByteSource, offset: u64) -> Result<[u8; N]> {
    let mut output = [0_u8; N];
    read_into(source, offset, &mut output)?;
    Ok(output)
}

fn read_into(source: &dyn ArtifactByteSource, offset: u64, output: &mut [u8]) -> Result<()> {
    let end = offset
        .checked_add(output.len() as u64)
        .ok_or_else(|| corrupt("v2 graph range overflow"))?;
    if end > source.len() {
        return Err(corrupt("v2 graph range is truncated"));
    }
    source.read_exact_at(offset, output).map_err(io_error)
}

fn write_all(output: &mut dyn Write, bytes: &[u8]) -> Result<()> {
    output.write_all(bytes).map_err(io_error)
}

fn add(left: u64, right: u64) -> Result<u64> {
    left.checked_add(right)
        .ok_or_else(|| limit("v2 graph file byte count overflow"))
}

fn io_error(error: io::Error) -> StableError {
    map_io_error("GRAPH_ANALYTICS_V2_IO", error)
}

fn contract(message: impl Into<String>) -> StableError {
    StableError::new("GRAPH_ANALYTICS_V2_SOURCE_CONTRACT", message)
}

#[cfg(test)]
mod tests {
    use std::io;
    use std::sync::atomic::{AtomicU64, Ordering};

    use cognivium_page_codec::PageCodecKey;

    use super::super::envelope::FileKind;
    use super::*;

    #[derive(Debug)]
    struct VecSource {
        pages: std::vec::IntoIter<DecodedPage>,
    }

    impl DecodedPageSource for VecSource {
        fn next_page(&mut self) -> Result<Option<DecodedPage>> {
            Ok(self.pages.next())
        }
    }

    #[derive(Debug)]
    struct VecFactory(Vec<DecodedPage>);

    impl DecodedPageSourceFactory for VecFactory {
        fn open(&self) -> Result<Box<dyn DecodedPageSource>> {
            Ok(Box::new(VecSource {
                pages: self.0.clone().into_iter(),
            }))
        }
    }

    #[derive(Debug)]
    struct DriftingFactory {
        opens: AtomicU64,
        pages: Vec<DecodedPage>,
    }

    impl DecodedPageSourceFactory for DriftingFactory {
        fn open(&self) -> Result<Box<dyn DecodedPageSource>> {
            let mut pages = self.pages.clone();
            if self.opens.fetch_add(1, Ordering::Relaxed) > 0 {
                pages[0].payload[0] ^= 1;
            }
            Ok(Box::new(VecSource {
                pages: pages.into_iter(),
            }))
        }
    }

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

    #[derive(Debug, Default)]
    struct CollectVisitor {
        page_ids: Vec<u64>,
        payloads: Vec<Vec<u8>>,
    }

    impl DecodedPageVisitor for CollectVisitor {
        fn visit(&mut self, header: PageHeader, decoded: &[u8]) -> Result<()> {
            self.page_ids.push(header.page_id);
            self.payloads.push(decoded.to_vec());
            Ok(())
        }
    }

    fn spec(codec: PageCodecKey) -> FileSpec {
        FileSpec {
            kind: FileKind::Scores,
            page_payload_bytes: 32 * 1024,
            default_codec: codec,
            snapshot: 12,
            config_digest: [8; 32],
        }
    }

    fn pages() -> Vec<DecodedPage> {
        vec![
            DecodedPage {
                kind: PageKind::Data,
                record_count: 100,
                first_fence: [1; 32],
                last_fence: [2; 32],
                payload: vec![17; 28 * 1024],
            },
            DecodedPage {
                kind: PageKind::Directory,
                record_count: 1,
                first_fence: [1; 32],
                last_fence: [2; 32],
                payload: b"directory".to_vec(),
            },
            DecodedPage {
                kind: PageKind::Root,
                record_count: 1,
                first_fence: [0; 32],
                last_fence: [0; 32],
                payload: b"bounded-root".to_vec(),
            },
        ]
    }

    fn routed_pages() -> Vec<DecodedPage> {
        let mut pages = (0..3_u8)
            .map(|page| DecodedPage {
                kind: PageKind::Data,
                record_count: 2,
                first_fence: [page + 1; 32],
                last_fence: [page + 1; 32],
                payload: vec![page + 11; 24 * 1024],
            })
            .collect::<Vec<_>>();
        pages.push(DecodedPage {
            kind: PageKind::Root,
            record_count: 0,
            first_fence: [0; 32],
            last_fence: [0; 32],
            payload: b"routed-root".to_vec(),
        });
        pages
    }

    #[test]
    fn planned_stream_emits_and_full_readback_verifies_every_codec() {
        for codec in [
            PageCodecKey::raw(),
            PageCodecKey::lz4_fast(),
            PageCodecKey::zstd_level1(),
        ] {
            let runtime = PageCodecRuntime::isolated_with_builtins();
            let mut emitter =
                V2FileEmitter::new(spec(codec), Box::new(VecFactory(pages())), runtime.clone())
                    .unwrap();
            let plan = emitter.plan();
            let mut bytes = Vec::new();
            emitter.emit(&mut bytes).unwrap();
            assert_eq!(bytes.len() as u64, plan.file_bytes);
            assert_eq!(emitter.maximum_bytes(), plan.file_bytes);
            let reader = V2FileReader::open(Arc::new(Bytes(bytes)), spec(codec)).unwrap();
            assert_eq!(reader.header.layout.record_count, 100);
            let receipt = reader.verify_all(runtime, 256 * 1024).unwrap();
            assert_eq!(receipt.checked_pages, 3);
            assert!(receipt.range.backend_reads < receipt.range.logical_reads);
        }
    }

    #[test]
    fn source_drift_and_final_file_damage_fail_closed() {
        let runtime = PageCodecRuntime::isolated_with_builtins();
        let mut drifting = V2FileEmitter::new(
            spec(PageCodecKey::lz4_fast()),
            Box::new(DriftingFactory {
                opens: AtomicU64::new(0),
                pages: pages(),
            }),
            runtime.clone(),
        )
        .unwrap();
        assert_eq!(
            drifting.emit(&mut Vec::new()).unwrap_err().code,
            "GRAPH_ANALYTICS_V2_SOURCE_CONTRACT"
        );

        let mut emitter = V2FileEmitter::new(
            spec(PageCodecKey::raw()),
            Box::new(VecFactory(pages())),
            runtime.clone(),
        )
        .unwrap();
        let mut bytes = Vec::new();
        emitter.emit(&mut bytes).unwrap();
        bytes[FILE_HEADER_BYTES + PAGE_HEADER_BYTES] ^= 1;
        let reader = V2FileReader::open(Arc::new(Bytes(bytes)), spec(PageCodecKey::raw())).unwrap();
        assert_eq!(
            reader.verify_all(runtime, 256 * 1024).unwrap_err().code,
            "GRAPH_ANALYTICS_V2_CORRUPT"
        );
    }

    #[test]
    fn routed_pages_stream_through_one_coalesced_extent_and_hard_budgets() {
        let runtime = PageCodecRuntime::isolated_with_builtins();
        let file_spec = spec(PageCodecKey::lz4_fast());
        let mut emitter = V2FileEmitter::new(
            file_spec,
            Box::new(VecFactory(routed_pages())),
            runtime.clone(),
        )
        .unwrap();
        let mut bytes = Vec::new();
        emitter.emit(&mut bytes).unwrap();
        let footer_offset = bytes.len() as u64 - FILE_FOOTER_BYTES as u64;
        let mut offset = FILE_HEADER_BYTES as u64;
        let mut routes = Vec::new();
        for page_id in 0..3_u64 {
            let start = offset as usize;
            let header = PageHeader::parse(
                &bytes[start..start + PAGE_HEADER_BYTES],
                file_spec,
                page_id,
                offset,
                footer_offset,
            )
            .unwrap();
            let span_bytes = PAGE_HEADER_BYTES as u32 + header.encoded_bytes;
            routes.push(PageReadRoute {
                page_id,
                offset,
                span_bytes,
            });
            offset += u64::from(span_bytes);
        }
        let reader = V2FileReader::open(Arc::new(Bytes(bytes)), file_spec).unwrap();
        assert_eq!(offset, reader.header.layout.root_offset);
        let mut visitor = CollectVisitor::default();
        let receipt = reader
            .read_data_routes(
                runtime.clone(),
                256 * 1024,
                &routes,
                3,
                3 * 24 * 1024,
                &mut visitor,
            )
            .unwrap();
        assert_eq!(visitor.page_ids, vec![0, 1, 2]);
        assert_eq!(
            visitor.payloads,
            vec![
                vec![11; 24 * 1024],
                vec![12; 24 * 1024],
                vec![13; 24 * 1024]
            ]
        );
        assert_eq!(receipt.checked_pages, 3);
        assert_eq!(receipt.records, 6);
        assert_eq!(receipt.decoded_page_bytes, 3 * 24 * 1024);
        assert!(receipt.range.backend_reads < receipt.range.logical_reads);

        let mut damaged = routes.clone();
        damaged[1].offset += 1;
        assert!(
            reader
                .read_data_routes(
                    runtime.clone(),
                    256 * 1024,
                    &damaged,
                    3,
                    3 * 24 * 1024,
                    &mut CollectVisitor::default(),
                )
                .is_err()
        );
        assert!(
            reader
                .read_data_routes(
                    runtime.clone(),
                    256 * 1024,
                    &routes,
                    2,
                    3 * 24 * 1024,
                    &mut CollectVisitor::default(),
                )
                .is_err()
        );
        assert!(
            reader
                .read_data_routes(
                    runtime,
                    256 * 1024,
                    &routes,
                    3,
                    3 * 24 * 1024 - 1,
                    &mut CollectVisitor::default(),
                )
                .is_err()
        );
    }

    #[test]
    fn multi_page_root_is_read_with_coalesced_hdd_extents() {
        let runtime = PageCodecRuntime::isolated_with_builtins();
        let mut root_pages = (0_u8..10)
            .map(|value| DecodedPage {
                kind: PageKind::Root,
                record_count: 1,
                first_fence: [0; 32],
                last_fence: [0; 32],
                payload: vec![value; 30 * 1024],
            })
            .collect::<Vec<_>>();
        let expected = root_pages
            .iter()
            .flat_map(|page| page.payload.iter().copied())
            .collect::<Vec<_>>();
        let mut all_pages = pages();
        all_pages.pop();
        all_pages.append(&mut root_pages);
        let mut emitter = V2FileEmitter::new(
            spec(PageCodecKey::raw()),
            Box::new(VecFactory(all_pages)),
            runtime.clone(),
        )
        .unwrap();
        let mut bytes = Vec::new();
        emitter.emit(&mut bytes).unwrap();
        let reader = V2FileReader::open(Arc::new(Bytes(bytes)), spec(PageCodecKey::raw())).unwrap();
        let (actual, receipt) = reader.read_root(runtime, 256 * 1024, 1024 * 1024).unwrap();
        assert_eq!(actual, expected);
        assert_eq!(receipt.checked_pages, 10);
        assert!(receipt.range.backend_reads < receipt.checked_pages);
    }

    #[test]
    fn root_is_required_last_and_kind_order_cannot_regress() {
        let runtime = PageCodecRuntime::isolated_with_builtins();
        assert!(
            V2FileEmitter::new(
                spec(PageCodecKey::raw()),
                Box::new(VecFactory(vec![pages().remove(0)])),
                runtime.clone(),
            )
            .is_err()
        );
        let mut invalid = pages();
        invalid.swap(0, 2);
        assert!(
            V2FileEmitter::new(
                spec(PageCodecKey::raw()),
                Box::new(VecFactory(invalid)),
                runtime,
            )
            .is_err()
        );
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn graph_v2_writer_preserves_retryable_device_capacity_error() {
        #[derive(Debug)]
        struct FullDevice;

        impl Write for FullDevice {
            fn write(&mut self, _bytes: &[u8]) -> io::Result<usize> {
                Err(io::Error::from_raw_os_error(28))
            }

            fn flush(&mut self) -> io::Result<()> {
                Ok(())
            }
        }

        let error = write_all(&mut FullDevice, b"page").unwrap_err();
        assert_eq!(error.code, "DEVICE_CAPACITY_IO");
        assert!(error.retryable);
    }
}
