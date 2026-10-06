//! Opt-in paired acceptance machinery. Never linked into the default service.
mod admission;
mod case;
mod entry;
mod evidence_io;
mod journal;
mod provenance;
mod record;
mod series;

#[cfg(test)]
mod tests;
