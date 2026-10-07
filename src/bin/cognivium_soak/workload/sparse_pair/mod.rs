//! Opt-in paired acceptance machinery. Never linked into the default service.
mod admission;
mod case;
mod entry;
mod evidence_io;
mod journal;
mod policy;
mod provenance;
mod record;
mod series;

#[cfg(test)]
mod tests;
#[cfg(test)]
mod wall_tests;
