use std::{
    collections::HashMap,
    net::{IpAddr, Ipv4Addr},
    sync::{Arc, Mutex},
};

use tokio::sync::{OwnedSemaphorePermit, Semaphore};

use crate::{ReloadableTls, TransportSnapshot};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum AdmissionFailure {
    Overloaded,
    PerPeer,
}

#[derive(Debug)]
pub(crate) struct ListenerAdmission {
    permits: Arc<Semaphore>,
    peers: Arc<PeerRegistry>,
}

impl ListenerAdmission {
    pub(crate) fn new(maximum_connections: usize) -> Self {
        Self {
            permits: Arc::new(Semaphore::new(maximum_connections)),
            peers: Arc::new(PeerRegistry::default()),
        }
    }

    pub(crate) fn try_admit(
        &self,
        controller: Arc<ReloadableTls>,
        snapshot: &TransportSnapshot,
        peer: IpAddr,
    ) -> Result<ConnectionAdmission, AdmissionFailure> {
        let global_permit = self
            .permits
            .clone()
            .try_acquire_owned()
            .map_err(|_| AdmissionFailure::Overloaded)?;
        let snapshot_permit = snapshot
            .try_connection_permit()
            .map_err(|()| AdmissionFailure::Overloaded)?;
        let peer = self.peers.try_acquire(
            normalize_ip(peer),
            snapshot.connections().maximum_per_ip(),
            controller.clone(),
        )?;
        controller.metric_sink().connection_admitted();
        Ok(ConnectionAdmission {
            controller,
            _global_permit: global_permit,
            _snapshot_permit: snapshot_permit,
            _peer: peer,
        })
    }
}

pub(crate) struct ConnectionAdmission {
    controller: Arc<ReloadableTls>,
    _global_permit: OwnedSemaphorePermit,
    _snapshot_permit: OwnedSemaphorePermit,
    _peer: PeerAdmission,
}

impl std::fmt::Debug for ConnectionAdmission {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("ConnectionAdmission")
            .finish_non_exhaustive()
    }
}

impl Drop for ConnectionAdmission {
    fn drop(&mut self) {
        self.controller.metric_sink().connection_closed();
    }
}

#[derive(Debug, Default)]
struct PeerRegistry {
    active: Mutex<HashMap<IpAddr, usize>>,
}

impl PeerRegistry {
    fn try_acquire(
        self: &Arc<Self>,
        address: IpAddr,
        maximum: usize,
        controller: Arc<ReloadableTls>,
    ) -> Result<PeerAdmission, AdmissionFailure> {
        let mut active = self
            .active
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let count = active.entry(address).or_default();
        if *count >= maximum {
            if *count == 0 {
                active.remove(&address);
            }
            return Err(AdmissionFailure::PerPeer);
        }
        let new_peer = *count == 0;
        *count += 1;
        drop(active);
        if new_peer {
            controller.metric_sink().peer_opened();
        }
        Ok(PeerAdmission {
            registry: self.clone(),
            controller,
            address,
        })
    }

    fn release(&self, address: IpAddr, controller: &ReloadableTls) {
        let mut active = self
            .active
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let removed = match active.get_mut(&address) {
            Some(1) => {
                active.remove(&address);
                true
            }
            Some(count) => {
                *count -= 1;
                false
            }
            None => {
                controller.metric_sink().contract_failure();
                false
            }
        };
        drop(active);
        if removed {
            controller.metric_sink().peer_closed();
        }
    }
}

struct PeerAdmission {
    registry: Arc<PeerRegistry>,
    controller: Arc<ReloadableTls>,
    address: IpAddr,
}

impl std::fmt::Debug for PeerAdmission {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("PeerAdmission")
            .finish_non_exhaustive()
    }
}

impl Drop for PeerAdmission {
    fn drop(&mut self) {
        self.registry.release(self.address, &self.controller);
    }
}

fn normalize_ip(address: IpAddr) -> IpAddr {
    match address {
        IpAddr::V6(address) => address
            .to_ipv4_mapped()
            .map_or(IpAddr::V6(address), |mapped| {
                IpAddr::V4(Ipv4Addr::from(mapped.octets()))
            }),
        address => address,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn ipv4_mapped_ipv6_uses_the_ipv4_quota_key() {
        let ipv4 = IpAddr::V4(Ipv4Addr::new(192, 0, 2, 7));
        let mapped = IpAddr::V6(Ipv4Addr::new(192, 0, 2, 7).to_ipv6_mapped());
        assert_eq!(normalize_ip(mapped), ipv4);
    }
}
