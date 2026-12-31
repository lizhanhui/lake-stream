//! Enrollment is a compare-and-swap against the boot first observed at this endpoint.
use std::net::{IpAddr, SocketAddr};

use uuid::Uuid;

use super::{Catalog, Enrollment, Pending, Rejection, Server};

fn valid_endpoint(endpoint: &str) -> bool {
    if let Ok(addr) = endpoint.parse::<SocketAddr>() {
        return addr.port() != 0 && !addr.ip().is_unspecified() && addr.to_string() == endpoint;
    }
    let Some((host, port)) = endpoint.rsplit_once(':') else {
        return false;
    };
    !host.is_empty()
        && host.len() <= 253
        && host.parse::<IpAddr>().is_err()
        && host.split('.').all(|label| {
            !label.is_empty()
                && label.len() <= 63
                && !label.starts_with('-')
                && !label.ends_with('-')
                && label
                    .bytes()
                    .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'-')
        })
        && port
            .parse::<u16>()
            .is_ok_and(|p| p != 0 && p.to_string() == port)
}

impl Catalog {
    pub(crate) fn registration(&self, endpoint: &str) -> Option<&Server> {
        self.map.servers.values().find(|s| s.endpoint == endpoint)
    }

    pub(crate) fn enrolled_revision(&self, boot: &Enrollment) -> Option<u64> {
        let server = self.registration(&boot.endpoint)?;
        if server.incarnation != boot.incarnation
            || self.map.enrolled.get(&server.id) != Some(&boot.session)
        {
            return None;
        }
        self.receipts
            .get(&boot.incarnation)
            .map(|receipt| receipt.revision)
    }

    pub(crate) fn referenced(&self, id: u64) -> bool {
        self.map.routes.values().any(|a| a.server_id == id)
            || self.pending.values().any(|p| p.assignment.server_id == id)
            || self
                .transfers
                .values()
                .any(|t| t.source.server_id == id || t.target.server_id == id)
    }

    pub(super) fn enroll(
        &mut self,
        request: Uuid,
        boot: Enrollment,
        prune: Vec<u64>,
    ) -> Result<(), Rejection> {
        if request != boot.incarnation
            || boot.session.is_nil()
            || boot.session == boot.incarnation
            || !valid_endpoint(&boot.endpoint)
            || self
                .map
                .servers
                .values()
                .any(|s| s.incarnation == boot.incarnation)
            || self.map.enrolled.values().any(|s| *s == boot.session)
        {
            return Err(Rejection::InvalidServer);
        }
        let previous = self.registration(&boot.endpoint).map_or(0, |s| s.id);
        // An endpoint can become vacant again. Once its registration is gone,
        // reject absent-endpoint intents older than the pruned registration.
        if previous != boot.previous_id
            || boot.observed_revision > self.map.revision
            || (previous == 0 && boot.observed_revision < self.pruned_through)
        {
            return Err(Rejection::StaleAssignment);
        }
        // Allocate BEFORE retiring the old entry. The largest allocated ID always
        // remains active, even when a single broker repeatedly replaces itself.
        let id = self
            .map
            .servers
            .keys()
            .next_back()
            .copied()
            .unwrap_or_default()
            .checked_add(1)
            .ok_or(Rejection::Capacity)?;
        if previous != 0 {
            self.retire(previous, request)?;
        }
        for expired in prune {
            if self.referenced(expired) {
                return Err(Rejection::Busy);
            }
            let revision = self.retire(expired, request)?;
            self.pruned_through = self.pruned_through.max(revision);
        }
        let server = Server {
            id,
            incarnation: boot.incarnation,
            endpoint: boot.endpoint,
        };
        self.map.servers.insert(id, server);
        self.map.enrolled.insert(id, boot.session);
        Ok(())
    }

    fn retire(&mut self, id: u64, operation: Uuid) -> Result<u64, Rejection> {
        // Administrative registrations cannot be replaced by a broker RPC.
        self.map
            .enrolled
            .remove(&id)
            .ok_or(Rejection::InvalidServer)?;
        let old = self
            .map
            .servers
            .remove(&id)
            .ok_or(Rejection::InvalidServer)?;
        let receipt = self
            .receipts
            .remove(&old.incarnation)
            .ok_or(Rejection::InvalidServer)?;
        // The former owner is still a possible writer. Preserve its full assignment
        // and session as a claimed, unpublished range until normal BeginFailover.
        let owned: Vec<_> = self
            .map
            .routes
            .iter()
            .filter(|(_, a)| a.server_id == id)
            .map(|(&pid, _)| pid)
            .collect();
        for pid in owned {
            let assignment = self
                .map
                .routes
                .remove(&pid)
                .ok_or(Rejection::StaleAssignment)?;
            let session = self
                .sessions
                .remove(&pid)
                .ok_or(Rejection::StaleAssignment)?;
            let writer_token = *self
                .writer_tokens
                .get(&pid)
                .ok_or(Rejection::StaleAssignment)?;
            let pending = Pending {
                operation,
                assignment,
                session: Some(session),
                writer_token,
                fencing: false,
            };
            self.pending.insert(pid, pending);
        }
        Ok(receipt.revision)
    }
}
