//! Host ports a fixture maps its container's ports to.

use std::net::TcpListener;

/// A host port that was free when chosen, for a container's port to map to.
///
/// A fixture maps its ports to one of these because Docker Desktop can choose
/// a host port another program holds, and then starts the container without
/// publishing it. The port also stays the same across a restart.
///
/// Nothing holds the port once this returns, so another program can still take
/// it before the container does.
///
/// # Errors
///
/// Fails when the kernel gives no loopback port.
pub fn free_port() -> Result<u16, String> {
    port(&bind()?)
}

/// `count` host ports as [`free_port`] chooses them. All are held until the
/// last is bound, so no two are the same.
///
/// # Errors
///
/// As [`free_port`].
pub fn free_ports(count: usize) -> Result<Vec<u16>, String> {
    let listeners = (0..count).map(|_| bind()).collect::<Result<Vec<_>, _>>()?;
    listeners.iter().map(port).collect()
}

fn bind() -> Result<TcpListener, String> {
    TcpListener::bind("127.0.0.1:0").map_err(|e| format!("choose a host port: {e}"))
}

fn port(listener: &TcpListener) -> Result<u16, String> {
    listener
        .local_addr()
        .map(|a| a.port())
        .map_err(|e| format!("read a chosen host port: {e}"))
}

/// The container ports `request` maps, once each maps to a host port of its
/// own and none is left for Docker to choose.
///
/// # Panics
///
/// Panics when a port maps to host port 0, or two map to the same one.
#[cfg(all(test, any(feature = "kafka", feature = "elasticmq")))]
#[cfg(test)]
pub(crate) fn mapped<I: testcontainers::Image>(
    request: &testcontainers::ContainerRequest<I>,
) -> Vec<testcontainers::core::ContainerPort> {
    let ports = request.ports().map(Vec::as_slice).unwrap_or_default();
    let hosts: std::collections::BTreeSet<u16> = ports.iter().map(|p| p.host_port()).collect();
    assert!(!hosts.contains(&0), "{ports:?}");
    assert_eq!(hosts.len(), ports.len(), "{ports:?}");
    ports.iter().map(|p| p.container_port()).collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Ports chosen together are distinct and none is 0, so no two containers
    /// map the same one.
    #[test]
    fn ports_chosen_together_are_distinct() {
        let ports = free_ports(3).unwrap();
        assert_eq!(ports.len(), 3);
        let distinct: std::collections::BTreeSet<_> = ports.iter().collect();
        assert_eq!(distinct.len(), ports.len(), "{ports:?}");
        assert!(ports.iter().all(|&p| p != 0), "{ports:?}");
    }

    /// A chosen port can be bound once it is returned.
    #[test]
    fn a_chosen_port_is_released() {
        let port = free_port().unwrap();
        assert_ne!(port, 0);
        TcpListener::bind(("127.0.0.1", port)).unwrap();
    }
}
