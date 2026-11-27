use std::{
    collections::HashMap,
    net::{Ipv4Addr, SocketAddr},
    sync::{Arc, RwLock},
};

use mdns_sd::{ServiceDaemon, ServiceEvent, ServiceInfo};

const SERVICE: &str = "_dmf._tcp.local.";

#[derive(Clone)]
pub struct Discovery {
    state: Arc<State>,
}

type Records = HashMap<String, (String, Vec<SocketAddr>)>;

struct State {
    daemon: ServiceDaemon,
    records: RwLock<Records>,
}

impl Drop for State {
    fn drop(&mut self) {
        let _ = self.daemon.shutdown();
    }
}

impl Discovery {
    pub fn start(
        name: &str,
        addresses: &[Ipv4Addr],
        port: u16,
        interface: &str,
    ) -> anyhow::Result<Self> {
        let (label, _) = name.split_once('.').unwrap_or((name, ""));
        let daemon = ServiceDaemon::new()?;
        daemon.disable_interface(mdns_sd::IfKind::All)?;
        daemon.enable_interface(interface)?;
        let input_addresses = addresses
            .iter()
            .map(ToString::to_string)
            .collect::<Vec<_>>()
            .join(",");
        let service = ServiceInfo::new(
            SERVICE,
            label,
            &format!("{label}.local."),
            &input_addresses[..],
            port,
            &[("node", name)][..],
        )?;
        daemon.register(service)?;
        let events = daemon.browse(SERVICE)?;
        let state = Arc::new(State {
            daemon,
            records: RwLock::new(HashMap::new()),
        });
        let weak = Arc::downgrade(&state);
        tokio::spawn(async move {
            while let Ok(event) = events.recv_async().await {
                let Some(state) = weak.upgrade() else { break };
                match event {
                    ServiceEvent::ServiceResolved(info) => {
                        if let Some(name) = info.get_property_val_str("node") {
                            let mut addresses = info
                                .get_addresses_v4()
                                .into_iter()
                                .filter(|ip| {
                                    !ip.is_loopback() && !ip.is_unspecified() && !ip.is_multicast()
                                })
                                .map(|ip| SocketAddr::from((ip, info.get_port())))
                                .collect::<Vec<_>>();
                            addresses.sort_unstable();
                            state.records.write().unwrap().insert(
                                info.get_fullname().to_string(),
                                (name.to_string(), addresses),
                            );
                        }
                    }
                    ServiceEvent::ServiceRemoved(_, fullname) => {
                        state.records.write().unwrap().remove(&fullname);
                    }
                    _ => {}
                }
            }
        });
        Ok(Self { state })
    }

    pub fn addresses(&self, name: &str) -> Vec<SocketAddr> {
        let mut endpoints = self
            .state
            .records
            .read()
            .unwrap()
            .values()
            .filter(|(node, _)| node == name)
            .flat_map(|(_, addresses)| addresses.iter().copied())
            .collect::<Vec<_>>();
        endpoints.sort_unstable();
        endpoints.dedup();
        endpoints
    }
}
