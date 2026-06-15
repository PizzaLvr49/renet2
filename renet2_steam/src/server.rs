use std::collections::{HashMap, HashSet};
use std::net::{SocketAddr, SocketAddrV4};
use std::sync::Mutex;

use renet2::{ClientId, RenetServer};
use steamworks::{
    networking_sockets::{InvalidHandle, ListenSocket, NetConnection},
    networking_types::{AppNetConnectionEnd, ListenSocketEvent, NetConnectionEnd, NetworkingConfigEntry, SendFlags},
    Server,
    SteamId, // <-- Changed Client to Server
};

use super::MAX_MESSAGE_BATCH_SIZE;

pub enum AccessPermission {
    /// Everyone can connect
    Public,
    /// No one can connect
    Private,
    /// Only users from this list can connect
    InList(HashSet<SteamId>),
    // Note: FriendsOnly and InLobby have been removed.
    // Dedicated Servers authenticate via the Game Server API
    // and do not inherit a user's friends list or client lobbies.
}

pub struct SteamServerConfig {
    pub max_clients: usize,
    pub access_permission: AccessPermission,
    pub port: i32, // Added to prevent hardcoding port 5000
}

#[cfg_attr(feature = "bevy", derive(bevy_ecs::resource::Resource))]
pub struct SteamServerTransport {
    listen_socket: Mutex<ListenSocket>,
    max_clients: usize,
    access_permission: AccessPermission,
    connections: HashMap<ClientId, NetConnection>,
}

impl SteamServerTransport {
    pub fn new(server: &Server, config: SteamServerConfig) -> Result<Self, InvalidHandle> {
        let options: Vec<NetworkingConfigEntry> = Vec::new();

        //TODO: CHANGE THIS TO USE create_hosted_dedicated_server_listen_socket ONCE IN PROD
        let local_addr = SocketAddr::V4(SocketAddrV4::new(std::net::Ipv4Addr::new(0, 0, 0, 0), config.port as u16));

        //TODO: CHANGE THIS TO USE create_hosted_dedicated_server_listen_socket ONCE IN PROD
        let listen_socket = server.networking_sockets().create_listen_socket_ip(local_addr, options)?;

        Ok(Self {
            listen_socket: Mutex::new(listen_socket),
            max_clients: config.max_clients,
            access_permission: config.access_permission,
            connections: HashMap::new(),
        })
    }

    pub fn max_clients(&self) -> usize {
        self.max_clients
    }

    /// Update the access permission to the server,
    /// this change only applies to new connections.
    pub fn set_access_permissions(&mut self, access_permission: AccessPermission) {
        self.access_permission = access_permission;
    }

    /// Disconnects a client from the server.
    pub fn disconnect_client(&mut self, client_id: ClientId, server: &mut RenetServer, flush_last_packets: bool) {
        if let Some((_key, value)) = self.connections.remove_entry(&client_id) {
            let _ = value.close(
                NetConnectionEnd::App(AppNetConnectionEnd::generic_normal()),
                Some("Client was kicked"),
                flush_last_packets,
            );
        }
        server.remove_connection(client_id);
    }

    /// Disconnects all active clients from the server.
    pub fn disconnect_all(&mut self, server: &mut RenetServer, flush_last_packets: bool) {
        let keys = self.connections.keys().cloned().collect::<Vec<ClientId>>();
        for client_id in keys {
            let _ = self.connections.remove_entry(&client_id).unwrap().1.close(
                NetConnectionEnd::App(AppNetConnectionEnd::generic_normal()),
                Some("Server shutting down"),
                flush_last_packets,
            );
            server.remove_connection(client_id);
        }
    }

    /// Update server connections, and receive packets from the network.
    pub fn update(&mut self, server: &mut RenetServer) {
        let listen_socket = self.listen_socket.get_mut().unwrap();

        while let Some(event) = listen_socket.try_receive_event() {
            match event {
                ListenSocketEvent::Connected(event) => {
                    if let Some(steam_id) = event.remote().steam_id() {
                        let client_id = steam_id.raw();
                        server.add_connection(client_id, false);
                        self.connections.insert(client_id, event.take_connection());
                    }
                }
                ListenSocketEvent::Disconnected(event) => {
                    if let Some(steam_id) = event.remote().steam_id() {
                        let client_id = steam_id.raw();
                        server.remove_connection(client_id);
                        self.connections.remove(&client_id);
                    }
                }
                ListenSocketEvent::Connecting(event) => {
                    if server.connected_clients() >= self.max_clients {
                        event.reject(
                            NetConnectionEnd::App(AppNetConnectionEnd::generic_normal()),
                            Some("Too many clients"),
                        );
                        continue;
                    }

                    let Some(steam_id) = event.remote().steam_id() else {
                        event.reject(
                            NetConnectionEnd::App(AppNetConnectionEnd::generic_normal()),
                            Some("Invalid steam id"),
                        );
                        continue;
                    };

                    let permitted = match &self.access_permission {
                        AccessPermission::Public => true,
                        AccessPermission::Private => false,
                        AccessPermission::InList(list) => list.contains(&steam_id),
                    };

                    if permitted {
                        if let Err(e) = event.accept() {
                            log::error!("Failed to accept connection from {steam_id:?}: {e}");
                        }
                    } else {
                        event.reject(NetConnectionEnd::App(AppNetConnectionEnd::generic_normal()), Some("Not allowed"));
                    }
                }
            }
        }

        for (client_id, connection) in self.connections.iter_mut() {
            // TODO this allocates on the side of steamworks.rs and should be avoided, PR needed
            if let Ok(messages) = connection.receive_messages(MAX_MESSAGE_BATCH_SIZE) {
                messages.iter().for_each(|message| {
                    if let Err(e) = server.process_packet_from(message.data(), *client_id) {
                        log::error!("Error while processing payload for {}: {}", client_id, e);
                    };
                });
            }
        }
    }

    /// Send packets to connected clients.
    pub fn send_packets(&mut self, server: &mut RenetServer) {
        'clients: for client_id in server.clients_id() {
            let Some(connection) = self.connections.get(&client_id) else {
                log::error!("Error while sending packet: connection not found");
                continue;
            };
            let packets = server.get_packets_to_send(client_id).unwrap();

            for packet in packets {
                if let Err(e) = connection.send_message(&packet, SendFlags::UNRELIABLE) {
                    log::error!("Failed to send packet to client {client_id}: {e}");
                    continue 'clients;
                }
            }

            if let Err(e) = connection.flush_messages() {
                log::error!("Failed flush messages for {client_id}: {e}");
            }
        }
    }
}
