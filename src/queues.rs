use serde::Serialize;
use slab::Slab;
use std::borrow::Cow;
use std::collections::HashSet;
use std::collections::VecDeque;
use std::collections::hash_map::{Entry, HashMap};
use std::sync::Arc;
use std::time::{Duration, Instant, SystemTime};
use tokio::sync::oneshot::{Receiver, Sender, channel};
use tokio::time::sleep;
use uuid::Uuid;

use crate::app_state::AppState;
use crate::narrow::{Narrow, matches_narrow};
use crate::notice::{ClientEvent, SpecialClientEvent};
use crate::types::RealmId;
use crate::types::UserId;

// How often to run the job for removing expired queues.
const GC_INTERVAL: Duration = Duration::from_secs(60);

pub type QueueId = Uuid;

#[derive(Clone, Copy, Debug, Eq, Hash, PartialEq)]
pub struct ClientKey(usize);

pub type EventId = i64;

#[derive(Clone, Serialize)]
pub struct ClientEventEntry {
    id: EventId,
    #[serde(flatten)]
    event: ClientEvent,
}

struct Queue {
    events: VecDeque<ClientEventEntry>,
    next_event_id: EventId,
    waiting_poll: Option<Sender<()>>,
}

impl Queue {
    fn peek_events(&mut self, last_event_id: Option<EventId>) -> Vec<ClientEventEntry> {
        self.waiting_poll.take();
        if let Some(last_event_id) = last_event_id {
            while let Some(event) = self.events.front() {
                if event.id > last_event_id {
                    break;
                }
                self.events.pop_front();
            }
        }
        self.events.iter().cloned().collect()
    }

    fn wait_for_events(&mut self) -> Option<Receiver<()>> {
        self.events.is_empty().then(|| {
            let (sender, receiver) = channel();
            self.waiting_poll.replace(sender);
            receiver
        })
    }
}

#[allow(dead_code)]
pub struct ClientInfo {
    pub user_profile_id: UserId,
    pub realm_id: RealmId,
    pub event_types: Option<HashSet<String>>,
    pub client_type_name: Cow<'static, str>,
    pub apply_markdown: bool,
    pub client_gravatar: bool,
    pub slim_presence: bool,
    pub simplified_presence_events: bool,
    pub all_public_streams: bool,
    pub queue_timeout: Duration,
    pub narrow: Narrow,
    pub bulk_message_deletion: bool,
    pub stream_typing_notifications: bool,
    pub user_settings_object: bool,
    pub pronouns_field_type_supported: bool,
    pub linkifier_url_template: bool,
}

pub struct Client {
    info: ClientInfo,
    pub queue_id: QueueId,
    queue: Queue,
    last_connection_time: SystemTime,
}

impl Client {
    pub fn info(&self) -> &ClientInfo {
        &self.info
    }

    fn accepts_type(&self, event_type: &str) -> bool {
        self.info
            .event_types
            .as_ref()
            .is_none_or(|event_types| event_types.contains(event_type))
    }

    // TODO: Refactor so we don't need this function
    pub fn accepts_messages(&self) -> bool {
        self.accepts_type("message")
    }

    pub fn accepts_event(&self, event: &ClientEvent) -> bool {
        match event {
            ClientEvent::Special(SpecialClientEvent::Message { message, flags, .. }) => {
                self.accepts_type("message") && matches_narrow(message, flags, &self.info.narrow)
            }
            ClientEvent::Special(SpecialClientEvent::UpdateMessage { .. }) => {
                self.accepts_type("update_message")
            }
            ClientEvent::Special(SpecialClientEvent::DeleteMessage { .. }) => {
                self.accepts_type("delete_message")
            }
            ClientEvent::Special(
                SpecialClientEvent::Presence { .. } | SpecialClientEvent::PresenceModern { .. },
            ) => self.accepts_type("presence"),
            ClientEvent::Special(SpecialClientEvent::CustomProfileFields { .. }) => {
                self.accepts_type("custom_profile_fields")
            }
            ClientEvent::Other { r#type, .. } if !self.accepts_type(r#type) => false,
            ClientEvent::Other { r#type, attrs } => {
                match r#type.as_str() {
                    // Suppress muted_topics events for clients that support
                    // user_topic. This allows clients to request both the
                    // user_topic and muted_topics event types, and receive the
                    // duplicate muted_topics data only on older servers that
                    // don't support user_topic.
                    "muted_topics" => !self.accepts_type("user_topic"),
                    // Typing notifications for stream messages are only
                    // delivered if the stream_typing_notifications
                    // client_capability is enabled, for backwards
                    // compatibility.
                    "typing" => {
                        !attrs.contains_key("stream_id") || self.info.stream_typing_notifications
                    }
                    // 'update_display_settings' and
                    // 'update_global_notifications' events are sent only if
                    // user_settings_object is false, otherwise only
                    // 'user_settings' event is sent.
                    "update_display_settings" | "update_global_notifications" => {
                        !self.info.user_settings_object
                    }
                    _ => true,
                }
            }
        }
    }

    #[must_use]
    pub fn add_event(&mut self, event: ClientEvent) -> Option<Sender<()>> {
        self.queue.events.push_back(ClientEventEntry {
            id: self.queue.next_event_id,
            event,
        });
        self.queue.next_event_id += 1;

        let waiting_poll = self.queue.waiting_poll.take();
        if let Some(poll) = &waiting_poll
            && !poll.is_closed()
        {
            // The client has an active longpoll, therefore still connected.
            self.last_connection_time = SystemTime::now();
        }
        waiting_poll
    }

    pub fn peek_events(&mut self, last_event_id: Option<EventId>) -> Vec<ClientEventEntry> {
        self.last_connection_time = SystemTime::now();
        self.queue.peek_events(last_event_id)
    }

    pub fn wait_for_events(&mut self) -> Option<Receiver<()>> {
        self.last_connection_time = SystemTime::now();
        self.queue.wait_for_events()
    }

    fn is_expired(&self, now: SystemTime) -> bool {
        let has_connected_poll = self
            .queue
            .waiting_poll
            .as_ref()
            .is_some_and(|poll| !poll.is_closed());
        if has_connected_poll {
            return false;
        }

        let idle_time = now
            .duration_since(self.last_connection_time)
            // If the clock moved backward, treat the queue as still valid (idle_time=0).
            .unwrap_or_default();
        idle_time >= self.info.queue_timeout
    }
}

/// Wakes the polls that `Client::add_event` returned. Call this only after
/// releasing the queues lock, since each woken poll immediately takes it.
pub fn wake_polls(polls: Vec<Sender<()>>) {
    for poll in polls {
        let _ = poll.send(());
    }
}

pub struct Queues {
    clients: Slab<Client>,
    clients_by_queue_id: HashMap<QueueId, ClientKey>,
    user_clients: HashMap<UserId, HashSet<ClientKey>>,
    realm_clients_all_streams: HashMap<RealmId, HashSet<ClientKey>>,
}

impl Queues {
    pub fn new() -> Queues {
        Queues {
            clients: Slab::new(),
            clients_by_queue_id: HashMap::new(),
            user_clients: HashMap::new(),
            realm_clients_all_streams: HashMap::new(),
        }
    }

    pub fn register(&mut self, info: ClientInfo) -> QueueId {
        let ClientInfo {
            user_profile_id: user_id,
            realm_id,
            all_public_streams,
            ..
        } = info;
        let narrow_empty = info.narrow.is_empty();

        let queue_id = Uuid::new_v4();
        let client_key = ClientKey(self.clients.insert(Client {
            info,
            queue_id,
            queue: Queue {
                events: VecDeque::new(),
                next_event_id: 0,
                waiting_poll: None,
            },
            last_connection_time: SystemTime::now(),
        }));
        assert!(
            self.clients_by_queue_id
                .insert(queue_id, client_key)
                .is_none()
        );
        self.user_clients
            .entry(user_id)
            .or_default()
            .insert(client_key);
        if all_public_streams || !narrow_empty {
            self.realm_clients_all_streams
                .entry(realm_id)
                .or_default()
                .insert(client_key);
        }

        queue_id
    }

    pub fn get(&self, key: ClientKey) -> &Client {
        &self.clients[key.0]
    }

    pub fn get_mut(&mut self, key: ClientKey) -> &mut Client {
        &mut self.clients[key.0]
    }

    pub fn by_id(&mut self, user_id: UserId, queue_id: &QueueId) -> Option<&mut Client> {
        let client = &mut self.clients[self.clients_by_queue_id.get(queue_id)?.0];
        (client.info.user_profile_id == user_id).then_some(client)
    }

    pub fn for_user(&self, user_id: UserId) -> Option<&HashSet<ClientKey>> {
        self.user_clients.get(&user_id)
    }

    pub fn for_realm_all_streams(&self, realm_id: RealmId) -> Option<&HashSet<ClientKey>> {
        self.realm_clients_all_streams.get(&realm_id)
    }

    pub fn delete_queue_for_user(&mut self, user_id: UserId, queue_id: QueueId) -> bool {
        let Some(&client_key) = self.clients_by_queue_id.get(&queue_id) else {
            return false;
        };
        if self.clients[client_key.0].info.user_profile_id != user_id {
            return false;
        }
        self.remove(client_key);
        true
    }

    fn remove(&mut self, client_key: ClientKey) -> Client {
        let client = self.clients.remove(client_key.0);
        self.clients_by_queue_id.remove(&client.queue_id);

        if let Entry::Occupied(mut entry) = self.user_clients.entry(client.info.user_profile_id) {
            let clients = entry.get_mut();
            if clients.remove(&client_key) && clients.is_empty() {
                entry.remove();
            }
        }
        if let Entry::Occupied(mut entry) =
            self.realm_clients_all_streams.entry(client.info.realm_id)
        {
            let clients = entry.get_mut();
            if clients.remove(&client_key) && clients.is_empty() {
                entry.remove();
            }
        }
        client
    }

    fn remove_expired(&mut self, now: SystemTime) -> Vec<Client> {
        let expired: Vec<ClientKey> = self
            .clients
            .iter()
            .filter(|(_, client)| client.is_expired(now))
            .map(|(key, _)| ClientKey(key))
            .collect();

        expired
            .into_iter()
            .map(|client_key| self.remove(client_key))
            .collect()
    }
}

fn gc_expired_queues(state: &AppState) {
    let start = Instant::now();

    let mut queues = state.queues.lock().unwrap();
    let hold_start = Instant::now();
    // Read the time under the lock, so no queue's last_connection_time
    // can be later than it.
    let now = SystemTime::now();

    let expired = queues.remove_expired(now);
    let remaining_count = queues.clients.len();
    // Release the lock before dropping the removed queues, since freeing
    // their buffered events can take a while.
    drop(queues);
    let free_start = Instant::now();

    let expired_count = expired.len();
    drop(expired);
    let end = Instant::now();

    let ms = |duration: Duration| duration.as_secs_f64() * 1e3;
    tracing::info!(
        "removed {expired_count} expired event queues in {:.3}ms \
         (acquiring lock {:.3}ms, holding lock {:.3}ms, freeing {:.3}ms); \
         {remaining_count} queues remain",
        ms(end - start),
        ms(hold_start - start),
        ms(free_start - hold_start),
        ms(end - free_start),
    );
}

pub async fn run_gc(state: Arc<AppState>) {
    let mut shutdown_rx = state.shutdown_rx.clone();
    loop {
        tokio::select! {
            () = sleep(GC_INTERVAL) => gc_expired_queues(&state),
            () = shutdown_rx.wait() => break,
        }
    }
}
