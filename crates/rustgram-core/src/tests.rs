//! Тесты ядра без реального TDLib: scripted-транспорт подаёт заранее
//! подготовленные JSON-обновления, как это делал бы TDLib.

use std::collections::VecDeque;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Condvar, Mutex};
use std::thread;
use std::time::{Duration, Instant};

use serde_json::{Value, json};

use crate::TelegramClient;
use crate::model::{
    AuthState, ChatInfo, ChatNotificationMode, ClientConfig, ClientObserver, MessageKind,
};
use crate::transport::JsonTransport;

struct ScriptedTransport {
    queue: Mutex<VecDeque<String>>,
    wake: Condvar,
    sent: Mutex<Vec<Value>>,
    closed: AtomicBool,
}

impl ScriptedTransport {
    fn new() -> Arc<Self> {
        Arc::new(Self {
            queue: Mutex::new(VecDeque::new()),
            wake: Condvar::new(),
            sent: Mutex::new(Vec::new()),
            closed: AtomicBool::new(false),
        })
    }

    fn push(&self, value: Value) {
        self.queue.lock().unwrap().push_back(value.to_string());
        self.wake.notify_one();
    }

    fn wait_for_request(&self, method: &str) -> Option<Value> {
        wait_until(|| {
            self.sent
                .lock()
                .unwrap()
                .iter()
                .find(|request| request["@type"] == method)
                .cloned()
        })
    }

    fn requests_named(&self, method: &str) -> Vec<Value> {
        self.sent
            .lock()
            .unwrap()
            .iter()
            .filter(|request| request["@type"] == method)
            .cloned()
            .collect()
    }
}

impl JsonTransport for ScriptedTransport {
    fn send(&self, request: &str) {
        if let Ok(value) = serde_json::from_str::<Value>(request) {
            self.sent.lock().unwrap().push(value);
        }
    }

    fn receive(&self, timeout_seconds: f64) -> Option<String> {
        let mut queue = self.queue.lock().unwrap();
        if queue.is_empty() {
            let timeout = Duration::from_millis((timeout_seconds * 1000.0) as u64);
            let (guard, _) = self.wake.wait_timeout(queue, timeout).unwrap();
            queue = guard;
        }
        queue.pop_front()
    }

    fn close(&self) {
        self.closed.store(true, Ordering::Relaxed);
        self.wake.notify_all();
    }
}

#[derive(Clone, Default)]
struct ObserverState {
    auth: Vec<AuthState>,
    chats_changed: usize,
    created_private_chats: Vec<ChatInfo>,
    created_group_chats: Vec<ChatInfo>,
    messages_changed: Vec<i64>,
    topics_changed: Vec<i64>,
    calls_changed: usize,
    errors: Vec<String>,
}

struct RecordingObserver {
    state: Mutex<ObserverState>,
}

impl RecordingObserver {
    fn new() -> Arc<Self> {
        Arc::new(Self {
            state: Mutex::new(ObserverState::default()),
        })
    }

    fn snapshot(&self) -> ObserverState {
        self.state.lock().unwrap().clone()
    }
}

impl ClientObserver for RecordingObserver {
    fn on_authorization_state(&self, state: AuthState, _hint: String) {
        self.state.lock().unwrap().auth.push(state);
    }

    fn on_chats_changed(&self) {
        self.state.lock().unwrap().chats_changed += 1;
    }

    fn on_private_chat_created(&self, chat: ChatInfo) {
        self.state.lock().unwrap().created_private_chats.push(chat);
    }

    fn on_group_chat_created(&self, chat: ChatInfo) {
        self.state.lock().unwrap().created_group_chats.push(chat);
    }

    fn on_messages_changed(&self, chat_id: i64) {
        self.state.lock().unwrap().messages_changed.push(chat_id);
    }

    fn on_topics_changed(&self, chat_id: i64) {
        self.state.lock().unwrap().topics_changed.push(chat_id);
    }

    fn on_calls_changed(&self) {
        self.state.lock().unwrap().calls_changed += 1;
    }

    fn on_error(&self, message: String) {
        self.state.lock().unwrap().errors.push(message);
    }
}

fn wait_until<T>(mut predicate: impl FnMut() -> Option<T>) -> Option<T> {
    let deadline = Instant::now() + Duration::from_secs(3);
    loop {
        if let Some(value) = predicate() {
            return Some(value);
        }
        if Instant::now() >= deadline {
            return None;
        }
        thread::sleep(Duration::from_millis(5));
    }
}

fn config() -> ClientConfig {
    ClientConfig {
        api_id: 12345,
        api_hash: "test_hash".to_owned(),
        database_directory: "/tmp/rustgram-test".to_owned(),
        plugins_directory: "/tmp/rustgram-test-plugins".to_owned(),
        system_language_code: "ru".to_owned(),
        device_model: "Test".to_owned(),
        system_version: "iOS 16.0".to_owned(),
        application_version: "0.1".to_owned(),
    }
}

fn auth_update(name: &str) -> Value {
    json!({
        "@type": "updateAuthorizationState",
        "authorization_state": {"@type": name, "code_info": {"text": "Код из SMS"}}
    })
}

fn chat(id: i64, title: &str, order: i64) -> Value {
    json!({
        "@type": "chat",
        "id": id.to_string(),
        "title": title,
        "unread_count": 2,
        "type": {"@type": "chatTypePrivate"},
        "positions": [{
            "@type": "chatPosition",
            "list": {"@type": "chatListMain"},
            "order": order.to_string()
        }],
        "last_message": {
            "@type": "message",
            "content": {"@type": "messageText", "text": {"text": "Привет"}}
        }
    })
}

fn message(id: i64, chat_id: i64, text: &str, outgoing: bool) -> Value {
    json!({
        "@type": "message",
        "id": id,
        "chat_id": chat_id.to_string(),
        "sender_id": {"@type": "messageSenderUser", "user_id": 7},
        "date": 1700000000,
        "is_outgoing": outgoing,
        "content": {"@type": "messageText", "text": {"text": text}}
    })
}

fn forum_chat(id: i64, title: &str, order: i64) -> Value {
    let mut value = chat(id, title, order);
    value["view_as_topics"] = json!(true);
    value
}

fn forum_topic(chat_id: i64, id: i64, name: &str, order: i64, unread: i64) -> Value {
    json!({
        "@type": "forumTopic",
        "info": {
            "@type": "forumTopicInfo",
            "chat_id": chat_id.to_string(),
            "forum_topic_id": id,
            "name": name,
            "is_general": id == 1,
            "is_closed": false
        },
        "last_message": {
            "@type": "message",
            "content": {"@type": "messageText", "text": {"text": "Последнее"}}
        },
        "order": order.to_string(),
        "is_pinned": false,
        "unread_count": unread
    })
}

fn topic_message(id: i64, chat_id: i64, topic_id: i64, text: &str) -> Value {
    let mut value = message(id, chat_id, text, false);
    value["topic_id"] = json!({"@type": "messageTopicForum", "forum_topic_id": topic_id});
    value
}

fn photo_message(id: i64, chat_id: i64, path: &str) -> Value {
    json!({
        "@type": "message",
        "id": id,
        "chat_id": chat_id.to_string(),
        "sender_id": {"@type": "messageSenderUser", "user_id": 7},
        "date": 1700000000,
        "is_outgoing": false,
        "content": {
            "@type": "messagePhoto",
            "photo": {
                "@type": "photo",
                "sizes": [{
                    "@type": "photoSize",
                    "type": "x",
                    "width": 800,
                    "height": 600,
                    "photo": {
                        "@type": "file",
                        "id": 12,
                        "local": {"@type": "localFile", "path": path}
                    }
                }]
            },
            "caption": {
                "@type": "formattedText",
                "text": "Подпись",
                "entities": []
            }
        }
    })
}

fn setup() -> (
    Arc<TelegramClient>,
    Arc<ScriptedTransport>,
    Arc<RecordingObserver>,
) {
    let transport = ScriptedTransport::new();
    let observer = RecordingObserver::new();
    let client = TelegramClient::with_transport(
        config(),
        observer.clone(),
        transport.clone() as Arc<dyn JsonTransport>,
    );
    (client, transport, observer)
}

fn complete_login(transport: &ScriptedTransport, observer: &RecordingObserver) {
    transport.push(auth_update("authorizationStateWaitPhoneNumber"));
    assert!(
        wait_until(|| observer
            .snapshot()
            .auth
            .contains(&AuthState::WaitPhoneNumber)
            .then_some(()))
        .is_some()
    );

    transport.push(auth_update("authorizationStateWaitCode"));
    assert!(
        wait_until(|| observer
            .snapshot()
            .auth
            .contains(&AuthState::WaitCode)
            .then_some(()))
        .is_some()
    );

    transport.push(auth_update("authorizationStateReady"));
    assert!(
        wait_until(|| observer
            .snapshot()
            .auth
            .contains(&AuthState::Ready)
            .then_some(()))
        .is_some()
    );
    let load = wait_until(|| transport.requests_named("loadChats").into_iter().next())
        .expect("первая страница чатов должна загружаться после авторизации");
    transport.push(json!({ "@type": "ok", "@extra": load["@extra"].clone() }));
    let get_chats = wait_until(|| transport.requests_named("getChats").into_iter().next())
        .expect("getChats должен читать загруженную страницу");
    transport.push(json!({
        "@type": "chats", "@extra": get_chats["@extra"].clone(),
        "chat_ids": [], "total_count": get_chats["limit"].as_i64().unwrap() + 1
    }));
}

#[test]
fn authorization_flow_sets_parameters_and_notifies_swift() {
    let (client, transport, observer) = setup();

    transport.push(auth_update("authorizationStateWaitTdlibParameters"));
    transport.push(auth_update("authorizationStateWaitEncryptionKey"));

    assert!(
        wait_until(|| {
            let state = observer.snapshot();
            (state.auth.contains(&AuthState::WaitTdlibParameters)
                && state.auth.contains(&AuthState::WaitEncryptionKey))
            .then_some(())
        })
        .is_some()
    );

    let params = transport
        .wait_for_request("setTdlibParameters")
        .expect("setTdlibParameters должен быть отправлен автоматически");
    assert_eq!(params["api_id"], 12345);
    assert_eq!(params["api_hash"], "test_hash");
    // Ключ базы обязателен (bytes в схеме TDLib); пустая строка = без шифрования.
    assert_eq!(params["database_encryption_key"], "");
    assert_eq!(params["use_secret_chats"], false);
    assert_eq!(params["use_file_database"], true);
    assert_eq!(params["use_chat_info_database"], true);
    assert_eq!(params["use_message_database"], true);
    assert_eq!(params["system_version"], "iOS 16.0");
    assert!(
        params["files_directory"]
            .as_str()
            .unwrap()
            .ends_with("/files")
    );
    assert!(
        transport
            .wait_for_request("checkDatabaseEncryptionKey")
            .is_some()
    );

    client.submit_phone("+79991234567".to_owned());
    client.submit_code("12345".to_owned());
    assert!(
        transport
            .wait_for_request("checkAuthenticationCode")
            .is_some()
    );
    let phone = transport
        .requests_named("setAuthenticationPhoneNumber")
        .pop()
        .unwrap();
    assert_eq!(phone["phone_number"], "+79991234567");
    // settings обязателен в схеме; null => значения по умолчанию.
    assert!(phone.get("settings").is_some());
    assert!(phone["settings"].is_null());

    complete_login(&transport, &observer);
    assert_eq!(client.authorization_state(), AuthState::Ready);
    assert!(transport.wait_for_request("getMe").is_some());
    assert!(
        wait_until(|| if transport.requests_named("getChats").is_empty() {
            None
        } else {
            Some(())
        })
        .is_some()
    );
}

#[test]
fn duplicate_auth_state_sends_set_tdlib_parameters_only_once() {
    let (_client, transport, observer) = setup();

    // Сначала ответ на getAuthorizationState, затем такой же update —
    // именно так TDLib может прислать waitTdlibParameters дважды.
    let request = transport.wait_for_request("getAuthorizationState").unwrap();
    transport.push(json!({
        "@type": "authorizationStateWaitTdlibParameters",
        "@extra": request["@extra"].clone()
    }));
    transport.push(auth_update("authorizationStateWaitTdlibParameters"));

    assert!(
        wait_until(|| {
            observer
                .snapshot()
                .auth
                .contains(&AuthState::WaitTdlibParameters)
                .then_some(())
        })
        .is_some()
    );
    assert!(transport.wait_for_request("setTdlibParameters").is_some());
    thread::sleep(Duration::from_millis(100));
    assert_eq!(transport.requests_named("setTdlibParameters").len(), 1);
}

#[test]
fn phone_numbers_are_normalized_to_international_format() {
    use crate::json::normalize_phone;

    assert_eq!(
        normalize_phone("+7 (999) 123-45-67").as_deref(),
        Some("+79991234567")
    );
    assert_eq!(
        normalize_phone("8 999 123 45 67").as_deref(),
        Some("+79991234567")
    );
    assert_eq!(
        normalize_phone("00 44 20 7946 0958").as_deref(),
        Some("+442079460958")
    );
    assert_eq!(
        normalize_phone("442079460958").as_deref(),
        Some("+442079460958")
    );
    assert_eq!(
        normalize_phone("+1 (202) 555-0147").as_deref(),
        Some("+12025550147")
    );
    assert_eq!(
        normalize_phone("  +49 30 123456  ").as_deref(),
        Some("+4930123456")
    );
}

#[test]
fn invalid_phone_numbers_are_rejected() {
    use crate::json::normalize_phone;

    assert_eq!(normalize_phone(""), None);
    assert_eq!(normalize_phone("123"), None);
    assert_eq!(normalize_phone("+0 999 123-45-67"), None);
    assert_eq!(normalize_phone("abc"), None);
    assert_eq!(normalize_phone("+7 999 123-45-67 доб. 1"), None);
    assert_eq!(normalize_phone("+1234567890123456"), None);
}

#[test]
fn submitted_phone_is_normalized_before_sending() {
    let (client, transport, _observer) = setup();
    client.submit_phone("8 (999) 123-45-67".to_owned());

    let request = transport
        .wait_for_request("setAuthenticationPhoneNumber")
        .expect("номер должен быть отправлен");
    assert_eq!(request["phone_number"], "+79991234567");
}

#[test]
fn invalid_phone_shows_error_and_is_not_sent() {
    let (client, transport, observer) = setup();
    client.submit_phone("123".to_owned());

    assert!(
        wait_until(|| observer
            .snapshot()
            .errors
            .iter()
            .any(|error| error.contains("Некорректный номер"))
            .then_some(()))
        .is_some()
    );
    assert!(
        transport
            .requests_named("setAuthenticationPhoneNumber")
            .is_empty()
    );
}

#[test]
fn submit_authorization_input_dispatches_by_state_and_normalizes_registration() {
    let (client, transport, observer) = setup();

    transport.push(auth_update("authorizationStateWaitPhoneNumber"));
    assert!(
        wait_until(|| (client.authorization_state() == AuthState::WaitPhoneNumber).then_some(()))
            .is_some()
    );
    assert!(client.submit_authorization_input("8 (999) 123-45-67".to_owned()));
    let phone = transport
        .wait_for_request("setAuthenticationPhoneNumber")
        .expect("номер должен отправляться через общий auth API");
    assert_eq!(phone["phone_number"], "+79991234567");

    transport.push(auth_update("authorizationStateWaitRegistration"));
    assert!(
        wait_until(|| (client.authorization_state() == AuthState::WaitRegistration).then_some(()))
            .is_some()
    );
    assert!(client.submit_authorization_input("  Анна   Иванова  ".to_owned()));
    let registration = transport
        .wait_for_request("registerUser")
        .expect("имя должно отправляться через общий auth API");
    assert_eq!(registration["first_name"], "Анна");
    assert_eq!(registration["last_name"], "Иванова");

    assert!(!client.submit_authorization_input("   ".to_owned()));
    assert!(observer.snapshot().errors.is_empty());
}

#[test]
fn send_or_edit_message_reports_only_dispatched_operations() {
    let (client, transport, observer) = setup();
    complete_login(&transport, &observer);

    assert!(!client.send_or_edit_message(42, 0, "  ".to_owned(), 0, 0));
    assert!(!client.send_or_edit_message(0, 0, "text".to_owned(), 0, 0));
    assert!(transport.requests_named("sendMessage").is_empty());

    assert!(client.send_or_edit_message(42, 3, "hello".to_owned(), 77, 0));
    let send = transport
        .wait_for_request("sendMessage")
        .expect("текст должен отправляться");
    assert_eq!(send["chat_id"], 42);
    assert_eq!(send["topic_id"]["forum_topic_id"], 3);
    assert_eq!(send["reply_to"]["message_id"], 77);
    assert_eq!(send["input_message_content"]["text"]["text"], "hello");

    assert!(client.send_or_edit_message(42, 3, "edited".to_owned(), 0, 99));
    let edit = transport
        .wait_for_request("editMessageText")
        .expect("редактирование должно отправляться");
    assert_eq!(edit["message_id"], 99);
    assert_eq!(edit["input_message_content"]["text"]["text"], "edited");
}

#[test]
fn closing_state_is_not_treated_as_final_closed() {
    let (_client, transport, observer) = setup();
    transport.push(auth_update("authorizationStateClosing"));

    assert!(
        wait_until(|| observer
            .snapshot()
            .auth
            .contains(&AuthState::Closing)
            .then_some(()))
        .is_some()
    );
    thread::sleep(Duration::from_millis(100));
    assert!(!observer.snapshot().auth.contains(&AuthState::Closed));
    assert!(!transport.closed.load(Ordering::Relaxed));
}

#[test]
fn closed_state_stops_the_worker() {
    let (_client, transport, observer) = setup();
    transport.push(auth_update("authorizationStateClosed"));

    assert!(
        wait_until(|| observer
            .snapshot()
            .auth
            .contains(&AuthState::Closed)
            .then_some(()))
        .is_some()
    );
    assert!(
        wait_until(|| transport.closed.load(Ordering::Relaxed).then_some(())).is_some(),
        "после окончательного Closed транспорт должен быть закрыт"
    );
}

#[test]
fn logout_clears_account_cache_and_ignores_pending_searches() {
    let (client, transport, observer) = setup();
    complete_login(&transport, &observer);

    transport.push(json!({
        "@type": "updateNewChat",
        "chat": chat(42, "Аккаунт до выхода", 10)
    }));
    assert!(wait_until(|| (!client.chats().is_empty()).then_some(())).is_some());

    client.search_chat_messages(42, 0, "запрос до выхода".to_owned());
    let search = transport
        .wait_for_request("searchChatMessages")
        .expect("поиск до выхода должен отправиться");
    transport.push(json!({
        "@type": "messages",
        "@extra": search["@extra"],
        "total_count": 1,
        "messages": [message(91, 42, "результат до выхода", false)]
    }));
    assert!(wait_until(|| (!client.search_results().is_empty()).then_some(())).is_some());

    client.search_chat_messages(42, 0, "ожидающий запрос".to_owned());
    let stale_search = transport
        .requests_named("searchChatMessages")
        .last()
        .cloned()
        .expect("запрос должен оставаться активным во время выхода");
    transport.push(auth_update("authorizationStateLoggingOut"));
    assert!(
        wait_until(|| { (client.authorization_state() == AuthState::LoggingOut).then_some(()) })
            .is_some()
    );
    assert!(client.chats().is_empty());
    assert!(client.search_results().is_empty());
    transport.push(json!({
        "@type": "updateNewChat",
        "chat": chat(77, "Устаревшее обновление", 20)
    }));
    thread::sleep(Duration::from_millis(50));
    assert!(client.chats().is_empty());

    // An outstanding response during logout must not restore previous-account data.
    transport.push(json!({
        "@type": "messages",
        "@extra": stale_search["@extra"],
        "total_count": 1,
        "messages": [message(92, 42, "устаревший результат", false)]
    }));
    transport.push(json!({
        "@type": "error",
        "@extra": stale_search["@extra"],
        "code": 400,
        "message": "CHAT_ID_INVALID"
    }));
    thread::sleep(Duration::from_millis(50));
    assert!(client.search_results().is_empty());
    assert!(observer.snapshot().errors.is_empty());

    transport.push(auth_update("authorizationStateWaitPhoneNumber"));
    assert!(
        wait_until(|| {
            (client.authorization_state() == AuthState::WaitPhoneNumber).then_some(())
        })
        .is_some()
    );
    assert!(client.chats().is_empty());
}

#[test]
fn retry_authorization_repeats_current_state_only_on_demand() {
    let (client, transport, _observer) = setup();
    transport.push(auth_update("authorizationStateWaitTdlibParameters"));
    assert!(
        wait_until(|| {
            (transport.requests_named("setTdlibParameters").len() == 1).then_some(())
        })
        .is_some()
    );

    let before = transport.requests_named("getAuthorizationState").len();
    client.retry_authorization();
    let request = wait_until(|| {
        let requests = transport.requests_named("getAuthorizationState");
        (requests.len() > before).then(|| requests.last().cloned().unwrap())
    })
    .expect("getAuthorizationState должен быть отправлен повторно");

    transport.push(json!({
        "@type": "authorizationStateWaitTdlibParameters",
        "@extra": request["@extra"].clone()
    }));
    assert!(
        wait_until(|| {
            (transport.requests_named("setTdlibParameters").len() == 2).then_some(())
        })
        .is_some(),
        "после ручного повтора параметры должны отправиться снова"
    );
}

#[test]
fn set_tdlib_parameters_error_does_not_auto_retry() {
    let (_client, transport, observer) = setup();
    transport.push(auth_update("authorizationStateWaitTdlibParameters"));
    let request = transport
        .wait_for_request("setTdlibParameters")
        .expect("параметры должны быть отправлены");

    transport.push(json!({
        "@type": "error",
        "code": 400,
        "message": "Unexpected setTdlibParameters",
        "@extra": request["@extra"].clone()
    }));

    assert!(
        wait_until(|| observer
            .snapshot()
            .errors
            .iter()
            .any(|error| error.contains("инициализировать"))
            .then_some(()))
        .is_some()
    );
    thread::sleep(Duration::from_millis(150));
    assert_eq!(transport.requests_named("setTdlibParameters").len(), 1);
}

#[test]
fn message_search_ignores_outdated_responses_and_cleared_queries() {
    let (client, transport, observer) = setup();
    complete_login(&transport, &observer);

    client.search_chat_messages(42, 0, "старый".to_owned());
    client.search_chat_messages(42, 0, "новый".to_owned());
    let requests = transport.requests_named("searchChatMessages");
    assert_eq!(requests.len(), 2);
    assert_eq!(requests[0]["query"], "старый");
    assert_eq!(requests[1]["query"], "новый");

    transport.push(json!({
        "@type": "messages",
        "@extra": requests[1]["@extra"],
        "total_count": 1,
        "messages": [message(22, 42, "новый результат", false)]
    }));
    assert!(
        wait_until(|| {
            client
                .search_results()
                .first()
                .filter(|result| result.text == "новый результат")
                .cloned()
        })
        .is_some()
    );

    transport.push(json!({
        "@type": "messages",
        "@extra": requests[0]["@extra"],
        "total_count": 1,
        "messages": [message(11, 42, "старый результат", false)]
    }));
    thread::sleep(Duration::from_millis(50));
    assert_eq!(client.search_results()[0].text, "новый результат");

    client.search_chat_messages(42, 0, "будет очищен".to_owned());
    let cleared_request = transport
        .requests_named("searchChatMessages")
        .last()
        .cloned()
        .unwrap();
    client.search_chat_messages(42, 0, String::new());
    transport.push(json!({
        "@type": "messages",
        "@extra": cleared_request["@extra"],
        "total_count": 1,
        "messages": [message(33, 42, "после очистки", false)]
    }));
    thread::sleep(Duration::from_millis(50));
    assert!(client.search_results().is_empty());
}

#[test]
fn chats_and_messages_are_cached_and_exposed_as_snapshots() {
    let (client, transport, observer) = setup();
    complete_login(&transport, &observer);

    // getMe и getChats приходят после состояния Ready.
    let get_me = transport.wait_for_request("getMe").unwrap();
    let extra = get_me["@extra"].as_str().unwrap();
    transport.push(json!({
        "@type": "user", "@extra": extra, "id": 7,
        "first_name": "Аня", "last_name": "Петрова", "username": "anya"
    }));

    transport.push(json!({
        "@type": "updateNewChat",
        "chat": chat(-1001234567890, "Первый чат", 42)
    }));
    transport.push(json!({
        "@type": "updateNewChat",
        "chat": chat(-1001234567891, "Второй чат", 7)
    }));

    assert!(
        wait_until(|| {
            let chats = client.chats();
            if chats.len() == 2 { Some(chats) } else { None }
        })
        .is_some()
    );

    let chats = client.chats();
    assert_eq!(chats[0].id, -1001234567890);
    assert_eq!(chats[0].title, "Первый чат");
    assert_eq!(chats[0].last_message.as_deref(), Some("Привет"));
    assert_eq!(chats[0].unread_count, 2);

    transport.push(json!({
        "@type": "updateNewMessage",
        "message": message(10, -1001234567890, "Привет", false)
    }));
    transport.push(json!({
        "@type": "updateNewMessage",
        "message": message(11, -1001234567890, "Пока", true)
    }));

    assert!(
        wait_until(|| {
            let messages = client.messages(-1001234567890, 0, 10);
            if messages.len() == 2 {
                Some(messages)
            } else {
                None
            }
        })
        .is_some()
    );

    let messages = client.messages(-1001234567890, 0, 10);
    assert_eq!(messages[0].text, "Привет");
    assert_eq!(messages[0].sender_name, "Аня Петрова");
    assert!(messages[1].is_outgoing);
}

#[test]
fn sending_message_shows_pending_then_replaces_it_with_real_id() {
    let (client, transport, observer) = setup();
    complete_login(&transport, &observer);

    transport.push(json!({
        "@type": "updateNewChat",
        "chat": chat(-1001234567890, "Чат", 1)
    }));
    assert!(wait_until(|| (!client.chats().is_empty()).then_some(())).is_some());

    client.send_message(-1001234567890, 0, "Тестовое сообщение".to_owned(), 0);
    let pending = wait_until(|| {
        let messages = client.messages(-1001234567890, 0, 10);
        messages
            .iter()
            .find(|message| message.text == "Тестовое сообщение" && message.is_pending)
            .map(|message| message.id)
    })
    .expect("локальное сообщение должно появиться сразу");
    assert!(pending < 0);

    let send_request = transport
        .wait_for_request("sendMessage")
        .expect("sendMessage должен быть отправлен");
    let content = &send_request["input_message_content"];
    assert_eq!(content["@type"], "inputMessageText");
    assert_eq!(content["text"]["text"], "Тестовое сообщение");
    assert_eq!(send_request["chat_id"], json!(-1001234567890_i64));

    transport.push(json!({
        "@type": "updateMessageSendSucceeded",
        "old_message_id": pending,
        "message": message(99, -1001234567890, "Тестовое сообщение", true)
    }));

    assert!(
        wait_until(|| {
            let messages = client.messages(-1001234567890, 0, 10);
            if messages.len() == 1 && messages[0].id == 99 && !messages[0].is_pending {
                Some(())
            } else {
                None
            }
        })
        .is_some()
    );

    assert!(
        observer
            .snapshot()
            .messages_changed
            .contains(&-1001234567890)
    );
}

#[test]
fn chat_updates_apply_position_preview_and_read_state() {
    let (client, transport, observer) = setup();
    complete_login(&transport, &observer);

    transport.push(json!({
        "@type": "updateNewChat",
        "chat": chat(-1001234567890, "Чат", 5)
    }));
    assert!(wait_until(|| (client.chats().len() == 1).then_some(())).is_some());

    transport.push(json!({
        "@type": "updateChatPosition",
        "chat_id": -1001234567890_i64,
        "position": {
            "@type": "chatPosition",
            "list": {"@type": "chatListMain"},
            "order": "42"
        }
    }));
    assert!(
        wait_until(|| (client.chats()[0].order == 42).then_some(())).is_some(),
        "updateChatPosition должен менять порядок чата"
    );

    transport.push(json!({
        "@type": "updateChatLastMessage",
        "chat_id": -1001234567890_i64,
        "last_message": message(50, -1001234567890, "Новое", false),
        "positions": [{
            "@type": "chatPosition",
            "list": {"@type": "chatListMain"},
            "order": "77"
        }]
    }));
    assert!(
        wait_until(|| {
            let chats = client.chats();
            (chats[0].order == 77 && chats[0].last_message.as_deref() == Some("Новое"))
                .then_some(())
        })
        .is_some(),
        "updateChatLastMessage должен обновлять превью и порядок"
    );

    transport.push(json!({
        "@type": "updateChatPosition",
        "chat_id": -1001234567890_i64,
        "position": {
            "@type": "chatPosition",
            "list": {"@type": "chatListMain"},
            "order": "0",
            "is_pinned": false
        }
    }));
    assert!(
        wait_until(|| (client.chats()[0].order == 0).then_some(())).is_some(),
        "order=0 должен удалить чат из основного списка"
    );

    transport.push(json!({
        "@type": "updateChatReadInbox",
        "chat_id": -1001234567890_i64,
        "unread_count": 0
    }));
    assert!(
        wait_until(|| (client.chats()[0].unread_count == 0).then_some(())).is_some(),
        "updateChatReadInbox должен сбрасывать счётчик"
    );
}

#[test]
fn chat_notification_settings_preserve_other_values_and_apply_updates() {
    let (client, transport, observer) = setup();
    complete_login(&transport, &observer);
    let mut value = chat(42, "Чат", 1);
    value["notification_settings"] = json!({
        "@type": "chatNotificationSettings",
        "use_default_mute_for": false,
        "mute_for": 0,
        "use_default_sound": false,
        "sound_id": 0,
        "use_default_show_preview": false,
        "show_preview": false,
        "use_default_mute_stories": true,
        "mute_stories": false,
        "use_default_story_sound": true,
        "story_sound_id": 0,
        "use_default_show_story_poster": true,
        "show_story_poster": true,
        "use_default_disable_pinned_message_notifications": true,
        "disable_pinned_message_notifications": false,
        "use_default_disable_mention_notifications": true,
        "disable_mention_notifications": false
    });
    transport.push(json!({"@type": "updateNewChat", "chat": value}));
    assert!(wait_until(|| client.chats().first().cloned()).is_some());
    assert_eq!(
        client.chats()[0].notification_mode,
        Some(ChatNotificationMode::Enabled)
    );

    client.set_chat_notification_mode(42, ChatNotificationMode::Muted);
    let mute = transport
        .wait_for_request("setChatNotificationSettings")
        .expect("для чата должен отправляться запрос настроек уведомлений");
    let settings = &mute["notification_settings"];
    assert_eq!(settings["use_default_mute_for"], false);
    assert_eq!(settings["mute_for"], json!(366 * 24 * 60 * 60 + 1));
    assert_eq!(settings["use_default_sound"], false);
    assert_eq!(settings["sound_id"], 0);
    assert_eq!(settings["show_preview"], false);

    transport.push(json!({
        "@type": "updateChatNotificationSettings",
        "chat_id": 42,
        "notification_settings": {
            "@type": "chatNotificationSettings",
            "use_default_mute_for": false,
            "mute_for": 366 * 24 * 60 * 60 + 1,
            "use_default_sound": false,
            "sound_id": 0,
            "use_default_show_preview": false,
            "show_preview": false
        }
    }));
    assert!(
        wait_until(|| {
            (client.chats()[0].notification_mode == Some(ChatNotificationMode::Muted)).then_some(())
        })
        .is_some()
    );

    client.set_chat_notification_mode(42, ChatNotificationMode::Inherited);
    let requests = transport.requests_named("setChatNotificationSettings");
    assert_eq!(requests.len(), 2);
    assert_eq!(
        requests[1]["notification_settings"]["use_default_mute_for"],
        true
    );
    assert_eq!(requests[1]["notification_settings"]["mute_for"], 0);
}

#[test]
fn chat_parsing_keeps_effective_notification_mode_and_sent_message_id() {
    use crate::json::parse_chat;

    let mut value = chat(42, "Чат", 1);
    value["last_message"]["id"] = json!(70);
    value["notification_settings"] = json!({
        "use_default_mute_for": true,
        "mute_for": 0
    });
    let parsed = parse_chat(&value);
    assert_eq!(parsed.last_message_id, 70);
    assert_eq!(
        parsed.notification_mode,
        Some(ChatNotificationMode::Inherited)
    );

    value["last_message"]["sending_state"] = json!({"@type": "messageSendingStatePending"});
    value["notification_settings"]["use_default_mute_for"] = json!(false);
    value["notification_settings"]["mute_for"] = json!(0);
    let parsed = parse_chat(&value);
    assert_eq!(parsed.last_message_id, 0);
    assert_eq!(
        parsed.notification_mode,
        Some(ChatNotificationMode::Enabled)
    );
}

#[test]
fn chat_parsing_exposes_history_and_group_permissions() {
    let mut value = chat(-1001234567890, "Группа", 1);
    value["type"] =
        json!({"@type": "chatTypeSupergroup", "supergroup_id": 123, "is_channel": false});
    value["permissions"] = json!({"can_invite_users": true});
    value["can_be_deleted_only_for_self"] = json!(true);
    value["can_be_deleted_for_all_users"] = json!(false);

    let parsed = crate::json::parse_chat(&value);
    assert!(parsed.can_leave);
    assert!(!parsed.is_basic_group);
    assert!(parsed.can_invite_users);
    assert!(parsed.can_be_deleted_only_for_self);
    assert!(!parsed.can_be_deleted_for_all_users);

    value["type"] = json!({"@type": "chatTypePrivate", "user_id": 7});
    let parsed = crate::json::parse_chat(&value);
    assert!(!parsed.can_leave);
    assert!(!parsed.is_basic_group);
}

#[test]
fn adding_supergroup_members_uses_batches_and_reports_partial_failures() {
    let (client, transport, observer) = setup();
    complete_login(&transport, &observer);
    transport.push(json!({"@type": "updateUser", "user": {
        "@type": "user", "id": 20, "first_name": "Иван", "last_name": "Петров"
    }}));

    let mut group = chat(-1001234567890, "Группа", 1);
    group["type"] =
        json!({"@type": "chatTypeSupergroup", "supergroup_id": 123, "is_channel": false});
    transport.push(json!({"@type": "updateNewChat", "chat": group}));
    assert!(wait_until(|| client.chats().first().cloned()).is_some());

    client.load_chat_invite_permissions(-1001234567890);
    let status_request = transport
        .wait_for_request("getSupergroup")
        .expect("права нужно получить из статуса супергруппы");
    assert_eq!(status_request["supergroup_id"], 123);
    transport.push(json!({
        "@type": "supergroup",
        "@extra": status_request["@extra"].clone(),
        "status": {
            "@type": "chatMemberStatusAdministrator",
            "can_be_edited": false,
            "rights": {"@type": "chatAdministratorRights", "can_invite_users": true}
        }
    }));
    assert!(wait_until(|| client.chats()[0].can_invite_users.then_some(())).is_some());

    let mut user_ids = (1..=21).collect::<Vec<i64>>();
    user_ids.extend([7, 0, -8]);
    client.add_chat_members(-1001234567890, user_ids);
    let requests = wait_until(|| {
        let requests = transport.requests_named("addChatMembers");
        (requests.len() == 2).then_some(requests)
    })
    .expect("участники супергруппы должны добавляться пакетами по 20");
    assert_eq!(requests[0]["chat_id"], -1001234567890_i64);
    assert_eq!(requests[0]["user_ids"].as_array().unwrap().len(), 20);
    assert_eq!(requests[1]["user_ids"], json!([21]));

    transport.push(json!({
        "@type": "failedToAddMembers",
        "@extra": requests[0]["@extra"].clone(),
        "failed_to_add_members": [{"@type": "failedToAddMember", "user_id": 20}]
    }));
    transport.push(json!({
        "@type": "failedToAddMembers",
        "@extra": requests[1]["@extra"].clone(),
        "failed_to_add_members": [{"@type": "failedToAddMember", "user_id": 21}]
    }));
    let error = wait_until(|| observer.snapshot().errors.into_iter().next())
        .expect("частичный отказ должен быть показан пользователю");
    assert!(error.contains("Иван Петров (ID 20)"));
    assert!(error.contains("21"));
}

#[test]
fn adding_basic_group_members_uses_single_member_requests() {
    let (client, transport, observer) = setup();
    complete_login(&transport, &observer);

    let mut group = chat(-1001234567890, "Группа", 1);
    group["type"] = json!({"@type": "chatTypeBasicGroup", "basic_group_id": 12});
    transport.push(json!({"@type": "updateNewChat", "chat": group}));
    assert!(wait_until(|| client.chats().first().cloned()).is_some());

    client.load_chat_invite_permissions(-1001234567890);
    let status_request = transport
        .wait_for_request("getBasicGroup")
        .expect("права нужно получить из статуса обычной группы");
    assert_eq!(status_request["basic_group_id"], 12);
    transport.push(json!({
        "@type": "basicGroup",
        "@extra": status_request["@extra"].clone(),
        "status": {
            "@type": "chatMemberStatusAdministrator",
            "can_be_edited": false
        }
    }));
    assert!(wait_until(|| client.chats()[0].can_invite_users.then_some(())).is_some());

    client.add_chat_members(-1001234567890, vec![9, 7, 9]);
    let request = transport
        .wait_for_request("addChatMember")
        .expect("в обычную группу вызывается addChatMember");
    assert_eq!(request["chat_id"], -1001234567890_i64);
    assert_eq!(request["user_id"], 7);
    assert_eq!(request["forward_limit"], 0);
    let requests = transport.requests_named("addChatMember");
    assert_eq!(requests.len(), 2);
    transport.push(json!({
        "@type": "error",
        "@extra": requests[0]["@extra"].clone(),
        "code": 400,
        "message": "USER_PRIVACY_RESTRICTED"
    }));
    transport.push(json!({
        "@type": "updateChatTitle",
        "chat_id": -1001234567890_i64,
        "title": "Группа после ошибки"
    }));
    assert!(
        wait_until(|| {
            (client.chats()[0].title == "Группа после ошибки").then_some(())
        })
        .is_some()
    );
    assert!(observer.snapshot().errors.is_empty());

    transport.push(json!({
        "@type": "failedToAddMembers",
        "@extra": requests[1]["@extra"].clone(),
        "failed_to_add_members": [{"@type": "failedToAddMember", "user_id": 9}]
    }));
    let error = wait_until(|| observer.snapshot().errors.into_iter().next())
        .expect("все результаты обычной группы должны попасть в один итог");
    assert!(error.contains("USER_PRIVACY_RESTRICTED"));
    assert!(error.contains("ID 9"));
}

#[test]
fn adding_channel_members_uses_batches_of_one_hundred() {
    let (client, transport, observer) = setup();
    complete_login(&transport, &observer);

    let mut channel = chat(-1001234567890, "Канал", 1);
    channel["type"] =
        json!({"@type": "chatTypeSupergroup", "supergroup_id": 123, "is_channel": true});
    transport.push(json!({"@type": "updateNewChat", "chat": channel}));
    assert!(wait_until(|| client.chats().first().cloned()).is_some());
    client.load_chat_invite_permissions(-1001234567890);
    let status_request = transport
        .wait_for_request("getSupergroup")
        .expect("права канала должны быть загружены из статуса супергруппы");
    transport.push(json!({
        "@type": "supergroup",
        "@extra": status_request["@extra"].clone(),
        "status": {
            "@type": "chatMemberStatusAdministrator",
            "can_be_edited": false,
            "rights": {"@type": "chatAdministratorRights", "can_invite_users": true}
        }
    }));
    assert!(wait_until(|| client.chats()[0].can_invite_users.then_some(())).is_some());

    client.add_chat_members(-1001234567890, (1..=101).collect());
    let requests = wait_until(|| {
        let requests = transport.requests_named("addChatMembers");
        (requests.len() == 2).then_some(requests)
    })
    .expect("участники канала должны добавляться пакетами по 100");
    assert_eq!(requests[0]["user_ids"].as_array().unwrap().len(), 100);
    assert_eq!(requests[1]["user_ids"], json!([101]));

    for request in requests {
        transport.push(json!({
            "@type": "failedToAddMembers",
            "@extra": request["@extra"].clone(),
            "failed_to_add_members": []
        }));
    }
    assert!(wait_until(|| { (observer.snapshot().chats_changed > 0).then_some(()) }).is_some());
}

#[test]
fn group_invite_rights_override_default_chat_permissions() {
    let (client, transport, observer) = setup();
    complete_login(&transport, &observer);

    let mut group = chat(-1001234567890, "Группа", 1);
    group["type"] =
        json!({"@type": "chatTypeSupergroup", "supergroup_id": 123, "is_channel": false});
    group["permissions"] = json!({"can_invite_users": false});
    transport.push(json!({"@type": "updateNewChat", "chat": group}));
    assert!(wait_until(|| client.chats().first().cloned()).is_some());
    client.load_chat_invite_permissions(-1001234567890);
    let status_request = transport
        .wait_for_request("getSupergroup")
        .expect("членство группы должно быть проверено");
    transport.push(json!({
        "@type": "supergroup",
        "@extra": status_request["@extra"].clone(),
        "status": {
            "@type": "chatMemberStatusAdministrator",
            "can_be_edited": false,
            "rights": {"@type": "chatAdministratorRights", "can_invite_users": true}
        }
    }));
    assert!(wait_until(|| client.chats()[0].can_invite_users.then_some(())).is_some());

    transport.push(json!({
        "@type": "updateChatPermissions",
        "chat_id": -1001234567890_i64,
        "permissions": {"@type": "chatPermissions", "can_invite_users": false}
    }));
    transport.push(json!({
        "@type": "updateChatTitle",
        "chat_id": -1001234567890_i64,
        "title": "Группа обновлена"
    }));
    assert!(
        wait_until(|| {
            (client.chats()[0].title == "Группа обновлена").then_some(())
        })
        .is_some()
    );

    client.add_chat_members(-1001234567890, vec![7]);
    assert!(transport.wait_for_request("addChatMembers").is_some());
}

#[test]
fn group_invite_permission_updates_refresh_the_status() {
    let (client, transport, observer) = setup();
    complete_login(&transport, &observer);

    let me_request = transport
        .wait_for_request("getMe")
        .expect("TDLib должен запросить текущего пользователя");
    transport.push(json!({
        "@type": "user",
        "@extra": me_request["@extra"].clone(),
        "id": 7,
        "first_name": "Аня",
        "last_name": "Петрова"
    }));
    assert!(wait_until(|| (client.me().is_some()).then_some(())).is_some());

    let mut group = chat(-1001234567890, "Группа", 1);
    group["type"] =
        json!({"@type": "chatTypeSupergroup", "supergroup_id": 123, "is_channel": false});
    transport.push(json!({"@type": "updateNewChat", "chat": group}));
    assert!(wait_until(|| client.chats().first().cloned()).is_some());
    client.load_chat_invite_permissions(-1001234567890);
    let first_status = transport
        .wait_for_request("getSupergroup")
        .expect("первый статус группы должен быть загружен");
    transport.push(json!({
        "@type": "supergroup",
        "@extra": first_status["@extra"].clone(),
        "status": {
            "@type": "chatMemberStatusAdministrator",
            "can_be_edited": false,
            "rights": {"@type": "chatAdministratorRights", "can_invite_users": true}
        }
    }));
    assert!(wait_until(|| client.chats()[0].can_invite_users.then_some(())).is_some());

    transport.push(json!({
        "@type": "updateChatMember",
        "chat_id": -1001234567890_i64,
        "new_chat_member": {
            "@type": "chatMember",
            "member_id": {"@type": "messageSenderUser", "user_id": 99},
            "status": {"@type": "chatMemberStatusLeft"}
        }
    }));
    assert!(
        wait_until(|| { (transport.requests_named("getSupergroup").len() == 1).then_some(()) })
            .is_some()
    );

    transport.push(json!({
        "@type": "updateChatMember",
        "chat_id": -1001234567890_i64,
        "new_chat_member": {
            "@type": "chatMember",
            "member_id": {"@type": "messageSenderUser", "user_id": 7},
            "status": {"@type": "chatMemberStatusAdministrator"}
        }
    }));
    let refreshed_status = wait_until(|| {
        let requests = transport.requests_named("getSupergroup");
        (requests.len() == 2).then(|| requests[1].clone())
    })
    .expect("изменение статуса текущего пользователя должно обновить права");
    assert_eq!(refreshed_status["supergroup_id"], 123);
    assert!(!client.chats()[0].can_invite_users);
}

#[test]
fn group_member_updates_do_not_assume_unknown_user_is_me() {
    let (client, transport, observer) = setup();
    complete_login(&transport, &observer);

    let mut group = chat(-1001234567890, "Группа", 1);
    group["type"] =
        json!({"@type": "chatTypeSupergroup", "supergroup_id": 123, "is_channel": false});
    transport.push(json!({"@type": "updateNewChat", "chat": group}));
    assert!(wait_until(|| client.chats().first().cloned()).is_some());

    transport.push(json!({
        "@type": "updateChatMember",
        "chat_id": -1001234567890_i64,
        "new_chat_member": {
            "@type": "chatMember",
            "member_id": {"@type": "messageSenderUser", "user_id": 99},
            "status": {"@type": "chatMemberStatusAdministrator"}
        }
    }));
    thread::sleep(Duration::from_millis(50));
    assert!(transport.requests_named("getSupergroup").is_empty());
    assert!(!client.chats()[0].can_invite_users);
    assert!(observer.snapshot().errors.is_empty());
}

#[test]
fn chat_history_actions_use_tdlib_delete_and_leave_requests() {
    let (client, transport, observer) = setup();
    complete_login(&transport, &observer);
    let mut chat_value = chat(42, "Чат", 1);
    chat_value["can_be_deleted_only_for_self"] = json!(true);
    transport.push(json!({"@type": "updateNewChat", "chat": chat_value}));
    assert!(wait_until(|| client.chats().first().cloned()).is_some());

    client.delete_chat_history(42, false);
    let delete = transport
        .wait_for_request("deleteChatHistory")
        .expect("очистка истории должна вызывать TDLib");
    assert_eq!(delete["chat_id"], json!(42));
    assert_eq!(delete["remove_from_chat_list"], json!(true));
    assert_eq!(delete["revoke"], json!(false));

    client.delete_chat_history(42, true);
    assert_eq!(transport.requests_named("deleteChatHistory").len(), 1);

    client.delete_chat_history(999, false);
    assert_eq!(transport.requests_named("deleteChatHistory").len(), 1);

    let mut editable_chat = chat(43, "Чат для всех", 1);
    editable_chat["can_be_deleted_for_all_users"] = json!(true);
    transport.push(json!({"@type": "updateNewChat", "chat": editable_chat}));
    assert!(wait_until(|| (client.chats().len() == 2).then_some(())).is_some());
    client.delete_chat_history(43, true);
    assert!(
        wait_until(|| { (transport.requests_named("deleteChatHistory").len() == 2).then_some(()) })
            .is_some()
    );
    let delete_for_all = &transport.requests_named("deleteChatHistory")[1];
    assert_eq!(delete_for_all["chat_id"], json!(43));
    assert_eq!(delete_for_all["revoke"], json!(true));

    let mut group = chat(-1001234567890, "Группа", 1);
    group["type"] = json!({"@type": "chatTypeBasicGroup", "basic_group_id": 12});
    transport.push(json!({"@type": "updateNewChat", "chat": group}));
    assert!(wait_until(|| (client.chats().len() == 3).then_some(())).is_some());
    client.leave_chat(-1001234567890);
    let leave = transport
        .wait_for_request("leaveChat")
        .expect("выход из группы должен вызывать TDLib");
    assert_eq!(leave["chat_id"], json!(-1001234567890_i64));

    client.leave_chat(42);
    assert_eq!(transport.requests_named("leaveChat").len(), 1);
}

#[test]
fn group_creation_returns_chat_and_reports_failed_invites() {
    let (client, transport, observer) = setup();
    complete_login(&transport, &observer);
    let me_request = transport
        .wait_for_request("getMe")
        .expect("после входа должен загружаться текущий пользователь");
    transport.push(json!({
        "@type": "user",
        "@extra": me_request["@extra"].clone(),
        "id": 9,
        "first_name": "Аня"
    }));
    assert!(wait_until(|| client.me().map(|_| ())).is_some());

    client.create_basic_group_chat(" Новая группа ".to_owned(), vec![9, 7, 9, -1]);
    let create = transport
        .wait_for_request("createNewBasicGroupChat")
        .expect("создание группы должно вызывать TDLib");
    assert_eq!(create["title"], "Новая группа");
    assert_eq!(create["user_ids"], json!([7]));
    assert_eq!(create["message_auto_delete_time"], 0);

    transport.push(json!({
        "@type": "createdBasicGroupChat",
        "@extra": create["@extra"].clone(),
        "chat_id": "-1001234567890",
        "failed_to_add_members": {
            "@type": "failedToAddMembers",
            "failed_to_add_members": [
                {"@type": "failedToAddMember", "user_id": 9}
            ]
        }
    }));
    let get_chat = transport
        .wait_for_request("getChat")
        .expect("созданную группу нужно загрузить из TDLib");
    assert_eq!(get_chat["chat_id"], json!(-1001234567890_i64));

    let mut group = chat(-1001234567890, "Новая группа", 1);
    group["type"] = json!({"@type": "chatTypeBasicGroup", "basic_group_id": 12});
    transport.push(json!({
        "@type": "chat",
        "@extra": get_chat["@extra"].clone(),
        "id": group["id"].clone(),
        "title": group["title"].clone(),
        "type": group["type"].clone(),
        "positions": group["positions"].clone()
    }));

    assert!(
        wait_until(|| { observer.snapshot().created_group_chats.into_iter().next() }).is_some()
    );
    let error = wait_until(|| observer.snapshot().errors.into_iter().next())
        .expect("ошибка приглашения должна быть показана после создания чата");
    assert!(error.contains("Группа создана"));
    assert!(error.contains("ID 9"));
    assert!(!client.chats().is_empty());
}

#[test]
fn group_creation_allows_two_hundred_invitees_and_rejects_more() {
    let (client, transport, observer) = setup();
    complete_login(&transport, &observer);

    client.create_basic_group_chat("Группа на 200 человек".to_owned(), (1..=200).collect());
    let create = transport
        .wait_for_request("createNewBasicGroupChat")
        .expect("TDLib допускает 200 приглашённых в обычную группу");
    assert_eq!(create["user_ids"].as_array().map(Vec::len), Some(200));

    client.create_basic_group_chat("Слишком большая группа".to_owned(), (1..=201).collect());
    assert_eq!(transport.requests_named("createNewBasicGroupChat").len(), 1);
    let error = wait_until(|| observer.snapshot().errors.into_iter().next())
        .expect("превышение лимита должно объясняться пользователю");
    assert!(error.contains("не более 200"));
}

#[test]
fn group_creation_failure_is_reported_to_the_observer() {
    let (client, transport, observer) = setup();
    complete_login(&transport, &observer);

    client.create_basic_group_chat("Группа".to_owned(), vec![7]);
    let request = transport
        .wait_for_request("createNewBasicGroupChat")
        .expect("создание группы должно вызывать TDLib");
    transport.push(json!({
        "@type": "error",
        "@extra": request["@extra"].clone(),
        "code": 400,
        "message": "USER_NOT_MUTUAL_CONTACT"
    }));

    let error = wait_until(|| observer.snapshot().errors.into_iter().next())
        .expect("ошибка создания группы должна попасть в Swift observer");
    assert!(error.contains("Не удалось создать группу"));
    assert!(error.contains("USER_NOT_MUTUAL_CONTACT"));
}

#[test]
fn created_group_chat_lookup_failure_is_not_reported_as_creation_failure() {
    let (client, transport, observer) = setup();
    complete_login(&transport, &observer);

    client.create_basic_group_chat("Группа".to_owned(), vec![7]);
    let create = transport
        .wait_for_request("createNewBasicGroupChat")
        .expect("создание группы должно вызывать TDLib");
    transport.push(json!({
        "@type": "createdBasicGroupChat",
        "@extra": create["@extra"].clone(),
        "chat_id": "-1001234567890",
        "failed_to_add_members": {
            "@type": "failedToAddMembers",
            "failed_to_add_members": [{"@type": "failedToAddMember", "user_id": 7}]
        }
    }));

    let get_chat = transport
        .wait_for_request("getChat")
        .expect("после создания нужно загрузить данные чата");
    transport.push(json!({
        "@type": "error",
        "@extra": get_chat["@extra"].clone(),
        "code": 500,
        "message": "INTERNAL"
    }));

    let error = wait_until(|| observer.snapshot().errors.into_iter().next())
        .expect("ошибка загрузки созданного чата должна попасть в observer");
    assert!(error.contains("Группа создана"));
    assert!(error.contains("не удалось загрузить её данные"));
    assert!(error.contains("ID 7"));
    assert!(!error.contains("Не удалось создать группу"));
}

#[test]
fn chat_refresh_without_last_message_preserves_cached_message_id() {
    let (client, transport, observer) = setup();
    complete_login(&transport, &observer);
    let mut initial = chat(42, "Чат", 1);
    initial["last_message"]["id"] = json!(70);
    transport.push(json!({"@type": "updateNewChat", "chat": initial}));
    assert!(wait_until(|| client.chats().first().cloned()).is_some());

    let mut refreshed = chat(42, "Чат", 2);
    refreshed["last_message"] = Value::Null;
    transport.push(json!({"@type": "updateNewChat", "chat": refreshed}));
    assert!(wait_until(|| (client.chats()[0].order == 2).then_some(())).is_some());

    assert_eq!(client.chats()[0].last_message_id, 70);
}

#[test]
fn new_media_message_updates_last_message_id_and_preview() {
    let (client, transport, observer) = setup();
    complete_login(&transport, &observer);
    transport.push(json!({"@type": "updateNewChat", "chat": chat(42, "Чат", 1)}));
    assert!(wait_until(|| client.chats().first().cloned()).is_some());

    let mut video_message = message(71, 42, "", false);
    video_message["content"] = json!({
        "@type": "messageVideo",
        "video": {"file_name": "clip.mp4"},
        "caption": {"@type": "formattedText", "text": ""}
    });
    transport.push(json!({"@type": "updateNewMessage", "message": video_message}));

    assert!(wait_until(|| (client.chats()[0].last_message_id == 71).then_some(())).is_some());
    assert_eq!(client.chats()[0].last_message.as_deref(), Some("🎬 Видео"));
}

#[test]
fn list_actions_mark_chat_unread_and_read_latest_message() {
    let (client, transport, observer) = setup();
    complete_login(&transport, &observer);
    let mut value = chat(42, "Чат", 1);
    value["last_message"]["id"] = json!(70);
    transport.push(json!({"@type": "updateNewChat", "chat": value}));
    assert!(wait_until(|| client.chats().first().cloned()).is_some());
    assert_eq!(client.chats()[0].last_message_id, 70);

    client.set_chat_marked_as_unread(42, true);
    let mark = transport
        .wait_for_request("toggleChatIsMarkedAsUnread")
        .expect("должен отправляться запрос отметки непрочитанного");
    assert_eq!(mark["chat_id"], 42);
    assert_eq!(mark["is_marked_as_unread"], true);
    transport.push(json!({
        "@type": "updateChatIsMarkedAsUnread",
        "chat_id": 42,
        "is_marked_as_unread": true
    }));
    assert!(wait_until(|| client.chats()[0].is_marked_as_unread.then_some(())).is_some());

    client.read_chat_from_list(42);
    let read = transport
        .wait_for_request("viewMessages")
        .expect("из списка должен отправляться viewMessages");
    assert_eq!(read["message_ids"], json!([70]));
    assert_eq!(read["source"]["@type"], "messageSourceChatList");
    assert_eq!(read["force_read"], true);
    let requests = transport.requests_named("toggleChatIsMarkedAsUnread");
    assert_eq!(requests.len(), 2);
    assert_eq!(requests[1]["is_marked_as_unread"], false);
}

#[test]
fn manual_unread_mark_is_independent_from_message_count() {
    let (client, transport, observer) = setup();
    complete_login(&transport, &observer);
    let mut value = chat(42, "Чат", 1);
    value["unread_count"] = json!(0);
    transport.push(json!({"@type": "updateNewChat", "chat": value}));
    assert!(wait_until(|| client.chats().first().cloned()).is_some());

    client.set_chat_marked_as_unread(42, true);
    assert!(
        transport
            .wait_for_request("toggleChatIsMarkedAsUnread")
            .is_some()
    );
    transport.push(json!({
        "@type": "updateChatIsMarkedAsUnread",
        "chat_id": 42,
        "is_marked_as_unread": true
    }));

    assert!(wait_until(|| client.chats()[0].is_marked_as_unread.then_some(())).is_some());
    assert_eq!(client.chats()[0].unread_count, 0);
}

#[test]
fn list_read_fetches_history_when_last_message_is_not_cached() {
    let (client, transport, observer) = setup();
    complete_login(&transport, &observer);
    transport.push(json!({"@type": "updateNewChat", "chat": chat(42, "Чат", 1)}));
    assert!(wait_until(|| client.chats().first().cloned()).is_some());

    client.read_chat_from_list(42);
    let history = transport
        .wait_for_request("getChatHistory")
        .expect("последнее сообщение должно быть найдено через историю");
    transport.push(json!({
        "@type": "messages",
        "@extra": history["@extra"].clone(),
        "total_count": 1,
        "messages": [message(71, 42, "Последнее", false)]
    }));
    let read = transport
        .wait_for_request("viewMessages")
        .expect("после чтения истории должен отправиться viewMessages");
    assert_eq!(read["message_ids"], json!([71]));
    assert_eq!(read["source"]["@type"], "messageSourceChatList");
    assert_eq!(read["force_read"], true);
}

#[test]
fn list_read_does_not_consume_the_chat_history_pagination() {
    let (client, transport, observer) = setup();
    complete_login(&transport, &observer);
    transport.push(json!({"@type": "updateNewChat", "chat": chat(42, "Чат", 1)}));
    assert!(wait_until(|| client.chats().first().cloned()).is_some());

    client.read_chat_from_list(42);
    let read_history = transport.wait_for_request("getChatHistory").unwrap();
    transport.push(json!({
        "@type": "messages",
        "@extra": read_history["@extra"].clone(),
        "total_count": 1,
        "messages": [message(71, 42, "Последнее", false)]
    }));
    assert!(transport.wait_for_request("viewMessages").is_some());

    client.load_history(42, 0, 71);
    let history_requests = transport.requests_named("getChatHistory");
    assert_eq!(history_requests.len(), 2);
    let pagination = &history_requests[1];
    assert_eq!(pagination["from_message_id"], 71);
}

#[test]
fn opening_marked_chat_clears_manual_unread_state() {
    let (client, transport, observer) = setup();
    complete_login(&transport, &observer);
    let mut value = chat(42, "Чат", 1);
    value["is_marked_as_unread"] = json!(true);
    transport.push(json!({"@type": "updateNewChat", "chat": value}));
    assert!(wait_until(|| client.chats().first().cloned()).is_some());

    client.open_chat(42, 0);
    let request = transport
        .wait_for_request("toggleChatIsMarkedAsUnread")
        .expect("открытие чата должно убрать отметку непрочитанного");
    assert_eq!(request["is_marked_as_unread"], false);
}

#[test]
fn archive_position_updates_visibility_and_chat_moves_with_add_chat_to_list() {
    let (client, transport, observer) = setup();
    complete_login(&transport, &observer);

    transport.push(json!({
        "@type": "updateNewChat",
        "chat": chat(-1001234567890, "Чат", 5)
    }));
    assert!(wait_until(|| (client.chats().len() == 1).then_some(())).is_some());
    assert!(!client.chats()[0].is_archived);

    transport.push(json!({
        "@type": "updateChatPosition",
        "chat_id": -1001234567890_i64,
        "position": {
            "@type": "chatPosition",
            "list": {"@type": "chatListArchive"},
            "order": "42"
        }
    }));
    assert!(
        wait_until(|| {
            (client.chats()[0].is_archived && client.chats()[0].order == 42).then_some(())
        })
        .is_some()
    );

    transport.push(json!({
        "@type": "updateChatPosition",
        "chat_id": -1001234567890_i64,
        "position": {
            "@type": "chatPosition",
            "list": {"@type": "chatListArchive"},
            "order": "0",
            "is_pinned": false
        }
    }));
    assert!(
        wait_until(|| {
            (!client.chats()[0].is_archived && client.chats()[0].order == 0).then_some(())
        })
        .is_some()
    );

    transport.push(json!({
        "@type": "updateChatPosition",
        "chat_id": -1001234567890_i64,
        "position": {
            "@type": "chatPosition",
            "list": {"@type": "chatListMain"},
            "order": "17",
            "is_pinned": false
        }
    }));
    assert!(wait_until(|| (client.chats()[0].order == 17).then_some(())).is_some());

    transport.push(json!({
        "@type": "updateChatPosition",
        "chat_id": -1001234567890_i64,
        "position": {
            "@type": "chatPosition",
            "list": {"@type": "chatListArchive"},
            "order": "0",
            "is_pinned": false
        }
    }));
    assert!(
        wait_until(|| {
            (!client.chats()[0].is_archived && client.chats()[0].order == 17).then_some(())
        })
        .is_some()
    );

    client.set_chat_archived(-1001234567890, true);
    let requests = transport.requests_named("addChatToList");
    assert_eq!(requests.len(), 1);
    assert_eq!(requests[0]["chat_id"], json!(-1001234567890_i64));
    assert_eq!(requests[0]["chat_list"]["@type"], "chatListArchive");

    client.set_chat_archived(-1001234567890, false);
    let requests = transport.requests_named("addChatToList");
    assert_eq!(requests.len(), 2);
    assert_eq!(requests[1]["chat_id"], json!(-1001234567890_i64));
    assert_eq!(requests[1]["chat_list"]["@type"], "chatListMain");
    assert!(transport.requests_named("removeChatFromList").is_empty());
}

#[test]
fn pinning_uses_the_selected_chat_list_and_applies_unpin_updates() {
    let (client, transport, observer) = setup();
    complete_login(&transport, &observer);

    client.set_chat_pinned(-1001234567890, true, false);
    let requests = transport.requests_named("toggleChatIsPinned");
    assert_eq!(requests.len(), 1);
    assert_eq!(requests[0]["chat_list"]["@type"], "chatListMain");
    assert_eq!(requests[0]["chat_id"], json!(-1001234567890_i64));
    assert_eq!(requests[0]["is_pinned"], true);

    client.set_chat_pinned(-1001234567890, true, true);
    let requests = transport.requests_named("toggleChatIsPinned");
    assert_eq!(requests.len(), 2);
    assert_eq!(requests[1]["chat_list"]["@type"], "chatListArchive");

    let mut archived = chat(-1001234567890, "Архивный чат", 0);
    archived["positions"] = json!([{
        "@type": "chatPosition",
        "list": {"@type": "chatListArchive"},
        "order": "42",
        "is_pinned": true
    }]);
    transport.push(json!({"@type": "updateNewChat", "chat": archived}));
    assert!(
        wait_until(|| client
            .chats()
            .first()
            .filter(|chat| chat.is_pinned)
            .cloned())
        .is_some()
    );

    transport.push(json!({
        "@type": "updateChatPosition",
        "chat_id": -1001234567890_i64,
        "position": {
            "@type": "chatPosition",
            "list": {"@type": "chatListArchive"},
            "order": "42",
            "is_pinned": false
        }
    }));
    assert!(wait_until(|| (!client.chats()[0].is_pinned).then_some(())).is_some());
}

#[test]
fn pinning_message_matches_tdlib_schema_and_applies_updates() {
    let (client, transport, observer) = setup();
    complete_login(&transport, &observer);
    transport.push(json!({"@type": "updateNewChat", "chat": chat(42, "Чат", 1)}));
    assert!(wait_until(|| (!client.chats().is_empty()).then_some(())).is_some());

    transport.push(json!({
        "@type": "updateNewMessage",
        "message": message(71, 42, "Закреплённое сообщение", false)
    }));
    assert!(
        wait_until(|| {
            client
                .messages(42, 0, 10)
                .iter()
                .find(|message| message.id == 71)
                .cloned()
        })
        .is_some()
    );

    client.set_message_pinned(42, 71, true);
    let pin = transport
        .wait_for_request("pinChatMessage")
        .expect("pinChatMessage должен использовать схему TDLib");
    assert_eq!(pin["chat_id"], json!(42));
    assert_eq!(pin["message_id"], json!(71));
    assert_eq!(pin["disable_notification"], json!(false));
    assert_eq!(pin["only_for_self"], json!(false));

    transport.push(json!({
        "@type": "updateMessageIsPinned",
        "chat_id": 42,
        "message_id": 71,
        "is_pinned": true
    }));
    assert!(
        wait_until(|| {
            client
                .messages(42, 0, 10)
                .iter()
                .find(|message| message.id == 71 && message.is_pinned)
                .cloned()
        })
        .is_some()
    );

    client.set_message_pinned(42, 71, false);
    let unpin = transport
        .wait_for_request("unpinChatMessage")
        .expect("unpinChatMessage должен отправляться при откреплении");
    assert_eq!(unpin["chat_id"], json!(42));
    assert_eq!(unpin["message_id"], json!(71));

    transport.push(json!({
        "@type": "updateMessageIsPinned",
        "chat_id": 42,
        "message_id": 71,
        "is_pinned": false
    }));
    assert!(
        wait_until(|| {
            client
                .messages(42, 0, 10)
                .iter()
                .find(|message| message.id == 71 && !message.is_pinned)
                .cloned()
        })
        .is_some()
    );
}

#[test]
fn archived_chat_payload_preserves_archive_position() {
    let (client, transport, observer) = setup();
    complete_login(&transport, &observer);

    let mut archived = chat(-1001234567890, "Архивный чат", 0);
    archived["positions"] = json!([{
        "@type": "chatPosition",
        "list": {"@type": "chatListArchive"},
        "order": "42",
        "is_pinned": false
    }]);
    transport.push(json!({
        "@type": "updateNewChat",
        "chat": archived
    }));

    assert!(
        wait_until(|| {
            client
                .chats()
                .first()
                .and_then(|chat| (chat.is_archived && chat.order == 42).then_some(()))
        })
        .is_some()
    );
}

#[test]
fn moving_chat_between_lists_updates_archive_state_from_tdlib_updates() {
    let (client, transport, observer) = setup();
    complete_login(&transport, &observer);
    transport.push(json!({
        "@type": "updateNewChat",
        "chat": chat(-1001234567890, "Чат", 5)
    }));
    assert!(wait_until(|| (client.chats().len() == 1).then_some(())).is_some());

    transport.push(json!({
        "@type": "updateChatAddedToList",
        "chat_id": -1001234567890_i64,
        "chat_list": {"@type": "chatListArchive"}
    }));
    assert!(wait_until(|| client.chats()[0].is_archived.then_some(())).is_some());

    transport.push(json!({
        "@type": "updateChatAddedToList",
        "chat_id": -1001234567890_i64,
        "chat_list": {"@type": "chatListMain"}
    }));
    assert!(wait_until(|| (!client.chats()[0].is_archived).then_some(())).is_some());
}

#[test]
fn failed_send_removes_only_the_failed_local_message() {
    let (client, transport, observer) = setup();
    complete_login(&transport, &observer);

    transport.push(json!({
        "@type": "updateNewChat",
        "chat": chat(-1001234567890, "Чат", 1)
    }));
    assert!(wait_until(|| (!client.chats().is_empty()).then_some(())).is_some());

    client.send_message(-1001234567890, 0, "первое".to_owned(), 0);
    client.send_message(-1001234567890, 0, "второе".to_owned(), 0);
    assert!(
        wait_until(|| {
            let messages = client.messages(-1001234567890, 0, 10);
            (messages.len() == 2).then_some(())
        })
        .is_some()
    );

    let requests = transport.requests_named("sendMessage");
    assert_eq!(requests.len(), 2);
    let failed = requests.last().unwrap();
    transport.push(json!({
        "@type": "error",
        "code": 400,
        "message": "Bad Request",
        "@extra": failed["@extra"].clone()
    }));

    assert!(
        wait_until(|| {
            let messages = client.messages(-1001234567890, 0, 10);
            (messages.len() == 1).then_some(messages)
        })
        .is_some(),
        "должно остаться только успешное сообщение"
    );
    let messages = client.messages(-1001234567890, 0, 10);
    assert_eq!(messages[0].text, "первое");
    assert!(messages[0].is_pending);
    assert!(
        observer
            .snapshot()
            .errors
            .iter()
            .any(|e| e.contains("отправить"))
    );
}

#[test]
fn failed_send_update_removes_pending_message_and_reports_tdlib_error() {
    let (client, transport, observer) = setup();
    complete_login(&transport, &observer);
    transport.push(json!({"@type": "updateNewChat", "chat": chat(42, "Чат", 1)}));
    assert!(wait_until(|| (!client.chats().is_empty()).then_some(())).is_some());
    client.send_message(42, 0, "Проверка".to_owned(), 0);
    let pending = wait_until(|| {
        client
            .messages(42, 0, 10)
            .into_iter()
            .find(|message| message.is_pending)
    })
    .unwrap();
    transport.push(json!({
        "@type": "updateMessageSendFailed",
        "old_message_id": pending.id,
        "error": {"@type": "error", "code": 429, "message": "Too Many Requests"},
        "message": {
            "@type": "message",
            "id": 71,
            "chat_id": 42,
            "sender_id": {"@type": "messageSenderUser", "user_id": 7},
            "date": 1700000000,
            "is_outgoing": true,
            "sending_state": {"@type": "messageSendingStateFailed", "can_retry": true},
            "content": {"@type": "messageText", "text": {"text": "Проверка"}}
        }
    }));
    let failed = wait_until(|| {
        client
            .messages(42, 0, 10)
            .into_iter()
            .find(|message| message.id == 71 && message.is_failed && message.can_retry)
    })
    .expect("неудачное сообщение должно остаться доступным для повтора");
    assert!(
        wait_until(|| observer
            .snapshot()
            .errors
            .iter()
            .any(|error| error.contains("Too Many Requests"))
            .then_some(()))
        .is_some()
    );
    client.resend_message(42, failed.id);
    let resend = transport
        .wait_for_request("resendMessages")
        .expect("повторная отправка должна использовать resendMessages");
    assert_eq!(resend["chat_id"], 42);
    assert_eq!(resend["message_ids"], json!([71]));
    assert_eq!(resend["quote"], Value::Null);
    assert_eq!(resend["paid_message_star_count"], 0);
}

#[test]
fn forwarding_messages_matches_tdlib_schema_and_filters_local_ids() {
    let (client, transport, observer) = setup();
    complete_login(&transport, &observer);

    client.forward_messages(84, 12, 42, vec![-1, 71, 0, 72]);
    let request = transport
        .wait_for_request("forwardMessages")
        .expect("forwardMessages должен быть отправлен");
    assert_eq!(request["chat_id"], 84);
    assert_eq!(request["topic_id"]["@type"], "messageTopicForum");
    assert_eq!(request["topic_id"]["forum_topic_id"], 12);
    assert_eq!(request["from_chat_id"], 42);
    assert_eq!(request["message_ids"], json!([71, 72]));
    assert_eq!(request["send_copy"], false);
    assert_eq!(request["remove_caption"], false);
}

#[test]
fn opening_chat_marks_incoming_messages_read() {
    let (client, transport, observer) = setup();
    complete_login(&transport, &observer);

    transport.push(json!({
        "@type": "updateNewChat",
        "chat": chat(-1001234567890, "Чат", 1)
    }));
    assert!(wait_until(|| (!client.chats().is_empty()).then_some(())).is_some());

    client.open_chat(-1001234567890, 0);
    let request = transport
        .wait_for_request("getChatHistory")
        .expect("getChatHistory должен быть отправлен");
    transport.push(json!({
        "@type": "messages",
        "@extra": request["@extra"].clone(),
        "total_count": 2,
        "messages": [
            message(21, -1001234567890, "второе", false),
            message(20, -1001234567890, "первое", false)
        ]
    }));

    let view = transport
        .wait_for_request("viewMessages")
        .expect("viewMessages должен быть отправлен после истории");
    let ids = view["message_ids"].as_array().unwrap();
    assert_eq!(ids.len(), 2);
    assert_eq!(ids, &[json!(21), json!(20)]);
    // source обязателен; для обычного чата — история чата.
    assert_eq!(view["source"]["@type"], "messageSourceChatHistory");
    assert_eq!(view["force_read"], true);
    assert_eq!(client.chats()[0].unread_count, 0);
}

#[test]
fn load_chats_requests_next_page_after_last_cached_chat() {
    let (client, transport, observer) = setup();
    complete_login(&transport, &observer);

    transport.push(json!({
        "@type": "updateNewChat",
        "chat": chat(-1001, "Свежий", 10)
    }));
    transport.push(json!({
        "@type": "updateNewChat",
        "chat": chat(-1002, "Старый", 5)
    }));
    assert!(
        wait_until(|| (client.chats().len() == 2).then_some(())).is_some(),
        "оба чата должны попасть в кеш"
    );

    // Запрашиваем следующую страницу. loadChats наполняет локальный кеш,
    // затем getChats выдаёт накопленную страницу без устаревших offset полей.
    let previous_loads = transport.requests_named("loadChats").len();
    let previous_get_chats = transport.requests_named("getChats").len();
    client.load_chats();
    let load = wait_until(|| {
        transport
            .requests_named("loadChats")
            .get(previous_loads)
            .cloned()
    })
    .expect("loadChats должен запросить следующую страницу");
    transport.push(json!({ "@type": "ok", "@extra": load["@extra"].clone() }));
    let requests = wait_until(|| {
        let requests = transport.requests_named("getChats");
        (requests.len() > previous_get_chats).then_some(requests)
    })
    .expect("getChats должен запросить накопленные чаты");
    let next = requests.last().unwrap();
    assert!(
        next.get("offset_order").is_none(),
        "offset_order удалён из схемы getChats"
    );
    assert!(
        next.get("offset_chat_id").is_none(),
        "offset_chat_id удалён из схемы getChats"
    );
    assert_eq!(next["chat_list"]["@type"], "chatListMain");
    assert_eq!(next["limit"], 100);
    assert!(client.has_more_chats(false));

    transport.push(json!({
        "@type": "chats",
        "@extra": next["@extra"].clone(),
        "chat_ids": []
    }));
    assert!(wait_until(|| (!client.is_loading_chats(false)).then_some(())).is_some());
    assert!(client.has_more_chats(false));

    let previous_loads = transport.requests_named("loadChats").len();
    let previous_get_chats = transport.requests_named("getChats").len();
    client.load_chats();
    let load = wait_until(|| {
        transport
            .requests_named("loadChats")
            .get(previous_loads)
            .cloned()
    })
    .expect("должна загрузиться третья страница");
    transport.push(json!({ "@type": "ok", "@extra": load["@extra"].clone() }));
    let third_page = wait_until(|| {
        let requests = transport.requests_named("getChats");
        (requests.len() > previous_get_chats).then(|| requests.last().unwrap().clone())
    })
    .expect("третья страница должна быть запрошена после loadChats");
    assert_eq!(third_page["limit"], 150);
}

#[test]
fn load_chats_marks_list_exhausted_after_tdlib_end_response() {
    let (client, transport, observer) = setup();
    complete_login(&transport, &observer);
    assert!(wait_until(|| (!client.is_loading_chats(false)).then_some(())).is_some());

    assert!(client.has_more_chats(false));
    client.load_chats();
    let load = wait_until(|| transport.requests_named("loadChats").get(1).cloned())
        .expect("должна начаться следующая загрузка");
    transport.push(json!({
        "@type": "error",
        "@extra": load["@extra"].clone(),
        "code": 404,
        "message": "Chat list is fully loaded"
    }));
    let get_chats = wait_until(|| {
        transport
            .requests_named("getChats")
            .into_iter()
            .find(|request| {
                request["chat_list"]["@type"] == "chatListMain" && request["limit"] == 100
            })
    })
    .expect("конец loadChats должен зафиксироваться через getChats");
    transport.push(json!({
        "@type": "chats",
        "@extra": get_chats["@extra"].clone(),
        "chat_ids": [],
        "total_count": 51
    }));
    assert!(wait_until(|| (!client.is_loading_chats(false)).then_some(())).is_some());
    assert!(!client.has_more_chats(false));

    let request_count = transport.requests_named("loadChats").len();
    client.load_chats();
    assert_eq!(transport.requests_named("loadChats").len(), request_count);
}

#[test]
fn chat_list_loading_waits_for_all_chat_details() {
    let (client, transport, observer) = setup();
    complete_login(&transport, &observer);
    assert!(wait_until(|| (!client.is_loading_chats(false)).then_some(())).is_some());

    client.load_chats();
    let load = wait_until(|| transport.requests_named("loadChats").get(1).cloned())
        .expect("должна начаться следующая загрузка");
    transport.push(json!({ "@type": "ok", "@extra": load["@extra"].clone() }));
    let get_chats = wait_until(|| {
        transport
            .requests_named("getChats")
            .into_iter()
            .find(|request| request["limit"] == 100)
    })
    .expect("getChats должен запросить следующую страницу");
    transport.push(json!({
        "@type": "chats",
        "@extra": get_chats["@extra"].clone(),
        "chat_ids": [-1001, -1002],
        "total_count": 101
    }));

    let get_chat_requests = wait_until(|| {
        let requests = transport.requests_named("getChat");
        (requests.len() >= 2).then_some(requests)
    })
    .expect("для каждого чата страницы нужен getChat");
    assert!(client.is_loading_chats(false));

    let first = &get_chat_requests[0];
    let mut first_chat = chat(first["chat_id"].as_i64().unwrap(), "Первый", 10);
    first_chat["@extra"] = first["@extra"].clone();
    transport.push(first_chat);
    assert!(
        wait_until(|| {
            (client.chats().len() == 1 && client.is_loading_chats(false)).then_some(())
        })
        .is_some()
    );

    let second = &get_chat_requests[1];
    transport.push(json!({
        "@type": "error",
        "@extra": second["@extra"].clone(),
        "code": 404,
        "message": "Chat not found"
    }));
    assert!(wait_until(|| (!client.is_loading_chats(false)).then_some(())).is_some());
}

#[test]
fn register_user_request_matches_tdlib_schema() {
    let (client, transport, observer) = setup();

    transport.push(auth_update("authorizationStateWaitRegistration"));
    assert!(
        wait_until(|| observer
            .snapshot()
            .auth
            .contains(&AuthState::WaitRegistration)
            .then_some(()))
        .is_some()
    );

    client.register_user("Иван".to_owned(), "Петров".to_owned());
    let request = transport
        .wait_for_request("registerUser")
        .expect("registerUser должен быть отправлен");
    assert_eq!(request["first_name"], "Иван");
    assert_eq!(request["last_name"], "Петров");
    // disable_notification обязателен в схеме TDLib.
    assert_eq!(request["disable_notification"], false);
}

#[test]
fn archived_chats_request_matches_tdlib_schema() {
    let (client, transport, observer) = setup();
    complete_login(&transport, &observer);

    client.load_archived_chats();
    let load = wait_until(|| {
        transport
            .requests_named("loadChats")
            .into_iter()
            .find(|request| request["chat_list"]["@type"] == "chatListArchive")
    })
    .expect("loadChats должен быть отправлен");
    assert_eq!(load["chat_list"]["@type"], "chatListArchive");
    client.load_archived_chats();
    assert_eq!(
        transport
            .requests_named("loadChats")
            .iter()
            .filter(|request| request["chat_list"]["@type"] == "chatListArchive")
            .count(),
        1,
        "пока идёт загрузка архива, повторный запрос не отправляется"
    );
    transport.push(json!({"@type": "ok", "@extra": load["@extra"]}));
    let archive = wait_until(|| {
        transport
            .requests_named("getChats")
            .into_iter()
            .find(|request| request["chat_list"]["@type"] == "chatListArchive")
    })
    .expect("getChats архива должен быть отправлен после loadChats");
    assert_eq!(archive["chat_list"]["@type"], "chatListArchive");
    assert!(archive.get("offset_order").is_none());
    assert!(archive.get("offset_chat_id").is_none());
    assert!(archive["limit"].as_i64().unwrap() > 0);
}

#[test]
fn presence_from_user_is_exposed_on_private_chat() {
    let (client, transport, observer) = setup();
    complete_login(&transport, &observer);

    // Личный чат: chatTypePrivate несёт user_id собеседника.
    transport.push(json!({
        "@type": "updateNewChat",
        "chat": {
            "@type": "chat",
            "id": "777",
            "title": "Аня",
            "unread_count": 0,
            "type": {"@type": "chatTypePrivate", "user_id": 42},
            "positions": [{
                "@type": "chatPosition",
                "list": {"@type": "chatListMain"},
                "order": "9"
            }],
            "last_message": {
                "@type": "message",
                "content": {"@type": "messageText", "text": {"text": "Привет"}}
            }
        }
    }));
    assert!(
        wait_until(|| (!client.chats().is_empty()).then_some(())).is_some(),
        "личный чат должен попасть в кеш"
    );

    // Пользователь ещё не кеширован: движок сам запрашивает getUser.
    let request = transport
        .wait_for_request("getUser")
        .expect("getUser должен быть отправлен для присутствия");
    assert_eq!(request["user_id"], 42);
    transport.push(json!({
        "@type": "user", "@extra": request["@extra"].clone(),
        "id": 42, "first_name": "Аня", "last_name": "Петрова",
        "status": {"@type": "userStatusOnline"}
    }));
    assert!(
        wait_until(|| (client.chats()[0].presence == "online").then_some(())).is_some(),
        "присутствие из getUser должно попасть в чат"
    );

    // Живое обновление присутствия — updateUserStatus.
    transport.push(json!({
        "@type": "updateUserStatus",
        "user_id": 42,
        "status": {"@type": "userStatusRecently"}
    }));
    assert!(
        wait_until(|| (client.chats()[0].presence == "recently").then_some(())).is_some(),
        "updateUserStatus должен обновлять присутствие чата"
    );

    // Групповой чат не должен получать присутствие.
    transport.push(json!({
        "@type": "updateNewChat",
        "chat": chat(-100999, "Группа", 3)
    }));
    assert!(wait_until(|| (client.chats().len() == 2).then_some(())).is_some());
    let group = client
        .chats()
        .into_iter()
        .find(|chat| chat.id == -100999)
        .unwrap();
    assert_eq!(group.presence, "");
}

#[test]
fn chat_history_response_is_merged_into_cache() {
    let (client, transport, observer) = setup();
    complete_login(&transport, &observer);

    client.open_chat(-1001234567890, 0);
    let request = transport
        .wait_for_request("getChatHistory")
        .expect("getChatHistory должен быть отправлен");
    let extra = request["@extra"].as_str().unwrap();

    // TDLib отдаёт историю в обратном хронологическом порядке.
    transport.push(json!({
        "@type": "messages",
        "@extra": extra,
        "total_count": 2,
        "messages": [
            message(21, -1001234567890, "второе", false),
            message(20, -1001234567890, "первое", false)
        ]
    }));

    assert!(
        wait_until(|| {
            let messages = client.messages(-1001234567890, 0, 10);
            if messages.len() == 2 {
                Some(messages)
            } else {
                None
            }
        })
        .is_some()
    );

    let messages = client.messages(-1001234567890, 0, 10);
    assert_eq!(messages[0].text, "первое");
    assert_eq!(messages[1].text, "второе");
}

#[test]
fn call_history_uses_tdlib_paging_and_missed_filter() {
    let (client, transport, observer) = setup();
    complete_login(&transport, &observer);

    client.load_call_history(false);
    let request = transport
        .wait_for_request("searchCallMessages")
        .expect("история звонков должна загружаться через TDLib");
    assert_eq!(request["offset"], "");
    assert_eq!(request["limit"], 50);
    assert_eq!(request["only_missed"], false);

    transport.push(json!({
        "@type": "foundMessages",
        "@extra": request["@extra"],
        "total_count": 2,
        "next_offset": "next-page",
        "messages": [
            {
                "@type": "message", "id": 18, "chat_id": 42, "date": 1700000010,
                "is_outgoing": false,
                "content": {
                    "@type": "messageCall", "unique_id": "180", "is_video": true,
                    "discard_reason": {"@type": "callDiscardReasonMissed"}, "duration": 0
                }
            },
            {
                "@type": "message", "id": 17, "chat_id": 43, "date": 1700000000,
                "is_outgoing": true,
                "content": {
                    "@type": "messageCall", "unique_id": "170", "is_video": false,
                    "discard_reason": {"@type": "callDiscardReasonHungUp"}, "duration": 32
                }
            }
        ]
    }));

    assert!(wait_until(|| (client.call_history().len() == 2).then_some(())).is_some());
    let history = client.call_history();
    assert_eq!(history[0].chat_id, 42);
    assert!(history[0].is_video);
    assert!(history[0].is_missed);
    assert!(!history[0].is_outgoing);
    assert_eq!(history[1].duration, 32);
    assert!(history[1].is_outgoing);
    assert!(client.call_history_has_more());

    client.load_more_call_history();
    let requests = transport.requests_named("searchCallMessages");
    assert_eq!(requests.len(), 2);
    assert_eq!(requests[1]["offset"], "next-page");
    assert_eq!(requests[1]["only_missed"], false);

    transport.push(json!({
        "@type": "foundMessages",
        "@extra": requests[1]["@extra"],
        "total_count": 2,
        "next_offset": "",
        "messages": []
    }));
    assert!(wait_until(|| (!client.call_history_is_loading()).then_some(())).is_some());
    assert!(!client.call_history_has_more());

    client.load_call_history(true);
    let requests = transport.requests_named("searchCallMessages");
    assert_eq!(requests.len(), 3);
    assert_eq!(requests[2]["offset"], "");
    assert_eq!(requests[2]["only_missed"], true);
    assert!(observer.snapshot().calls_changed > 0);
}

#[test]
fn photo_message_exposes_media_metadata() {
    let (client, transport, observer) = setup();
    complete_login(&transport, &observer);

    transport.push(json!({
        "@type": "updateNewMessage",
        "message": photo_message(30, -1001234567890, "/tmp/photo.jpg")
    }));

    let message = wait_until(|| {
        let messages = client.messages(-1001234567890, 0, 10);
        messages.first().cloned()
    })
    .expect("фото должно попасть в кеш");

    assert_eq!(message.kind, MessageKind::Photo);
    assert_eq!(message.media_path.as_deref(), Some("/tmp/photo.jpg"));
    assert_eq!(message.text, "📷 Фото: Подпись");
    assert_eq!(message.width, 800);
    assert_eq!(message.height, 600);
    assert_eq!(message.media_file_id, 12);
    assert!(!message.is_pending);
    // Файл уже на диске — повторно скачивать не нужно.
    assert!(transport.requests_named("downloadFile").is_empty());
}

#[test]
fn archived_position_wins_over_zero_order_main_position() {
    let value = json!({
        "@type": "chat",
        "id": -1001234567890_i64,
        "title": "Архивный чат",
        "type": {"@type": "chatTypeBasicGroup", "basic_group_id": 123},
        "positions": [
            {
                "@type": "chatPosition",
                "list": {"@type": "chatListMain"},
                "order": "0",
                "is_pinned": false
            },
            {
                "@type": "chatPosition",
                "list": {"@type": "chatListArchive"},
                "order": "42",
                "is_pinned": true
            }
        ]
    });
    let parsed = crate::json::parse_chat(&value);
    assert_eq!(parsed.order, 42);
    assert!(parsed.is_archived);
    assert!(parsed.is_pinned);
}

#[test]
fn zero_order_archive_position_is_not_archived() {
    let mut value = chat(-1001234567890, "Чат", 0);
    value["positions"] = json!([{
        "@type": "chatPosition",
        "list": {"@type": "chatListArchive"},
        "order": "0",
        "is_pinned": false
    }]);
    assert!(!crate::json::parse_chat(&value).is_archived);
}

#[test]
fn media_without_local_file_is_downloaded_and_update_file_sets_path() {
    let (client, transport, observer) = setup();
    complete_login(&transport, &observer);

    transport.push(json!({
        "@type": "updateNewMessage",
        "message": photo_message(31, -1001234567890, "")
    }));

    let request = transport
        .wait_for_request("downloadFile")
        .expect("для нескачанного фото должен быть запрошен downloadFile");
    assert_eq!(request["file_id"], 12);

    assert!(
        wait_until(|| {
            let messages = client.messages(-1001234567890, 0, 10);
            (messages.len() == 1 && messages[0].media_path.is_none()).then_some(())
        })
        .is_some()
    );

    transport.push(json!({
        "@type": "updateFile",
        "file": {
            "@type": "file",
            "id": 12,
            "local": {"@type": "localFile", "path": "/tmp/downloaded.jpg"}
        }
    }));

    assert!(
        wait_until(|| {
            let messages = client.messages(-1001234567890, 0, 10);
            (messages[0].media_path.as_deref() == Some("/tmp/downloaded.jpg")).then_some(())
        })
        .is_some(),
        "updateFile должен обновить путь к медиа"
    );
    assert!(
        observer
            .snapshot()
            .messages_changed
            .contains(&-1001234567890)
    );
}

#[test]
fn document_and_voice_messages_are_classified() {
    use std::collections::HashMap;

    let users = HashMap::new();
    let chats = HashMap::new();

    let document = json!({
        "@type": "message",
        "id": 40,
        "chat_id": 42,
        "date": 1700000000,
        "content": {
            "@type": "messageDocument",
            "document": {
                "@type": "document",
                "file_name": "report.pdf",
                "document": {
                    "@type": "file",
                    "id": 33,
                    "local": {"@type": "localFile", "path": "/tmp/report.pdf"}
                }
            },
            "caption": {"@type": "formattedText", "text": "Отчёт", "entities": []}
        }
    });
    let parsed = crate::json::parse_message(&document, &users, &chats);
    assert_eq!(parsed.kind, MessageKind::Document);
    assert_eq!(parsed.text, "📄 Документ: Отчёт");
    assert_eq!(parsed.file_name.as_deref(), Some("report.pdf"));
    assert_eq!(parsed.media_path.as_deref(), Some("/tmp/report.pdf"));
    assert_eq!(parsed.media_file_id, 33);

    let voice = json!({
        "@type": "message",
        "id": 41,
        "chat_id": 42,
        "date": 1700000000,
        "content": {
            "@type": "messageVoiceNote",
            "voice_note": {
                "@type": "voiceNote",
                "duration": 7,
                "voice": {
                    "@type": "file",
                    "id": 44,
                    "local": {"@type": "localFile", "path": ""}
                }
            }
        }
    });
    let parsed = crate::json::parse_message(&voice, &users, &chats);
    assert_eq!(parsed.kind, MessageKind::Voice);
    assert_eq!(parsed.text, "🎤 Голосовое сообщение");
    assert_eq!(parsed.duration, 7);
    assert_eq!(parsed.media_file_id, 44);
    assert!(parsed.media_path.is_none());
}

#[test]
fn sending_photo_shows_local_preview_and_uses_input_file_local() {
    let (client, transport, observer) = setup();
    complete_login(&transport, &observer);

    let directory = std::env::temp_dir().join(format!(
        "rustgram-photo-{}-{:?}",
        std::process::id(),
        thread::current().id()
    ));
    std::fs::create_dir_all(&directory).unwrap();
    let path = directory.join("photo.jpg");
    std::fs::write(&path, b"fake jpeg").unwrap();
    let path_string = path.to_string_lossy().into_owned();

    client.send_photo(
        -1001234567890,
        0,
        path_string.clone(),
        "Подпись".to_owned(),
        0,
    );

    let request = transport
        .wait_for_request("sendMessage")
        .expect("sendMessage с фото должен быть отправлен");
    let content = &request["input_message_content"];
    assert_eq!(content["@type"], "inputMessagePhoto");
    assert_eq!(content["photo"]["@type"], "inputPhoto");
    assert_eq!(content["photo"]["photo"]["@type"], "inputFileLocal");
    assert_eq!(content["photo"]["photo"]["path"], path_string);
    assert!(content["photo"].get("thumbnail").is_some());
    assert!(content.get("self_destruct_type").is_some());
    assert_eq!(content["caption"]["text"], "Подпись");

    let messages = client.messages(-1001234567890, 0, 10);
    assert_eq!(messages.len(), 1);
    assert_eq!(messages[0].kind, MessageKind::Photo);
    assert_eq!(
        messages[0].media_path.as_deref(),
        Some(path_string.as_str())
    );
    assert_eq!(messages[0].text, "Подпись");
    assert!(messages[0].is_pending);

    std::fs::remove_dir_all(&directory).ok();
}

#[test]
fn sending_video_and_document_uses_tdlib_input_wrappers() {
    let (client, transport, observer) = setup();
    complete_login(&transport, &observer);

    let directory = std::env::temp_dir().join(format!(
        "rustgram-media-schema-{}-{:?}",
        std::process::id(),
        thread::current().id()
    ));
    std::fs::create_dir_all(&directory).unwrap();
    let video_path = directory.join("video.mov");
    let document_path = directory.join("document.pdf");
    std::fs::write(&video_path, b"video").unwrap();
    std::fs::write(&document_path, b"document").unwrap();

    client.send_video(
        -1001234567890,
        0,
        video_path.to_string_lossy().into_owned(),
        String::new(),
        0,
    );
    let video_request = transport
        .wait_for_request("sendMessage")
        .expect("отправка видео должна вызывать TDLib");
    let video = &video_request["input_message_content"];
    assert_eq!(video["@type"], "inputMessageVideo");
    assert_eq!(video["video"]["@type"], "inputVideo");
    assert_eq!(video["video"]["video"]["@type"], "inputFileLocal");
    assert_eq!(
        video["video"]["video"]["path"],
        video_path.to_string_lossy().as_ref()
    );
    assert!(video["video"].get("thumbnail").is_some());
    assert!(video.get("self_destruct_type").is_some());

    client.send_document(
        -1001234567890,
        0,
        document_path.to_string_lossy().into_owned(),
        String::new(),
        0,
    );
    let requests = transport.requests_named("sendMessage");
    assert_eq!(requests.len(), 2);
    let document_request = requests.last().unwrap();
    let document = &document_request["input_message_content"];
    assert_eq!(document["@type"], "inputMessageDocument");
    assert_eq!(document["document"]["@type"], "inputDocument");
    assert_eq!(document["document"]["document"]["@type"], "inputFileLocal");
    assert_eq!(
        document["document"]["document"]["path"],
        document_path.to_string_lossy().as_ref()
    );
    assert!(document["document"].get("thumbnail").is_some());

    std::fs::remove_dir_all(&directory).ok();
}

#[test]
fn sending_missing_file_reports_error_without_local_message() {
    let (client, transport, observer) = setup();
    complete_login(&transport, &observer);

    client.send_document(
        -1001234567890,
        0,
        "/tmp/rustgram-does-not-exist.pdf".to_owned(),
        String::new(),
        0,
    );

    assert!(
        wait_until(|| observer
            .snapshot()
            .errors
            .iter()
            .any(|error| error.contains("Файл не найден"))
            .then_some(()))
        .is_some()
    );
    assert!(transport.requests_named("sendMessage").is_empty());
    assert!(client.messages(-1001234567890, 0, 10).is_empty());
}

#[test]
fn profile_exposes_phone_and_downloads_avatar() {
    let (client, transport, observer) = setup();
    complete_login(&transport, &observer);

    let get_me = transport
        .wait_for_request("getMe")
        .expect("getMe должен быть отправлен после Ready");
    transport.push(json!({
        "@type": "user",
        "@extra": get_me["@extra"].clone(),
        "id": 7,
        "first_name": "Аня",
        "last_name": "Петрова",
        "username": "anya",
        "phone_number": "+79991234567",
        "profile_photo": {
            "@type": "profilePhoto",
            "id": "100",
            "small": {
                "@type": "file",
                "id": 70,
                "local": {"@type": "localFile", "path": ""}
            },
            "big": {
                "@type": "file",
                "id": 77,
                "local": {"@type": "localFile", "path": ""}
            }
        }
    }));

    let me = wait_until(|| client.me()).expect("профиль должен появиться");
    assert_eq!(me.phone_number, "+79991234567");
    assert_eq!(me.photo_file_id, 77);
    assert!(me.photo_path.is_none());

    let full = transport.wait_for_request("getUserFullInfo").unwrap();
    transport.push(json!({
        "@type": "userFullInfo", "@extra": full["@extra"],
        "bio": {"@type": "formattedText", "text": "О себе", "entities": []}
    }));
    assert!(wait_until(|| client.me().filter(|me| me.bio == "О себе")).is_some());
    transport.push(json!({
        "@type": "updateUser",
        "user": {"@type": "user", "id": 7, "first_name": "Анна", "phone_number": "+79991234567",
            "profile_photo": {"big": {"id": 77, "local": {"path": ""}}}}
    }));
    let me = wait_until(|| client.me().filter(|me| me.first_name == "Анна")).unwrap();
    assert_eq!(me.bio, "О себе");

    let download = transport
        .wait_for_request("downloadFile")
        .expect("аватар должен скачиваться");
    assert_eq!(download["file_id"], 77);

    transport.push(json!({
        "@type": "updateFile",
        "file": {
            "@type": "file",
            "id": 77,
            "local": {"@type": "localFile", "path": "/tmp/avatar.jpg"}
        }
    }));

    assert!(
        wait_until(|| {
            client
                .me()
                .filter(|me| me.photo_path.as_deref() == Some("/tmp/avatar.jpg"))
                .map(|_| ())
        })
        .is_some(),
        "updateFile должен обновить аватар профиля"
    );

    // Повторный запрос профиля тоже работает.
    let before = transport.requests_named("getMe").len();
    client.refresh_me();
    assert!(
        wait_until(|| { (transport.requests_named("getMe").len() > before).then_some(()) })
            .is_some()
    );
}

#[test]
fn contacts_resolve_numeric_user_ids_and_open_the_returned_chat() {
    let (client, transport, observer) = setup();
    complete_login(&transport, &observer);
    transport.push(json!({"@type": "updateUser", "user": {
        "@type": "user", "id": 42, "first_name": "Анна"
    }}));
    client.load_contacts();
    let request = transport.wait_for_request("getContacts").unwrap();
    transport.push(json!({"@type": "users", "@extra": request["@extra"], "user_ids": [43, 42]}));
    let user = transport.wait_for_request("getUser").unwrap();
    assert_eq!(user["user_id"], 43);
    transport
        .push(json!({"@type": "user", "@extra": user["@extra"], "id": 43, "first_name": "Борис"}));
    let contacts = wait_until(|| {
        let contacts = client.contacts();
        (contacts.len() == 2).then_some(contacts)
    })
    .unwrap();
    assert_eq!(
        contacts.iter().map(|user| user.id).collect::<Vec<_>>(),
        [43, 42]
    );
    assert_eq!(
        client
            .search_contacts("АННА".to_owned(), 0)
            .iter()
            .map(|user| user.id)
            .collect::<Vec<_>>(),
        [42]
    );
    assert_eq!(
        client
            .search_contacts(String::new(), 42)
            .iter()
            .map(|user| user.id)
            .collect::<Vec<_>>(),
        [43]
    );
    assert!(client.search_contacts("@".to_owned(), 0).is_empty());
    assert_eq!(transport.requests_named("getUser").len(), 1);

    client.create_private_chat(43);
    let request = transport.wait_for_request("createPrivateChat").unwrap();
    assert_eq!(request["user_id"], 43);
    assert_eq!(request["force"], false);
    assert!(observer.snapshot().created_private_chats.is_empty());
    transport.push(
        json!({"@type": "chat", "@extra": request["@extra"], "id": 43,
        "title": "Борис", "type": {"@type": "chatTypePrivate", "user_id": 43}, "positions": []}),
    );
    let opened =
        wait_until(|| observer.snapshot().created_private_chats.into_iter().next()).unwrap();
    assert_eq!(opened.user_id, 43);
    assert_eq!(opened.order, 0);
}

#[test]
fn public_search_resolves_chats_and_ignores_outdated_replies() {
    let (client, transport, observer) = setup();
    complete_login(&transport, &observer);
    client.search_public_chats("old".to_owned());
    assert!(client.is_searching_public_chats());
    client.search_public_chats(" @example ".to_owned());
    let requests = transport.requests_named("searchPublicChats");
    assert_eq!(requests[1]["query"], "example");
    transport.push(json!({"@type": "chats", "@extra": requests[0]["@extra"], "chat_ids": [55]}));
    transport.push(json!({"@type": "chats", "@extra": requests[1]["@extra"], "chat_ids": [42]}));
    let lookup = transport.wait_for_request("getChat").unwrap();
    assert_eq!(lookup["chat_id"], 42);
    transport.push(
        json!({"@type": "chat", "@extra": lookup["@extra"], "id": 42,
        "title": "Example", "positions": []}),
    );
    let result = wait_until(|| client.public_search_results().into_iter().next()).unwrap();
    assert_eq!(result.id, 42);
    assert_eq!(result.order, 0);
    assert!(client.chats().iter().all(|chat| chat.id != result.id));
    assert!(!client.is_searching_public_chats());
    client.search_public_chats(String::new());
    assert!(client.public_search_results().is_empty());
}

#[test]
fn message_content_update_fetches_and_applies_updated_message() {
    let (client, transport, observer) = setup();
    complete_login(&transport, &observer);
    transport.push(json!({"@type": "updateNewMessage", "message": message(21, 42, "До", false)}));
    transport.push(json!({"@type": "updateMessageContent", "chat_id": 42,
        "message_id": 21, "new_content": {"@type": "messageText", "text": {"text": "После"}}}));
    let lookup = transport.wait_for_request("getMessage").unwrap();
    assert_eq!(lookup["chat_id"], 42);
    assert_eq!(lookup["message_id"], 21);
    let mut updated = message(21, 42, "После", false);
    updated["@extra"] = lookup["@extra"].clone();
    transport.push(updated);
    assert!(
        wait_until(|| client
            .messages(42, 0, 1)
            .pop()
            .filter(|msg| msg.text == "После"))
        .is_some()
    );
}

#[test]
fn empty_history_page_marks_history_exhausted() {
    let (client, transport, observer) = setup();
    complete_login(&transport, &observer);

    client.open_chat(-1001234567890, 0);
    let request = transport
        .wait_for_request("getChatHistory")
        .expect("getChatHistory должен быть отправлен");
    transport.push(json!({
        "@type": "messages",
        "@extra": request["@extra"].clone(),
        "total_count": 0,
        "messages": []
    }));

    assert!(
        wait_until(|| (!client.has_more_history(-1001234567890, 0)).then_some(())).is_some(),
        "пустая страница должна помечать историю как исчерпанную"
    );

    let before = transport.requests_named("getChatHistory").len();
    client.load_history(-1001234567890, 0, 10);
    thread::sleep(Duration::from_millis(100));
    assert_eq!(
        transport.requests_named("getChatHistory").len(),
        before,
        "после конца истории новые запросы не отправляются"
    );
    assert!(
        observer
            .snapshot()
            .messages_changed
            .contains(&-1001234567890),
        "Swift всё равно должен получить уведомление, чтобы снять спиннер"
    );
}

#[test]
fn forum_topics_are_loaded_and_exposed() {
    let (client, transport, observer) = setup();
    complete_login(&transport, &observer);

    transport.push(json!({
        "@type": "updateNewChat",
        "chat": forum_chat(-1009876543210, "Форум", 10)
    }));
    let chat = wait_until(|| client.chats().first().cloned()).expect("форум-чат должен появиться");
    assert!(chat.is_forum);

    client.load_topics(-1009876543210);
    let request = transport
        .wait_for_request("getForumTopics")
        .expect("getForumTopics должен быть отправлен");
    assert_eq!(request["chat_id"], json!(-1009876543210_i64));

    transport.push(json!({
        "@type": "forumTopics",
        "@extra": request["@extra"].clone(),
        "total_count": 2,
        "topics": [
            forum_topic(-1009876543210, 1, "General", 20, 3),
            forum_topic(-1009876543210, 55, "Новости", 10, 0)
        ],
        "next_offset_date": 0,
        "next_offset_message_id": 0,
        "next_offset_forum_topic_id": 0
    }));

    let topics = wait_until(|| {
        let topics = client.topics(-1009876543210);
        (topics.len() == 2).then_some(topics)
    })
    .expect("топики должны появиться");
    assert_eq!(topics[0].id, 1);
    assert_eq!(topics[0].name, "General");
    assert_eq!(topics[0].unread_count, 3);
    assert!(topics[0].is_general);
    assert_eq!(topics[1].id, 55);
    assert_eq!(topics[1].name, "Новости");
    assert!(observer.snapshot().topics_changed.contains(&-1009876543210));

    // Переключение режима отображения форума обновляет флаг в кеше.
    transport.push(json!({
        "@type": "updateChatViewAsTopics",
        "chat_id": -1009876543210_i64,
        "view_as_topics": false
    }));
    assert!(
        wait_until(|| {
            client
                .chats()
                .first()
                .filter(|chat| !chat.is_forum)
                .map(|_| ())
        })
        .is_some(),
        "updateChatViewAsTopics должен обновить is_forum"
    );
}

#[test]
fn topic_history_is_isolated_and_sent_with_topic_id() {
    let (client, transport, observer) = setup();
    complete_login(&transport, &observer);

    client.open_chat(-1009876543210, 55);
    let request = transport
        .wait_for_request("getForumTopicHistory")
        .expect("для топика нужен getForumTopicHistory");
    assert_eq!(request["forum_topic_id"], 55);

    transport.push(json!({
        "@type": "messages",
        "@extra": request["@extra"].clone(),
        "total_count": 1,
        "messages": [
            topic_message(100, -1009876543210, 55, "в топике")
        ]
    }));

    let messages = wait_until(|| {
        let messages = client.messages(-1009876543210, 55, 10);
        (!messages.is_empty()).then_some(messages)
    })
    .expect("сообщение топика должно попасть в кеш");
    assert_eq!(messages[0].topic_id, 55);
    assert_eq!(messages[0].text, "в топике");
    // Для форум-топика viewMessages получает свою вариацию MessageSource.
    let view = transport
        .wait_for_request("viewMessages")
        .expect("viewMessages для топика должен быть отправлен");
    assert_eq!(view["source"]["@type"], "messageSourceForumTopicHistory");
    assert!(
        client.messages(-1009876543210, 0, 10).is_empty(),
        "сообщения топика не должны попадать в общий чат"
    );

    client.send_message(-1009876543210, 55, "ответ".to_owned(), 0);
    let send = transport
        .wait_for_request("sendMessage")
        .expect("sendMessage должен быть отправлен");
    assert_eq!(send["topic_id"]["@type"], "messageTopicForum");
    assert_eq!(send["topic_id"]["forum_topic_id"], 55);
    assert_eq!(
        client
            .messages(-1009876543210, 55, 10)
            .last()
            .unwrap()
            .topic_id,
        55
    );
}
