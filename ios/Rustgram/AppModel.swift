import Foundation
import Combine
import SwiftUI
import UIKit
import Darwin

/// Мост SwiftUI <-> Rust. Колбэки Rust приходят из фонового потока,
/// поэтому published-свойства обновляются только на главном.
final class AppModel: ObservableObject {
    @Published private(set) var authState: AuthState = .waitTdlibParameters
    @Published private(set) var authHint = ""
    @Published private(set) var chats: [ChatInfo] = []
    @Published private(set) var hasMoreMainChats = true
    @Published private(set) var hasMoreArchivedChats = true
    @Published private(set) var isLoadingMainChats = false
    @Published private(set) var isLoadingArchivedChats = false
    @Published private(set) var messages: [MessageInfo] = []
    @Published private(set) var activeChat: ChatInfo?
    @Published private(set) var activeTopic: TopicInfo?
    @Published private(set) var topics: [TopicInfo] = []
    @Published private(set) var me: UserInfo?
    @Published private(set) var isLoadingHistory = false
    @Published private(set) var hasMoreHistory = false
    @Published private(set) var hasMoreTopics = false
    @Published private(set) var isSubmitting = false
    @Published var authInput = ""
    @Published var messageInput = ""
    @Published var alert: String?
    @Published var replyToMessage: MessageInfo?
    @Published var editingMessage: MessageInfo?
    @Published var searchQuery = ""
    @Published private(set) var searchResults: [MessageInfo] = []
    @Published private(set) var publicSearchResults: [ChatInfo] = []
    @Published private(set) var isSearchingPublicChats = false
    @Published private(set) var createdChat: ChatInfo?
    @Published private(set) var createdGroupChat: ChatInfo?
    @Published private(set) var pinnedMessage: MessageInfo?
    @Published private(set) var gifts: [GiftInfo] = []
    @Published private(set) var receivedGifts: [ReceivedGiftInfo] = []
    @Published private(set) var contacts: [UserInfo] = []
    @Published private(set) var callHistory: [CallInfo] = []
    @Published private(set) var isLoadingCallHistory = false
    @Published private(set) var hasMoreCallHistory = false
    @Published private(set) var hasLoadedCallHistory = false
    // MARK: Плагины exteraGram
    @Published private(set) var plugins: [PluginInfo] = []
    @Published private(set) var pluginsEngineEnabled = false
    @Published private(set) var pluginMenuItems: [PluginMenuItem] = []
    @Published private(set) var pluginLogs: [String] = []
    // MARK: Настройки, темы, tg-ws-proxy (Configuration Manager в Rust)
    let settings: AppSettings
    let wsProxy: WsProxyBridge
    @Published private(set) var themes: [UiThemeDefinition] = []
    @Published var darkMode: UiDarkMode = .system
    @Published private(set) var wsProxyStatus: UiWsProxyStatus?

    private var client: TelegramClient
    private let observer = WeakClientObserver()
    private var messageLimit = 100
    private var submitTimeout: DispatchWorkItem?
    private var lastRestart = Date.distantPast
    private var callHistoryFilter: Bool?
    private let proxyApplyQueue = DispatchQueue(label: "org.rustgram.proxy-apply", qos: .utility)

    init() {
        // Configuration Manager: Documents/config — переживает обновления
        // приложения; битые файлы Rust восстанавливает сам (бэкапы рядом).
        let documents = NSSearchPathForDirectoriesInDomains(.documentDirectory, .userDomainMask, true).first ?? "config"
        settings = AppSettings(configDir: documents + "/config")
        wsProxy = WsProxyBridge()
        let config = AppConfiguration.load()
        client = TelegramClient(config: config, observer: observer)
        observer.attach(self)
        loadAppearanceFromSettings()
        refreshFromClient()
        refreshPlugins()
        applyConfiguredProxy()
        client.notifyPluginAppEvent(event: "start")
    }

    // MARK: - Настройки, темы, tg-ws-proxy

    /// Режим тёмной темы для .preferredColorScheme (nil = системный).
    var colorScheme: ColorScheme? {
        switch darkMode {
        case .light: return .light
        case .dark: return .dark
        case .system: return nil
        }
    }

    /// Загружает темы и параметры внешнего вида из Rust.
    private func loadAppearanceFromSettings() {
        RustgramAppearance.load(from: settings)
        themes = settings.themes()
        darkMode = settings.appearance().darkMode
        // Первый запуск: берём тему из Rust-конфига. Дальше источник истины —
        // выбор пользователя (@AppStorage); он синхронизируется в Rust при
        // каждом изменении (setAppearanceSetting).
        if UserDefaults.standard.string(forKey: "rustgramAppearance") == nil {
            let raw: String
            switch settings.appearance().theme {
            case .materialYou: raw = "material-you"
            case .nothingUi: raw = "nothing-ui"
            case .liquidMorph: raw = "liquid-morph"
            }
            UserDefaults.standard.set(raw, forKey: "rustgramAppearance")
        }
    }

    /// Сохраняет внешний вид в Rust и применяет мгновенно (без рестарта).
    func setAppearanceSetting(_ theme: RustgramAppearance,
                              darkMode: UiDarkMode,
                              accentIntensity: Double,
                              animations: Bool) {
        self.darkMode = darkMode
        let uiTheme: UiThemeId
        switch theme {
        case .materialYou: uiTheme = .materialYou
        case .nothingUi: uiTheme = .nothingUi
        case .liquidMorph: uiTheme = .liquidMorph
        }
        let current = settings.appearance()
        settings.setAppearance(value: UiAppearanceSettings(
            theme: uiTheme,
            darkMode: darkMode,
            accentOverride: current.accentOverride,
            cornerRadiusOverride: current.cornerRadiusOverride,
            accentIntensity: accentIntensity,
            animations: animations,
            transparency: false
        ))
        RustgramAppearance.animationsEnabled = animations
        RustgramAppearance.accentIntensity = min(max(accentIntensity, 0), 1)
        objectWillChange.send()
    }

    /// Производительность: уровень журнала, кеш сообщений, бюджет плагинов.
    func savePerformance(logLevel: UiLogLevel, cacheMessages: UInt32, pluginBudget: UInt32) {
        settings.setPerformance(value: UiPerformanceSettings(
            logLevel: logLevel,
            cacheMaxMessagesPerChat: cacheMessages,
            pluginStepBudget: pluginBudget
        ))
    }

    // MARK: tg-ws-proxy (встроенный WebSocket-мост к TDLib)

    var networkSettings: UiNetworkSettings { settings.network() }

    /// Сохраняет сетевые настройки и (пере)запускает/останавливает мост.
    func saveNetworkAndApplyProxy(enabled: Bool,
                                   bind: String,
                                   heartbeatSecs: UInt32,
                                   maxSessions: UInt32,
                                   token: String) {
        proxyApplyQueue.async { [weak self] in
            guard let self else { return }
            self.settings.setNetwork(value: UiNetworkSettings(
                wsProxyEnabled: enabled,
                wsProxyBind: bind,
                wsProxyHeartbeatSecs: heartbeatSecs,
                wsProxyMaxSessions: maxSessions,
                wsProxyAuthToken: token
            ))
            self.wsProxy.stop()
            var startError: String?
            if enabled {
                startError = self.wsProxy.start(bind: bind,
                                                heartbeatSecs: heartbeatSecs,
                                                maxSessions: maxSessions,
                                                authToken: token)
            }
            let status = self.wsProxy.status()
            DispatchQueue.main.async { [weak self] in
                guard let self else { return }
                if let startError {
                    self.alert = "tg-ws-proxy: \(startError)"
                }
                self.wsProxyStatus = status
            }
        }
    }

    func refreshWsProxyStatus() {
        let proxy = wsProxy
        proxyApplyQueue.async { [weak self] in
            let status = proxy.status()
            DispatchQueue.main.async { [weak self] in
                self?.wsProxyStatus = status
            }
        }
    }

    private func applyConfiguredProxy() {
        let network = settings.network()
        guard network.wsProxyEnabled else { return }
        saveNetworkAndApplyProxy(
            enabled: true,
            bind: network.wsProxyBind,
            heartbeatSecs: network.wsProxyHeartbeatSecs,
            maxSessions: network.wsProxyMaxSessions,
            token: network.wsProxyAuthToken
        )
    }

    func handleWsProxyScenePhase(_ phase: ScenePhase) {
        // iOS приостанавливает фоновые сокеты: при возврате обновляем статус.
        if phase == .active { refreshWsProxyStatus() }
    }

    deinit {
        client.notifyPluginAppEvent(event: "stop")
        client.close()
    }

    var needsCredentials: Bool {
        AppConfiguration.apiId == 0 || AppConfiguration.apiHash.isEmpty
    }

    /// Топик текущей переписки; 0 — обычный чат.
    private var activeTopicId: Int32 {
        activeTopic?.id ?? 0
    }

    // MARK: - События из Rust (выполняются на главном потоке)

    fileprivate func applyAuthorizationState(_ state: AuthState, hint: String) {
        submitTimeout?.cancel()
        submitTimeout = nil
        isSubmitting = false
        authState = state
        authHint = hint

        if state == .ready {
            chats = client.chats()
            refreshChatPagination()
            me = client.me()
        } else {
            chats = []
            hasMoreMainChats = true
            hasMoreArchivedChats = true
            isLoadingMainChats = false
            isLoadingArchivedChats = false
            contacts = []
            publicSearchResults = []
            isSearchingPublicChats = false
            createdChat = nil
            createdGroupChat = nil
            me = nil
            activeChat = nil
            activeTopic = nil
            topics = []
            messages = []
            searchResults = []
            pinnedMessage = nil
            gifts = []
            receivedGifts = []
            callHistory = []
            isLoadingCallHistory = false
            hasMoreCallHistory = false
            hasLoadedCallHistory = false
            callHistoryFilter = nil
            replyToMessage = nil
            editingMessage = nil
            hasMoreHistory = false
            hasMoreTopics = false
            isLoadingHistory = false
        }
    }

    fileprivate func applyChatsChanged() {
        chats = client.chats()
        refreshChatPagination()
        me = client.me()
        gifts = client.gifts()
        receivedGifts = client.receivedGifts()
        contacts = client.contacts()
        publicSearchResults = client.publicSearchResults()
        isSearchingPublicChats = client.isSearchingPublicChats()
        if let activeChat {
            self.activeChat = chats.first { $0.id == activeChat.id }
                ?? publicSearchResults.first { $0.id == activeChat.id }
                ?? activeChat
        }
    }

    fileprivate func applyMessagesChanged(_ chatId: Int64) {
        guard let chat = activeChat, chat.id == chatId else { return }
        isLoadingHistory = false
        let topicId = activeTopicId
        messages = client.messages(
            chatId: chat.id,
            topicId: topicId,
            limit: UInt32(messageLimit)
        )
        hasMoreHistory = client.hasMoreHistory(chatId: chat.id, topicId: topicId)
        if !searchQuery.trimmingCharacters(in: .whitespacesAndNewlines).isEmpty {
            searchResults = client.searchResults()
        } else {
            searchResults = []
        }
        pinnedMessage = client.pinnedMessage(chatId: chat.id)
    }

    fileprivate func applyTopicsChanged(_ chatId: Int64) {
        guard let chat = activeChat, chat.id == chatId else { return }
        topics = client.topics(chatId: chatId)
        hasMoreTopics = client.hasMoreTopics(chatId: chatId)
    }

    fileprivate func applyError(_ message: String) {
        submitTimeout?.cancel()
        submitTimeout = nil
        isSubmitting = false
        alert = message
    }

    // MARK: - Действия

    func submitAuthorization() {
        guard !isSubmitting else { return }
        let value = authInput.trimmingCharacters(in: .whitespacesAndNewlines)
        guard !value.isEmpty else { return }

        guard client.submitAuthorizationInput(input: value) else { return }
        authInput = ""
        isSubmitting = true

        scheduleSubmitTimeout()
    }

    /// Повторить текущий шаг авторизации, не пересоздавая TDLib.
    func retryAuthorization() {
        submitTimeout?.cancel()
        submitTimeout = nil
        isSubmitting = false
        client.retryAuthorization()
    }

    /// Полностью пересоздать TDLib-клиент. Нужно только если он закрыт
    /// или безнадёжно завис; обычная авторизация этого не требует.
    func restart() {
        // Защита от серии перезапусков: каждый новый запуск TDLib не должен
        // превращаться в поток новых сессий.
        let now = Date()
        guard authState != .ready, now.timeIntervalSince(lastRestart) >= 5 else { return }
        lastRestart = now

        submitTimeout?.cancel()
        submitTimeout = nil
        isSubmitting = false
        authInput = ""
        alert = nil

        client.close()
        client = TelegramClient(config: AppConfiguration.load(), observer: observer)

        authState = .waitTdlibParameters
        authHint = ""
        chats = []
        messages = []
        topics = []
        activeChat = nil
        activeTopic = nil
        me = nil
        messageLimit = 100
        isLoadingHistory = false
        hasMoreHistory = false
        hasMoreTopics = false
        refreshFromClient()
    }

    private func scheduleSubmitTimeout() {
        submitTimeout?.cancel()
        let work = DispatchWorkItem { [weak self] in
            guard let self, self.isSubmitting else { return }
            self.isSubmitting = false
            self.alert = "Telegram не ответил. Проверьте интернет и попробуйте ещё раз."
        }
        submitTimeout = work
        DispatchQueue.main.asyncAfter(deadline: .now() + 25, execute: work)
    }

    /// Открыть обычный чат. Для форум-группы сначала используйте `openTopics`.
    func selectChat(_ chat: ChatInfo, topic: TopicInfo? = nil) {
        if let activeChat {
            client.searchChatMessages(
                chatId: activeChat.id,
                topicId: activeTopicId,
                query: ""
            )
        }
        activeChat = chat
        activeTopic = topic
        messageLimit = 100
        isLoadingHistory = false
        replyToMessage = nil
        editingMessage = nil
        searchQuery = ""
        searchResults = []
        pinnedMessage = client.pinnedMessage(chatId: chat.id)
        let topicId = topic?.id ?? 0
        messages = client.messages(
            chatId: chat.id,
            topicId: topicId,
            limit: UInt32(messageLimit)
        )
        hasMoreHistory = client.hasMoreHistory(chatId: chat.id, topicId: topicId)
        client.openChat(chatId: chat.id, topicId: topicId)
        client.requestPinnedMessage(chatId: chat.id)
    }

    /// Открыть список топиков форум-группы.
    func openTopics(for chat: ChatInfo) {
        if activeChat?.id != chat.id {
            activeChat = chat
            activeTopic = nil
            messageLimit = 100
            messages = []
            hasMoreHistory = false
            pinnedMessage = nil
        }
        topics = client.topics(chatId: chat.id)
        hasMoreTopics = client.hasMoreTopics(chatId: chat.id)
        client.loadTopics(chatId: chat.id)
    }

    func closeChat() {
        if let activeChat {
            client.searchChatMessages(
                chatId: activeChat.id,
                topicId: activeTopicId,
                query: ""
            )
        }
        activeChat = nil
        activeTopic = nil
        messages = []
        messageLimit = 100
        isLoadingHistory = false
        hasMoreHistory = false
        replyToMessage = nil
        editingMessage = nil
        searchQuery = ""
        searchResults = []
        pinnedMessage = nil
    }

    func sendMessage() {
        guard let chat = activeChat else { return }
        let text = messageInput.trimmingCharacters(in: .whitespacesAndNewlines)
        guard !text.isEmpty else { return }
        let topicId = activeTopicId
        let replyId = replyToMessage?.id ?? 0
        if let editing = editingMessage, editing.id > 0 {
            guard client.sendOrEditMessage(
                chatId: chat.id,
                topicId: topicId,
                text: text,
                replyToMessageId: 0,
                editMessageId: editing.id
            ) else { return }
        } else {
            // Плагины exteraGram могут изменить текст или отменить отправку.
            let decision = processOutgoing(text, chatId: chat.id, topicId: topicId)
            guard !decision.cancelled else { return }
            guard client.sendOrEditMessage(
                chatId: chat.id,
                topicId: topicId,
                text: decision.text,
                replyToMessageId: replyId,
                editMessageId: 0
            ) else { return }
        }
        messageInput = ""
        replyToMessage = nil
        editingMessage = nil
        messages = client.messages(
            chatId: chat.id,
            topicId: topicId,
            limit: UInt32(messageLimit)
        )
    }

    /// Прогоняет текст через хуки плагинов; показывает ошибку при отмене.
    private func processOutgoing(_ text: String, chatId: Int64, topicId: Int32) -> OutgoingMessageDecision {
        guard pluginsEngineEnabled else {
            return OutgoingMessageDecision(cancelled: false, text: text, notice: nil)
        }
        let decision = client.processOutgoingMessage(
            chatId: chatId,
            topicId: topicId,
            text: text
        )
        if decision.cancelled {
            alert = decision.notice ?? "Плагин отменил отправку сообщения."
        }
        refreshPlugins()
        return decision
    }

    func beginReply(_ message: MessageInfo) {
        editingMessage = nil
        replyToMessage = message
    }

    func beginEdit(_ message: MessageInfo) {
        guard message.isOutgoing, message.kind == .text, message.id > 0 else { return }
        replyToMessage = nil
        editingMessage = message
        messageInput = message.text
    }

    func cancelComposeAction() {
        let wasEditing = editingMessage != nil
        replyToMessage = nil
        editingMessage = nil
        if wasEditing { messageInput = "" }
    }

    func deleteMessage(_ message: MessageInfo, revoke: Bool = true) {
        guard let chat = activeChat, message.id > 0 else { return }
        client.deleteMessages(chatId: chat.id, messageIds: [message.id], revoke: revoke)
    }

    func resendMessage(_ message: MessageInfo) {
        guard let chat = activeChat, message.isFailed, message.canRetry else { return }
        client.resendMessage(chatId: chat.id, messageId: message.id)
    }

    func forwardMessage(_ message: MessageInfo, toChatId: Int64, toTopicId: Int32 = 0) {
        guard message.chatId != 0, message.id > 0 else { return }
        client.forwardMessages(
            toChatId: toChatId,
            toTopicId: toTopicId,
            fromChatId: message.chatId,
            messageIds: [message.id]
        )
    }

    func toggleReaction(_ emoji: String, for message: MessageInfo) {
        guard let chat = activeChat, message.id > 0 else { return }
        client.toggleReaction(chatId: chat.id, messageId: message.id, emoji: emoji)
    }

    func setMessagePinned(_ message: MessageInfo, isPinned: Bool) {
        guard let chat = activeChat, message.id > 0 else { return }
        client.setMessagePinned(chatId: chat.id, messageId: message.id, isPinned: isPinned)
    }

    func searchMessages() {
        guard let chat = activeChat else { return }
        let query = searchQuery.trimmingCharacters(in: .whitespacesAndNewlines)
        guard !query.isEmpty else {
            client.searchChatMessages(chatId: chat.id, topicId: activeTopicId, query: "")
            searchResults = []
            return
        }
        client.searchChatMessages(chatId: chat.id, topicId: activeTopicId, query: query)
    }

    func clearSearch() {
        if let activeChat {
            client.searchChatMessages(
                chatId: activeChat.id,
                topicId: activeTopicId,
                query: ""
            )
        }
        searchQuery = ""
        searchResults = []
    }

    // MARK: - Медиа

    func sendPhoto(data: Data) {
        // PhotosPicker может вернуть HEIC/HEIF с расширением .jpg. TDLib
        // надёжно отправляет только валидный JPEG, поэтому перекодируем.
        if let jpeg = Self.normalizedJPEG(from: data) {
            sendMedia(data: jpeg, kind: .photo, fileExtension: "jpg")
            return
        }
        // Fallback: если не удалось декодировать как изображение, отправим как файл.
        guard !data.isEmpty else {
            alert = "Не удалось подготовить фото к отправке."
            return
        }
        let ext = Self.detectImageExtension(from: data) ?? "jpg"
        sendMedia(data: data, kind: ext == "gif" ? .document : .photo, fileExtension: ext)
    }

    func sendVideo(data: Data, fileExtension: String = "mov") {
        sendMedia(data: data, kind: .video, fileExtension: fileExtension)
    }

    func sendVideoFile(at url: URL, fileExtension: String = "mov") {
        guard let chat = activeChat else { return }
        let caption = messageInput.trimmingCharacters(in: .whitespacesAndNewlines)
        let topicId = activeTopicId
        let ext = fileExtension.isEmpty ? "mov" : fileExtension
        guard let destination = outgoingFileURL(name: "media-\(UUID().uuidString).\(ext)") else {
            alert = "Не удалось подготовить видео к отправке."
            return
        }
        do {
            if FileManager.default.fileExists(atPath: destination.path) {
                try FileManager.default.removeItem(at: destination)
            }
            // File may be in a temp location owned by picker; copy it.
            try FileManager.default.copyItem(at: url, to: destination)
        } catch {
            // Fallback to reading data.
            do {
                let data = try Data(contentsOf: url)
                try data.write(to: destination, options: .atomic)
            } catch {
                alert = "Не удалось подготовить видео: \(error.localizedDescription)"
                return
            }
        }

        guard let finalCaption = processMediaCaption(caption, chatId: chat.id, topicId: topicId) else {
            try? FileManager.default.removeItem(at: destination)
            return
        }
        let replyId = replyToMessage?.id ?? 0
        messageInput = ""
        replyToMessage = nil
        client.sendVideo(
            chatId: chat.id,
            topicId: topicId,
            path: destination.path,
            caption: finalCaption,
            replyToMessageId: replyId
        )
        messages = client.messages(
            chatId: chat.id,
            topicId: topicId,
            limit: UInt32(messageLimit)
        )
    }

    func sendDocument(at url: URL) {
        guard let chat = activeChat else { return }
        let caption = messageInput.trimmingCharacters(in: .whitespacesAndNewlines)
        let topicId = activeTopicId

        let accessed = url.startAccessingSecurityScopedResource()
        defer {
            if accessed { url.stopAccessingSecurityScopedResource() }
        }

        let extensionPart = url.pathExtension.isEmpty ? "" : ".\(url.pathExtension)"
        guard let destination = outgoingFileURL(
            name: "document-\(UUID().uuidString)\(extensionPart)"
        ) else {
            alert = "Не удалось подготовить файл к отправке."
            return
        }

        do {
            try FileManager.default.copyItem(at: url, to: destination)
        } catch {
            alert = "Не удалось прочитать файл: \(error.localizedDescription)"
            return
        }

        guard let finalCaption = processMediaCaption(caption, chatId: chat.id, topicId: topicId) else {
            try? FileManager.default.removeItem(at: destination)
            return
        }
        let replyId = replyToMessage?.id ?? 0
        messageInput = ""
        replyToMessage = nil
        client.sendDocument(
            chatId: chat.id,
            topicId: topicId,
            path: destination.path,
            caption: finalCaption,
            replyToMessageId: replyId
        )
        messages = client.messages(
            chatId: chat.id,
            topicId: topicId,
            limit: UInt32(messageLimit)
        )
    }

    private func sendMedia(data: Data, kind: MessageKind, fileExtension: String) {
        guard let chat = activeChat else { return }
        let caption = messageInput.trimmingCharacters(in: .whitespacesAndNewlines)
        let topicId = activeTopicId
        guard let destination = outgoingFileURL(
            name: "media-\(UUID().uuidString).\(fileExtension)"
        ) else {
            alert = "Не удалось подготовить файл к отправке."
            return
        }

        do {
            try data.write(to: destination, options: .atomic)
        } catch {
            alert = "Не удалось сохранить файл: \(error.localizedDescription)"
            return
        }

        guard let finalCaption = processMediaCaption(caption, chatId: chat.id, topicId: topicId) else {
            try? FileManager.default.removeItem(at: destination)
            return
        }
        let replyId = replyToMessage?.id ?? 0
        messageInput = ""
        replyToMessage = nil
        switch kind {
        case .photo:
            client.sendPhoto(
                chatId: chat.id,
                topicId: topicId,
                path: destination.path,
                caption: finalCaption,
                replyToMessageId: replyId
            )
        case .video:
            client.sendVideo(
                chatId: chat.id,
                topicId: topicId,
                path: destination.path,
                caption: finalCaption,
                replyToMessageId: replyId
            )
        default:
            client.sendDocument(
                chatId: chat.id,
                topicId: topicId,
                path: destination.path,
                caption: finalCaption,
                replyToMessageId: replyId
            )
        }
        messages = client.messages(
            chatId: chat.id,
            topicId: topicId,
            limit: UInt32(messageLimit)
        )
    }

    private func processMediaCaption(
        _ caption: String,
        chatId: Int64,
        topicId: Int32
    ) -> String? {
        guard !caption.isEmpty else { return "" }
        let decision = processOutgoing(caption, chatId: chatId, topicId: topicId)
        return decision.cancelled ? nil : decision.text
    }

    private static func detectImageExtension(from data: Data) -> String? {
        let bytes = [UInt8](data.prefix(12))
        if bytes.starts(with: [0xFF, 0xD8, 0xFF]) { return "jpg" }
        if bytes.starts(with: [0x89, 0x50, 0x4E, 0x47]) { return "png" }
        if bytes.starts(with: [0x47, 0x49, 0x46, 0x38]) { return "gif" }
        if bytes.count >= 12,
           bytes[4] == 0x66, bytes[5] == 0x74, bytes[6] == 0x79, bytes[7] == 0x70,
           bytes[8] == 0x68, bytes[9] == 0x65, bytes[10] == 0x69, bytes[11] == 0x63 {
            return "heic"
        }
        if bytes.count >= 12,
           bytes[4] == 0x66, bytes[5] == 0x74, bytes[6] == 0x79, bytes[7] == 0x70 {
            return "heif"
        }
        if bytes.starts(with: [0x52, 0x49, 0x46, 0x46]) && data.count >= 12 {
            let webp = [UInt8](data.dropFirst(8).prefix(4))
            if webp == [0x57, 0x45, 0x42, 0x50] { return "webp" }
        }
        return nil
    }

    /// Перекодирует любое поддерживаемое iOS изображение в JPEG, уменьшает
    /// слишком большие снимки и убирает HEIC-контейнер, который TDLib не
    /// всегда распознаёт по расширению.
    private static func normalizedJPEG(from data: Data) -> Data? {
        guard let image = UIImage(data: data) else { return nil }

        let maxSide: CGFloat = 4096
        let source = image.size
        guard source.width > 0, source.height > 0 else { return nil }
        let longest = max(source.width, source.height)
        let scale = longest > maxSide ? maxSide / longest : 1
        let target = CGSize(
            width: max(1, (source.width * scale).rounded()),
            height: max(1, (source.height * scale).rounded())
        )

        let format = UIGraphicsImageRendererFormat.default()
        format.scale = 1
        format.opaque = true
        let renderer = UIGraphicsImageRenderer(size: target, format: format)
        let flattened = renderer.image { context in
            UIColor.white.setFill()
            context.fill(CGRect(origin: .zero, size: target))
            image.draw(in: CGRect(origin: .zero, size: target))
        }

        var quality: CGFloat = 0.9
        guard var jpeg = flattened.jpegData(compressionQuality: quality) else {
            return nil
        }
        while jpeg.count > 10 * 1024 * 1024 && quality > 0.4 {
            quality -= 0.1
            jpeg = flattened.jpegData(compressionQuality: quality) ?? jpeg
        }
        return jpeg
    }

    /// TDLib читает файл асинхронно, поэтому временный файл нельзя удалять
    /// сразу после sendMessage. Чистим только старые файлы при запуске.
    private func outgoingFileURL(name: String) -> URL? {
        let manager = FileManager.default
        let directory = manager.temporaryDirectory
            .appendingPathComponent("RustgramOutgoing", isDirectory: true)
        do {
            try manager.createDirectory(
                at: directory,
                withIntermediateDirectories: true
            )
            if let old = try? manager.contentsOfDirectory(
                at: directory,
                includingPropertiesForKeys: [.contentModificationDateKey]
            ) {
                let cutoff = Date().addingTimeInterval(-24 * 60 * 60)
                for file in old {
                    let date = (try? file.resourceValues(
                        forKeys: [.contentModificationDateKey]
                    ).contentModificationDate) ?? .distantPast
                    if date < cutoff {
                        try? manager.removeItem(at: file)
                    }
                }
            }
        } catch {
            return nil
        }
        return directory.appendingPathComponent(name)
    }

    func loadMoreChats() {
        client.loadChats()
        refreshChatPagination()
    }

    func loadArchivedChats() {
        client.loadArchivedChats()
        refreshChatPagination()
    }

    private func refreshChatPagination() {
        hasMoreMainChats = client.hasMoreChats(archived: false)
        hasMoreArchivedChats = client.hasMoreChats(archived: true)
        isLoadingMainChats = client.isLoadingChats(archived: false)
        isLoadingArchivedChats = client.isLoadingChats(archived: true)
    }

    func setChatArchived(_ chat: ChatInfo, archived: Bool) {
        client.setChatArchived(chatId: chat.id, archived: archived)
    }

    func setChatPinned(_ chat: ChatInfo, isPinned: Bool) {
        client.setChatPinned(chatId: chat.id, isPinned: isPinned, archived: chat.isArchived)
    }

    func setChatNotificationMode(_ chat: ChatInfo, mode: ChatNotificationMode) {
        client.setChatNotificationMode(chatId: chat.id, mode: mode)
    }

    func deleteChatHistory(_ chat: ChatInfo, revoke: Bool) {
        client.deleteChatHistory(chatId: chat.id, revoke: revoke)
    }

    func leaveChat(_ chat: ChatInfo) {
        client.leaveChat(chatId: chat.id)
    }

    func addChatMembers(_ chat: ChatInfo, userIds: [Int64]) {
        client.addChatMembers(chatId: chat.id, userIds: userIds)
    }

    func loadChatInvitePermissions(_ chat: ChatInfo) {
        client.loadChatInvitePermissions(chatId: chat.id)
    }

    func toggleChatRead(_ chat: ChatInfo) {
        client.toggleChatRead(chatId: chat.id)
    }

    var mainChats: [ChatInfo] {
        chats.filter { !$0.isArchived && $0.order != 0 }
    }

    var archivedChats: [ChatInfo] {
        chats.filter { $0.isArchived }
    }

    func loadGifts() {
        client.loadAvailableGifts()
        gifts = client.gifts()
    }

    func loadReceivedGifts() {
        client.loadReceivedGifts()
        receivedGifts = client.receivedGifts()
    }

    func loadCallHistory(onlyMissed: Bool) {
        guard callHistoryFilter != onlyMissed || !hasLoadedCallHistory else { return }
        callHistoryFilter = onlyMissed
        client.loadCallHistory(onlyMissed: onlyMissed)
        applyCallsChanged()
    }

    func loadMoreCallHistory() {
        guard hasMoreCallHistory, !isLoadingCallHistory else { return }
        client.loadMoreCallHistory()
        applyCallsChanged()
    }

    func refreshCallHistory() {
        guard let callHistoryFilter else { return }
        client.refreshCallHistory(onlyMissed: callHistoryFilter)
        applyCallsChanged()
    }

    func callChat(for call: CallInfo) -> ChatInfo? {
        chats.first { $0.id == call.chatId }
    }

    fileprivate func applyCallsChanged() {
        callHistory = client.callHistory()
        isLoadingCallHistory = client.callHistoryIsLoading()
        hasMoreCallHistory = client.callHistoryHasMore()
        hasLoadedCallHistory = !isLoadingCallHistory
    }

    func loadContacts() {
        client.loadContacts()
        contacts = client.contacts()
    }

    func searchContacts(query: String, excludingUserId: Int64 = 0) -> [UserInfo] {
        client.searchContacts(query: query, excludedUserId: excludingUserId)
    }

    func searchChats(query: String) -> [ChatInfo] {
        client.searchChats(query: query)
    }

    func openPrivateChat(userId: Int64) {
        createdChat = nil
        client.createPrivateChat(userId: userId)
    }

    func createBasicGroupChat(title: String, userIds: [Int64]) {
        createdGroupChat = nil
        client.createBasicGroupChat(title: title, userIds: userIds)
    }

    func searchPublicChats(query: String) {
        client.searchPublicChats(query: query)
        publicSearchResults = client.publicSearchResults()
        isSearchingPublicChats = client.isSearchingPublicChats()
    }

    fileprivate func applyChatCreated(_ chat: ChatInfo) {
        createdChat = chat
    }

    fileprivate func applyGroupChatCreated(_ chat: ChatInfo) {
        createdGroupChat = chat
    }

    func sendGift(giftId: Int64, userId: Int64) {
        client.sendGift(giftId: giftId, userId: userId)
    }

    /// Бесконечная прокрутка вверх: догружает предыдущую страницу истории.
    func loadMoreMessages() {
        guard let chat = activeChat,
              let first = messages.first,
              first.id > 0,
              !isLoadingHistory,
              hasMoreHistory
        else { return }
        isLoadingHistory = true
        // Показываем и уже загруженное, и новую страницу из кеша.
        messageLimit += 100
        client.loadHistory(
            chatId: chat.id,
            topicId: activeTopicId,
            fromMessageId: first.id
        )
    }

    func loadMoreTopics() {
        guard let chat = activeChat, chat.isForum, hasMoreTopics else { return }
        client.loadTopics(chatId: chat.id)
    }

    func refreshProfile() {
        client.refreshMe()
        me = client.me()
    }

    func updateProfileName(firstName: String, lastName: String) {
        let first = firstName.trimmingCharacters(in: .whitespacesAndNewlines)
        let last = lastName.trimmingCharacters(in: .whitespacesAndNewlines)
        guard !first.isEmpty else {
            alert = "Имя не может быть пустым."
            return
        }
        client.setName(firstName: first, lastName: last)
    }

    func updateUsername(_ username: String) {
        let value = username
            .trimmingCharacters(in: .whitespacesAndNewlines)
            .replacingOccurrences(of: "@", with: "")
        client.setUsername(username: value)
    }

    func updateBio(_ bio: String) {
        client.setBio(bio: bio.trimmingCharacters(in: .whitespacesAndNewlines))
    }

    func updateProfilePhoto(data: Data) {
        guard let jpeg = Self.normalizedJPEG(from: data) else {
            alert = "Не удалось подготовить фото профиля."
            return
        }
        guard let destination = outgoingFileURL(
            name: "profile-\(UUID().uuidString).jpg"
        ) else {
            alert = "Не удалось подготовить файл фото."
            return
        }
        do {
            try jpeg.write(to: destination, options: .atomic)
        } catch {
            alert = "Не удалось сохранить фото: \(error.localizedDescription)"
            return
        }
        client.setProfilePhoto(path: destination.path)
    }

    func logout() {
        submitTimeout?.cancel()
        submitTimeout = nil
        isSubmitting = false
        authInput = ""
        client.logout()
        searchQuery = ""
        searchResults = []
        publicSearchResults = []
        isSearchingPublicChats = false
        contacts = []
        createdChat = nil
        createdGroupChat = nil
        pinnedMessage = nil
        gifts = []
        receivedGifts = []
        replyToMessage = nil
        editingMessage = nil
        activeChat = nil
        activeTopic = nil
        topics = []
        messages = []
        chats = []
        me = nil
        messageLimit = 100
        isLoadingHistory = false
        hasMoreHistory = false
        hasMoreTopics = false
    }

    private func refreshFromClient() {
        authState = client.authorizationState()
        authHint = client.authorizationHint()
        chats = client.chats()
        refreshChatPagination()
        me = client.me()
    }

    // MARK: - Плагины exteraGram

    /// Обновляет список плагинов и их пункты меню.
    func refreshPlugins() {
        plugins = client.pluginsList()
        pluginsEngineEnabled = client.pluginsEngineEnabled()
        pluginMenuItems = client.pluginMenuItems()
    }

    func setPluginsEngine(_ enabled: Bool) {
        client.setPluginsEngineEnabled(enabled: enabled)
        refreshPlugins()
    }

    /// Устанавливает .plugin файл из «Файлов»/поделиться.
    func installPlugin(at url: URL) {
        let accessed = url.startAccessingSecurityScopedResource()
        defer {
            if accessed { url.stopAccessingSecurityScopedResource() }
        }
        let filename = url.lastPathComponent
        do {
            let data = try Data(contentsOf: url)
            let result = client.installPlugin(filename: filename, data: data)
            if result.ok {
                refreshPlugins()
            } else {
                alert = result.error ?? "Не удалось установить плагин."
            }
        } catch {
            alert = "Не удалось прочитать файл плагина: \(error.localizedDescription)"
        }
    }

    func enablePlugin(_ id: String) {
        client.enablePlugin(id: id)
        refreshPlugins()
    }

    func disablePlugin(_ id: String) {
        client.disablePlugin(id: id)
        refreshPlugins()
    }

    func removePlugin(_ id: String) {
        client.removePlugin(id: id)
        refreshPlugins()
    }

    func pluginSettings(for id: String) -> [PluginSettingsRow] {
        client.pluginSettings(id: id)
    }

    func setPluginSettingBool(_ id: String, key: String, value: Bool) {
        client.setPluginSettingBool(id: id, key: key, value: value)
    }

    func setPluginSettingInt(_ id: String, key: String, value: Int64) {
        client.setPluginSettingInt(id: id, key: key, value: value)
    }

    func setPluginSettingText(_ id: String, key: String, value: String) {
        client.setPluginSettingText(id: id, key: key, value: value)
    }

    func loadPluginLogs(_ id: String) {
        pluginLogs = client.pluginLogs(id: id)
    }

    /// Вызвать обработчик пункта меню плагина для сообщения или чата.
    func invokePluginMenuItem(_ item: PluginMenuItem, message: MessageInfo?) {
        guard let chat = activeChat else { return }
        client.invokePluginMenuItem(
            pluginId: item.pluginId,
            itemId: item.itemId,
            chatId: chat.id,
            messageId: message?.id ?? 0,
            messageText: message?.text ?? "",
            senderName: message?.senderName ?? ""
        )
        refreshPlugins()
    }

    var pluginMessageMenuItems: [PluginMenuItem] {
        pluginMenuItems.filter { $0.menu == "message" }
    }

    var pluginChatMenuItems: [PluginMenuItem] {
        pluginMenuItems.filter { $0.menu == "chat" }
    }

    // MARK: - События приложения (плагины AppEvent)

    func handleScenePhase(_ phase: ScenePhase) {
        switch phase {
        case .active:
            client.notifyPluginAppEvent(event: "resume")
        case .background:
            client.notifyPluginAppEvent(event: "pause")
        case .inactive:
            break
        @unknown default:
            break
        }
    }
}

private enum ClientEvent {
    case authorization(AuthState, String)
    case chats
    case privateChatCreated(ChatInfo)
    case groupChatCreated(ChatInfo)
    case messages(Int64)
    case topics(Int64)
    case calls
    case error(String)
}

/// Наблюдатель не удерживает `AppModel` сильно, иначе Swift-объект,
/// хранящийся в UniFFI-handle map, создаст цикл и `deinit` не вызовется.
private final class WeakClientObserver: ClientObserver, @unchecked Sendable {
    private let lock = NSLock()
    private weak var model: AppModel?
    private var pending: [ClientEvent] = []

    func attach(_ model: AppModel) {
        lock.lock()
        self.model = model
        let buffered = pending
        pending.removeAll()
        lock.unlock()

        for event in buffered {
            deliver(event)
        }
    }

    func onAuthorizationState(state: AuthState, hint: String) {
        deliver(.authorization(state, hint))
    }

    func onChatsChanged() {
        deliver(.chats)
    }

    func onPrivateChatCreated(chat: ChatInfo) {
        deliver(.privateChatCreated(chat))
    }

    func onGroupChatCreated(chat: ChatInfo) {
        deliver(.groupChatCreated(chat))
    }

    func onMessagesChanged(chatId: Int64) {
        deliver(.messages(chatId))
    }

    func onTopicsChanged(chatId: Int64) {
        deliver(.topics(chatId))
    }

    func onCallsChanged() {
        deliver(.calls)
    }

    func onError(message: String) {
        deliver(.error(message))
    }

    private func deliver(_ event: ClientEvent) {
        lock.lock()
        let target = model
        if target == nil {
            pending.append(event)
        }
        lock.unlock()

        guard let target else { return }
        DispatchQueue.main.async { [weak target] in
            guard let target else { return }
            switch event {
            case let .authorization(state, hint):
                target.applyAuthorizationState(state, hint: hint)
            case .chats:
                target.applyChatsChanged()
            case let .privateChatCreated(chat):
                target.applyChatCreated(chat)
            case let .groupChatCreated(chat):
                target.applyGroupChatCreated(chat)
            case let .messages(chatId):
                target.applyMessagesChanged(chatId)
            case let .topics(chatId):
                target.applyTopicsChanged(chatId)
            case .calls:
                target.applyCallsChanged()
            case let .error(message):
                target.applyError(message)
            }
        }
    }
}

enum AppConfiguration {
    /// Заполните Telegram-Config.plist реальными api_id/api_hash (my.telegram.org).
    /// Файл с настоящими ключами не должен попадать в git.
    static var apiId: Int32 {
        (dictionary?["API_ID"] as? NSNumber)?.int32Value ?? 0
    }

    static var apiHash: String {
        dictionary?["API_HASH"] as? String ?? ""
    }

    static func load() -> ClientConfig {
        let support = FileManager.default.urls(
            for: .applicationSupportDirectory, in: .userDomainMask
        ).first ?? URL(fileURLWithPath: NSTemporaryDirectory())
        let database = support.appendingPathComponent("rustgram-db", isDirectory: true)
        try? FileManager.default.createDirectory(at: database, withIntermediateDirectories: true)

        // Плагины exteraGram живут рядом с базой: sources/<id>.py + index.json.
        let plugins = support.appendingPathComponent("rustgram-plugins", isDirectory: true)
        try? FileManager.default.createDirectory(at: plugins, withIntermediateDirectories: true)

        return ClientConfig(
            apiId: apiId,
            apiHash: apiHash,
            databaseDirectory: database.path,
            pluginsDirectory: plugins.path,
            systemLanguageCode: Locale.current.language.languageCode?.identifier ?? "en",
            deviceModel: deviceModel,
            systemVersion: "\(UIDevice.current.systemName) \(UIDevice.current.systemVersion)",
            applicationVersion: Bundle.main.object(forInfoDictionaryKey: "CFBundleShortVersionString") as? String ?? "1.0"
        )
    }

    /// Идентификатор модели (например, iPhone15,2), как его присылают
    /// официальные клиенты. UIDevice.current.model возвращает только «iPhone».
    private static var deviceModel: String {
        var info = utsname()
        uname(&info)
        let identifier = Mirror(reflecting: info.machine).children.reduce(into: "") { result, element in
            guard let value = element.value as? Int8, value != 0 else { return }
            result += String(UnicodeScalar(UInt8(value)))
        }
        return identifier.isEmpty ? UIDevice.current.model : identifier
    }

    private static var dictionary: NSDictionary? {
        guard let url = Bundle.main.url(forResource: "Telegram-Config", withExtension: "plist")
        else { return nil }
        return NSDictionary(contentsOf: url)
    }
}
