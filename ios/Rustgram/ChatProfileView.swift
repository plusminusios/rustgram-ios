import SwiftUI

private enum ChatProfileAction: String, Identifiable {
    case deleteHistory
    case leaveGroup

    var id: String { rawValue }

    var title: String {
        switch self {
        case .deleteHistory: "Удалить переписку?"
        case .leaveGroup: "Покинуть группу?"
        }
    }
}

private extension ChatNotificationMode {
    var title: String {
        switch self {
        case .inherited: return "По умолчанию"
        case .enabled: return "Включены"
        case .muted: return "Выключены"
        }
    }
}

struct ChatProfileView: View {
    @ObservedObject var model: AppModel
    let chat: ChatInfo
    @Environment(\.dismiss) private var dismiss
    @Environment(\.rustgramAppearance) private var appearance
    @State private var showGifts = false
    @State private var showInviteMembers = false
    @State private var pendingAction: ChatProfileAction?

    private var currentChat: ChatInfo {
        model.chats.first { $0.id == chat.id }
            ?? model.publicSearchResults.first { $0.id == chat.id }
            ?? chat
    }

    var body: some View {
        List {
            Section {
                VStack(spacing: 12) {
                    Avatar(title: currentChat.title, photoPath: currentChat.photoPath, size: 96)
                    Text(currentChat.title)
                        .font(.system(.title3, design: appearance.typeDesign).bold())
                        .multilineTextAlignment(.center)
                    if currentChat.isChannel {
                        Text("Канал")
                            .font(.subheadline)
                            .foregroundStyle(.secondary)
                    } else if currentChat.isForum {
                        Text("Форум")
                            .font(.subheadline)
                            .foregroundStyle(.secondary)
                    } else {
                        Text("Чат")
                            .font(.subheadline)
                            .foregroundStyle(.secondary)
                    }
                }
                .frame(maxWidth: .infinity)
                .padding(.vertical, 8)
                .listRowBackground(Color.clear)
            }

            Section {
                NavigationLink {
                    GiftsView(model: model, recipientUserId: currentChat.userId > 0 ? currentChat.userId : nil)
                } label: {
                    Label("Подарки", systemImage: "gift")
                }
                if currentChat.userId > 0 {
                    Button {
                        model.openPrivateChat(userId: currentChat.userId)
                    } label: {
                        Label("Открыть личный чат", systemImage: "message")
                    }
                }
            }

            let notificationMode = currentChat.userId == model.me?.id ? nil : currentChat.notificationMode
            if currentChat.order != 0 || notificationMode != nil
                || currentChat.canBeDeletedOnlyForSelf || currentChat.canBeDeletedForAllUsers
                || currentChat.canLeave {
                Section("Действия") {
                    if currentChat.canLeave && currentChat.canInviteUsers {
                        Button {
                            showInviteMembers = true
                        } label: {
                            Label("Добавить участников", systemImage: "person.badge.plus")
                        }
                    }
                    if currentChat.order != 0 {
                        Button {
                            model.setChatPinned(currentChat, isPinned: !currentChat.isPinned)
                        } label: {
                            Label(
                                currentChat.isPinned ? "Открепить чат" : "Закрепить чат",
                                systemImage: currentChat.isPinned ? "pin.slash" : "pin"
                            )
                        }
                    }
                    if let notificationMode {
                        Menu {
                            ForEach([ChatNotificationMode.inherited, .enabled, .muted], id: \.self) { mode in
                                Button {
                                    model.setChatNotificationMode(currentChat, mode: mode)
                                } label: {
                                    if mode == notificationMode {
                                        Label(mode.title, systemImage: "checkmark")
                                    } else {
                                        Text(mode.title)
                                    }
                                }
                            }
                        } label: {
                            LabeledContent {
                                Text(notificationMode.title)
                            } label: {
                                Label("Уведомления", systemImage: notificationMode == .muted ? "bell.slash" : "bell")
                            }
                        }
                    }
                    if currentChat.canBeDeletedOnlyForSelf || currentChat.canBeDeletedForAllUsers {
                        Button(role: .destructive) {
                            pendingAction = .deleteHistory
                        } label: {
                            Label("Удалить переписку", systemImage: "trash")
                        }
                    }
                    if currentChat.canLeave {
                        Button(role: .destructive) {
                            pendingAction = .leaveGroup
                        } label: {
                            Label(leaveActionTitle, systemImage: "rectangle.portrait.and.arrow.right")
                        }
                    }
                }
            }

            Section("Информация") {
                LabeledContent("ID чата", value: String(currentChat.id))
                if currentChat.userId > 0 {
                    LabeledContent("ID пользователя", value: String(currentChat.userId))
                }
                if let last = currentChat.lastMessage, !last.isEmpty {
                    LabeledContent("Последнее сообщение", value: last)
                }
            }
        }
        .scrollContentBackground(.hidden)
        .background(RustgramBackdrop())
        .navigationTitle("Профиль")
        .navigationBarTitleDisplayMode(.inline)
        .rustgramNavigationSurface()
        .sheet(isPresented: $showInviteMembers) {
            NavigationStack {
                InviteMembersView(model: model, chat: currentChat)
            }
        }
        .confirmationDialog(
            pendingAction?.title ?? "Действие с чатом",
            isPresented: Binding(
                get: { pendingAction != nil },
                set: { if !$0 { pendingAction = nil } }
            ),
            titleVisibility: .visible
        ) {
            switch pendingAction {
            case .deleteHistory:
                if currentChat.canBeDeletedOnlyForSelf {
                    Button("Удалить только у меня", role: .destructive) {
                        model.deleteChatHistory(currentChat, revoke: false)
                        pendingAction = nil
                    }
                }
                if currentChat.canBeDeletedForAllUsers {
                    Button("Удалить у всех", role: .destructive) {
                        model.deleteChatHistory(currentChat, revoke: true)
                        pendingAction = nil
                    }
                }
            case .leaveGroup:
                Button(leaveActionTitle, role: .destructive) {
                    model.leaveChat(currentChat)
                    pendingAction = nil
                }
            case nil:
                EmptyView()
            }
            Button("Отмена", role: .cancel) { pendingAction = nil }
        } message: {
            switch pendingAction {
            case .deleteHistory:
                Text("Переписка будет удалена, а чат исчезнет из списка.")
            case .leaveGroup:
                Text("Вы больше не будете участником этого чата.")
            case nil:
                EmptyView()
            }
        }
        .toolbar {
            ToolbarItem(placement: .topBarTrailing) {
                Button("Закрыть") { dismiss() }
            }
        }
        .task { model.loadChatInvitePermissions(currentChat) }
    }

    private var leaveActionTitle: String {
        currentChat.isChannel ? "Покинуть канал" : "Покинуть группу"
    }
}
