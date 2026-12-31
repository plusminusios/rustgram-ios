import SwiftUI

struct ChatProfileView: View {
    @ObservedObject var model: AppModel
    let chat: ChatInfo
    @Environment(\.dismiss) private var dismiss
    @Environment(\.rustgramAppearance) private var appearance
    @State private var showGifts = false

    private var currentChat: ChatInfo {
        model.chats.first { $0.id == chat.id } ?? chat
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

            if currentChat.order != 0 {
                Section("Действия") {
                    Button {
                        model.setChatPinned(currentChat, isPinned: !currentChat.isPinned)
                    } label: {
                        Label(
                            currentChat.isPinned ? "Открепить чат" : "Закрепить чат",
                            systemImage: currentChat.isPinned ? "pin.slash" : "pin"
                        )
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
        .toolbar {
            ToolbarItem(placement: .topBarTrailing) {
                Button("Закрыть") { dismiss() }
            }
        }
    }
}
