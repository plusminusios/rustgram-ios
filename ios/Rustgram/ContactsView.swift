import SwiftUI

struct ContactsView: View {
    @ObservedObject var model: AppModel
    var embeddedInTab: Bool = false
    @Environment(\.dismiss) private var dismiss
    @State private var requestedUserId: Int64?
    @State private var openedChat: ChatInfo?
    @State private var showsChat = false
    @State private var query = ""

    private var filteredContacts: [UserInfo] {
        let filter = query.trimmingCharacters(in: .whitespacesAndNewlines)
        guard !filter.isEmpty else { return model.contacts }
        return model.contacts.filter { user in
            "\(user.firstName) \(user.lastName)".localizedCaseInsensitiveContains(filter)
                || "@\(user.username)".localizedCaseInsensitiveContains(filter)
                || user.phoneNumber.contains(filter)
        }
    }

    var body: some View {
        List {
            NavigationLink {
                SearchView(model: model)
            } label: {
                Label("Глобальный поиск", systemImage: "magnifyingglass")
            }

            Section("Контакты") {
                if filteredContacts.isEmpty {
                    Text(query.trimmingCharacters(in: .whitespacesAndNewlines).isEmpty
                         ? "Нет контактов для отображения" : "Ничего не найдено")
                        .foregroundStyle(.secondary)
                } else {
                    ForEach(filteredContacts, id: \.id) { user in
                        Button {
                            requestedUserId = user.id
                            model.openPrivateChat(userId: user.id)
                        } label: {
                            HStack(spacing: 12) {
                                Avatar(title: "\(user.firstName) \(user.lastName)", photoPath: user.photoPath, size: 40)
                                VStack(alignment: .leading) {
                                    Text("\(user.firstName) \(user.lastName)".trimmingCharacters(in: .whitespaces))
                                        .foregroundStyle(.primary)
                                    if !user.username.isEmpty {
                                        Text("@\(user.username)")
                                            .font(.caption)
                                            .foregroundStyle(.secondary)
                                    }
                                }
                            }
                        }
                    }
                }
            }
        }
        .scrollContentBackground(.hidden)
        .background(RustgramBackdrop())
        .navigationTitle("Новый чат")
        .searchable(text: $query, prompt: "Имя, username или телефон")
        .navigationDestination(isPresented: $showsChat) {
            if let openedChat { ChatView(model: model, chat: openedChat) }
        }
        .rustgramNavigationSurface()
        .toolbar {
            if !embeddedInTab {
                ToolbarItem(placement: .topBarTrailing) {
                    Button("Закрыть") { dismiss() }
                }
            }
        }
        .task { model.loadContacts() }
        .refreshable { model.loadContacts() }
        .onReceive(model.$createdPrivateChat) { chat in
            guard let chat, chat.userId == requestedUserId else { return }
            requestedUserId = nil
            openedChat = chat
            showsChat = true
        }
    }
}
