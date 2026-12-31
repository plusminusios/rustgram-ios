import SwiftUI

struct ContactsView: View {
    @ObservedObject var model: AppModel
    var embeddedInTab: Bool = false
    @Environment(\.dismiss) private var dismiss
    @State private var requestedUserId: Int64?
    @State private var openedChat: ChatInfo?
    @State private var showsChat = false
    @State private var showsGroupCreation = false
    @State private var isCreatingGroup = false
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
            Button {
                showsGroupCreation = true
            } label: {
                Label("Новая группа", systemImage: "person.2.badge.plus")
            }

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
                            isCreatingGroup = false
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
        .sheet(isPresented: $showsGroupCreation) {
            NavigationStack {
                GroupCreationView(model: model) {
                    isCreatingGroup = true
                }
            }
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
        .onReceive(model.$createdGroupChat) { chat in
            guard let chat, isCreatingGroup else { return }
            isCreatingGroup = false
            openedChat = chat
            showsChat = true
        }
        .onReceive(model.$createdChat) { chat in
            guard let chat, chat.userId == requestedUserId else { return }
            requestedUserId = nil
            openedChat = chat
            showsChat = true
        }
        .onReceive(model.$alert) { message in
            if message != nil {
                isCreatingGroup = false
            }
        }
    }
}
