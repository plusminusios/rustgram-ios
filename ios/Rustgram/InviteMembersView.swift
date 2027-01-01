import SwiftUI

struct InviteMembersView: View {
    @ObservedObject var model: AppModel
    let chat: ChatInfo
    @Environment(\.dismiss) private var dismiss
    @State private var selectedUserIds: Set<Int64> = []
    @State private var query = ""

    private var filteredContacts: [UserInfo] {
        model.searchContacts(query: query, excludingUserId: model.me?.id ?? 0)
    }

    var body: some View {
        List {
            Section("Контакты") {
                if filteredContacts.isEmpty {
                    Text(query.isEmpty ? "Нет контактов для приглашения" : "Ничего не найдено")
                        .foregroundStyle(.secondary)
                }
                ForEach(filteredContacts, id: \.id) { user in
                    Button {
                        if selectedUserIds.contains(user.id) {
                            selectedUserIds.remove(user.id)
                        } else {
                            selectedUserIds.insert(user.id)
                        }
                    } label: {
                        HStack(spacing: 12) {
                            Avatar(
                                title: "\(user.firstName) \(user.lastName)",
                                photoPath: user.photoPath,
                                size: 40
                            )
                            VStack(alignment: .leading, spacing: 2) {
                                Text("\(user.firstName) \(user.lastName)".trimmingCharacters(in: .whitespaces))
                                    .foregroundStyle(.primary)
                                if !user.username.isEmpty {
                                    Text("@\(user.username)")
                                        .font(.caption)
                                        .foregroundStyle(.secondary)
                                }
                            }
                            Spacer()
                            if selectedUserIds.contains(user.id) {
                                Image(systemName: "checkmark.circle.fill")
                                    .foregroundStyle(.tint)
                            }
                        }
                        .contentShape(Rectangle())
                    }
                    .buttonStyle(.plain)
                }
            }
        }
        .scrollContentBackground(.hidden)
        .background(RustgramBackdrop())
        .navigationTitle("Добавить участников")
        .navigationBarTitleDisplayMode(.inline)
        .searchable(text: $query, prompt: "Имя, username или телефон")
        .rustgramNavigationSurface()
        .toolbar {
            ToolbarItem(placement: .cancellationAction) {
                Button("Отмена") { dismiss() }
            }
            ToolbarItem(placement: .confirmationAction) {
                Button("Добавить") {
                    model.addChatMembers(chat, userIds: Array(selectedUserIds))
                    dismiss()
                }
                .disabled(selectedUserIds.isEmpty)
            }
        }
        .task { model.loadContacts() }
    }
}
