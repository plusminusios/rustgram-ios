import SwiftUI

struct GroupCreationView: View {
    @ObservedObject var model: AppModel
    let onCreate: () -> Void
    @Environment(\.dismiss) private var dismiss
    @State private var title = ""
    @State private var selectedUserIds: Set<Int64> = []

    var body: some View {
        List {
            Section("Название") {
                TextField("Название группы", text: $title)
                    .textInputAutocapitalization(.sentences)
            }

            Section("Участники") {
                if model.contacts.isEmpty {
                    Text("Нет контактов для добавления")
                        .foregroundStyle(.secondary)
                }
                ForEach(model.contacts, id: \.id) { user in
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
        .navigationTitle("Новая группа")
        .navigationBarTitleDisplayMode(.inline)
        .rustgramNavigationSurface()
        .toolbar {
            ToolbarItem(placement: .cancellationAction) {
                Button("Отмена") { dismiss() }
            }
            ToolbarItem(placement: .confirmationAction) {
                Button("Создать") {
                    onCreate()
                    model.createBasicGroupChat(title: title, userIds: Array(selectedUserIds))
                    dismiss()
                }
                .disabled(
                    title.trimmingCharacters(in: .whitespacesAndNewlines).isEmpty
                        || title.unicodeScalars.count > 128
                )
            }
        }
        .task { model.loadContacts() }
    }
}
