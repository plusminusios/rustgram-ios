import SwiftUI

struct SearchView: View {
    @ObservedObject var model: AppModel
    @State private var query = ""
    @State private var isDebouncing = false

    private var localResults: [ChatInfo] {
        let value = query.trimmingCharacters(in: .whitespacesAndNewlines)
        guard !value.isEmpty else { return [] }
        return model.chats.filter { chat in
            chat.order != 0 && (chat.title.localizedCaseInsensitiveContains(value)
                || (chat.lastMessage?.localizedCaseInsensitiveContains(value) ?? false))
        }
    }

    private var publicResults: [ChatInfo] {
        guard !query.trimmingCharacters(in: .whitespacesAndNewlines).isEmpty else { return [] }
        let localIds = Set(localResults.map(\.id))
        return model.publicSearchResults.filter { !localIds.contains($0.id) }
    }

    var body: some View {
        List {
            if !localResults.isEmpty {
                Section("Чаты") {
                    ForEach(localResults, id: \.id) { chat in
                        NavigationLink {
                            destination(chat)
                        } label: {
                            searchRow(chat)
                        }
                        .listRowBackground(Color(.systemBackground))
                    }
                }
            }

            if !publicResults.isEmpty {
                Section("Глобальный поиск") {
                    ForEach(publicResults, id: \.id) { result in
                        NavigationLink {
                            destination(result)
                        } label: {
                            searchRow(result)
                        }
                        .listRowBackground(Color(.systemBackground))
                    }
                }
            }

            if !query.trimmingCharacters(in: .whitespacesAndNewlines).isEmpty {
                if model.isSearchingPublicChats {
                    HStack(spacing: 10) {
                        ProgressView()
                        Text("Ищем чаты")
                            .foregroundStyle(.secondary)
                    }
                    .frame(maxWidth: .infinity, alignment: .center)
                    .listRowBackground(Color.clear)
                    .listRowSeparator(.hidden)
                } else if !isDebouncing && localResults.isEmpty && publicResults.isEmpty {
                    Text("Ничего не найдено")
                        .foregroundStyle(.secondary)
                        .frame(maxWidth: .infinity, alignment: .center)
                        .listRowBackground(Color.clear)
                        .listRowSeparator(.hidden)
                }
            }

            if query.trimmingCharacters(in: .whitespacesAndNewlines).isEmpty {
                VStack(spacing: 10) {
                    Image(systemName: "magnifyingglass")
                        .font(.system(size: 36))
                        .foregroundStyle(.secondary)
                    Text("Поиск").font(.headline)
                    Text("Найдите чат, канал или пользователя по имени или @username.")
                        .font(.subheadline)
                        .foregroundStyle(.secondary)
                        .multilineTextAlignment(.center)
                }
                .frame(maxWidth: .infinity)
                .padding(.vertical, 42)
                .padding(.horizontal, 20)
                .listRowBackground(Color.clear)
                .listRowSeparator(.hidden)
            }
        }
        .listStyle(.plain)
        .navigationTitle("Поиск")
        .searchable(text: $query, prompt: "Чаты и @username")
        .task(id: query) { [query] in
            model.searchPublicChats(query: "")
            guard !query.trimmingCharacters(in: .whitespacesAndNewlines).isEmpty else {
                isDebouncing = false
                return
            }
            isDebouncing = true
            do {
                try await Task.sleep(nanoseconds: 350_000_000)
                try Task.checkCancellation()
                isDebouncing = false
                model.searchPublicChats(query: query)
            } catch is CancellationError {
                return
            } catch {
                return
            }
        }
        .scrollContentBackground(.hidden)
        .background(Color(.systemGroupedBackground))
        .rustgramNavigationSurface()
    }

    @ViewBuilder
    private func destination(_ chat: ChatInfo) -> some View {
        if chat.isForum {
            TopicListView(model: model, chat: chat)
        } else {
            ChatView(model: model, chat: chat)
        }
    }

    private func searchRow(_ chat: ChatInfo) -> some View {
        HStack(spacing: 12) {
            Avatar(title: chat.title, photoPath: chat.photoPath, size: 46)
            VStack(alignment: .leading, spacing: 3) {
                Text(chat.title).foregroundStyle(.primary).lineLimit(1)
                Text(chat.lastMessage ?? (chat.userId > 0 ? "Пользователь" : "Чат"))
                    .font(.subheadline)
                    .foregroundStyle(.secondary)
                    .lineLimit(1)
            }
        }
    }
}
