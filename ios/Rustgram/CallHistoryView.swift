import SwiftUI

struct CallHistoryView: View {
    @ObservedObject var model: AppModel
    @State private var onlyMissed = false

    var body: some View {
        List {
            Section {
                Picker("История звонков", selection: $onlyMissed) {
                    Text("Все").tag(false)
                    Text("Пропущенные").tag(true)
                }
                .pickerStyle(.segmented)
            }
            .listRowBackground(Color.clear)

            if model.callHistory.isEmpty {
                Section {
                    if model.isLoadingCallHistory {
                        ProgressView()
                            .frame(maxWidth: .infinity)
                            .listRowBackground(Color.clear)
                    } else {
                        VStack(spacing: 10) {
                            Image(systemName: "phone")
                                .font(.system(size: 34))
                                .foregroundStyle(.secondary)
                                .accessibilityHidden(true)
                            Text(onlyMissed ? "Нет пропущенных" : "Нет звонков")
                                .font(.headline)
                            Text(onlyMissed
                                ? "Пропущенные звонки появятся здесь."
                                : "История звонков появится здесь.")
                                .font(.subheadline)
                                .foregroundStyle(.secondary)
                                .multilineTextAlignment(.center)
                        }
                        .frame(maxWidth: .infinity)
                        .padding(.vertical, 40)
                        .listRowBackground(Color.clear)
                        .listRowSeparator(.hidden)
                    }
                }
            } else {
                Section {
                    ForEach(model.callHistory, id: \.id) { call in
                        callRow(call)
                    }

                    if model.hasMoreCallHistory {
                        HStack {
                            Spacer()
                            ProgressView()
                            Spacer()
                        }
                        .listRowBackground(Color.clear)
                        .onAppear { model.loadMoreCallHistory() }
                    }
                }
            }
        }
        .listStyle(.plain)
        .scrollContentBackground(.hidden)
        .background(RustgramBackdrop())
        .navigationTitle("Звонки")
        .rustgramNavigationSurface()
        .onAppear { model.loadCallHistory(onlyMissed: onlyMissed) }
        .onChange(of: onlyMissed) { value in
            model.loadCallHistory(onlyMissed: value)
        }
        .refreshable { model.refreshCallHistory() }
    }

    @ViewBuilder
    private func callRow(_ call: CallInfo) -> some View {
        let chat = model.callChat(for: call)
        if let chat {
            NavigationLink {
                ChatView(model: model, chat: chat)
            } label: {
                rowContents(call, title: chat.title, photoPath: chat.photoPath)
            }
            .listRowBackground(RustgramConversationRowBackground(isUnread: false))
        } else {
            rowContents(call, title: "Загрузка контакта", photoPath: nil)
                .listRowBackground(RustgramConversationRowBackground(isUnread: false))
        }
    }

    private func rowContents(_ call: CallInfo, title: String, photoPath: String?) -> some View {
        HStack(spacing: 12) {
            Avatar(title: title, photoPath: photoPath, size: 46)
            VStack(alignment: .leading, spacing: 4) {
                Text(title)
                    .font(.body.weight(call.isMissed ? .semibold : .regular))
                    .foregroundStyle(call.isMissed ? Color.red : Color.primary)
                    .lineLimit(1)
                HStack(spacing: 5) {
                    Image(systemName: callIcon(call))
                    Text(call.isMissed ? "Пропущенный звонок" : (call.isOutgoing ? "Исходящий звонок" : "Входящий звонок"))
                    if call.duration > 0 {
                        Text("· \(durationText(call.duration))")
                    }
                }
                .font(.subheadline)
                .foregroundStyle(call.isMissed ? Color.red : Color.secondary)
            }
            Spacer(minLength: 8)
            VStack(alignment: .trailing, spacing: 5) {
                Text(Date(timeIntervalSince1970: TimeInterval(call.date)).formatted(date: .abbreviated, time: .shortened))
                    .font(.caption)
                    .foregroundStyle(.secondary)
                if call.isVideo {
                    Image(systemName: "video")
                        .font(.caption)
                        .foregroundStyle(.secondary)
                }
            }
        }
        .padding(.vertical, 3)
        .accessibilityElement(children: .combine)
    }

    private func durationText(_ seconds: Int64) -> String {
        let minutes = seconds / 60
        let remainingSeconds = seconds % 60
        return minutes > 0 ? "\(minutes):\(String(format: "%02lld", remainingSeconds))" : "\(seconds) с"
    }

    private func callIcon(_ call: CallInfo) -> String {
        if call.isMissed { return "phone.down.left" }
        return call.isOutgoing ? "phone.arrow.up.right" : "phone.arrow.down.left"
    }
}
