import SwiftUI

struct MainTabView: View {
    @ObservedObject var model: AppModel
    @State private var selectedTab = 2
    @State private var showArchive = false
    @AppStorage("animationsEnabled") private var animationsEnabled = true

    var body: some View {
        TabView(selection: $selectedTab) {
            NavigationStack {
                ContactsView(model: model, embeddedInTab: true)
            }
            .tabItem {
                Label("Контакты", systemImage: selectedTab == 0 ? "person.2.fill" : "person.2")
            }
            .tag(0)

            NavigationStack {
                CallHistoryView(model: model)
            }
            .tabItem {
                Label("Звонки", systemImage: selectedTab == 1 ? "phone.fill" : "phone")
            }
            .tag(1)

            ChatListView(model: model, showArchive: $showArchive)
                .tabItem {
                    Label("Чаты", systemImage: selectedTab == 2 ? "bubble.left.and.bubble.right.fill" : "bubble.left.and.bubble.right")
                }
                .badge(model.mainChats.reduce(0) { $0 + Int($1.unreadCount) })
                .tag(2)

            NavigationStack {
                SettingsView(model: model) {
                    model.loadArchivedChats()
                    showArchive = true
                    selectedTab = 2
                }
            }
            .tabItem {
                Label("Настройки", systemImage: selectedTab == 3 ? "gearshape.fill" : "gearshape")
            }
            .tag(3)
        }
        .background(Color(.systemBackground))
        .animation(animationsEnabled ? .easeInOut(duration: 0.22) : nil, value: selectedTab)
        .toolbarBackground(Color(.systemBackground), for: .tabBar)
        .toolbarBackground(.visible, for: .tabBar)
    }
}
