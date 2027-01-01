# Инструкция по сборке Rustgram iOS (GitHub Actions CI)

Проект расположен локально на Arch Linux (`/home/plus_minus/rustgram-ios-merged`), а финальная сборка `Rustgram-unsigned.ipa` выполняется удалённо в GitHub Actions репозитория `plusminusios/buildh` (ветка `main`, workflow `.github/workflows/build-ios.yml`).

## 1. Рабочий цикл (внесение правок → сборка IPA)

1. **Проверка Rust локально перед пушем** (экономит минуты CI):
   ```bash
   cargo check --workspace --target aarch64-apple-ios
   ```
   Если правился только Swift-код, этот шаг можно пропустить.

2. **Проверка .plist при их изменении**:
   Убедись, что все рабочие `.plist` в `ios/` валидны (`python3 -c "import plistlib; ..."`). Файлы `ios/Rustgram/*.example.plist` автоматически удаляются в CI перед `xcodegen`.

3. **Коммит и отправка в GitHub**:
   ```bash
   git status -s
   git add <изменённые файлы>
   git commit -m "<краткое описание>"
   git push origin main
   ```

4. **Запуск сборки и получение результата через GitHub CLI (`gh`)**:
   Workflow запускается вручную (`workflow_dispatch`):
   ```bash
   # Запустить сборку
   gh workflow run build-ios.yml --ref main

   # Дождаться появления run и получить его ID
   sleep 5
   RUN_ID=$(gh run list --workflow=build-ios.yml --limit 1 --json databaseId -q '.[0].databaseId')

   # Следить за выполнением (с кэшем Cargo занимает ~3–5 минут)
   gh run watch "$RUN_ID" --exit-status
   ```

   - При успехе — скачать готовый IPA:
     ```bash
     gh run download "$RUN_ID" -D ./build/ci-artifacts
     ls -lh ./build/ci-artifacts/Rustgram-unsigned.ipa
     ```

   - При ошибке — вытащить хвост лога для анализа:
     ```bash
     gh run view "$RUN_ID" --log-failed | tail -n 120
     ```

   (Если `gh` не установлен или не авторизован — попроси пользователя нажать `Actions → Build iOS IPA → Run workflow` в браузере и прислать лог.)

## 2. Как устроен пайплайн `.github/workflows/build-ios.yml`

- **Раннер**: `macos-15-intel` (Xcode 16.4, iOS 18.5 SDK). Не меняй на `macos-latest` / `macos-15` без необходимости — на пуле arm64 часто висит очередь и таймауты.
- **TDLib (`libtdjson.a`)**: хранится в репозитории частями `ios/Rustgram/Libraries/libtdjson-static.xcframework/ios-arm64/libtdjson.a.gz.part-*`. В CI архив склеивается, распаковывается и перепаковывается скриптом `scripts/repack-macos-archive.py` из GNU `ar` в нативный Apple BSD-архив через `/usr/bin/libtool -static`. Не коммить сам `libtdjson.a` напрямую (он >100 МБ).
- **Cargo и кэш**: в CI из `.cargo/config.toml` на лету убирается офлайн-режим (`offline = false`), а `~/.cargo` + `target` кэшируются по хешу `Cargo.lock` через `actions/cache/restore@v4` и `actions/cache/save@v4` сразу после шага Rust.
- **Rust + UniFFI**: `./scripts/build-ios-dependencies.sh` собирает `rustgram-core` под `aarch64-apple-ios` и генерирует Swift-биндинги в `ios/Rustgram/Generated/`.
- **XcodeGen**: `ios/Rustgram.xcodeproj` не хранится в Git — он генерируется на раннере из `ios/project.yml` командой `xcodegen generate`. Новые Swift-файлы в `ios/Rustgram/` подхватываются автоматически; настройки линковки/фреймворков/`Info.plist` нужно менять именно в `ios/project.yml`.
- **Сборка и упаковка**: `xcodebuild` собирает Release `.app` с отключённой подписью (`CODE_SIGNING_ALLOWED=NO`), после чего `Payload/Rustgram.app` упаковывается в `build/Rustgram-unsigned.ipa` и загружается как артефакт.

## 3. Жёсткие ограничения (чтобы не сломать сборку)

- **SDK и целевая версия**: сборка идёт под Xcode 16.4 / iOS 18.5 SDK, deployment target — iOS 16.0, Swift 5. Не используй API из iOS 26 SDK (например, `.allowBluetoothHFP` — вместо него `.allowBluetooth`).
- **SwiftUI `Section` с `footer:`**: не пиши `Section("Title") { ... } footer: { ... }` (не компилируется). Используй `Section { ... } header: { Text("Title") } footer: { ... }`.
- **UniFFI 0.33**: при изменении экспортируемых Rust-функций учитывай, что UniFFI генерирует явные лейблы аргументов в Swift (например, `settings.setAppearance(value: ...)`).
- **Темы (`RustgramAppearance`)**: актуальные кейсы enum — `.materialYou`, `.nothingUi`, `.liquidMorph` (старые имена `.material3`, `.dot`, `.liquidmorph` не использовать).
- **Редактирование `.github/workflows/build-ios.yml`**: не удаляй шаги `repack-macos-archive.py`, `rm -f ios/Rustgram/*.example.plist` и раздельные `actions/cache/restore` + `actions/cache/save`.
