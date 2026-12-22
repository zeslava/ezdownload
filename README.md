# ezdownload

Простой GUI-загрузчик файлов и папок из S3-совместимых хранилищ (MinIO, RustFS и др.) на gpui-kit.

## Установка

### Быстрая установка (Linux и macOS Apple Silicon)

```bash
curl --proto '=https' --tlsv1.2 -sSf https://raw.githubusercontent.com/zeslava/ezdownload/main/install.sh | sh
```

Скрипт автоматически определяет ОС и архитектуру, скачивает последний релиз, проверяет контрольную сумму и по умолчанию устанавливает бинарник в `~/.local/bin` (без `sudo`). Переопределить путь установки можно переменной `INSTALL_DIR`:

```bash
curl --proto '=https' --tlsv1.2 -sSf https://raw.githubusercontent.com/zeslava/ezdownload/main/install.sh \
  | INSTALL_DIR=/usr/local/bin sh
```

### Быстрая установка (Windows)

```powershell
irm https://raw.githubusercontent.com/zeslava/ezdownload/main/install.ps1 | iex
```

Скрипт скачивает последний релиз, проверяет контрольную сумму, устанавливает бинарник в `%LOCALAPPDATA%\Programs\ezdownload` и добавляет его в PATH пользователя. Путь можно переопределить переменной `$env:INSTALL_DIR`.

### Из исходников

```bash
cargo build --release
# бинарник: ./target/release/ezdownload
```

Старые релизы остаются на странице [Releases](https://github.com/zeslava/ezdownload/releases) как история, но ассеты у них удаляются — при ручном скачивании используйте `latest/download/...`.