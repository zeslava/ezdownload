# ezdownload

Простой GUI-загрузчик файлов и папок из S3-совместимых хранилищ (MinIO, RustFS и др.) на gpui-kit.

## Установка

Готовые бинарники для Linux (x86_64), macOS (arm64) и Windows (x86_64) публикуются на [странице Releases](https://github.com/zeslava/ezdownload/releases).

### Linux (x86_64)

```bash
TARGET=x86_64-unknown-linux-gnu
curl -sSL "https://github.com/zeslava/ezdownload/releases/latest/download/ezdownload-${TARGET}.tar.gz" | tar -xz
install -m 755 "ezdownload-${TARGET}/ezdownload" "$HOME/.local/bin/ezdownload"
```

### macOS (Apple Silicon)

```bash
TARGET=aarch64-apple-darwin
curl -sSL "https://github.com/zeslava/ezdownload/releases/latest/download/ezdownload-${TARGET}.tar.gz" | tar -xz
install -m 755 "ezdownload-${TARGET}/ezdownload" "$HOME/.local/bin/ezdownload"
```

### Windows (x86_64)

```powershell
Invoke-WebRequest "https://github.com/zeslava/ezdownload/releases/latest/download/ezdownload-x86_64-pc-windows-msvc.zip" -OutFile ezdownload.zip
Expand-Archive ezdownload.zip -Force
```

### Проверка контрольной суммы

```bash
curl -sSL -O "https://github.com/zeslava/ezdownload/releases/latest/download/ezdownload-${TARGET}.tar.gz.sha256"
shasum -a 256 -c "ezdownload-${TARGET}.tar.gz.sha256"
```

Старые релизы остаются на странице Releases как история, но ассеты у них удаляются — используйте `latest/download/...`.

### Из исходников

```bash
cargo build --release
# бинарник: ./target/release/ezdownload
```