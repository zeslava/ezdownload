use std::fs::File;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use gpui_kit::prelude::*;
use gpui_kit::*;
use gpui_kit::{
    base::async_util::{Sender, unbounded},
    component::{
        Disableable as _, TitleBar,
        button::{Button, ButtonVariants as _},
        h_flex,
        input::{Input, InputEvent, InputState},
        label::Label,
        menu::{DropdownMenu as _, PopupMenuItem},
        progress::Progress,
        tab::TabBar,
        v_flex,
    },
};
use s3::{Bucket, creds::Credentials, region::Region};

actions!(ezdownload, [Quit]);

/// Адаптер std::io::Write в tokio::io::AsyncWrite — стриминговый API rust-s3
/// принимает только AsyncWrite, поэтому синхронная запись на диск обёрнута сюда.
struct SyncWriteAdapter<W: std::io::Write>(W);

impl<W: std::io::Write + Unpin> tokio::io::AsyncWrite for SyncWriteAdapter<W> {
    fn poll_write(
        mut self: std::pin::Pin<&mut Self>,
        _cx: &mut std::task::Context<'_>,
        buf: &[u8],
    ) -> std::task::Poll<std::io::Result<usize>> {
        std::task::Poll::Ready(self.0.write(buf))
    }

    fn poll_flush(
        mut self: std::pin::Pin<&mut Self>,
        _cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<std::io::Result<()>> {
        std::task::Poll::Ready(self.0.flush())
    }

    fn poll_shutdown(
        self: std::pin::Pin<&mut Self>,
        _cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<std::io::Result<()>> {
        std::task::Poll::Ready(Ok(()))
    }
}

/// Пишет на диск и репортит прогресс загрузки (скачано, всего) в канал UI.
struct CountingWriter<W: std::io::Write> {
    inner: W,
    done: Arc<AtomicU64>,
    total: u64,
    tx: Sender<(u64, u64)>,
}

impl<W: std::io::Write> std::io::Write for CountingWriter<W> {
    fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
        let n = self.inner.write(buf)?;
        let done = self.done.fetch_add(n as u64, Ordering::Relaxed) + n as u64;
        let _ = self.tx.try_send((done, self.total));
        Ok(n)
    }

    fn flush(&mut self) -> std::io::Result<()> {
        self.inner.flush()
    }
}
#[derive(Clone)]
struct ObjectInfo {
    key: String,
    size: u64,
}

/// Параметры подключения. `path` — путь вида `bucket` или `bucket/sub/dir`:
/// первый сегмент — имя бакета, остальное — путь внутри бакета до файла или директории.
#[derive(Clone)]
struct Conn {
    endpoint: String,
    access_key: String,
    secret_key: String,
    path: String,
}

impl Conn {
    fn from_view(view: &EzDownloadView, cx: &App) -> Self {
        Self {
            endpoint: view.endpoint.read(cx).value().to_string(),
            access_key: view.access_key.read(cx).value().to_string(),
            secret_key: view.secret_key.read(cx).value().to_string(),
            path: view.path.read(cx).value().to_string(),
        }
    }

    /// Имя бакета — первый сегмент пути.
    fn bucket_name(&self) -> Result<&str, String> {
        let name = self.path.split('/').next().unwrap_or("").trim();
        if name.is_empty() {
            Err("path: не указан bucket (первый сегмент пути)".into())
        } else {
            Ok(name)
        }
    }

    /// Путь внутри бакета (без первого сегмента), без обрамляющих слэшей.
    fn prefix(&self) -> String {
        match self.path.find('/') {
            Some(i) => self.path[i + 1..].trim_matches('/').to_string(),
            None => String::new(),
        }
    }

    /// Имя архива для директории: последний сегмент пути (или имя бакета, если сегментов нет).
    fn archive_stem(&self) -> Result<String, String> {
        let last = self.path.rsplit('/').next().unwrap_or("").trim();
        if last.is_empty() {
            Ok(self.bucket_name()?.to_string())
        } else {
            Ok(last.to_string())
        }
    }

    /// S3-клиент с path-style адресацией (MinIO/RustFS и любые S3-совместимые сервисы).
    fn bucket(&self) -> Result<Box<Bucket>, String> {
        let name = self.bucket_name()?;
        if self.endpoint.is_empty() {
            return Err("endpoint не может быть пустым".into());
        }
        // Region::Custom ожидает endpoint со схемой; без неё считаем http (типично для MinIO)
        let endpoint = if self.endpoint.contains("://") {
            self.endpoint.clone()
        } else {
            format!("http://{}", self.endpoint)
        };
        let region = Region::Custom {
            region: "us-east-1".to_string(),
            endpoint,
        };
        let credentials = Credentials::new(
            Some(&self.access_key),
            Some(&self.secret_key),
            None,
            None,
            None,
        )
        .map_err(|e| format!("credentials: {e}"))?;
        let bucket = Bucket::new(name, region, credentials)
            .map(|b| b.with_path_style())
            .map_err(|e| format!("bucket: {e}"))?;
        // Дефолтные 60s не хватает на многогигабайтные загрузки
        bucket
            .with_request_timeout(Duration::from_secs(3600))
            .map_err(|e| format!("timeout: {e}"))
    }
}

/// Строка списка «Обзора»: файл или директория текущего уровня (T3).
#[derive(Clone)]
struct Entry {
    name: String,
    key: String,
    is_dir: bool,
    size: u64,
}

/// Состояние вкладки «Обзор» (T3).
struct BrowseState {
    bucket: String,
    /// Текущий уровень: `None` — ещё не загружен; корень бакета — `Some("")`;
    /// вложенный уровень оканчивается на `/`.
    prefix: Option<String>,
    all: Vec<Entry>,
    shown: Vec<Entry>,
    /// Ключ выбранной строки (не индекс: `shown` меняется после перезагрузки и фильтра).
    selected: Option<String>,
    filter: Entity<InputState>,
    loading: bool,
    error: Option<String>,
    /// Поколение запроса уровня: колбэк сверяет его первой строкой (T6).
    generation: u64,
    /// Кортеж подключения (endpoint, access_key, secret_key, path — сырые значения полей)
    /// в момент отправки запроса уровня; `None` — запрос ещё не отправлялся.
    /// Пишется синхронно в момент spawn; колбэки его не трогают (T3, findings [30], [31]).
    conn: Option<(String, String, String, String)>,
}

/// Сырой кортеж подключения из полей формы (T9: ключ gate и запись `conn`).
fn raw_conn(view: &EzDownloadView, cx: &App) -> (String, String, String, String) {
    (
        view.endpoint.read(cx).value().to_string(),
        view.access_key.read(cx).value().to_string(),
        view.secret_key.read(cx).value().to_string(),
        view.path.read(cx).value().to_string(),
    )
}

/// Совпадение подключения с зафиксированным в `conn` по (endpoint, access_key,
/// secret_key) + bucket — первый сегмент пути; префиксная часть пути не сравнивается
/// (T8, findings [28], [31]): скачивание подставляет `<bucket>/<полный ключ строки>`
/// и префиксную часть поля `path` не использует.
fn conn_matches_form(
    conn: &(String, String, String, String),
    form: &(String, String, String, String),
) -> bool {
    let bucket_of = |p: &String| p.split('/').next().unwrap_or("").trim().to_string();
    conn.0 == form.0
        && conn.1 == form.1
        && conn.2 == form.2
        && bucket_of(&conn.3) == bucket_of(&form.3)
}

/// Пересчёт `shown` из `all`: регистронезависимое подстрочное совпадение по `name` (T5).
fn filter_entries(all: &[Entry], lower: &str) -> Vec<Entry> {
    if lower.is_empty() {
        return all.to_vec();
    }
    all.iter()
        .filter(|e| e.name.to_lowercase().contains(lower))
        .cloned()
        .collect()
}

/// Загрузка уровня (T4): базовый `Conn` из полей формы с нужным `path`, список с
/// `delimiter=/`. `common_prefixes` → папки, `contents` → файлы; из `contents`
/// отбрасывается мусор (ключ, равный префиксу, и ключи с хвостовым `/`).
fn list_level(conn: Conn, prefix: &str) -> Result<Vec<Entry>, String> {
    let bucket = conn.bucket()?;
    let pages = bucket
        .list_blocking(prefix.to_string(), Some("/".into()))
        .map_err(|e| format!("list: {e}"))?;
    let mut entries: Vec<Entry> = Vec::new();
    for page in &pages {
        for cp in page.common_prefixes.iter().flatten() {
            entries.push(Entry {
                name: cp.prefix.trim_end_matches('/').to_string(),
                key: cp.prefix.clone(),
                is_dir: true,
                size: 0,
            });
        }
        for o in &page.contents {
            if o.key == prefix || o.key.ends_with('/') {
                continue;
            }
            entries.push(Entry {
                name: o.key.clone(),
                key: o.key.clone(),
                is_dir: false,
                size: o.size,
            });
        }
    }
    // Сортировка: папки первыми, затем по имени
    entries.sort_by(|a, b| b.is_dir.cmp(&a.is_dir).then(a.name.cmp(&b.name)));
    Ok(entries)
}

/// Префикс уровня из полного пути поля `path` (`bucket/sub/dir` → `sub/dir`);
/// для пути из одного бакета — пустая строка (корень).
fn level_prefix_from_path(path: &str) -> String {
    match path.find('/') {
        Some(i) => path[i + 1..].trim_matches('/').to_string(),
        None => String::new(),
    }
}

/// Родительский каталог ключа: `docs/readme.md` → `docs/`; ключ без `/` → `""`.
fn parent_prefix(key: &str) -> String {
    match key.rfind('/') {
        Some(i) => key[..=i].to_string(),
        None => String::new(),
    }
}

/// Результат фонового автозапроса (T9.1): классификация + префикс уровня +
/// загруженный список. Задание возвращает результат, а не мутирует состояние.
enum AutoOutcome {
    /// Путь — файл: уровень = родительский каталог, ключ файла в `selected`.
    File {
        prefix: String,
        key: String,
        entries: Vec<Entry>,
    },
    /// Путь — директория (или корень бакета): уровень = собственный префикс.
    Dir { prefix: String, entries: Vec<Entry> },
    /// Запрос не удался: сообщение в `BrowseState.error`, префикс уровня и список.
    Err(String, String, Vec<Entry>),
}

/// Фоновое задание автозапроса (T9.1): HEAD по пути из поля `path`, затем список
/// в том же задании. Путь — только bucket: HEAD не отправляется (ложный `true`),
/// сразу `Dir { prefix: "" }` (finding [21]). Возвращает (результат, путь отправки).
async fn auto_probe(
    endpoint: String,
    access_key: String,
    secret_key: String,
    path: String,
) -> (AutoOutcome, String) {
    let conn = Conn {
        endpoint,
        access_key,
        secret_key,
        path: path.clone(),
    };
    let prefix = level_prefix_from_path(&path);
    if prefix.is_empty() {
        let entries = list_level(conn, "").unwrap_or_default();
        return (
            AutoOutcome::Dir {
                prefix: String::new(),
                entries,
            },
            path,
        );
    }
    let bucket = match conn.bucket() {
        Ok(b) => b,
        Err(e) => {
            return (
                AutoOutcome::Err(format!("bucket: {e}"), prefix, Vec::new()),
                path,
            );
        }
    };
    match bucket
        .object_exists_blocking(&prefix)
        .map_err(|e| format!("head: {e}"))
    {
        Ok(true) => {
            // Путь — файл: листинг родительского каталога, ключ файла в selected
            let parent = parent_prefix(&prefix);
            match list_level(conn, &parent) {
                Ok(entries) => (
                    AutoOutcome::File {
                        prefix: parent,
                        key: prefix,
                        entries,
                    },
                    path,
                ),
                Err(e) => (AutoOutcome::Err(e, parent, Vec::new()), path),
            }
        }
        Ok(false) => match list_level(conn, &prefix) {
            Ok(entries) => (AutoOutcome::Dir { prefix, entries }, path),
            Err(e) => (AutoOutcome::Err(e, prefix, Vec::new()), path),
        },
        Err(e) => {
            // HEAD не удался: грузим собственный префикс пути + сообщение (finding [23])
            let entries = list_level(conn, &prefix).unwrap_or_default();
            (AutoOutcome::Err(e, prefix, entries), path)
        }
    }
}

/// Каталог назначения: поле dest_dir (с раскрытием ~), пусто — $HOME/Downloads.
fn resolve_dest_dir(dest_dir: &str) -> Result<PathBuf, String> {
    if dest_dir.trim().is_empty() {
        // По умолчанию — $HOME/Downloads (если HOME не задан, текущий каталог)
        match std::env::var("HOME") {
            Ok(home) => Ok(PathBuf::from(home).join("Downloads")),
            Err(_) => std::env::current_dir().map_err(|e| e.to_string()),
        }
    } else {
        Ok(PathBuf::from(expand_tilde(dest_dir.trim())))
    }
}

/// Каталог назначения без имени файла: если файл с таким именем уже есть,
/// добавляем числовой суффикс (`имя.txt`, `имя-1.txt`, `имя-2.txt`, ...).
fn unique_path(dir: &Path, name: &str) -> PathBuf {
    let (stem, ext) = match name.rsplit_once('.') {
        Some((stem, ext)) if !stem.is_empty() => (stem.to_string(), format!(".{ext}")),
        _ => (name.to_string(), String::new()),
    };
    let mut n = 0usize;
    loop {
        let suffix = if n == 0 {
            String::new()
        } else {
            format!("-{n}")
        };
        let candidate = dir.join(format!("{stem}{suffix}{ext}"));
        if !candidate.exists() {
            return candidate;
        }
        n += 1;
    }
}

/// Скачать один объект как файл в <dest>/<имя файла> (плоско, без вложенности бакета).
/// Стриминг прямо на диск: объект не буферизуется в памяти.
/// `total` — размер объекта, `tx` — канал прогресса (скачано, всего).
fn download_key(
    conn: &Conn,
    key: &str,
    dest_dir: &str,
    total: u64,
    tx: Sender<(u64, u64)>,
) -> Result<PathBuf, String> {
    let bucket = conn.bucket()?;
    let name = Path::new(key.trim_start_matches('/'))
        .file_name()
        .ok_or_else(|| format!("key: пустой путь {key}"))?;
    let dest = resolve_dest_dir(dest_dir)?;
    std::fs::create_dir_all(&dest).map_err(|e| e.to_string())?;
    let path = unique_path(&dest, &name.to_string_lossy());
    let file = File::create(&path).map_err(|e| e.to_string())?;
    let writer = CountingWriter {
        inner: file,
        done: Arc::new(AtomicU64::new(0)),
        total,
        tx,
    };
    bucket
        .get_object_to_writer_blocking(key, &mut SyncWriteAdapter(writer))
        .map_err(|e| format!("get_object: {e}"))?;
    Ok(path)
}

/// Скачать путь из поля Path: если это файл — как файл, если директория — все
/// вложенные объекты в zip-архиве <dest>/<имя>.zip.
fn download_path(conn: &Conn, dest_dir: &str, tx: Sender<(u64, u64)>) -> Result<PathBuf, String> {
    let bucket = conn.bucket()?;
    let key = conn.prefix();

    // Файл?
    if !key.is_empty()
        && bucket
            .object_exists_blocking(&key)
            .map_err(|e| format!("head: {e}"))?
    {
        // Размер для прогресса берём из list (head-запрос размер не отдаёт в этом API)
        let total = bucket
            .list_blocking(key.clone(), None)
            .ok()
            .and_then(|pages| {
                pages
                    .iter()
                    .flat_map(|p| p.contents.iter())
                    .find(|o| o.key == key)
                    .map(|o| o.size)
            })
            .unwrap_or(0);
        return download_key(conn, &key, dest_dir, total, tx);
    }

    // Директория: всё под префиксом <key>/ (пустой key — весь бакет)
    let list_prefix = if key.is_empty() {
        String::new()
    } else {
        format!("{key}/")
    };
    let pages = bucket
        .list_blocking(list_prefix.clone(), None)
        .map_err(|e| format!("list: {e}"))?;
    let objects: Vec<ObjectInfo> = pages
        .iter()
        .flat_map(|p| p.contents.iter())
        .map(|o| ObjectInfo {
            key: o.key.clone(),
            size: o.size,
        })
        .collect();
    if objects.is_empty() {
        return Err(format!(
            "path «{}»: ни файл, ни непустая директория",
            conn.path
        ));
    }

    let dest = resolve_dest_dir(dest_dir)?;
    std::fs::create_dir_all(&dest).map_err(|e| e.to_string())?;
    let zip_path = unique_path(&dest, &format!("{}.zip", conn.archive_stem()?));

    // Прогресс считается по исходным байтам объектов (до упаковки в zip)
    let total: u64 = objects.iter().map(|o| o.size).sum();
    let done = Arc::new(AtomicU64::new(0));

    let file = File::create(&zip_path).map_err(|e| e.to_string())?;
    let mut writer = zip::ZipWriter::new(file);
    for obj in &objects {
        let relative = obj.key.strip_prefix(&list_prefix).unwrap_or(&obj.key);
        writer
            .start_file(relative, zip::write::SimpleFileOptions::default())
            .map_err(|e| e.to_string())?;
        // Стриминг из S3 прямо в запись архива, без буферизации объекта в памяти
        let counting = CountingWriter {
            inner: &mut writer,
            done: done.clone(),
            total,
            tx: tx.clone(),
        };
        bucket
            .get_object_to_writer_blocking(&obj.key, &mut SyncWriteAdapter(counting))
            .map_err(|e| format!("get_object {}: {e}", obj.key))?;
    }
    writer.finish().map_err(|e| e.to_string())?;
    Ok(zip_path)
}

fn expand_tilde(s: &str) -> String {
    if let (Some(rest), Ok(home)) = (s.strip_prefix('~'), std::env::var("HOME")) {
        return format!("{home}{}", rest.trim_start_matches('/'));
    }
    s.to_string()
}

fn fmt_size(size: u64) -> String {
    const UNITS: [&str; 4] = ["B", "KB", "MB", "GB"];
    let mut size = size as f64;
    let mut unit = 0;
    while size >= 1024.0 && unit < UNITS.len() - 1 {
        size /= 1024.0;
        unit += 1;
    }
    if unit == 0 {
        format!("{size:.0} {}", UNITS[unit])
    } else {
        format!("{size:.1} {}", UNITS[unit])
    }
}

/// Настройки, сохраняемые в $HOME/.config/ezdownload/settings.json
/// (plaintext, включая secret key — локальный конфиг простого инструмента).
#[derive(Clone, Default, serde::Serialize, serde::Deserialize)]
#[serde(default)]
struct Settings {
    endpoint: String,
    access_key: String,
    secret_key: String,
    path: String,
    dest_dir: String,
    /// Имя выбранного mc-алиаса (~/.mc/config.json); пусто — ручной ввод.
    alias: String,
}

fn settings_path() -> Option<PathBuf> {
    std::env::var("HOME")
        .map(|home| PathBuf::from(home).join(".config/ezdownload/settings.json"))
        .ok()
}

fn load_settings() -> Settings {
    settings_path()
        .and_then(|path| std::fs::read_to_string(path).ok())
        .and_then(|json| serde_json::from_str(&json).ok())
        .unwrap_or_default()
}

/// Алиас из `~/.mc/config.json` (создаётся командой `mc alias set`).
#[derive(Clone)]
struct McAlias {
    name: String,
    url: String,
    access_key: String,
    secret_key: String,
}

#[derive(serde::Deserialize)]
struct McConfig {
    #[serde(default)]
    aliases: std::collections::HashMap<String, McAliasDef>,
}

#[derive(serde::Deserialize)]
struct McAliasDef {
    #[serde(default)]
    url: String,
    #[serde(rename = "accessKey", default)]
    access_key: String,
    #[serde(rename = "secretKey", default)]
    secret_key: String,
}

/// Читает `~/.mc/config.json` и возвращает готовые подключения (алиасы mc),
/// отсортированные по имени. Пустой список, если файла нет или он не читается —
/// тогда UI остаётся в режиме ручного ввода.
fn load_mc_aliases() -> Vec<McAlias> {
    let Some(home) = std::env::var("HOME")
        .or_else(|_| std::env::var("USERPROFILE"))
        .ok()
        .map(PathBuf::from)
    else {
        return Vec::new();
    };
    let Ok(json) = std::fs::read_to_string(home.join(".mc/config.json")) else {
        return Vec::new();
    };
    let Ok(config) = serde_json::from_str::<McConfig>(&json) else {
        return Vec::new();
    };
    let mut aliases: Vec<McAlias> = config
        .aliases
        .into_iter()
        .filter(|(_, a)| {
            !a.url.trim().is_empty()
                && !a.access_key.trim().is_empty()
                && !a.secret_key.trim().is_empty()
        })
        .map(|(name, a)| McAlias {
            name,
            url: a.url,
            access_key: a.access_key,
            secret_key: a.secret_key,
        })
        .collect();
    aliases.sort_by(|a, b| a.name.cmp(&b.name));
    aliases
}

struct EzDownloadView {
    endpoint: Entity<InputState>,
    access_key: Entity<InputState>,
    secret_key: Entity<InputState>,
    path: Entity<InputState>,
    dest_dir: Entity<InputState>,
    status: SharedString,
    busy: bool,
    /// Прогресс активной загрузки: (скачано байт, всего байт)
    progress: Option<(u64, u64)>,
    /// Алиасы из ~/.mc/config.json (пусто — только ручной ввод)
    aliases: Vec<McAlias>,
    /// Индекс выбранного алиаса; usize::MAX — ручной ввод
    alias_ix: usize,
    /// Индекс, уже применённый к полям endpoint/access_key/secret_key
    applied_ix: usize,
    /// Значения ручного ввода, сохраняемые при переходе на алиас
    manual_cache: (String, String, String),
    /// Выбранная вкладка: 0 — «Скачать», 1 — «Обзор» (T2)
    tab: usize,
    /// Состояние вкладки «Обзор» (T3)
    browse: BrowseState,
    /// Путь, ожидающий применения к полю `path` в начале render (T9): вход/выход из
    /// папки и «Открыть» по файлу пишут сюда; применение `set_value` запрос не запускает.
    pending_path: Option<String>,
    /// Полный кортеж подключения, последний применённый перед автозапросом при входе на
    /// вкладку «Обзор» (T9 edge-gate): защита от повторного HEAD+list при каждом переходе.
    last_applied_conn: Option<(String, String, String, String)>,
    /// Подписка на изменения поля фильтра «Обзор» (T5). Держим хендл в поле: drop
    /// `Subscription` отменяет подписку.
    _filter_sub: Subscription,
}

impl EzDownloadView {
    fn new(window: &mut Window, cx: &mut Context<Self>) -> Self {
        let settings = load_settings();
        let aliases = load_mc_aliases();
        let alias_ix = aliases
            .iter()
            .position(|a| a.name == settings.alias)
            .unwrap_or(usize::MAX);
        let manual_cache = (
            settings.endpoint.clone(),
            settings.access_key.clone(),
            settings.secret_key.clone(),
        );
        // При выбранном алиасе поля показывают его значения, иначе — ручные
        let (endpoint, access_key, secret_key) = match aliases.get(alias_ix) {
            Some(a) => (a.url.clone(), a.access_key.clone(), a.secret_key.clone()),
            None => (settings.endpoint, settings.access_key, settings.secret_key),
        };
        // Бакет «Обзора» — первый сегмент пути из settings (T3); до переноса settings.path
        let bucket = settings
            .path
            .split('/')
            .next()
            .unwrap_or("")
            .trim()
            .to_string();
        // Фильтр «Обзора»: регистронезависимый поиск по имени (T5)
        let filter = cx.new(|cx| InputState::new(window, cx).placeholder("фильтр по имени"));
        // Подписка на изменения фильтра; хендл держим в поле — drop отменяет подписку
        let filter_sub = cx.subscribe_in(&filter, window, Self::on_filter_change);
        Self {
            endpoint: cx.new(|cx| {
                InputState::new(window, cx)
                    .placeholder("http://localhost:9000")
                    .default_value(endpoint)
            }),
            access_key: cx.new(|cx| {
                InputState::new(window, cx)
                    .placeholder("access key")
                    .masked(true)
                    .default_value(access_key)
            }),
            secret_key: cx.new(|cx| {
                InputState::new(window, cx)
                    .placeholder("secret key")
                    .masked(true)
                    .default_value(secret_key)
            }),
            path: cx.new(|cx| {
                InputState::new(window, cx)
                    .placeholder("bucket/файл или bucket/папка")
                    .default_value(settings.path)
            }),
            dest_dir: cx.new(|cx| {
                InputState::new(window, cx)
                    .placeholder("каталог (пусто = ~/Downloads)")
                    .default_value(settings.dest_dir)
            }),
            status: "Заполните параметры и нажмите «Скачать»".into(),
            busy: false,
            progress: None,
            aliases,
            alias_ix,
            applied_ix: alias_ix,
            manual_cache,
            tab: 0,
            browse: BrowseState {
                bucket,
                prefix: None,
                all: Vec::new(),
                shown: Vec::new(),
                selected: None,
                filter,
                loading: false,
                error: None,
                generation: 0,
                conn: None,
            },
            pending_path: None,
            last_applied_conn: None,
            _filter_sub: filter_sub,
        }
    }

    /// Ручной ввод (редактируемые поля) или выбранный алиас (поля заблокированы).
    fn manual_mode(&self) -> bool {
        self.alias_ix == usize::MAX
    }

    /// Переносит выбранное подключение в поля endpoint/access_key/secret_key.
    /// Вызывается из render при смене alias_ix (обработчик клика по меню не имеет Window).
    fn apply_selection(&mut self, window: &mut Window, cx: &mut Context<Self>) {
        if self.applied_ix == self.alias_ix {
            return;
        }
        // При уходе из ручного ввода запоминаем введённые вручную значения
        if self.applied_ix == usize::MAX && !self.manual_mode() {
            self.manual_cache = (
                self.endpoint.read(cx).value().to_string(),
                self.access_key.read(cx).value().to_string(),
                self.secret_key.read(cx).value().to_string(),
            );
        }
        let (endpoint, access_key, secret_key) = match self.aliases.get(self.alias_ix) {
            Some(a) => (a.url.clone(), a.access_key.clone(), a.secret_key.clone()),
            None => (
                self.manual_cache.0.clone(),
                self.manual_cache.1.clone(),
                self.manual_cache.2.clone(),
            ),
        };
        self.endpoint
            .update(cx, |input, cx| input.set_value(endpoint, window, cx));
        self.access_key
            .update(cx, |input, cx| input.set_value(access_key, window, cx));
        self.secret_key
            .update(cx, |input, cx| input.set_value(secret_key, window, cx));
        self.applied_ix = self.alias_ix;
    }

    /// Сохраняет текущие значения полей в settings.json (тихо, ошибки игнорируем).
    /// Креды сохраняются только для ручного ввода; для алиаса — только его имя.
    fn save_settings(&self, cx: &App) {
        let Some(path) = settings_path() else {
            return;
        };
        let (endpoint, access_key, secret_key) = if self.manual_mode() {
            (
                self.endpoint.read(cx).value().to_string(),
                self.access_key.read(cx).value().to_string(),
                self.secret_key.read(cx).value().to_string(),
            )
        } else {
            self.manual_cache.clone()
        };
        let settings = Settings {
            endpoint,
            access_key,
            secret_key,
            path: self.path.read(cx).value().to_string(),
            dest_dir: self.dest_dir.read(cx).value().to_string(),
            alias: self
                .aliases
                .get(self.alias_ix)
                .map(|a| a.name.clone())
                .unwrap_or_default(),
        };
        if let Ok(json) = serde_json::to_string_pretty(&settings) {
            if let Some(parent) = path.parent() {
                let _ = std::fs::create_dir_all(parent);
            }
            let _ = std::fs::write(path, json);
        }
    }

    /// Запуск загрузки пути из поля `path` (T1). Тело перенесено из замыкания кнопки
    /// «Скачать»; вызывается кнопкой «Скачать» и «Скачать выбранное» (T8). Поведение
    /// не меняется.
    fn start_download(&mut self, conn: Conn, cx: &mut Context<Self>) {
        if self.busy {
            return;
        }
        let dest_dir = self.dest_dir.read(cx).value().to_string();
        self.save_settings(cx);
        self.busy = true;
        self.progress = None;
        self.status = "Скачиваю...".into();
        cx.notify();

        let (tx, rx) = unbounded();
        let weak = cx.entity().downgrade();
        let task = cx.background_spawn(async move { download_path(&conn, &dest_dir, tx) });
        // Обновление полосы прогресса по мере поступления байтов
        let weak_progress = weak.clone();
        cx.spawn(async move |_this, cx| {
            while let Ok((done, total)) = rx.recv().await {
                weak_progress
                    .update(cx, |view, cx| {
                        view.progress = Some((done, total));
                        cx.notify();
                    })
                    .ok();
            }
        })
        .detach();
        cx.spawn(async move |_this, cx| {
            let result = task.await;
            weak.update(cx, |view, cx| {
                view.busy = false;
                view.progress = None;
                view.status = match result {
                    Ok(path) => format!("Сохранено: {}", path.display()).into(),
                    Err(err) => format!("Ошибка: {err}").into(),
                };
                cx.notify();
            })
            .ok();
        })
        .detach();
    }

    /// Обработчик изменения поля фильтра «Обзор» (T5): пересчёт `shown` из `all`
    /// регистронезависимым подстрочным совпадением по `name`, без запросов к S3.
    /// Сигнатура — по образцу `on_query_input_event` (list.rs:674-693).
    fn on_filter_change(
        &mut self,
        _emitter: &Entity<InputState>,
        event: &InputEvent,
        _window: &mut Window,
        cx: &mut Context<Self>,
    ) {
        if !matches!(event, InputEvent::Change) {
            return;
        }
        let lower = self.browse.filter.read(cx).value().to_lowercase();
        self.browse.shown = filter_entries(&self.browse.all, &lower);
        // Если выбранная строка не попала в срез — сброс (T5)
        if let Some(sel) = &self.browse.selected
            && !self.browse.shown.iter().any(|e| &e.key == sel)
        {
            self.browse.selected = None;
        }
        cx.notify();
    }

    /// Единая точка загрузки уровня для навигации (T6/T9): синхронно `gen += 1`,
    /// `loading = true`, сброс `selected` и запись `conn`, затем `background_spawn`.
    /// Колбэк первой строкой сверяет `gen` до любых мутаций.
    fn request_level(&mut self, prefix: &str, cx: &mut Context<Self>) {
        self.browse.generation += 1;
        let generation = self.browse.generation;
        self.browse.loading = true;
        self.browse.selected = None;
        self.browse.error = None;
        self.browse.conn = Some(raw_conn(self, cx));
        let conn = Conn::from_view(self, cx);
        let prefix = prefix.to_string();
        let task_prefix = prefix.clone();
        let weak = cx.entity().downgrade();
        let task = cx.background_spawn(async move { list_level(conn, &task_prefix) });
        cx.spawn(async move |_this, cx| {
            let result = task.await;
            weak.update(cx, |view, cx| {
                if view.browse.generation != generation {
                    return;
                }
                view.browse.loading = false;
                match result {
                    Ok(entries) => {
                        view.browse.all = entries;
                        view.browse.prefix = Some(prefix.clone());
                    }
                    Err(e) => {
                        view.browse.error = Some(e);
                    }
                }
                // После успешной/неудачной загрузки `shown` пересчитывается текущим
                // фильтром; правило «selected ∉ shown → сброс» распространяется и сюда (T4)
                let lower = view.browse.filter.read(cx).value().to_lowercase();
                view.browse.shown = filter_entries(&view.browse.all, &lower);
                if let Some(sel) = &view.browse.selected
                    && !view.browse.shown.iter().any(|e| &e.key == sel)
                {
                    view.browse.selected = None;
                }
                cx.notify();
            })
            .ok();
        })
        .detach();
    }

    /// Автозапрос при входе на вкладку «Обзор» (T9): синхронно `gen += 1`, `loading`,
    /// запись `conn` и `last_applied_conn` (edge-gate), затем одно фоновое задание
    /// HEAD+list (`auto_probe`). Delivery — штатный паттерн `cx.spawn` + `weak.update`.
    fn start_auto_request(&mut self, cx: &mut Context<Self>) {
        self.browse.generation += 1;
        let generation = self.browse.generation;
        self.browse.loading = true;
        self.browse.selected = None;
        self.browse.error = None;
        // Edge-gate (finding [25]): пишем last_applied_conn синхронно до spawn
        let captured = raw_conn(self, cx);
        self.browse.conn = Some(captured.clone());
        self.last_applied_conn = Some(captured.clone());
        let endpoint = captured.0.clone();
        let access_key = captured.1.clone();
        let secret_key = captured.2.clone();
        let path = captured.3.clone();
        let weak = cx.entity().downgrade();
        let task =
            cx.background_spawn(
                async move { auto_probe(endpoint, access_key, secret_key, path).await },
            );
        cx.spawn(async move |_this, cx| {
            let (outcome, _sent_path) = task.await;
            weak.update(cx, |view, cx| {
                // Первой строкой — сверка gen до любых мутаций (T9.3)
                if view.browse.generation != generation {
                    return;
                }
                // Полный кортеж подключения при доставке должен совпадать с захваченным
                // (findings [22], [33]): иначе устаревший HEAD-A перепишет состояние B
                if raw_conn(view, cx) != captured {
                    view.browse.loading = false;
                    cx.notify();
                    return;
                }
                view.browse.loading = false;
                match outcome {
                    AutoOutcome::File {
                        prefix,
                        key,
                        entries,
                    } => {
                        view.browse.prefix = Some(prefix);
                        view.browse.selected = Some(key);
                        view.browse.all = entries;
                    }
                    AutoOutcome::Dir { prefix, entries } => {
                        view.browse.prefix = Some(prefix);
                        view.browse.all = entries;
                    }
                    AutoOutcome::Err(msg, prefix, entries) => {
                        view.browse.prefix = Some(prefix);
                        view.browse.error = Some(msg);
                        view.browse.all = entries;
                    }
                }
                // Пересчёт shown текущим фильтром + сброс selected ∉ shown (T4, T9)
                let lower = view.browse.filter.read(cx).value().to_lowercase();
                view.browse.shown = filter_entries(&view.browse.all, &lower);
                if let Some(sel) = &view.browse.selected
                    && !view.browse.shown.iter().any(|e| &e.key == sel)
                {
                    view.browse.selected = None;
                }
                cx.notify();
            })
            .ok();
        })
        .detach();
    }

    /// Навигация в папку (T9): пишет путь `<bucket>/<prefix>` в поле `path` отложенно
    /// (`pending_path`, применяется в render, запрос не запускает) и запрашивает уровень
    /// через [`request_level`](Self::request_level). Вызывается из всех действий навигации.
    fn navigate_to_folder(&mut self, folder_prefix: &str, cx: &mut Context<Self>) {
        let trimmed = folder_prefix.trim_matches('/');
        let path = if trimmed.is_empty() {
            self.browse.bucket.clone()
        } else {
            format!("{}/{}", self.browse.bucket, trimmed)
        };
        self.pending_path = Some(path);
        self.request_level(folder_prefix, cx);
    }
}

impl Render for EzDownloadView {
    fn render(&mut self, window: &mut Window, cx: &mut Context<Self>) -> impl IntoElement {
        // Отложенное применение пути из вкладки «Обзор» в поле `path` (T9): set_value
        // не запускает запрос; фиксируем last_applied_conn, чтобы навигация через
        // request_level не провоцировала повторный автозапрос при следующем входе.
        if let Some(path) = self.pending_path.take() {
            self.path
                .update(cx, |input, cx| input.set_value(path, window, cx));
            // Фиксируем кортеж уже с новым path, чтобы повторный вход на вкладку
            // не провоцировал автозапрос (навигация загрузила уровень через request_level)
            self.last_applied_conn = Some(raw_conn(self, cx));
        }
        // Смена подключения из меню применяется к полям здесь: обработчик клика
        // по пункту popup-меню не имеет доступа к Window (нужен для set_value).
        self.apply_selection(window, cx);

        let weak = cx.entity().downgrade();
        let tab_bar = TabBar::new("main-tabs")
            .child("Скачать")
            .child("Обзор")
            .selected_index(self.tab)
            .on_click(move |ix, _, cx| {
                let Some(view) = weak.upgrade() else {
                    return;
                };
                cx.update_entity(&view, |view, cx| {
                    // Колбэк bar-а срабатывает на любую вкладку, включая активную:
                    // при уже активной — no-op (T9)
                    if view.tab == *ix {
                        return;
                    }
                    view.tab = *ix;
                    // Автозапрос при входе на «Обзор» — edge-triggered по полному
                    // кортежу подключения (T9): повторного HEAD+list при каждом переходе нет
                    if *ix == 1 {
                        let raw = raw_conn(view, cx);
                        if view.last_applied_conn.as_ref() != Some(&raw) {
                            view.start_auto_request(cx);
                        }
                    }
                    cx.notify();
                });
            });

        let panel = if self.tab == 1 {
            self.render_browse_panel(cx)
        } else {
            self.render_download_panel(cx)
        };

        v_flex()
            .size_full()
            .child(TitleBar::new().child(Label::new("ezdownload")))
            .child(tab_bar)
            .child(v_flex().flex_1().min_h_0().gap_3().p_4().child(panel))
            // Прогресс и статус — общие для вкладок, под ними (finding [34])
            .when_some(self.progress, |el, (done, total)| {
                let frac = if total > 0 {
                    (done as f32 / total as f32).min(1.0)
                } else {
                    0.0
                };
                el.child(
                    v_flex()
                        .w_full()
                        .px_4()
                        .gap_1()
                        .child(Progress::new("download-progress").value(frac))
                        .child(Label::new(format!(
                            "Скачиваю: {} из {} ({}%)",
                            fmt_size(done),
                            fmt_size(total),
                            (frac * 100.0) as u32
                        ))),
                )
            })
            .child(Label::new(self.status.clone()).px_4().pb_4())
    }
}

impl EzDownloadView {
    /// Тело формы вкладки «Скачать» (T2): выбор подключения, поля endpoint/ключи/Path,
    /// «Сохранить в» и кнопка «Скачать». Прогресс и статус — общие, рендерятся в `render`.
    fn render_download_panel(&mut self, cx: &mut Context<Self>) -> AnyElement {
        let busy = self.busy;
        let manual = self.manual_mode();

        // Обзор: нативный диалог выбора каталога, результат в поле «Сохранить в»
        let browse_button =
            Button::new("browse")
                .label("…")
                .on_click(cx.listener(|_, _, _, cx| {
                    let weak = cx.entity().downgrade();
                    cx.spawn(async move |_this, cx| {
                        if let Some(folder) = rfd::AsyncFileDialog::new().pick_folder().await {
                            let path = folder.path().display().to_string();
                            weak.update_in(cx, |view, window, cx| {
                                view.dest_dir.update(cx, |input, cx| {
                                    input.set_value(path.clone(), window, cx);
                                });
                                cx.notify();
                            })
                            .ok();
                        }
                    })
                    .detach();
                }));

        // Скачать путь из поля Path: файл — как файл, директория — всё в zip-архиве.
        let download_button = Button::new("download")
            .primary()
            .label(if busy {
                "Скачиваю..."
            } else {
                "Скачать"
            })
            .loading(busy)
            .disabled(busy)
            .on_click(cx.listener(|this, _, _, cx| {
                if this.busy {
                    return;
                }
                let conn = Conn::from_view(this, cx);
                this.start_download(conn, cx);
            }));

        // Выбор готового подключения из ~/.mc/config.json (алиасы mc)
        let select_button = if self.aliases.is_empty() {
            None
        } else {
            let names: Vec<SharedString> =
                self.aliases.iter().map(|a| a.name.clone().into()).collect();
            let selected = self.alias_ix;
            let weak = cx.entity().downgrade();
            Some(
                Button::new("alias-select")
                    .label(if manual {
                        "Ручной ввод".to_string()
                    } else {
                        self.aliases[selected].name.clone()
                    })
                    .outline()
                    .dropdown_caret(true)
                    .dropdown_menu(move |menu, _, _| {
                        let mut menu = menu.scrollable(true);
                        for (ix, name) in names.iter().enumerate() {
                            let weak = weak.clone();
                            menu = menu.item(
                                PopupMenuItem::new(name.clone())
                                    .checked(ix == selected)
                                    .on_click(move |_, _, cx| {
                                        if let Some(view) = weak.upgrade() {
                                            view.update(cx, |view, cx| {
                                                view.alias_ix = ix;
                                                cx.notify();
                                            });
                                        }
                                    }),
                            );
                        }
                        let weak = weak.clone();
                        menu.item(
                            PopupMenuItem::new("Ручной ввод")
                                .checked(selected == usize::MAX)
                                .on_click(move |_, _, cx| {
                                    if let Some(view) = weak.upgrade() {
                                        view.update(cx, |view, cx| {
                                            view.alias_ix = usize::MAX;
                                            cx.notify();
                                        });
                                    }
                                }),
                        )
                    }),
            )
        };

        v_flex()
            .gap_3()
            .when_some(select_button, |el, btn| {
                el.child(
                    h_flex()
                        .gap_2()
                        .w_full()
                        .child(Label::new("Подключение"))
                        .child(btn),
                )
            })
            .child(
                h_flex()
                    .gap_2()
                    .w_full()
                    .child(Label::new("Endpoint"))
                    .child(Input::new(&self.endpoint).disabled(!manual).flex_1()),
            )
            .child(
                h_flex()
                    .gap_2()
                    .w_full()
                    .child(Label::new("Access key"))
                    .child(
                        Input::new(&self.access_key)
                            .mask_toggle()
                            .disabled(!manual)
                            .flex_1(),
                    )
                    .child(Label::new("Secret key"))
                    .child(
                        Input::new(&self.secret_key)
                            .mask_toggle()
                            .disabled(!manual)
                            .flex_1(),
                    ),
            )
            .child(
                h_flex()
                    .gap_2()
                    .w_full()
                    .child(Label::new("Path"))
                    .child(Input::new(&self.path).flex_1()),
            )
            .child(
                h_flex()
                    .gap_2()
                    .w_full()
                    .child(Label::new("Сохранить в"))
                    .child(Input::new(&self.dest_dir).flex_1())
                    .child(browse_button)
                    .child(download_button),
            )
            .into_any_element()
    }

    /// Панель «Обзор» (T7/T8): breadcrumb, фильтр, кнопки «Открыть»/«Вверх»/
    /// «Скачать выбранное», прокручиваемый список строк. Ошибки — только здесь
    /// (T6): общий `status` не затирается.
    fn render_browse_panel(&mut self, cx: &mut Context<Self>) -> AnyElement {
        let bucket = self.browse.bucket.clone();
        // Текущий уровень: None (не загружен) трактуем как корень ""
        let current_prefix = self.browse.prefix.clone().unwrap_or_default();
        let segments: Vec<String> = current_prefix
            .split('/')
            .filter(|s| !s.is_empty())
            .map(|s| s.to_string())
            .collect();

        // Родительский каталог уровня для «Вверх»: "docs/sub/" → "docs/", "docs/" → ""
        let up_prefix = {
            let trimmed = current_prefix.trim_end_matches('/');
            match trimmed.rfind('/') {
                Some(i) => trimmed[..=i].to_string(),
                None => String::new(),
            }
        };

        // Строка breadcrumb: сегмент-бакет + сегменты уровней, разделённые «/».
        // Клик по сегменту Navigates в соответствующий уровень (T9: request_level).
        let mut breadcrumb = h_flex().gap_1().items_center().flex_shrink_0();
        let root_bucket = bucket.clone();
        breadcrumb = breadcrumb.child(
            Button::new("crumb-bucket")
                .ghost()
                .label(root_bucket.clone())
                .on_click(cx.listener(move |this, _, _, cx| {
                    this.navigate_to_folder("", cx);
                })),
        );
        let mut acc = String::new();
        for (k, seg) in segments.iter().enumerate() {
            // Префикс уровня для сегмента k: segments[..=k] через «/» + хвостовой «/»
            if k > 0 {
                acc.push('/');
            }
            acc.push_str(seg);
            let target = format!("{acc}/");
            breadcrumb = breadcrumb.child(Label::new("/")).child(
                Button::new(format!("crumb-{k}"))
                    .ghost()
                    .label(seg.clone())
                    .on_click(cx.listener(move |this, _, _, cx| {
                        this.navigate_to_folder(&target, cx);
                    })),
            );
        }

        // «Вверх» disabled на корне
        let up_disabled = up_prefix.is_empty();
        let up_target = up_prefix.clone();
        let up_button = Button::new("up")
            .label("Вверх")
            .disabled(up_disabled)
            .on_click(cx.listener(move |this, _, _, cx| {
                this.navigate_to_folder(&up_target, cx);
            }));

        // «Открыть» (finding [11]): папка → войти; файл → путь в поле path без
        // скачивания; нет выделения → перезапрос текущего уровня.
        let current_prefix_for_open = current_prefix.clone();
        let open_button = Button::new("open")
            .primary()
            .label("Открыть")
            .on_click(cx.listener(move |this, _: &ClickEvent, _, cx| {
                let key = this.browse.selected.clone();
                match key {
                    Some(key) => {
                        // Кланируем данные строки до мутаций, чтобы не держать
                        // immutuable-заимствование this.browse.all через вызовы
                        let entry = this.browse.all.iter().find(|e| e.key == key);
                        match entry {
                            Some(e) if e.is_dir => {
                                let folder_key = e.key.clone();
                                this.navigate_to_folder(&folder_key, cx);
                            }
                            Some(e) => {
                                // Файл: переносим путь в поле path без запроса (T7)
                                let trimmed = e.key.trim_matches('/').to_string();
                                let bucket = this.browse.bucket.clone();
                                let path = if bucket.is_empty() {
                                    trimmed
                                } else {
                                    format!("{}/{}", bucket, trimmed)
                                };
                                this.pending_path = Some(path);
                                cx.notify();
                            }
                            None => {
                                this.request_level(&current_prefix_for_open, cx);
                            }
                        }
                    }
                    None => {
                        // Нет выделения: перезапрос текущего уровня
                        this.request_level(&current_prefix_for_open, cx);
                    }
                }
            }));

        // «Скачать выбранное» (T8): conditions disabled — нет выделения, busy,
        // loading, или расхождение conn с формой по (endpoint, ak, sk) + bucket.
        let download_sel_disabled = self.browse.selected.is_none()
            || self.busy
            || self.browse.loading
            || !self
                .browse
                .conn
                .as_ref()
                .map(|c| conn_matches_form(c, &raw_conn(self, cx)))
                .unwrap_or(false);
        let download_sel_button = Button::new("download-selected")
            .label("Скачать выбранное")
            .disabled(download_sel_disabled)
            .on_click(cx.listener(|this, _, _, cx| {
                let Some(key) = this.browse.selected.clone() else {
                    return;
                };
                if this.busy {
                    return;
                }
                // Базовый Conn из полей формы с path = <bucket>/<ключ строки> (T8)
                let mut conn = Conn::from_view(this, cx);
                conn.path = format!("{}/{}", this.browse.bucket, key);
                this.start_download(conn, cx);
            }));

        // Список строк: прокручиваемый контейнер (T7). `.id()` переводит Div в
        // Stateful<Div>, на котором доступен StatefulInteractiveElement::overflow_y_scroll.
        let mut rows = v_flex()
            .flex_1()
            .min_h_0()
            .gap_1()
            .id("browse-rows")
            .overflow_y_scroll();
        let shown = self.browse.shown.clone();
        if shown.is_empty() {
            rows = rows.child(Label::new("Пусто"));
        }
        for entry in shown {
            let key = entry.key.clone();
            let is_dir = entry.is_dir;
            let name = entry.name.clone();
            let selected = self.browse.selected.as_deref() == Some(entry.key.as_str());
            let row_key = key.clone();
            let row = div()
                .id(SharedString::from(format!("row-{key}")))
                .flex_shrink_0()
                .px_2()
                .py_1()
                .rounded_sm()
                .cursor_pointer()
                // Двойной клик по папке → вход; иначе выделение (T8)
                .on_click(cx.listener(move |this, ev: &ClickEvent, _, cx| {
                    if ev.click_count() >= 2 && is_dir {
                        this.navigate_to_folder(&row_key, cx);
                    } else {
                        this.browse.selected = Some(row_key.clone());
                        cx.notify();
                    }
                }))
                .child(
                    h_flex()
                        .gap_2()
                        .w_full()
                        .items_center()
                        .when(selected, |el| el.bg(rgb(0x33507a)))
                        .child(Label::new(if is_dir {
                            "📁".to_string()
                        } else {
                            "📄".to_string()
                        }))
                        .child(Label::new(name.clone()))
                        .when(!is_dir, |el| {
                            el.child(Label::new(fmt_size(entry.size)).ml_auto())
                        }),
                );
            rows = rows.child(row);
        }

        let loading = self.browse.loading;
        let error = self.browse.error.clone();
        let filter = self.browse.filter.clone();

        v_flex()
            .size_full()
            .gap_3()
            .child(breadcrumb)
            .child(
                h_flex()
                    .gap_2()
                    .w_full()
                    .items_center()
                    .child(Input::new(&filter).flex_1())
                    .child(open_button)
                    .child(up_button)
                    .child(download_sel_button),
            )
            .when(loading, |el| el.child(Label::new("Загрузка...")))
            .when_some(error, |el, msg| el.child(Label::new(msg)))
            .child(rows)
            .into_any_element()
    }
}

fn main() {
    gpui_kit::application()
        .with_assets(gpui_kit::assets::Assets)
        .run(|cx: &mut App| {
            gpui_kit::init(cx);

            // Выход по Ctrl+Q (Cmd+Q на macOS)
            cx.bind_keys([
                KeyBinding::new("ctrl-q", Quit, None),
                KeyBinding::new("cmd-q", Quit, None),
            ]);
            cx.on_action(|_: &Quit, cx| cx.quit());

            let bounds = Bounds::centered(None, size(px(900.0), px(600.0)), cx);
            gpui_kit::open_window(
                WindowOptions {
                    window_bounds: Some(WindowBounds::Windowed(bounds)),
                    // Рисуем свой title bar с кнопками min/max/close
                    window_decorations: Some(WindowDecorations::Client),
                    ..TitleBar::window_options()
                },
                cx,
                |window, cx| cx.new(|cx| EzDownloadView::new(window, cx)),
            )
            .detach_and_log_err(cx);
        });
}
