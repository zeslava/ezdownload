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
        input::{Input, InputState},
        label::Label,
        menu::{DropdownMenu as _, PopupMenuItem},
        progress::Progress,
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
}

impl Render for EzDownloadView {
    fn render(&mut self, window: &mut Window, cx: &mut Context<Self>) -> impl IntoElement {
        let busy = self.busy;
        let manual = self.manual_mode();

        // Смена подключения из меню применяется к полям здесь: обработчик клика
        // по пункту popup-меню не имеет доступа к Window (нужен для set_value).
        self.apply_selection(window, cx);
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
                let dest_dir = this.dest_dir.read(cx).value().to_string();
                this.save_settings(cx);
                this.busy = true;
                this.progress = None;
                this.status = "Скачиваю...".into();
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
            .size_full()
            .child(TitleBar::new().child(Label::new("ezdownload")))
            .child(
                v_flex()
                    .flex_1()
                    .min_h_0()
                    .gap_3()
                    .p_4()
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
                    .when_some(self.progress, |el, (done, total)| {
                        let frac = if total > 0 {
                            (done as f32 / total as f32).min(1.0)
                        } else {
                            0.0
                        };
                        el.child(
                            v_flex()
                                .w_full()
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
                    .child(Label::new(self.status.clone())),
            )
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
