//! Пробник разделителя (T4a): отдаёт ли RustFS `CommonPrefixes` при `delimiter=/` (риск U1).
//!
//! Запуск: cargo run --example list
//! Переменные окружения: EZ_ENDPOINT (по умолчанию http://localhost:9111),
//! EZ_ACCESS_KEY / EZ_SECRET_KEY (по умолчанию rustfsadmin/rustfsadmin),
//! EZ_BUCKET (по умолчанию test).
//!
//! Критерий gate: `contents` непустой (hello.txt, big.bin) и `docs/` присутствует
//! в `common_prefixes`; пустой результат — провал gate, а не опровержение U1.

use s3::{Bucket, creds::Credentials, region::Region};

fn main() {
    let endpoint = std::env::var("EZ_ENDPOINT").unwrap_or_else(|_| "http://localhost:9111".into());
    let access_key = std::env::var("EZ_ACCESS_KEY").unwrap_or_else(|_| "rustfsadmin".into());
    let secret_key = std::env::var("EZ_SECRET_KEY").unwrap_or_else(|_| "rustfsadmin".into());
    let bucket_name = std::env::var("EZ_BUCKET").unwrap_or_else(|_| "test".into());

    let region = Region::Custom {
        region: "us-east-1".to_string(),
        endpoint,
    };
    let credentials = Credentials::new(Some(&access_key), Some(&secret_key), None, None, None)
        .expect("credentials");
    let bucket = Bucket::new(&bucket_name, region, credentials)
        .expect("bucket")
        .with_path_style();

    // Корень бакета: `prefix` в API — ключевой префикс внутри бакета, а не путь;
    // для корня — пустая строка.
    let pages = bucket
        .list_blocking(String::new(), Some("/".into()))
        .expect("list root of bucket");

    let mut keys: Vec<String> = Vec::new();
    let mut prefixes: Vec<String> = Vec::new();
    for page in &pages {
        for o in &page.contents {
            keys.push(o.key.clone());
            println!("contents: {} ({} bytes)", o.key, o.size);
        }
        match &page.common_prefixes {
            Some(cs) => {
                for c in cs {
                    prefixes.push(c.prefix.clone());
                    println!("common_prefix: {}", c.prefix);
                }
            }
            None => println!("common_prefixes: (none)"),
        }
    }
    println!("---");
    println!("contents count: {}", keys.len());
    println!(
        "gate: contents непустой (hello.txt, big.bin): {}",
        keys.iter().any(|k| k == "hello.txt") && keys.iter().any(|k| k == "big.bin")
    );
    println!(
        "gate: docs/ в common_prefixes: {}",
        prefixes.iter().any(|p| p == "docs/")
    );
}
