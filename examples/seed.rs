//! Тестовая засевка бакета в локальный RustFS/MinIO для ручной проверки GUI.
//!
//! Запуск: cargo run --example seed
//! Переменные окружения: EZ_ENDPOINT (по умолчанию http://localhost:9111),
//! EZ_ACCESS_KEY / EZ_SECRET_KEY (по умолчанию rustfsadmin/rustfsadmin),
//! EZ_BUCKET (по умолчанию test).

use s3::{Bucket, BucketConfiguration, creds::Credentials, region::Region};

fn main() {
    let endpoint =
        std::env::var("EZ_ENDPOINT").unwrap_or_else(|_| "http://localhost:9111".into());
    let access_key =
        std::env::var("EZ_ACCESS_KEY").unwrap_or_else(|_| "rustfsadmin".into());
    let secret_key =
        std::env::var("EZ_SECRET_KEY").unwrap_or_else(|_| "rustfsadmin".into());
    let bucket_name = std::env::var("EZ_BUCKET").unwrap_or_else(|_| "test".into());

    let region = Region::Custom {
        region: "us-east-1".to_string(),
        endpoint,
    };
    let credentials = Credentials::new(Some(&access_key), Some(&secret_key), None, None, None)
        .expect("credentials");

    let bucket = Bucket::create_with_path_style_blocking(
        &bucket_name,
        region,
        credentials,
        BucketConfiguration::default(),
    )
    .expect("create bucket")
    .bucket;

    let cases: Vec<(&str, Vec<u8>)> = vec![
        ("hello.txt", b"Hello from rustfs!\n".to_vec()),
        ("docs/readme.md", b"# Test docs\n".to_vec()),
        ("docs/nested/file.log", vec![b'x'; 2048]),
        ("big.bin", vec![7u8; 5 * 1024 * 1024]),
    ];
    for (path, data) in cases {
        bucket
            .put_object_blocking(path, &data)
            .unwrap_or_else(|e| panic!("put {path}: {e}"));
        println!("put {path} ({} bytes)", data.len());
    }
    println!("bucket '{}' seeded", bucket_name);
}