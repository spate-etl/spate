use super::*;

#[derive(Serialize, ClickHouseRow)]
struct NestedTags {
    id: u64,
    #[serde(rename = "tags.key")]
    tags_key: Vec<String>,
    #[serde(rename = "tags.value")]
    tags_value: Vec<String>,
}

#[test]
fn a_flattened_nested_column_is_accepted_and_quoted_as_one_identifier() {
    validate_columns(NestedTags::COLUMNS).expect("dotted column names are valid");
    assert_eq!(
        insert_statement("events", NestedTags::COLUMNS, ClickHouseFormat::RowBinary),
        "INSERT INTO `events` (`id`, `tags.key`, `tags.value`) \
         FORMAT RowBinaryWithNamesAndTypes"
    );
}

/// Each format names itself in the `INSERT`, and only RowBinary carries
/// its schema separately: a Native block already names its own columns.
#[test]
fn each_format_names_itself_in_the_insert_statement() {
    assert_eq!(
        insert_statement("t", IdName::COLUMNS, ClickHouseFormat::Native),
        "INSERT INTO `t` (`id`, `name`) FORMAT Native"
    );
    assert_eq!(
        insert_statement("t", IdName::COLUMNS, ClickHouseFormat::RowBinary),
        "INSERT INTO `t` (`id`, `name`) FORMAT RowBinaryWithNamesAndTypes"
    );
}

/// A sink query sends no `Accept-Encoding` whatever `compression` names,
/// so the server answers it uncompressed.
#[tokio::test]
#[expect(
    clippy::disallowed_methods,
    reason = "a test task ends when the test's runtime drops"
)]
async fn a_sink_query_asks_for_an_uncompressed_response() {
    use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    let server = tokio::spawn(async move {
        let (mut tcp, _) = listener.accept().await.unwrap();
        let mut head = Vec::new();
        let mut buf = [0u8; 1024];
        while !head.windows(4).any(|w| w == b"\r\n\r\n") {
            let n = tcp.read(&mut buf).await.unwrap();
            assert_ne!(n, 0, "the request ended inside its head");
            head.extend_from_slice(&buf[..n]);
        }
        tcp.write_all(b"HTTP/1.1 200 OK\r\ncontent-length: 0\r\n\r\n")
            .await
            .unwrap();
        String::from_utf8(head).unwrap().to_ascii_lowercase()
    });
    let mut cfg = ClickHouseSinkConfig::new("t");
    cfg.compression = ClickHouseCompression::Zstd(3);
    let builder = ClickHouseSinkBuilder::new(cfg, store(&[&url])).unwrap();
    builder.endpoints[0][0]
        .client()
        .query("SELECT 1")
        .execute()
        .await
        .unwrap();
    let head = server.await.unwrap();
    assert!(head.starts_with("post "), "{head}");
    assert!(!head.contains("accept-encoding"), "{head}");
}
