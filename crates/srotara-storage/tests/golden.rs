use std::fs;
use std::path::PathBuf;

use srotara_storage::{ALL_FILE_KINDS, FileKind, MappedFile, StorageError, sha256_bytes};

#[test]
fn every_v1_file_kind_has_a_cross_platform_golden_fixture() {
    let root = fixture_root();
    let collection_id = *uuid::Uuid::from_u128(0x0123456789abcdef0123456789abcdef).as_bytes();
    for kind in ALL_FILE_KINDS {
        let path = root.join(format!("{}.srt", kind.label()));
        let expected_collection = if kind == FileKind::Catalog {
            [0; 16]
        } else {
            collection_id
        };
        let mapping =
            MappedFile::open(&path, kind, Some(expected_collection)).expect("golden mapping");
        assert_eq!(mapping.header().creation_sequence, 42);
        assert_eq!(
            mapping.first_block(kind as u16).expect("block").kind,
            kind as u16
        );
        let expected_digest = fs::read_to_string(root.join(format!("{}.sha256", kind.label())))
            .expect("golden digest");
        assert_eq!(hex(mapping.sha256()), expected_digest.trim());
        assert_eq!(mapping.sha256(), sha256_bytes(mapping.bytes()));
    }
}

#[test]
fn malformed_golden_fixtures_fail_closed() {
    let root = fixture_root();
    assert!(matches!(
        MappedFile::open(
            &root.join("malformed-truncated.srt"),
            FileKind::Catalog,
            None
        ),
        Err(StorageError::Truncated)
    ));
    let corrupt = MappedFile::open(
        &root.join("malformed-block-checksum.srt"),
        FileKind::Catalog,
        None,
    )
    .expect("header remains valid");
    assert!(matches!(
        corrupt.first_block(FileKind::Catalog as u16),
        Err(StorageError::BlockChecksum)
    ));
}

fn fixture_root() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../../fixtures/storage-v1")
}

fn hex(bytes: [u8; 32]) -> String {
    bytes
        .into_iter()
        .map(|byte| format!("{byte:02x}"))
        .collect()
}
