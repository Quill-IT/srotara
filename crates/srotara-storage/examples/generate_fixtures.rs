use std::fs;
use std::path::PathBuf;

use srotara_storage::{ALL_FILE_KINDS, FileImageSpec, FileKind, build_file_image, sha256_bytes};

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let output = std::env::args_os()
        .nth(1)
        .map(PathBuf::from)
        .ok_or("usage: generate_fixtures <output-directory>")?;
    fs::create_dir_all(&output)?;
    let collection_id = *uuid::Uuid::from_u128(0x0123456789abcdef0123456789abcdef).as_bytes();

    for kind in ALL_FILE_KINDS {
        let identity = if kind == FileKind::Catalog {
            [0; 16]
        } else {
            collection_id
        };
        let payload = format!("srotara-v1-golden-{}", kind.label());
        let image = build_file_image(FileImageSpec {
            kind,
            collection_id: identity,
            partition_id: 0,
            schema_version: u32::from(kind != FileKind::Catalog),
            creation_sequence: 42,
            required_flags: 0,
            block_kind: kind as u16,
            block_flags: 0,
            payload: payload.as_bytes(),
        })?;
        let path = output.join(format!("{}.srt", kind.label()));
        fs::write(&path, &image)?;
        fs::write(
            output.join(format!("{}.sha256", kind.label())),
            format!("{:x}\n", DigestDisplay(sha256_bytes(&image))),
        )?;
    }

    let catalog = fs::read(output.join("catalog.srt"))?;
    fs::write(output.join("malformed-truncated.srt"), &catalog[..20])?;
    let mut corrupt = catalog.clone();
    corrupt[80] ^= 0x40;
    fs::write(output.join("malformed-block-checksum.srt"), corrupt)?;
    Ok(())
}

struct DigestDisplay([u8; 32]);

impl std::fmt::LowerHex for DigestDisplay {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        for byte in self.0 {
            write!(formatter, "{byte:02x}")?;
        }
        Ok(())
    }
}
