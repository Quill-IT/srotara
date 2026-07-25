#![no_main]

use libfuzzer_sys::fuzz_target;

fuzz_target!(|bytes: &[u8]| {
    if let Ok(record) = srotara_storage::parse_record(bytes) {
        let metadata = record.metadata();
        let _ = (
            metadata.document_id,
            metadata.document_version,
            metadata.commit_sequence,
        );
        if let Ok(fields) = record.fields() {
            for field in fields {
                let _ = field.decode();
            }
        }
    }
});
