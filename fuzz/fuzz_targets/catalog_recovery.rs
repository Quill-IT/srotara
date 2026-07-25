#![no_main]

use libfuzzer_sys::fuzz_target;
use srotara_catalog::Catalog;

fuzz_target!(|data: &[u8]| {
    let Ok(root) = tempfile::tempdir() else {
        return;
    };
    let catalog_directory = root.path().join("catalog");
    if std::fs::create_dir_all(&catalog_directory).is_err() {
        return;
    }
    let path = catalog_directory.join("catalog-g00000000000000000001.srt");
    if std::fs::write(path, data).is_ok() {
        let _ = Catalog::open(root.path());
    }
});
