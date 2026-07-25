#![no_main]

use libfuzzer_sys::fuzz_target;
use srotara_catalog::CollectionDefinition;

fuzz_target!(|data: &[u8]| {
    if let Ok(definition) = serde_yaml::from_slice::<CollectionDefinition>(data) {
        let _ = definition.normalize();
    }
});
