use base64::Engine;
use md5::Digest;

pub struct EtagCalculator;

impl EtagCalculator {
    pub fn content_md5(chunk: &[u8]) -> String {
        base64::prelude::BASE64_STANDARD.encode(md5::Md5::digest(chunk))
    }
}
