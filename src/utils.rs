/// A helper module for encoding bytes into hexadecimal strings.
pub mod hex {
    pub fn encode(bytes: impl AsRef<[u8]>) -> String {
        let mut hex_string = String::with_capacity(bytes.as_ref().len() * 2);
        for byte in bytes.as_ref() {
            hex_string.push_str(&format!("{byte:02x}"));
        }
        hex_string
    }
}
