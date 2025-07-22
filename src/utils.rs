/// A helper module for encoding and decoding hexadecimal strings.
pub mod hex {
    /// Encodes a byte slice into a lowercase hexadecimal string.
    pub fn encode(bytes: impl AsRef<[u8]>) -> String {
        ::hex::encode(bytes)
    }

    /// Decodes a hexadecimal string into a byte slice.
    pub fn decode_to_slice(hex_str: &str, slice: &mut [u8]) -> Result<(), ::hex::FromHexError> {
        ::hex::decode_to_slice(hex_str, slice)
    }
}