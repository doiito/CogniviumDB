//! WAL v4 stores the algorithm and lowercase hex on disk. In memory a digest
//! has already crossed that validation boundary and needs no heap allocation.

use std::borrow::Cow;

use serde::{Deserialize, Deserializer, Serialize, Serializer};

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) struct Digest32(blake3::Hash);

impl Digest32 {
    pub(crate) fn blake3(bytes: [u8; 32]) -> Self {
        Self(bytes.into())
    }

    pub(crate) fn matches_blake3(&self, bytes: [u8; 32]) -> bool {
        self.0.as_bytes() == &bytes
    }

    pub(crate) fn blake3_bytes(&self) -> [u8; 32] {
        *self.0.as_bytes()
    }

    // Settlement v1 hashes the hex text even though the digest is now binary.
    pub(super) fn hash_hex(&self, hasher: &mut blake3::Hasher) {
        hasher.update(self.0.to_hex().as_bytes());
    }
}

impl Serialize for Digest32 {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        use serde::ser::SerializeStruct;
        let mut object = serializer.serialize_struct("Digest32", 2)?;
        object.serialize_field("algorithm", "blake3")?;
        object.serialize_field("value", self.0.to_hex().as_str())?;
        object.end()
    }
}

impl<'de> Deserialize<'de> for Digest32 {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        #[derive(Deserialize)]
        #[serde(deny_unknown_fields)]
        struct Wire<'a> {
            #[serde(borrow)]
            algorithm: Cow<'a, str>,
            #[serde(borrow)]
            value: Cow<'a, str>,
        }
        let wire = Wire::deserialize(deserializer)?;
        if wire.algorithm != "blake3" {
            return Err(serde::de::Error::custom("invalid WAL digest algorithm"));
        }
        let hex: &[u8; 64] = wire
            .value
            .as_bytes()
            .try_into()
            .map_err(|_| serde::de::Error::custom("invalid WAL digest length"))?;
        let mut bytes = [0; 32];
        for (i, byte) in bytes.iter_mut().enumerate() {
            let high = LOWER_HEX[usize::from(hex[2 * i])];
            let low = LOWER_HEX[usize::from(hex[2 * i + 1])];
            if high == u8::MAX || low == u8::MAX {
                return Err(serde::de::Error::custom("invalid lowercase WAL digest"));
            }
            *byte = high << 4 | low;
        }
        Ok(Self::blake3(bytes))
    }
}

const LOWER_HEX: [u8; 256] = {
    let digits = b"0123456789abcdef";
    let mut table = [u8::MAX; 256];
    let mut i = 0;
    while i < digits.len() {
        table[digits[i] as usize] = i as u8;
        i += 1;
    }
    table
};
