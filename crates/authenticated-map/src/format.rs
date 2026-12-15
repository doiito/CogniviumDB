use crate::{MAXIMUM_NODE_BYTES, MAXIMUM_VALUE_BYTES, MapError, MapKey, NodeDigest, empty_root};

const MAGIC: &[u8; 8] = b"CGAMAP01";
pub(super) const BRANCH_BYTES: usize = 75;

#[derive(Clone, Copy)]
pub(super) struct Branch {
    pub bit: u16,
    pub left: NodeDigest,
    pub right: NodeDigest,
}

impl Branch {
    pub fn child(self, key: &MapKey) -> NodeDigest {
        if bit_is_set(key, self.bit) {
            self.right
        } else {
            self.left
        }
    }
    pub fn replace(mut self, key: &MapKey, digest: NodeDigest) -> Self {
        if bit_is_set(key, self.bit) {
            self.right = digest;
        } else {
            self.left = digest;
        }
        self
    }
}

pub(super) enum Node<'a> {
    Branch(Branch),
    Leaf { key: MapKey, value: &'a [u8] },
}

pub(super) fn valid_child(digest: &NodeDigest) -> bool {
    *digest != [0; 32] && *digest != empty_root()
}

pub(super) fn hash(bytes: &[u8]) -> NodeDigest {
    let mut hasher = blake3::Hasher::new();
    hasher.update(b"cognivium.authenticated-map.node.v1\0");
    hasher.update(bytes);
    *hasher.finalize().as_bytes()
}

pub(super) fn bit_is_set(key: &MapKey, bit: u16) -> bool {
    key[usize::from(bit / 8)] & (0x80 >> (bit % 8)) != 0
}

pub(super) fn first_difference(a: &MapKey, b: &MapKey) -> Option<u16> {
    a.iter().zip(b).enumerate().find_map(|(index, (a, b))| {
        let xor = a ^ b;
        (xor != 0).then(|| (index * 8 + xor.leading_zeros() as usize) as u16)
    })
}

pub(super) fn decode(bytes: &[u8]) -> Result<Node<'_>, MapError> {
    if bytes.len() < 9 || bytes.len() > MAXIMUM_NODE_BYTES || &bytes[..8] != MAGIC {
        return Err(MapError::InvalidNode);
    }
    match bytes[8] {
        0 if bytes.len() >= 43 => {
            let length = usize::from(u16::from_le_bytes([bytes[41], bytes[42]]));
            if length > MAXIMUM_VALUE_BYTES || bytes.len() != 43 + length {
                return Err(MapError::InvalidNode);
            }
            Ok(Node::Leaf {
                key: bytes[9..41].try_into().map_err(|_| MapError::InvalidNode)?,
                value: &bytes[43..],
            })
        }
        1 if bytes.len() == BRANCH_BYTES => {
            let branch = Branch {
                bit: u16::from_le_bytes([bytes[9], bytes[10]]),
                left: bytes[11..43]
                    .try_into()
                    .map_err(|_| MapError::InvalidNode)?,
                right: bytes[43..75]
                    .try_into()
                    .map_err(|_| MapError::InvalidNode)?,
            };
            if branch.bit > 255
                || branch.left == branch.right
                || !valid_child(&branch.left)
                || !valid_child(&branch.right)
            {
                return Err(MapError::InvalidNode);
            }
            Ok(Node::Branch(branch))
        }
        _ => Err(MapError::InvalidNode),
    }
}

pub(super) fn leaf(key: &MapKey, value: &[u8]) -> Vec<u8> {
    let mut bytes = Vec::with_capacity(43 + value.len());
    bytes.extend_from_slice(MAGIC);
    bytes.push(0);
    bytes.extend_from_slice(key);
    bytes.extend_from_slice(&(value.len() as u16).to_le_bytes());
    bytes.extend_from_slice(value);
    bytes
}

pub(super) fn branch(branch: Branch) -> Vec<u8> {
    let mut bytes = Vec::with_capacity(BRANCH_BYTES);
    bytes.extend_from_slice(MAGIC);
    bytes.push(1);
    bytes.extend_from_slice(&branch.bit.to_le_bytes());
    bytes.extend_from_slice(&branch.left);
    bytes.extend_from_slice(&branch.right);
    bytes
}
