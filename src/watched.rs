//! A fast search for watched accounts in raw transaction bytes.

use std::collections::HashSet;

use xrpl_crypto::AccountId;

/// Account ids to look for. A transaction names an account by its 20 raw bytes, wherever it does
/// so, which makes it possible to skip transactions without decoding them.
pub struct Watched {
    ids: HashSet<[u8; 20]>,
    /// Which first two bytes occur in `ids`. Rules out nearly every position with one lookup.
    prefixes: Vec<bool>,
}

impl Watched {
    pub fn new(accounts: impl IntoIterator<Item = AccountId>) -> Watched {
        let ids: HashSet<[u8; 20]> = accounts.into_iter().map(Into::into).collect();
        let mut prefixes = vec![false; 1 << 16];
        for id in &ids {
            prefixes[prefix(id)] = true;
        }
        Watched { ids, prefixes }
    }

    /// Whether `blob` contains a watched id anywhere. It can be wrong only by finding one that is
    /// there by chance.
    pub fn mentions(&self, blob: &[u8]) -> bool {
        blob.windows(20)
            .any(|w| self.prefixes[prefix(w)] && self.ids.contains(w))
    }
}

fn prefix(bytes: &[u8]) -> usize {
    usize::from(bytes[0]) << 8 | usize::from(bytes[1])
}
