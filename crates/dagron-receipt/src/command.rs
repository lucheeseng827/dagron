//! The check as a command, for whoever was handed a receipt.

use std::fmt::Display;
use std::path::Path;

use crate::document::shown;
use crate::sign::{verify, PublicKey};
use crate::{check, sha256, Refused};

/// Check the receipt in the file that `args` names first. With more of them, check that the
/// signature in the second is by one of the public keys, PEM files, in the rest.
///
/// What there is to say of a good receipt; or why it is not one, with the exit status that
/// says so: 2 when it is not good, and 1 when that could not be found out, as of a file that
/// cannot be read or a receipt of another version. **A good receipt of two tables that differ
/// is a good receipt**: what it says begins with the verdict.
pub fn command<A: AsRef<Path>>(args: &[A]) -> Result<String, (u8, String)> {
    let unknown = |why: String| (1, shown(&format!("could not check it: {why}")));
    let of = |path: &A, e: &dyn Display| unknown(format!("{}: {e}", path.as_ref().display()));
    let read = |path: &A| std::fs::read(path).map_err(|e| of(path, &e));
    let refused = |e: Refused| match e {
        Refused::Version { .. } => unknown(e.to_string()),
        _ => (2, format!("not good: {e}")),
    };
    match args {
        [receipt] => {
            let receipt = read(receipt)?;
            let good = check(&receipt).map_err(refused)?;
            Ok(format!(
                "{good}  sha256   {}\n  not signed\n",
                sha256(&receipt)
            ))
        }
        [receipt, signature, keys @ ..] if !keys.is_empty() => {
            let (receipt, signature) = (read(receipt)?, read(signature)?);
            let key = |path: &A| {
                PublicKey::from_pem(&String::from_utf8_lossy(&read(path)?))
                    .map_err(|e| of(path, &e))
            };
            let keys: Vec<PublicKey> = keys.iter().map(key).collect::<Result<_, _>>()?;
            let (good, by) = verify(&receipt, &signature, &keys).map_err(refused)?;
            Ok(format!(
                "{good}  sha256   {}\n  signed   by the key {}\n",
                sha256(&receipt),
                by.id()
            ))
        }
        _ => Err((
            1,
            "give a RECEIPT, or a RECEIPT, its SIGNATURE and PUBLIC_KEY.pem...".into(),
        )),
    }
}
