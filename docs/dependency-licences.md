# Dependency licences

Generated from `cargo metadata --locked --all-features --format-version 1` for the workspace
(443 packages with all features enabled; 392 packages under default features, including the
vendored `tokensave-core` 0.1.9 engine and its dependencies). These are the SPDX expressions the
crates declare. This is an inventory, not a legal review.

Moving from monolithic TokenSave `7.16.0` to `tokensave-core` `0.1.9` (`libsql 0.10.0` with
`core` feature only) dropped 148 packages under `--all-features` (591 → 443). `webpki-roots`
1.0.8 (`CDLA-Permissive-2.0`) is only pulled in when the optional `eval-embedding-endpoint`
feature is enabled (`ureq`).

| Declared licence | Packages |
| --- | ---: |
| MIT OR Apache-2.0 | 236 |
| MIT | 92 |
| Unicode-3.0 | 18 |
| Apache-2.0 OR MIT | 16 |
| MIT/Apache-2.0 | 16 |
| Unlicense OR MIT | 11 |
| Apache-2.0 | 10 |
| Apache-2.0 WITH LLVM-exception OR Apache-2.0 OR MIT | 7 |
| Apache-2.0/MIT | 5 |
| BSD-2-Clause OR Apache-2.0 OR MIT | 4 |
| ISC | 3 |
| Zlib | 3 |
| Apache-2.0 OR MIT OR Zlib | 2 |
| BSD-3-Clause | 2 |
| MIT OR Apache-2.0 OR LGPL-2.1-or-later | 2 |
| Unlicense/MIT | 2 |
| (Apache-2.0 OR MIT) AND BSD-3-Clause | 1 |
| (MIT OR Apache-2.0) AND Unicode-3.0 | 1 |
| 0BSD OR MIT OR Apache-2.0 | 1 |
| Apache-2.0 / MIT | 1 |
| Apache-2.0 AND ISC | 1 |
| Apache-2.0 OR BSL-1.0 | 1 |
| Apache-2.0 OR ISC OR MIT | 1 |
| CC0-1.0 OR MIT-0 OR Apache-2.0 | 1 |
| CDLA-Permissive-2.0 | 1 |
| MIT OR Apache-2.0 OR Zlib | 1 |
| MIT OR Zlib OR Apache-2.0 | 1 |
| MPL-2.0 | 1 |
| Zlib OR Apache-2.0 OR MIT | 1 |
| none declared | 1 |

## Needs attention before redistributing binaries

| Package | Declared | Note |
| --- | --- | --- |
| `option-ext` 0.2.0 | MPL-2.0 | File-level copyleft. Unmodified use as a dependency is permitted; keep its licence text and source available with any binary. |
| `webpki-roots` 1.0.8 | CDLA-Permissive-2.0 | Only under optional feature `eval-embedding-endpoint` (`ureq`). Permissive data licence for the root certificate list; requires its notice if redistributed with that feature enabled. |
| `r-efi` 5.3.0 and 6.0.0 | MIT OR Apache-2.0 OR LGPL-2.1-or-later | Choose MIT or Apache-2.0; the LGPL option is not needed. |
| `ryu` 1.0.23 | Apache-2.0 OR BSL-1.0 | Choose Apache-2.0; BSL-1.0 is also permissive. |
| `model2vec-rs` 0.3.0 | none declared | The crate ships an MIT `LICENSE` file (Copyright (c) 2025 The Minish Lab) but no `license` field. |

Regenerate with:

```bash
cargo metadata --locked --all-features --format-version 1
```
