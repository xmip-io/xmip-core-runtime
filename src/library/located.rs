//! Where a Module's library is on this machine.

use abi::ModuleEntrypoint;
use configure::ModuleConfiguration;
use std::path::{Path, PathBuf};

/// Where a started Module's library is on this machine: its `library_path`
/// read against `base`, the folder the node's configuration is in, as every
/// other path a node's configuration names is — never against the working
/// directory the service happens to run in; a path written absolute as
/// written. A path whose last part names the module, not a file, is the
/// library this platform names for it: naming is the platform's
/// convention, and the host applies it rather than the module author
/// (`xmip_module.h` section 1), so one configuration names a module's
/// library on every system.
///
/// # Errors
/// As [`library`].
pub fn located(module: &ModuleConfiguration, base: &Path) -> Result<PathBuf, String> {
    library(module).map(|path| base.join(platform_named(Path::new(path))))
}

/// `path` with its last part named as this platform names a module's
/// library, where that part names a module: one written with a library's
/// suffix, `.dll`, `.so` (a versioned `.so.` too) or `.dylib`, is a file,
/// as written.
fn platform_named(path: &Path) -> PathBuf {
    let Some(name) = path.file_name().and_then(|name| name.to_str()) else {
        return path.to_path_buf();
    };
    let lower = name.to_ascii_lowercase();
    let file = [".dll", ".so", ".dylib"]
        .iter()
        .any(|suffix| lower.ends_with(suffix))
        || lower.contains(".so.");
    if file {
        path.to_path_buf()
    } else {
        path.with_file_name(abi::boundaries::library_file_name(name))
    }
}

/// The library a started Module's manifest names, as written.
///
/// # Errors
/// The Module names no library — it runs as its own executable, or names
/// nothing to load — or names an entrypoint other than the header's one.
pub fn library(module: &ModuleConfiguration) -> Result<&str, String> {
    match &module.manifest.entrypoint {
        ModuleEntrypoint::Library {
            symbol: Some(symbol),
            ..
        } if symbol != abi::XMIP_ENTRYPOINT => Err(format!(
            "the module '{}' names the entrypoint '{symbol}'; a conforming module exports \
             exactly {} (header section 7)",
            module.name,
            abi::XMIP_ENTRYPOINT
        )),
        ModuleEntrypoint::Library { path, .. } => Ok(path),
        ModuleEntrypoint::Executable { .. } => Err(format!(
            "the module '{}' runs as its own executable, and this runtime starts no \
             Module out of process yet",
            module.name
        )),
        // Nothing, and any way of starting a later ABI adds.
        _ => Err(format!(
            "the module '{}' names no library to load",
            module.name
        )),
    }
}
