//! systemd gives each service its own writable directory under /run/xmip.

use super::{LINUX_FOLDER, Path, PathBuf, Standing, env, fs, standing};

pub(super) fn own_directory() -> Option<PathBuf> {
    let path = PathBuf::from(env::var_os("RUNTIME_DIRECTORY")?);
    (path.parent()? == Path::new(LINUX_FOLDER)
        && !path.as_os_str().as_encoded_bytes().contains(&b':'))
    .then(|| path.join("process"))
}

pub(super) fn read(interactive: &Path, root: &Path) -> Vec<Standing> {
    let mut found = standing(interactive);
    let Ok(entries) = fs::read_dir(root) else {
        return found;
    };
    let mut directories = entries
        .filter_map(Result::ok)
        .filter(|entry| entry.file_type().is_ok_and(|kind| kind.is_dir()))
        .map(|entry| entry.path().join("process"))
        .filter(|path| path.symlink_metadata().is_ok_and(|info| info.is_dir()))
        .collect::<Vec<_>>();
    directories.sort();
    for path in directories {
        found.extend(standing(&path));
    }
    found
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::declared::declare_in;
    use node::{Declaration, Purpose};
    use std::os::unix::fs::symlink;

    #[test]
    fn separate_services_are_visible_beside_interactive_processes() {
        let scratch = file::temporary::Folder::new("declared-services");
        let root = scratch.join("run");
        let user = scratch.join("user");
        let declaration = Declaration::new("xmip", "xmip:///", Purpose::Runtime).expect("a name");
        let _user = declare_in(&declaration, &user).expect("interactive");
        let _first = declare_in(&declaration, &root.join("first/process")).expect("first");
        let _second = declare_in(&declaration, &root.join("second/process")).expect("second");
        symlink(root.join("first"), root.join("alias")).expect("linked service");
        fs::create_dir(root.join("third")).expect("third");
        symlink(&user, root.join("third/process")).expect("linked directory");
        assert_eq!(read(&user, &root).len(), 3);
        assert_eq!(crate::declared::discover(Some(&user)).len(), 1);
    }
}
