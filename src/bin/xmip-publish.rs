//! SSH forced command. Only the artifact itself crosses stdin.
#![forbid(unsafe_code)]
use std::fs::{self, File};
use std::io::{self, Read, Write};
use std::path::{Path, PathBuf};
use std::process::ExitCode;

use codec::{digest::Sha256, hex, random};
use configure::directory::publication::Approval;
use xmip_core_runtime::plane::{Grants, Role};

fn main() -> ExitCode {
    let args: Vec<_> = std::env::args_os().skip(1).collect();
    let [path] = args.as_slice() else {
        return ExitCode::FAILURE;
    };
    match publish(Path::new(path)) {
        Ok(digest) => {
            let _reported = writeln!(io::stdout(), "{digest}");
            ExitCode::SUCCESS
        }
        Err(reason) => {
            let _reported = writeln!(io::stderr(), "REFUSED. {reason}");
            ExitCode::FAILURE
        }
    }
}

fn publish(path: &Path) -> Result<String, String> {
    let approved = Approval::read(path)?;
    Grants::require_account(&approved.cluster, Role::Developer)?;
    let target = &approved.destination;
    let suffix = hex::encode(&random::array::<16>());
    let stage = target.with_file_name(format!(".publish-{suffix}"));
    let mut options = File::options();
    options.create_new(true).write(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        options.mode(0o600);
    }
    let mut file = options
        .open(&stage)
        .map_err(|_io| "cannot stage artifact")?;
    let cleanup = Staged(stage);
    let digest = receive(&mut file, approved.bytes)?;
    if digest != approved.sha256 {
        return Err("artifact differs from approval".into());
    }
    permissions(target, &file).map_err(|_io| "cannot preserve deployment permissions")?;
    file.sync_all().map_err(|_io| "cannot sync artifact")?;
    drop(file);
    if Approval::read(path)? != approved {
        return Err("approval changed during transfer".into());
    }
    Grants::require_account(&approved.cluster, Role::Developer)?;
    fs::rename(&cleanup.0, target).map_err(|_io| "cannot replace artifact")?;
    file::synced::directory(target).map_err(|_io| "cannot confirm directory sync")?;
    Ok(digest)
}

struct Staged(PathBuf);

impl Drop for Staged {
    fn drop(&mut self) {
        let _removed = fs::remove_file(&self.0);
    }
}

fn receive(file: &mut File, mut remaining: u64) -> Result<String, String> {
    let mut input = io::stdin().lock();
    let mut buffer = vec![0; 65536];
    let mut hash = Sha256::new();
    loop {
        let n = input
            .read(&mut buffer)
            .map_err(|_io| "cannot read transfer")?;
        if n == 0 {
            break;
        }
        remaining = remaining
            .checked_sub(n as u64)
            .ok_or("transfer exceeds approval")?;
        hash.update(&buffer[..n]);
        file.write_all(&buffer[..n])
            .map_err(|_io| "cannot stage bytes")?;
    }
    drop(input);
    if remaining != 0 {
        return Err("incomplete transfer".into());
    }
    Ok(hex::encode(&hash.finish()))
}

fn permissions(path: &Path, file: &File) -> io::Result<()> {
    let original = path.symlink_metadata()?;
    #[cfg(unix)]
    {
        use std::os::unix::fs::MetadataExt;
        let staged = file.metadata()?;
        if staged.uid() != original.uid()
            || staged.gid() != original.gid()
            || original.mode() & 0o7022 != 0
        {
            return Err(io::Error::other("unsafe ownership or mode"));
        }
    }
    file.set_permissions(original.permissions())
}
