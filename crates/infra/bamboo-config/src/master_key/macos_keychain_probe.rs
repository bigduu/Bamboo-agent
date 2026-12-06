use std::fs::Permissions;
use std::io::Write;
use std::os::unix::fs::PermissionsExt;
use std::path::{Path, PathBuf};
use std::process::{Command, Output, Stdio};

use tempfile::TempDir;
use uuid::{uuid, Uuid};

use super::MASTER_KEY_SELECTION_FILE;
use super::{native_record, tests::write_confirmed_selection};
use super::{MasterKey, MasterKeyError, MasterKeyIdentity, MasterKeyResolver, MasterKeySource};

const DIRECTORY: Uuid = uuid!("36420000-0000-4000-8000-000000000001");
const OTHER_DIRECTORY: Uuid = uuid!("36420000-0000-4000-8000-000000000002");
const GENERATION: Uuid = uuid!("36420000-0000-4000-8000-000000000003");
const OTHER_GENERATION: Uuid = uuid!("36420000-0000-4000-8000-000000000004");
const DATABASE: &str = "bamboo-master-key-fixture.keychain-db";
const FIXTURE_KEY: [u8; 32] = [42; 32];

#[link(name = "Security", kind = "framework")]
extern "C" {
    fn SecKeychainGetUserInteractionAllowed(allowed: *mut u8) -> i32;
}

fn host_interaction_allowed() -> bool {
    let mut allowed = 0;
    // Boolean is an unsigned byte in Security.framework.
    assert_eq!(
        unsafe { SecKeychainGetUserInteractionAllowed(&mut allowed) },
        0
    );
    allowed != 0
}

fn checked(command: &mut Command) -> Output {
    let output = command.output().unwrap();
    assert!(
        output.status.success(),
        "{command:?} failed: {}",
        String::from_utf8_lossy(&output.stderr)
    );
    output
}

fn sign(reader: &Path, identifier: &str) {
    checked(
        Command::new("/usr/bin/codesign")
            .args(["--force", "--sign", "-", "--identifier", identifier])
            .arg(reader),
    );
    checked(
        Command::new("/usr/bin/codesign")
            .args(["--verify", "--strict"])
            .arg(reader),
    );
    let output = checked(
        Command::new("/usr/bin/codesign")
            .args(["--display", "--verbose=4"])
            .arg(reader),
    );
    for line in String::from_utf8_lossy(&output.stderr)
        .lines()
        .filter(|line| {
            ["Identifier=", "Signature=", "TeamIdentifier=", "CDHash="]
                .iter()
                .any(|prefix| line.starts_with(prefix))
        })
    {
        println!("{line}");
    }
}

struct Fixture {
    directory: TempDir,
    reader: PathBuf,
}

impl Fixture {
    fn command(&self, binary: &Path) -> Command {
        let mut command = Command::new(binary);
        command.current_dir(self.directory.path()).env_clear();
        command
    }

    fn reply(&self, binary: &Path, request: &[u8]) -> Output {
        let mut child = self
            .command(binary)
            .arg("probe")
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .unwrap();
        // Dropping the only writer completes the bounded, single request.
        let sent = child.stdin.take().unwrap().write_all(request);
        let output = child.wait_with_output().unwrap();
        sent.unwrap();
        assert!(
            output.status.success(),
            "native fixture probe failed: {}",
            String::from_utf8_lossy(&output.stderr)
        );
        output
    }

    fn resolve(&self, root: &Path, binary: &Path) -> Result<MasterKeyResolver, MasterKeyError> {
        MasterKeyResolver::open_with_native_source(root, |identity| {
            assert_eq!(identity.source, MasterKeySource::MacosKeychain);
            let result = self.reply(binary, native_record::account(identity).as_bytes());
            match result.stdout.as_slice() {
                // Only the checked synthetic record can yield the known fixture key.
                b"verified\n" => Ok(MasterKey::from_bytes(FIXTURE_KEY)),
                b"missing\n" => Err(MasterKeyError::KeyMissing),
                b"collection_missing\n" => Err(MasterKeyError::CollectionMissing),
                b"locked\n" => Err(MasterKeyError::KeyLocked),
                b"denied\n" => Err(MasterKeyError::KeyAccessDenied),
                b"record_mismatch\n" => Err(MasterKeyError::KeyMismatch),
                _ => Err(MasterKeyError::KeyUnavailable),
            }
        })
    }
}

impl Drop for Fixture {
    fn drop(&mut self) {
        if self.directory.path().join(DATABASE).exists() {
            let _ = self.command(&self.reader).arg("delete").output();
        }
    }
}

#[test]
#[ignore = "requires macOS Security.framework and the system compiler and signer"]
fn native_macos_keychain_probe() {
    let directory = tempfile::Builder::new()
        .prefix("bamboo-macos-keychain-")
        .permissions(Permissions::from_mode(0o700))
        .tempdir()
        .unwrap();
    let reader = directory.path().join("bamboo");
    let fixture = Fixture { directory, reader };
    let root = fixture.directory.path();
    let source =
        Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures/macos_keychain_probe.c");
    checked(
        Command::new("/usr/bin/xcrun")
            .args([
                "clang",
                "-Wall",
                "-Wextra",
                "-Werror",
                "-Wno-deprecated-declarations",
                "-Wl,-headerpad,0x10000",
                "-framework",
                "CoreFoundation",
                "-framework",
                "Security",
            ])
            .arg(source)
            .arg("-o")
            .arg(&fixture.reader),
    );
    let denied = root.join("denied-reader");
    std::fs::copy(&fixture.reader, &denied).unwrap();
    sign(&fixture.reader, "io.github.bigduu.bamboo.keychain-probe");
    sign(&denied, "io.github.bigduu.bamboo.keychain-probe-denied");
    print!(
        "{}",
        String::from_utf8_lossy(&checked(&mut Command::new("/usr/bin/sw_vers")).stdout)
    );
    print!(
        "{}",
        String::from_utf8_lossy(&checked(Command::new("/usr/bin/uname").arg("-m")).stdout)
    );
    assert!(
        host_interaction_allowed(),
        "the host starts with interaction allowed"
    );

    let key = MasterKey::from_bytes(FIXTURE_KEY);
    let selection = |label: &str, data_dir_id, key_id| {
        let path = root.join(label);
        std::fs::create_dir(&path).unwrap();
        let identity = MasterKeyIdentity {
            data_dir_id,
            key_id,
            source: MasterKeySource::MacosKeychain,
        };
        write_confirmed_selection(&path, &identity, &key);
        (path, identity)
    };
    let (selected, identity) = selection("selected", DIRECTORY, GENERATION);
    let (wrong_directory, _) = selection("other-directory", OTHER_DIRECTORY, GENERATION);
    let (wrong_generation, _) = selection("other-generation", DIRECTORY, OTHER_GENERATION);
    let descriptor = selected.join(MASTER_KEY_SELECTION_FILE);
    let saved = std::fs::read(&descriptor).unwrap();
    let read = |path: &Path| fixture.resolve(path, &fixture.reader);
    assert_eq!(
        read(&selected).unwrap_err(),
        MasterKeyError::CollectionMissing
    );
    assert_eq!(
        fixture.reply(&fixture.reader, b"").stdout,
        b"invalid_request\n"
    );
    let account = native_record::account(&identity);
    assert_eq!(
        fixture
            .reply(&fixture.reader, format!("{account}{account}").as_bytes())
            .stdout,
        b"invalid_request\n"
    );
    checked(
        fixture
            .command(&fixture.reader)
            .arg("seed")
            .arg(&fixture.reader)
            .stdin(Stdio::null()),
    );
    for phase in ["initial", "restart"] {
        let opened = read(&selected).unwrap();
        assert_eq!(opened.identity(), &identity);
        assert!(opened.key().as_ref() == FIXTURE_KEY);
        println!("{phase}: verified");
    }
    assert_eq!(
        read(&wrong_directory).unwrap_err(),
        MasterKeyError::KeyMissing
    );
    assert_eq!(
        read(&wrong_generation).unwrap_err(),
        MasterKeyError::KeyMissing
    );
    println!("foreign directory and generation: missing");
    assert_eq!(
        fixture.resolve(&selected, &denied).unwrap_err(),
        MasterKeyError::KeyAccessDenied
    );
    println!("untrusted signer: denied");
    checked(
        fixture
            .command(&fixture.reader)
            .arg("lock")
            .stdin(Stdio::null()),
    );
    assert_eq!(read(&selected).unwrap_err(), MasterKeyError::KeyLocked);
    println!("locked database: locked");
    assert_eq!(
        MasterKeyResolver::open(&selected).unwrap_err(),
        MasterKeyError::KeyUnavailable
    );
    assert_eq!(std::fs::read(descriptor).unwrap(), saved);
    assert!(
        host_interaction_allowed(),
        "probe changed the host interaction policy"
    );
    checked(
        fixture
            .command(&fixture.reader)
            .arg("delete")
            .stdin(Stdio::null()),
    );
    assert!(!root.join(DATABASE).exists());
}
