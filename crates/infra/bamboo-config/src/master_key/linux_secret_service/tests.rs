use std::{env, fs, path::Path, path::PathBuf};

use super::*;
use crate::master_key::{
    read_selection, tests::selected_directory, MasterKeyResolver, MasterKeySource,
    MASTER_KEY_SELECTION_FILE,
};

fn state(fixture: &Path, name: &str) -> PathBuf {
    fixture.join("bamboo").join(name)
}

fn descriptor(fixture: &Path, name: &str, collection: &str, key: &MasterKey) -> MasterKeyIdentity {
    let (directory, identity) = selected_directory(
        MasterKeySource::LinuxSecretService {
            collection: collection.into(),
        },
        key,
    );
    let state = state(fixture, name);
    fs::create_dir_all(&state).unwrap();
    fs::copy(
        directory.path().join(MASTER_KEY_SELECTION_FILE),
        state.join(MASTER_KEY_SELECTION_FILE),
    )
    .unwrap();
    identity
}

fn seed_item(
    collection: &Collection<'_>,
    label: &str,
    identity: &MasterKeyIdentity,
    record: &[u8],
) {
    let account = native_record::account(identity);
    collection
        .create_item(
            label,
            HashMap::from([
                ("service", native_record::SERVICE),
                ("account", account.as_str()),
            ]),
            record,
            false,
            "text/plain; charset=utf8",
        )
        .unwrap();
}

fn seed(fixture: &Path, selected: &str, other: &str, key: &MasterKey) {
    assert_ne!(selected, other);
    let service = connect().unwrap();
    let collection = selected_collection(&service, selected).unwrap();
    let foreign_collection = selected_collection(&service, other).unwrap();
    let different_key = MasterKey::from_bytes([0x54; 32]);

    let exact = descriptor(fixture, "exact", selected, key);
    let record = native_record::encode(&exact, key);
    seed_item(
        &collection,
        "Bamboo synthetic exact",
        &exact,
        record.as_bytes(),
    );
    let foreign = native_record::encode(&exact, &different_key);
    seed_item(
        &foreign_collection,
        "Bamboo synthetic decoy",
        &exact,
        foreign.as_bytes(),
    );

    let only_foreign = descriptor(fixture, "other", selected, key);
    let foreign = native_record::encode(&only_foreign, key);
    seed_item(
        &foreign_collection,
        "Bamboo synthetic other",
        &only_foreign,
        foreign.as_bytes(),
    );

    let mut alias_selection = read_selection(&state(fixture, "other")).unwrap();
    alias_selection.source = MasterKeySource::LinuxSecretService {
        collection: "default".into(),
    };
    let alias_directory = state(fixture, "exact-alias");
    fs::create_dir_all(&alias_directory).unwrap();
    fs::write(
        alias_directory.join(MASTER_KEY_SELECTION_FILE),
        serde_json::to_vec(&alias_selection).unwrap(),
    )
    .unwrap();
    let ambiguous = descriptor(fixture, "duplicate", selected, key);
    let record = native_record::encode(&ambiguous, key);
    seed_item(
        &collection,
        "Bamboo synthetic duplicate one",
        &ambiguous,
        record.as_bytes(),
    );
    seed_item(
        &collection,
        "Bamboo synthetic duplicate two",
        &ambiguous,
        record.as_bytes(),
    );

    let invalid = descriptor(fixture, "invalid", selected, key);
    seed_item(
        &collection,
        "Bamboo synthetic malformed",
        &invalid,
        b"malformed synthetic record",
    );

    let mismatched = descriptor(fixture, "mismatched", selected, key);
    let record = native_record::encode(&mismatched, &different_key);
    seed_item(
        &collection,
        "Bamboo synthetic replaced generation",
        &mismatched,
        record.as_bytes(),
    );
}

fn expect(fixture: &Path, case: &str, error: MasterKeyError) {
    assert_eq!(
        MasterKeyResolver::open(state(fixture, case)).unwrap_err(),
        error,
        "{case}"
    );
    println!("{case}: {}", error.code());
}

fn read_exact(fixture: &Path, key: &MasterKey) {
    let directory = state(fixture, "exact");
    let before = fs::read(directory.join(MASTER_KEY_SELECTION_FILE)).unwrap();
    let first = MasterKeyResolver::open(&directory).unwrap();
    let second = zruntime::block_on(async { MasterKeyResolver::open(&directory) }).unwrap();
    assert_eq!(first.identity(), second.identity());
    assert!(first.key().as_ref() == key.as_ref());
    assert!(second.key().as_ref() == key.as_ref());
    assert_eq!(
        fs::read(directory.join(MASTER_KEY_SELECTION_FILE)).unwrap(),
        before
    );
    assert_eq!(fs::read_dir(directory).unwrap().count(), 1);
    println!("exact: verified persisted UTF-8 record");
}

#[test]
#[ignore = "requires the disposable GNOME Keyring and KDE Wallet fixture script"]
fn native_secret_service() {
    let fixture = PathBuf::from(env::var_os("BAMBOO_SECRET_SERVICE_FIXTURE").unwrap());
    assert_eq!(
        env::var_os("XDG_DATA_HOME"),
        Some(fixture.join("data").into_os_string())
    );
    let phase = env::var("BAMBOO_SECRET_SERVICE_PHASE").unwrap();
    let socket = if phase == "missing-bus" {
        "missing-bus"
    } else {
        "session-bus"
    };
    assert_eq!(
        env::var("DBUS_SESSION_BUS_ADDRESS").unwrap(),
        format!("unix:path={}", fixture.join(socket).display())
    );

    let key = MasterKey::from_bytes([0x35; 32]);
    match phase.as_str() {
        "create-collection" => {
            let service = connect().unwrap();
            let label = env::var("BAMBOO_SECRET_SERVICE_COLLECTION_LABEL").unwrap();
            let collection = service.create_collection(&label, "").unwrap();
            collection.ensure_unlocked().unwrap();
            fs::write(fixture.join(label), collection.collection_path.as_str()).unwrap();
        }
        "unlock-collection" => {
            let service = connect().unwrap();
            let label = env::var("BAMBOO_SECRET_SERVICE_COLLECTION_LABEL").unwrap();
            let path = fs::read_to_string(fixture.join(label)).unwrap();
            let collection = service
                .get_collection_by_path(OwnedObjectPath::try_from(path).unwrap())
                .unwrap();
            collection.unlock().unwrap();
        }
        "seed" => seed(
            &fixture,
            &env::var("BAMBOO_SECRET_SERVICE_SELECTED").unwrap(),
            &env::var("BAMBOO_SECRET_SERVICE_OTHER").unwrap(),
            &key,
        ),
        "read" => {
            read_exact(&fixture, &key);
            let alias = MasterKeyResolver::open(state(&fixture, "exact-alias")).unwrap();
            assert!(alias.key().as_ref() == key.as_ref());
            println!("saved alias: verified record from its exact collection");
            expect(&fixture, "other", MasterKeyError::KeyMissing);
            expect(&fixture, "duplicate", MasterKeyError::AmbiguousKey);
            expect(&fixture, "invalid", MasterKeyError::InvalidKey);
            expect(&fixture, "mismatched", MasterKeyError::KeyMismatch);
            descriptor(
                &fixture,
                "missing-collection",
                "/org/freedesktop/secrets/collection/bamboo_nonexistent",
                &key,
            );
            expect(
                &fixture,
                "missing-collection",
                MasterKeyError::CollectionMissing,
            );
        }
        "denied" => expect(&fixture, "exact", MasterKeyError::KeyAccessDenied),
        "missing-default" => {
            descriptor(&fixture, "missing-default", "default", &key);
            expect(
                &fixture,
                "missing-default",
                MasterKeyError::CollectionMissing,
            );
        }
        "lock" => {
            let selection = read_selection(&state(&fixture, "exact")).unwrap();
            let identity = MasterKeyIdentity {
                data_dir_id: selection.data_dir_id,
                key_id: selection.active_key.unwrap().key_id,
                source: selection.source,
            };
            let MasterKeySource::LinuxSecretService { collection } = &identity.source else {
                panic!("expected a Linux fixture selection");
            };
            let service = connect().unwrap();
            let collection = selected_collection(&service, collection).unwrap();
            let pending_item = find_item(&collection, &identity).unwrap();
            assert!(!pending_item.is_locked().unwrap());

            // The fixture deliberately locks the collection after discovery and
            // before the production GetSecret call.
            collection.lock().unwrap();
            assert!(collection.is_locked().unwrap());
            assert_eq!(
                read_item(&collection, &pending_item, &identity).unwrap_err(),
                MasterKeyError::KeyLocked
            );
            println!("lock between discovery and retrieval: key_source_locked");
            expect(&fixture, "exact", MasterKeyError::KeyLocked);
        }
        "reopen" => read_exact(&fixture, &key),
        "missing-provider" | "missing-bus" => {
            descriptor(&fixture, "unavailable", "default", &key);
            expect(&fixture, "unavailable", MasterKeyError::KeyUnavailable);
            if phase == "missing-bus" {
                expect(&fixture, "missing-selection", MasterKeyError::KeyMissing);
            }
        }
        _ => panic!("unknown fixture phase"),
    }
}
