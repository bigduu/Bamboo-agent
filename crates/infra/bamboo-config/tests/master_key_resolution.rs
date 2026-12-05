use bamboo_config::{encryption, master_key::MasterKeyError, paths};

#[test]
fn configured_key_follows_each_synthetic_data_directory() {
    let first = tempfile::tempdir().unwrap();
    let second = tempfile::tempdir().unwrap();
    let first_key = [31; 32];
    let second_key = [72; 32];
    for (directory, key) in [(first.path(), first_key), (second.path(), second_key)] {
        std::fs::write(directory.join(".bamboo_encryption_key"), hex::encode(key)).unwrap();
    }

    // This integration target contains one test and never initializes the
    // binary's process-wide Bamboo data directory.
    std::env::remove_var("BAMBOO_CONFIG_ENCRYPTION_KEY");
    std::env::set_var("BAMBOO_DATA_DIR", first.path());
    assert_eq!(paths::bamboo_dir(), first.path());
    assert!(encryption::get_encryption_key().unwrap().as_ref() == first_key);

    std::env::set_var("BAMBOO_DATA_DIR", second.path());
    assert_eq!(paths::bamboo_dir(), second.path());
    assert!(
        encryption::get_encryption_key().unwrap().as_ref() == second_key,
        "the second data directory must resolve its own synthetic fixture key"
    );

    let invalid = tempfile::tempdir().unwrap();
    std::env::set_var("BAMBOO_DATA_DIR", invalid.path());
    std::env::set_var("BAMBOO_CONFIG_ENCRYPTION_KEY", "malformed-synthetic-key");
    assert_eq!(
        encryption::get_encryption_key().unwrap_err(),
        MasterKeyError::InvalidKey
    );
    assert!(std::fs::read_dir(invalid.path()).unwrap().next().is_none());

    std::env::remove_var("BAMBOO_CONFIG_ENCRYPTION_KEY");
    let invalid_file = invalid.path().join(".bamboo_encryption_key");
    let malformed = b"malformed-synthetic-file";
    std::fs::write(&invalid_file, malformed).unwrap();
    assert_eq!(
        encryption::get_encryption_key().unwrap_err(),
        MasterKeyError::InvalidKey
    );
    assert_eq!(std::fs::read(&invalid_file).unwrap(), malformed);
    assert_eq!(std::fs::read_dir(invalid.path()).unwrap().count(), 1);
}
