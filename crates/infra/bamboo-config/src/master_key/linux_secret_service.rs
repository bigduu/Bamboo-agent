//! Read a single selected key from the Linux session's Secret Service.

use std::{collections::HashMap, thread, time::Duration};

use secret_service::{
    blocking::{Collection, Item, SecretService},
    EncryptionType, Error as ServiceError,
};
use zbus::{
    connection::Builder, fdo::DBusProxy, fdo::Error as FdoError, names::BusName, Error as BusError,
    OwnedObjectPath,
};
use zeroize::Zeroizing;

use super::{native_record, MasterKey, MasterKeyError, MasterKeyIdentity};

#[cfg(test)]
mod tests;

const DESTINATION: &str = "org.freedesktop.secrets";
const CALL_TIMEOUT: Duration = Duration::from_secs(5);

pub(super) fn read(
    collection: &str,
    identity: &MasterKeyIdentity,
) -> Result<MasterKey, MasterKeyError> {
    // The resolver is synchronous and may be called from an existing runtime.
    // Let the blocking Secret Service client drive its own runtime.
    thread::scope(|scope| {
        thread::Builder::new()
            .spawn_scoped(scope, || {
                let service = connect()?;
                let collection = selected_collection(&service, collection)?;
                let item = find_item(&collection, identity)?;
                read_item(&collection, &item, identity)
            })
            .map_err(|_| MasterKeyError::KeyUnavailable)?
            .join()
            .map_err(|_| MasterKeyError::KeyUnavailable)?
    })
}

fn connect() -> Result<SecretService<'static>, MasterKeyError> {
    let connection = zruntime::block_on(async {
        let connection = Builder::session()
            .method_timeout(CALL_TIMEOUT)
            .build()
            .await
            .map_err(map_bus_error)?;
        let bus = DBusProxy::new(&connection).await.map_err(map_bus_error)?;
        let destination =
            BusName::from_static_str(DESTINATION).expect("valid Secret Service bus name");
        if !bus
            .name_has_owner(destination)
            .await
            .map_err(map_fdo_error)?
        {
            return Err(MasterKeyError::KeyUnavailable);
        }
        Ok(connection)
    })?;
    SecretService::connect_with_existing(EncryptionType::Dh, connection)
        .map_err(|error| map_service_error(error, MasterKeyError::KeyUnavailable))
}

fn selected_collection<'a>(
    service: &'a SecretService<'a>,
    saved: &str,
) -> Result<Collection<'a>, MasterKeyError> {
    let collection = if saved.starts_with('/') {
        let path =
            OwnedObjectPath::try_from(saved).map_err(|_| MasterKeyError::InvalidSelection)?;
        if saved == "/" {
            return Err(MasterKeyError::InvalidSelection);
        }
        service.get_collection_by_path(path)
    } else {
        service.get_collection_by_alias(saved)
    }
    .map_err(|error| map_service_error(error, MasterKeyError::CollectionMissing))?;

    collection
        .ensure_unlocked()
        .map_err(|error| map_service_error(error, MasterKeyError::CollectionMissing))?;
    Ok(collection)
}

fn find_item<'a>(
    collection: &'a Collection<'a>,
    identity: &MasterKeyIdentity,
) -> Result<Item<'a>, MasterKeyError> {
    let account = native_record::account(identity);
    let attributes = HashMap::from([
        ("service", native_record::SERVICE),
        ("account", account.as_str()),
    ]);
    let mut items = collection
        .search_items(attributes)
        .map_err(|error| map_service_error(error, MasterKeyError::CollectionMissing))?;
    match items.len() {
        0 => return Err(MasterKeyError::KeyMissing),
        1 => {}
        _ => return Err(MasterKeyError::AmbiguousKey),
    }
    let item = items.remove(0);
    item.ensure_unlocked()
        .map_err(|error| map_service_error(error, MasterKeyError::KeyMissing))?;
    Ok(item)
}

fn read_item(
    collection: &Collection<'_>,
    item: &Item<'_>,
    identity: &MasterKeyIdentity,
) -> Result<MasterKey, MasterKeyError> {
    let result = item
        .get_secret()
        .map_err(|error| map_service_error(error, MasterKeyError::KeyMissing))
        .and_then(|record| native_record::decode(identity, &Zeroizing::new(record)));
    // KDE Wallet can return an empty secret after locking an open collection.
    // Confirm the lock before reclassifying a missing or malformed response.
    match result {
        Err(MasterKeyError::KeyMissing | MasterKeyError::InvalidKey)
            if matches!(collection.is_locked(), Ok(true)) =>
        {
            Err(MasterKeyError::KeyLocked)
        }
        result => result,
    }
}

fn map_service_error(error: ServiceError, missing: MasterKeyError) -> MasterKeyError {
    let mapped = match error {
        ServiceError::Locked => MasterKeyError::KeyLocked,
        ServiceError::NoResult => MasterKeyError::KeyMissing,
        ServiceError::Crypto(_) => MasterKeyError::InvalidKey,
        ServiceError::Zbus(error) => map_bus_error(error),
        ServiceError::ZbusFdo(error) => map_fdo_error(error),
        _ => MasterKeyError::KeyUnavailable,
    };
    if mapped == MasterKeyError::KeyMissing {
        missing
    } else {
        mapped
    }
}

fn map_bus_error(error: BusError) -> MasterKeyError {
    match error {
        BusError::MethodError(name, _, _) => match name.as_str() {
            "org.freedesktop.Secret.Error.IsLocked" => MasterKeyError::KeyLocked,
            "org.freedesktop.Secret.Error.NoSuchObject"
            | "org.freedesktop.DBus.Error.UnknownObject"
            | "org.freedesktop.DBus.Error.UnknownMethod" => MasterKeyError::KeyMissing,
            "org.freedesktop.DBus.Error.AccessDenied" | "org.freedesktop.DBus.Error.AuthFailed" => {
                MasterKeyError::KeyAccessDenied
            }
            _ => MasterKeyError::KeyUnavailable,
        },
        BusError::FDO(error) => map_fdo_error(*error),
        _ => MasterKeyError::KeyUnavailable,
    }
}

fn map_fdo_error(error: FdoError) -> MasterKeyError {
    match error {
        FdoError::AccessDenied(_) | FdoError::AuthFailed(_) => MasterKeyError::KeyAccessDenied,
        FdoError::UnknownObject(_) | FdoError::UnknownMethod(_) => MasterKeyError::KeyMissing,
        FdoError::ZBus(error) => map_bus_error(error),
        _ => MasterKeyError::KeyUnavailable,
    }
}
