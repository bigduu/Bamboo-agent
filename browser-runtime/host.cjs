#!/usr/bin/env node
// BAMBOO_BROWSER_STORAGE_INSPECTION_V1
// BAMBOO_BROWSER_LAUNCH_ADMISSION_V1
// BAMBOO_BROWSER_EPHEMERAL_CLEAN_V1
// BAMBOO_BROWSER_CEF_V1
// BAMBOO_BROWSER_ISOLATED_V1
// One host owns the account browser; chats own pages and optional clean contexts.
// Bamboo is the only client: newline-delimited JSON over stdio never exposes a CDP port.
// Load Playwright only inside main, after installing native child tracking.
const { createHash, randomBytes } = require('node:crypto');
const { constants: fsConstants } = require('node:fs');
const fs = require('node:fs/promises');
const os = require('node:os');
const path = require('node:path');
const readline = require('node:readline');
const assert = require('node:assert/strict');
const nativeFs = require('node:fs');
const { isDeepStrictEqual } = require('node:util');
const { execFileSync } = require('node:child_process');

// Shared by the production host and the read-only inspection CLI. No method
// here creates, mounts, detaches or deletes a backing image.
const ISOLATED = process.env.BAMBOO_BROWSER_ISOLATED === '1';
const IMAGE_BYTES = 536_870_912;
const QUOTA_BYTES = 402_653_184;
const ACCOUNT_KEY = createHash('sha256')
  .update('bamboo-browser-shared-account-v1\0').digest('hex');

function absolute(value) {
  assert.ok(typeof value === 'string' && value.length > 1 && !value.includes('\0') &&
    path.posix.isAbsolute(value) && path.posix.normalize(value) === value && !value.endsWith('/'),
  'Expected a canonical absolute path');
  return value;
}

function macSharedStoragePlan(dataRoot) {
  absolute(dataRoot);
  const root = path.posix.join(dataRoot, 'browser-storage-v1');
  const image = path.posix.join(root, 'account.dmg');
  const mount = path.posix.join(root, 'mounted');
  const volumeName = `BambooBrowser_${createHash('sha256').update(dataRoot).digest('hex').slice(0, 12)}`;
  const paths = {
    profile: path.posix.join(mount, 'profiles', ACCOUNT_KEY),
    home: path.posix.join(mount, 'home'),
    cache: path.posix.join(mount, 'cache'),
    config: path.posix.join(mount, 'config'),
    data: path.posix.join(mount, 'data'),
    temporary: path.posix.join(mount, 'tmp'),
    downloads: path.posix.join(mount, 'downloads'),
  };
  return {
    kind: 'mac_shared_browser_storage_plan_v1', dataRoot, root, image, mount,
    imageBytes: IMAGE_BYTES, quotaBytes: QUOTA_BYTES, accountKey: ACCOUNT_KEY, paths,
    // Preview only. Creation/mounting requires a separate concrete grant and
    // an adapter that checks exclusive ownership and actual OS readback.
    proposedCommands: [
      { executable: '/usr/bin/hdiutil', arguments: ['create', '-size', '512m',
        '-type', 'UDIF', '-fs', 'APFS', '-fsargs', `-q ${QUOTA_BYTES}`,
        '-volname', volumeName, image] },
      { executable: '/usr/bin/hdiutil', arguments: ['attach', '-plist', '-nobrowse',
        '-mountpoint', mount, image] },
    ],
    launchPaths: {
      userDataDir: paths.profile, downloadsPath: paths.downloads,
      environment: { HOME: paths.home, XDG_CACHE_HOME: paths.cache,
        XDG_CONFIG_HOME: paths.config, XDG_DATA_HOME: paths.data,
        TMPDIR: paths.temporary, TEMP: paths.temporary, TMP: paths.temporary,
        BAMBOO_BROWSER_PROFILE_DIR: paths.profile,
        BAMBOO_BROWSER_DOWNLOAD_ROOT: paths.downloads },
    },
  };
}

function keys(value, expected) {
  assert.ok(value && typeof value === 'object' && !Array.isArray(value));
  assert.deepEqual(Object.keys(value).sort(), [...expected].sort());
}

function privateDirectory(value, expectedPath, device, owner) {
  keys(value, ['path', 'realPath', 'directory', 'symlink', 'device', 'uid', 'mode']);
  assert.equal(value.path, expectedPath);
  assert.equal(value.realPath, expectedPath);
  assert.equal(value.directory, true);
  assert.equal(value.symlink, false);
  assert.equal(value.device, device);
  assert.equal(value.uid, owner);
  assert.ok(Number.isSafeInteger(value.mode) && value.mode >= 0 && value.mode <= 0xffff &&
    (value.mode & 0o777) === 0o700, 'Storage directories must be private');
}

// An OS adapter must collect these observations itself, with its stable lease
// held, binding hdiutil backing identity to diskutil volume/quota and opened
// path descriptors. Caller JSON, an old receipt or a mount path alone is not
// evidence. Passing this structural check never authorizes launch or detach.
function validateMacStorageObservation(plan, value) {
  return validateMacStorageIdentity(plan, value, false);
}

// Reset may reclaim a full volume, but uses every other backing/path check.
// This separate entry point cannot weaken the launch admission predicate.
function validateMacStorageResetObservation(plan, value) {
  return validateMacStorageIdentity(plan, value, true);
}

// A freshly formatted volume has not yet acquired its private role folders.
// This read-only result permits native preparation checks, never launch.
function validateMacStoragePreparationObservation(plan, value) {
  return validateMacStorageIdentity(plan, value, false, true);
}

function validateMacStorageIdentity(plan, value, resetting, preparing = false) {
  assert.ok(isDeepStrictEqual(plan, macSharedStoragePlan(plan.dataRoot)), 'Storage plan changed');
  keys(value, ['ownerUid', 'image', 'attachment', 'volume', 'mount', 'paths']);
  assert.ok(Number.isSafeInteger(value.ownerUid) && value.ownerUid >= 0);
  const image = value.image;
  keys(image, ['path', 'realPath', 'regular', 'symlink', 'uid', 'mode', 'device',
    'sizeBytes', 'virtualBytes', 'format', 'segments']);
  assert.equal(image.path, plan.image);
  assert.equal(image.realPath, plan.image);
  assert.equal(image.regular, true);
  assert.equal(image.symlink, false);
  assert.equal(image.uid, value.ownerUid);
  assert.ok(Number.isSafeInteger(image.mode) && image.mode >= 0 && image.mode <= 0xffff);
  assert.equal(image.mode & 0o777, 0o600);
  assert.equal(image.sizeBytes, IMAGE_BYTES);
  assert.equal(image.virtualBytes, IMAGE_BYTES);
  assert.equal(image.format, 'UDRW');
  assert.deepEqual(image.segments, [plan.image]);
  const volume = value.volume;
  keys(volume, ['uuid', 'deviceIdentifier', 'quotaBytes', 'usedBytes', 'filesystem', 'writable']);
  assert.match(volume.uuid, /^[0-9A-F]{8}(?:-[0-9A-F]{4}){3}-[0-9A-F]{12}$/i);
  assert.match(volume.deviceIdentifier, /^disk[0-9]+s[0-9]+$/);
  assert.equal(volume.quotaBytes, QUOTA_BYTES);
  assert.ok(Number.isSafeInteger(volume.usedBytes) && volume.usedBytes >= 0 &&
    (resetting || preparing ? volume.usedBytes <= IMAGE_BYTES : volume.usedBytes < QUOTA_BYTES),
  'Full or unconfirmed storage refuses admission');
  assert.equal(volume.filesystem, 'apfs');
  assert.equal(volume.writable, true);
  keys(value.attachment, ['imagePath', 'volumeDevice', 'volumeUuid', 'mountPoint']);
  assert.equal(value.attachment.imagePath, plan.image);
  assert.equal(value.attachment.volumeDevice, volume.deviceIdentifier);
  assert.equal(value.attachment.volumeUuid, volume.uuid);
  assert.equal(value.attachment.mountPoint, plan.mount);
  const mount = value.mount;
  assert.ok(Number.isSafeInteger(mount.device) && mount.device > 0);
  assert.ok(Number.isSafeInteger(image.device) && image.device > 0);
  assert.notEqual(mount.device, image.device, 'An ordinary folder is not a mounted image');
  if (preparing) {
    keys(mount, ['path', 'realPath', 'directory', 'symlink', 'device', 'uid', 'mode']);
    assert.equal(mount.path, plan.mount); assert.equal(mount.realPath, plan.mount);
    assert.equal(mount.directory, true); assert.equal(mount.symlink, false);
    assert.equal(mount.uid, value.ownerUid);
    assert.ok(Number.isSafeInteger(mount.mode) && mount.mode >= 0 && mount.mode <= 0xffff &&
      [0o700, 0o755].includes(mount.mode & 0o777));
  } else privateDirectory(mount, plan.mount, mount.device, value.ownerUid);
  keys(value.paths, Object.keys(plan.paths));
  for (const [role, target] of Object.entries(plan.paths)) {
    if (!(preparing && value.paths[role] === null)) {
      privateDirectory(value.paths[role], target, mount.device, value.ownerUid);
    }
  }
  return { kind: preparing ? 'validated_mac_storage_preparation_observation_v1' :
    resetting ? 'validated_mac_storage_reset_observation_v1' :
    'validated_mac_storage_observation_v1', image: plan.image,
    volumeUuid: volume.uuid, imageBytes: IMAGE_BYTES, quotaBytes: QUOTA_BYTES,
    launchAuthorized: false, writerExitProven: false, detachAuthorized: false };
}

// The native receipt owner allows 90 s. Reserve 10 s for startup and delivery.
// Before mount, imageinfo can attach the image read-only while probing APFS.
// Interrupting it can strand that attachment. Give it the time left after
// reserving one info query and both plist conversions, without retrying it.
const PLIST_STEP_MS = 10_000;
const BACKING_IMAGE_INFO_MS = 80_000 - 3 * PLIST_STEP_MS;
class UnmountedBackingError extends Error {}

// Only read operations are requested. Never issue an attach or detach here.
function readMacPlist(executable, arguments_, timeout = PLIST_STEP_MS) {
  const environment = { PATH: '/usr/bin:/bin:/usr/sbin:/sbin', LC_ALL: 'C' };
  const bytes = execFileSync(executable, arguments_, { timeout,
    maxBuffer: 4 * 1024 * 1024, stdio: ['ignore', 'pipe', 'pipe'], env: environment });
  const json = execFileSync('/usr/bin/plutil', ['-convert', 'json', '-o', '-', '-'], {
    input: bytes, encoding: 'utf8', timeout: PLIST_STEP_MS, maxBuffer: 4 * 1024 * 1024,
    stdio: ['pipe', 'pipe', 'pipe'], env: environment,
  });
  return JSON.parse(json);
}

function inspectMacSharedStorage(plan, readers = {}) {
  return inspectMacStorageIdentity(plan, readers, false);
}

function inspectMacStorageForReset(plan, readers = {}) {
  return inspectMacStorageIdentity(plan, readers, true);
}

function inspectMacStorageForPreparation(plan, readers = {}) {
  return inspectMacStorageIdentity(plan, readers, false, true);
}

// Before a reattach, bind the registered inode to one non-sparse backing and
// reject an attachment anywhere else. No create/attach or quota mutation here.
function inspectMacStorageBacking(plan, readers = {}) {
  assert.ok(isDeepStrictEqual(plan, macSharedStoragePlan(plan.dataRoot)), 'Storage plan changed');
  const filesystem = readers.filesystem || nativeFs;
  const read = readers.readPlist || readMacPlist;
  const uid = readers.uid ?? process.getuid?.();
  function backingIdentity() {
    const stat = filesystem.lstatSync(plan.image);
    assert.equal(filesystem.realpathSync(plan.dataRoot), plan.dataRoot);
    assert.equal(filesystem.realpathSync(plan.image), plan.image);
    assert.ok(stat.isFile() && !stat.isSymbolicLink());
    assert.equal(stat.uid, uid); assert.equal(stat.mode & 0o777, 0o600);
    assert.equal(stat.size, IMAGE_BYTES); assert.equal(stat.nlink, 1);
    assert.ok(Number.isSafeInteger(stat.ino) && stat.ino > 0);
    return { imageInode: stat.ino, imageDevice: stat.dev };
  }
  const identity = backingIdentity();
  const info = read('/usr/bin/hdiutil', ['imageinfo', '-plist', plan.image], BACKING_IMAGE_INFO_MS);
  assert.equal(info.Format, 'UDRW'); assert.deepEqual(info.Segments, [plan.image]);
  assert.equal(info['Size Information']?.['Total Bytes'], IMAGE_BYTES);
  const images = read('/usr/bin/hdiutil', ['info', '-plist']).images;
  assert.ok(Array.isArray(images));
  const matching = images.filter(item => item['image-path'] === plan.image);
  assert.ok(matching.length <= 1, 'Duplicate image attachments');
  if (matching.length) {
    const mounted = matching[0]['system-entities']?.filter(item => item['mount-point']);
    if (mounted?.length === 0) throw new UnmountedBackingError('Image attached without a mounted volume');
    assert.equal(mounted?.length, 1, 'Image has no unique mounted volume');
    assert.equal(mounted[0]['mount-point'], plan.mount);
    assert.match(mounted[0]['dev-entry'], /^\/dev\/disk[0-9]+s[0-9]+$/);
  }
  assert.deepEqual(backingIdentity(), identity, 'Backing changed during inspection');
  return { kind: 'validated_mac_storage_backing_observation_v1', imageBytes: IMAGE_BYTES,
    ...identity, attached: matching.length === 1 };
}

function inspectMacStorageIdentity(plan, readers, resetting, preparing = false) {
  assert.ok(isDeepStrictEqual(plan, macSharedStoragePlan(plan.dataRoot)), 'Storage plan changed');
  const filesystem = readers.filesystem || nativeFs;
  const read = readers.readPlist || readMacPlist;
  const uid = readers.uid ?? process.getuid?.();
  assert.ok(Number.isSafeInteger(uid) && uid >= 0, 'Native owner identity unavailable');
  assert.equal(filesystem.realpathSync(plan.dataRoot), plan.dataRoot);
  const stat = filesystem.lstatSync(plan.image);
  const image = { path: plan.image, realPath: filesystem.realpathSync(plan.image),
    regular: stat.isFile(), symlink: stat.isSymbolicLink(), uid: stat.uid,
    mode: stat.mode, device: stat.dev, sizeBytes: stat.size };
  // Fail before subprocesses when the known owned backing is absent or unsafe.
  assert.equal(image.realPath, plan.image);
  assert.equal(image.regular, true);
  assert.equal(image.symlink, false);
  assert.equal(image.uid, uid);
  assert.equal(image.sizeBytes, IMAGE_BYTES);
  function directory(target) {
    const metadata = filesystem.lstatSync(target);
    return { path: target, realPath: filesystem.realpathSync(target),
      directory: metadata.isDirectory(), symlink: metadata.isSymbolicLink(),
      device: metadata.dev, uid: metadata.uid, mode: metadata.mode };
  }
  const mount = directory(plan.mount);
  const paths = Object.fromEntries(Object.entries(plan.paths).map(([role, target]) => {
    try { return [role, directory(target)]; }
    catch (error) {
      if (preparing && error.code === 'ENOENT') return [role, null];
      throw error;
    }
  }));
  const imageInfo = read('/usr/bin/hdiutil', ['imageinfo', '-plist', plan.image]);
  image.virtualBytes = imageInfo['Size Information']?.['Total Bytes'];
  image.format = imageInfo.Format;
  image.segments = imageInfo.Segments;
  const info = read('/usr/sbin/diskutil', ['info', '-plist', plan.mount]);
  assert.equal(info.MountPoint, plan.mount);
  assert.equal(info.APFSSnapshot, false);
  const apfs = read('/usr/sbin/diskutil', ['apfs', 'list', '-plist']);
  const containers = apfs.Containers?.filter(item =>
    item.ContainerReference === info.APFSContainerReference);
  assert.equal(containers?.length, 1, 'Ambiguous or missing APFS container');
  const volumes = containers[0].Volumes?.filter(item => item.DeviceIdentifier === info.DeviceIdentifier);
  assert.equal(containers[0].Volumes?.length, 1, 'Expected one bounded APFS volume');
  assert.equal(volumes?.length, 1, 'Ambiguous or missing APFS volume');
  const nativeVolume = volumes[0];
  assert.equal(nativeVolume.APFSVolumeUUID, info.VolumeUUID);
  const images = read('/usr/bin/hdiutil', ['info', '-plist']).images
    ?.filter(item => item['image-path'] === plan.image);
  assert.equal(images?.length, 1, 'Backing image not attached exactly once');
  const entities = images[0]['system-entities']?.filter(item =>
    item['dev-entry'] === `/dev/${info.DeviceIdentifier}` && item['mount-point'] === plan.mount);
  assert.equal(entities?.length, 1, 'Mount is not owned by the expected backing image');
  const observation = { ownerUid: uid, image, mount, paths,
    volume: { uuid: nativeVolume.APFSVolumeUUID, deviceIdentifier: nativeVolume.DeviceIdentifier,
      quotaBytes: nativeVolume.CapacityQuota, usedBytes: nativeVolume.CapacityInUse,
      filesystem: info.FilesystemType, writable: info.WritableVolume },
    attachment: { imagePath: images[0]['image-path'], volumeDevice: info.DeviceIdentifier,
      volumeUuid: info.VolumeUUID, mountPoint: info.MountPoint },
  };
  return { observation, validation: preparing ? validateMacStoragePreparationObservation(plan, observation) :
    resetting ? validateMacStorageResetObservation(plan, observation) :
    validateMacStorageObservation(plan, observation) };
}


function storageUnavailable(reason, cause) {
  const error = new Error(reason.replaceAll('_', ' '), { cause });
  error.code = 'browser_storage_unavailable';
  error.reason = reason;
  return error;
}

// Error domains remain distinct. A DOM origin quota is not the native image
// quota, and Chromium's observed DataError/IOError is not QuotaExceededError.
// Page-controlled text never becomes evidence of native ENOSPC.
function storageOperationError(cause, origin) {
  let reason = 'browser_storage_outcome_unconfirmed';
  if (origin === 'native_fs') {
    if (cause?.code === 'ENOSPC' || cause?.code === 'EDQUOT') reason = 'browser_storage_full';
    else if (cause?.code === 'EIO') reason = 'browser_storage_io_unconfirmed';
  } else if (origin === 'chromium_storage') {
    if (cause?.name === 'QuotaExceededError') reason = 'browser_origin_quota_exceeded';
    else if (cause?.name === 'DataError' && cause?.message === 'Failed to write blobs (IOError)') {
      reason = 'browser_storage_io_unconfirmed';
    }
  }
  return storageUnavailable(reason, cause);
}

function ephemeralCleanSettings(environment, readers = {}) {
  const platform = readers.platform || process.platform;
  if (!['linux', 'win32'].includes(platform)) {
    throw storageUnavailable('browser_ephemeral_clean_provider_unsupported');
  }
  try {
    assert.equal(environment.BAMBOO_BROWSER_HOST_PROTOCOL, '2');
    assert.equal(environment.BAMBOO_BROWSER_EPHEMERAL_CLEAN, '1');
    // This is a separate temporary provider, never an escape from a failed
    // account/quota admission or a way to import persistent storage.
    for (const name of Object.keys(environment)) {
      if (name.startsWith('BAMBOO_BROWSER_PROFILE_') || name.startsWith('BAMBOO_BROWSER_STORAGE_') ||
          name === 'BAMBOO_BROWSER_LAUNCH_ATTEMPT') assert.equal(environment[name], undefined);
    }
    const scratch = environment.BAMBOO_BROWSER_DOWNLOAD_ROOT;
    const paths = platform === 'win32' ? path.win32 : path.posix;
    assert.ok(typeof scratch === 'string' && !scratch.includes('\0') &&
      paths.isAbsolute(scratch) && paths.normalize(scratch) === scratch);
    for (const name of ['TMPDIR', 'TEMP', 'TMP']) assert.equal(environment[name], scratch);
    const stat = (readers.filesystem || nativeFs).lstatSync(scratch);
    assert.ok(stat.isDirectory() && !stat.isSymbolicLink());
    if (platform !== 'win32') {
      assert.equal(stat.uid, readers.uid ?? process.getuid?.());
      assert.equal(stat.mode & 0o777, 0o700);
    }
    return { cleanOnly: true, scratch, profile: null };
  } catch (cause) {
    throw storageUnavailable('browser_ephemeral_clean_configuration_invalid', cause);
  }
}

function productionStorageSettings(environment = process.env, readers = {}, prelaunch = false) {
  if (environment.BAMBOO_BROWSER_EPHEMERAL_CLEAN !== undefined) {
    return ephemeralCleanSettings(environment, readers);
  }
  if (environment.BAMBOO_BROWSER_HOST_PROTOCOL !== '2' &&
      !environment.BAMBOO_BROWSER_STORAGE_DATA_ROOT) return null;
  if ((readers.platform || process.platform) !== 'darwin') {
    throw storageUnavailable('browser_storage_provider_unsupported');
  }
  try {
    const plan = macSharedStoragePlan(environment.BAMBOO_BROWSER_STORAGE_DATA_ROOT);
    const filesystem = readers.filesystem || nativeFs;
    const owner = readers.uid ?? process.getuid?.();
    const control = environment.BAMBOO_BROWSER_PROFILE_CONTROL_DIR;
    absolute(control);
    assert.equal(path.basename(control), ACCOUNT_KEY);
    assert.equal(path.dirname(path.dirname(control)), plan.dataRoot);
    assert.notEqual(path.dirname(control), plan.root);
    function privatePath(target, device) {
      absolute(target);
      const stat = filesystem.lstatSync(target);
      assert.equal(filesystem.realpathSync(target), target);
      assert.ok(stat.isDirectory() && !stat.isSymbolicLink());
      assert.equal(stat.uid, owner);
      assert.equal(stat.mode & 0o777, 0o700);
      if (device !== undefined) assert.equal(stat.dev, device);
      return stat;
    }
    const controlStat = privatePath(control);
    // Only metadata names are inspected. Never copy, parse or remove an old
    // cookie/database; its presence requires a separately approved migration.
    const entries = filesystem.readdirSync(control);
    if (entries.some(name => name !== '.bamboo-profile.lock' &&
        (prelaunch || name !== '.bamboo-profile-launch-active-v1'))) {
      throw storageUnavailable('browser_storage_migration_required');
    }
    // Correlate this owned launch with the native durable fence. This UUID is
    // not authentication or proof of all-writer exit. A fresh owner must never
    // adopt a previous launch simply because its process-local locks vanished.
    if (!prelaunch) {
      let descriptor;
      try {
        const generation = environment.BAMBOO_BROWSER_STORAGE_GENERATION;
        assert.match(generation, /^[0-9a-f]{8}-[0-9a-f]{4}-4[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$/);
        descriptor = filesystem.openSync(path.join(control, '.bamboo-profile-launch-active-v1'),
          fsConstants.O_RDONLY | fsConstants.O_NOFOLLOW);
        const metadata = filesystem.fstatSync(descriptor);
        assert.ok(metadata.isFile() && metadata.uid === owner &&
          (metadata.mode & 0o777) === 0o600 && metadata.size <= 128);
        const bytes = Buffer.alloc(129);
        const length = filesystem.readSync(descriptor, bytes, 0, bytes.length, 0);
        assert.equal(bytes.subarray(0, length).toString('utf8'), `BAMBOO_BROWSER_LAUNCH_V1\n${generation}\n`);
      } catch (error) {
        throw storageUnavailable('browser_storage_launch_fence_invalid', error);
      } finally {
        if (descriptor !== undefined) filesystem.closeSync(descriptor);
      }
    }
    assert.equal(environment.BAMBOO_BROWSER_PROFILE_DIR, plan.paths.profile);
    for (const [name, role] of Object.entries({ HOME: 'home', XDG_CACHE_HOME: 'cache',
      XDG_CONFIG_HOME: 'config', XDG_DATA_HOME: 'data' })) {
      assert.equal(environment[name], plan.paths[role]);
    }
    const scratch = environment.TMPDIR;
    absolute(scratch);
    assert.equal(path.dirname(scratch), plan.paths.temporary);
    for (const name of ['TEMP', 'TMP', 'BAMBOO_BROWSER_DOWNLOAD_ROOT']) {
      assert.equal(environment[name], scratch);
    }
    const inspected = (readers.inspect || inspectMacSharedStorage)(plan, readers);
    if (environment.BAMBOO_BROWSER_STORAGE_VOLUME_UUID !== undefined) {
      assert.equal(inspected.observation.volume.uuid.toLowerCase(),
        environment.BAMBOO_BROWSER_STORAGE_VOLUME_UUID.toLowerCase());
    }
    const device = inspected.observation.mount.device;
    assert.notEqual(controlStat.dev, device, 'Control fences must remain outside full storage');
    privatePath(scratch, device);
    return { plan, profile: plan.paths.profile, scratch, control };
  } catch (error) {
    if (error.code === 'browser_storage_unavailable') throw error;
    throw storageUnavailable('browser_storage_observation_failed', error);
  }
}

// This is a lifecycle permit from the owned native parent, not an HTTP/model
// authorization proof. Preflight is read-only; no native roots or profile
// writers may be constructed before the parent's durable-fence grant.
async function prepareNativeLaunch(environment = process.env, input = process.stdin, output = process.stdout) {
  if (environment.BAMBOO_BROWSER_EPHEMERAL_CLEAN !== undefined) {
    productionStorageSettings(environment, {}, true);
    return null;
  }
  if (environment.BAMBOO_BROWSER_HOST_PROTOCOL !== '2' &&
      !environment.BAMBOO_BROWSER_STORAGE_DATA_ROOT) return null;
  const uuid = /^[0-9a-f]{8}-[0-9a-f]{4}-4[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$/;
  const attempt = environment.BAMBOO_BROWSER_LAUNCH_ATTEMPT;
  if (environment.BAMBOO_BROWSER_HOST_PROTOCOL !== '2' || !uuid.test(attempt || '')) {
    throw Object.assign(new Error('browser launch admission required'), { code: 'browser_launch_admission_required' });
  }
  productionStorageSettings(environment, {}, true);
  const prefix = 'BAMBOO_BROWSER_LAUNCH_V1 ';
  const lines = readline.createInterface({ input, crlfDelay: Infinity });
  // Keep this SAME iterator through normal RPC, including a first request
  // delivered in the same pipe chunk as the grant. Never discard prefetched data.
  const requests = lines[Symbol.asyncIterator]();
  let rejectOversize;
  const oversized = new Promise((_, reject) => { rejectOversize = reject; });
  let frameBytes = 0; let firstLineSeen = false;
  const limit = chunk => {
    if (firstLineSeen) return;
    const bytes = Buffer.isBuffer(chunk) ? chunk : Buffer.from(chunk);
    const end = bytes.indexOf(10);
    frameBytes += end < 0 ? bytes.length : end + 1;
    firstLineSeen = end >= 0;
    if (frameBytes > 16_384) {
      lines.close(); input.pause();
      rejectOversize(new Error('browser launch frame too large'));
    }
  };
  input.on('data', limit);
  try {
    output.write(prefix + JSON.stringify({ kind: 'bamboo_browser_launch_ready', version: 1,
      attempt_id: attempt }) + '\n');
    const first = await Promise.race([requests.next(), oversized]);
    assert.ok(!first.done && Buffer.byteLength(first.value) <= 16_384);
    assert.ok(first.value.startsWith(prefix));
    const grant = JSON.parse(first.value.slice(prefix.length));
    assert.equal(first.value, prefix + JSON.stringify(grant), 'Noncanonical/duplicate grant fields');
    assert.deepEqual(Object.keys(grant).sort(), ['attempt_id', 'kind', 'launch_generation', 'version']);
    assert.equal(grant.kind, 'bamboo_browser_launch_grant');
    assert.equal(grant.version, 1);
    assert.equal(grant.attempt_id, attempt);
    assert.match(grant.launch_generation, uuid);
    return { lines, requests,
      environment: { ...environment, BAMBOO_BROWSER_STORAGE_GENERATION: grant.launch_generation } };
  } catch (cause) {
    lines.close(); input.pause();
    throw Object.assign(new Error('browser launch admission invalid', { cause }), {
      code: 'browser_launch_admission_invalid',
    });
  } finally {
    input.removeListener('data', limit);
  }
}

// Capture actual ChildProcess handles before pinned Playwright loads its spawn
// module. A JS Browser.close() promise or Node exit does not wait those handles.
// This proves only the captured roots; arbitrary detached descendants remain a
// separate native containment requirement, never inferred from a PID or PGID.
function verifyOwnedHostGroup(read = execFileSync, currentPid = process.pid) {
  try {
    assert.ok(Number.isSafeInteger(currentPid) && currentPid > 0);
    const group = read('/bin/ps', ['-o', 'pgid=', '-p', String(currentPid)], {
      encoding: 'utf8', timeout: 1000, maxBuffer: 1024,
      stdio: ['ignore', 'pipe', 'pipe'], env: { PATH: '/usr/bin:/bin', LC_ALL: 'C' },
    });
    assert.equal(String(group).trim(), String(currentPid));
    return true;
  } catch (cause) {
    const error = new Error('browser native owner process group unavailable', { cause });
    error.code = 'browser_writer_exit_unconfirmed';
    throw error;
  }
}

function createNativeRootTracker(spawns, expectedProfile, policy = {}) {
  const original = spawns.spawn;
  const roots = [];
  let launched = false;
  function unconfirmed(cause) {
    const error = new Error('browser native writer exit unconfirmed', { cause });
    error.code = 'browser_writer_exit_unconfirmed';
    return error;
  }
  return {
    async launch(operation) {
      if (launched) throw unconfirmed();
      launched = true;
      const capture = function(executable, args, options) {
        const profiles = Array.isArray(args) ? args.filter(arg =>
          typeof arg === 'string' && arg.startsWith('--user-data-dir=')) : [];
        if (!profiles.length) return Reflect.apply(original, spawns, [executable, args, options]);
        const actual = profiles[0].slice('--user-data-dir='.length);
        if (profiles.length !== 1 || roots.length || !path.isAbsolute(actual) ||
            expectedProfile && actual !== expectedProfile ||
            ISOLATED && path.dirname(actual) !== process.env.BAMBOO_BROWSER_DOWNLOAD_ROOT) throw unconfirmed();
        // Pinned Playwright normally detaches Chromium into a second group.
        // The production owner has first checked its own dedicated group;
        // inherit it so native deadline cancellation includes this root.
        const nativeOptions = policy.managedGroup ? { ...options, detached: false } : options;
        const child = Reflect.apply(original, spawns, [executable, args, nativeOptions]);
        if (!Number.isSafeInteger(child.pid) || child.pid < 1 || typeof child.once !== 'function') {
          throw unconfirmed();
        }
        const record = { pid: child.pid, child, result: null, stopRequested: false };
        record.closed = new Promise(resolve => {
          child.once('close', (code, signal) => { record.result = { code, signal }; resolve(); });
        });
        roots.push(record);
        return child;
      };
      spawns.spawn = capture;
      let result;
      try { result = await operation(); }
      finally {
        if (spawns.spawn === capture) spawns.spawn = original;
      }
      if (spawns.spawn !== original || roots.length !== 1) throw unconfirmed();
      return result;
    },
    snapshot() {
      return { roots: roots.map(root => ({ pid: root.pid, ...root.result })),
        allDescendantsProven: false };
    },
    stopCapturedRoots() {
      let rootSignalsAttempted = 0;
      for (const root of roots) {
        if (root.result || root.stopRequested) continue;
        root.stopRequested = true;
        rootSignalsAttempted++;
        // Use the owned ChildProcess handle, never process.kill(numericPid).
        // This requests a root stop only; its descendants remain unconfirmed.
        try { root.child.kill('SIGKILL'); } catch { /* retain unknown outcome */ }
      }
      return { rootSignalsAttempted, allDescendantsProven: false };
    },
    async waitClosed() {
      if (roots.length !== 1) throw unconfirmed();
      let timer;
      try {
        await Promise.race([
          Promise.all(roots.map(root => root.closed)),
          new Promise((resolve, reject) => { timer = setTimeout(() => reject(unconfirmed()), 2000); }),
        ]);
      } finally { clearTimeout(timer); }
      if (roots.some(root => !root.result || root.result.code !== 0 || root.result.signal !== null)) {
        throw unconfirmed();
      }
      return this.snapshot();
    },
  };
}

const MAX_SNAPSHOT_CHARS = 80_000;
const MAX_HTML_CHARS = 100_000;

function boundedUnicodeText(value, maximum) {
  let end = Math.min(value.length, maximum);
  if (end < value.length) {
    const before = value.charCodeAt(end - 1);
    const after = value.charCodeAt(end);
    // Leave the whole character out when it crosses the UTF-16 limit.
    if (before >= 0xD800 && before <= 0xDBFF && after >= 0xDC00 && after <= 0xDFFF) {
      end -= 1;
    }
  }
  return { text: value.slice(0, end).toWellFormed(), truncated: end < value.length };
}

const MAX_TABS = 8;
// Rust retires this host after 30 seconds. Leave time for state() and stdio.
const POINTER_ACTION_BUDGET_MS = 22_000;
const EXISTING_TAB_OBSERVER_SETUP_BUDGET_MS = 1_000;
// Bound returned bytes, not OS disk usage: Chromium may buffer a chunk before
// its next progress event lets us cancel an oversized transfer.
const MAX_DOWNLOAD_BYTES = 256 * 1024;
const DOWNLOAD_ACTION_BUDGET_MS = process.env.NODE_ENV === 'test'
  ? Math.min(20_000, Math.max(100, Number(process.env.BAMBOO_BROWSER_TEST_DOWNLOAD_BUDGET_MS) || 20_000))
  : 20_000;
const TEST_DOWNLOAD_CLEANUP_DELAY_MS = process.env.NODE_ENV === 'test'
  ? Math.min(5_000, Math.max(0, Number(process.env.BAMBOO_BROWSER_TEST_DOWNLOAD_CLEANUP_DELAY_MS) || 0))
  : 0;
const TEST_DOWNLOAD_CLICK_DELAY_MS = process.env.NODE_ENV === 'test'
  ? Math.min(1_000, Math.max(0, Number(process.env.BAMBOO_BROWSER_TEST_DOWNLOAD_CLICK_DELAY_MS) || 0))
  : 0;
const TEST_PRIVATE_PAGE_FAILURE = process.env.NODE_ENV === 'test'
  ? process.env.BAMBOO_BROWSER_TEST_PRIVATE_PAGE_FAILURE : '';
const TEST_RETIRE_CLOSE_DELAY_MS = process.env.NODE_ENV === 'test'
  ? Math.min(1_000, Math.max(0, Number(process.env.BAMBOO_BROWSER_TEST_RETIRE_CLOSE_DELAY_MS) || 0))
  : 0;
// The packaged host does not inherit NODE_ENV. Direct host tests can pause
// observer setup to force a navigation between the first and final epoch checks.
const TEST_OBSERVER_SETUP_DELAY_MS = process.env.NODE_ENV === 'test'
  ? Math.min(2_000, Math.max(0, Number(process.env.BAMBOO_BROWSER_TEST_OBSERVER_DELAY_MS) || 0))
  : 0;
const TEST_DIALOG_STATE_DELAY_MS = process.env.NODE_ENV === 'test'
  ? Math.min(2_000, Math.max(0, Number(process.env.BAMBOO_BROWSER_TEST_DIALOG_STATE_DELAY_MS) || 0))
  : 0;
const TEST_DIALOG_READ_DELAY_MS = process.env.NODE_ENV === 'test'
  ? Math.min(2_000, Math.max(0, Number(process.env.BAMBOO_BROWSER_TEST_DIALOG_READ_DELAY_MS) || 0))
  : 0;
const TEST_SUPPRESS_SCREENCAST_FRAMES = process.env.NODE_ENV === 'test' &&
  process.env.BAMBOO_BROWSER_TEST_SUPPRESS_SCREENCAST_FRAMES === '1';
const TEST_STALL_SCREENCAST_STOP = process.env.NODE_ENV === 'test' &&
  process.env.BAMBOO_BROWSER_TEST_STALL_SCREENCAST_STOP === '1';
const MAX_HOST_LINE_BYTES = 2 * 1024 * 1024;
// The compositor may deliver a last bitmap with the previous aspect ratio
// under the new CSS metadata. Check Chromium's JPEG SOF before accepting it.
// Even-size limits and fractional display scales can round by a pixel.
function matchesCastSize(jpeg, size) {
  if (jpeg.length < 4 || jpeg.readUInt16BE(0) !== 0xffd8) return false;
  for (let offset = 2; offset + 4 <= jpeg.length;) {
    const marker = jpeg.readUInt16BE(offset);
    const length = jpeg.readUInt16BE(offset + 2);
    if (length < 2 || offset + 2 + length > jpeg.length || marker === 0xffda) return false;
    if (marker === 0xffc0 || marker === 0xffc2) {
      return length >= 7 &&
        Math.abs(jpeg.readUInt16BE(offset + 5) - size.height) <= 2 &&
        Math.abs(jpeg.readUInt16BE(offset + 7) - size.width) <= 2;
    }
    offset += 2 + length;
  }
  return false;
}

const CAPTURE_FIRST_FRAME_WAIT_MS = 750;
const CAPTURE_RESTART_LIMIT = 3;
const CAPTURE_FALLBACK_INTERVAL_MS = 1_500;
const CAPTURE_STILL_TIMEOUT_MS = 3_000;
const MAX_DIALOG_CHARS = 4_096;
const DIALOG_TIMEOUT_MS = Number.isInteger(Number(process.env.BAMBOO_BROWSER_DIALOG_TIMEOUT_MS))
  ? Math.max(100, Math.min(300_000, Number(process.env.BAMBOO_BROWSER_DIALOG_TIMEOUT_MS)))
  : 300_000;
const MAX_EVAL_CODE_BYTES = 8 * 1024;
const MAX_EVAL_JSON_BYTES = 64 * 1024;
const EVAL_HELPER_KEY = `__bamboo_eval_${randomBytes(16).toString('hex')}`;
const SCRIPT_BLOB_KEY = `__bamboo_blob_${randomBytes(16).toString('hex')}`;
const SCRIPT_BLOB_SECRET = randomBytes(24).toString('hex');
const DOWNLOAD_LINK_KEY = `__bamboo_link_${randomBytes(16).toString('hex')}`;
const DOWNLOAD_LINK_SECRET = randomBytes(24).toString('hex');

let browser;
let context; // The account's default persistent context only.
let closing = false;
let shuttingDown = false;
let browserClosed = false;
let hostClose;
let hostRuntime;
let retireAfterReply = false;
let downloadCdp;
let downloadContextId;
let downloadDir;
let profileDirectory;
let profileKey;
let profileCookieState;
let profileCheckpoint = Promise.resolve();
let profileFailure;
let profileTimer;
let profileInterval;
let nativeRoots;
let hostStorageSettings;

function profileError() {
  const error = new Error('browser profile persistence unavailable');
  error.code = 'browser_profile_unavailable';
  return error;
}

async function readProfile() {
  const directory = process.env.BAMBOO_BROWSER_PROFILE_DIR;
  if (!directory) return;
  try {
    if (!path.isAbsolute(directory) || !/^[a-f0-9]{64}$/.test(path.basename(directory))) throw profileError();
    const metadata = await fs.lstat(directory);
    if (!metadata.isDirectory() || metadata.isSymbolicLink() ||
        await fs.realpath(directory) !== path.normalize(directory)) throw profileError();
    if (process.platform !== 'win32' &&
        ((metadata.mode & 0o077) !== 0 || metadata.uid !== process.getuid())) throw profileError();
    profileDirectory = directory;
    profileKey = path.basename(directory);
    const file = path.join(directory, '.bamboo-session-cookies-v1.json');
    let bytes;
    try {
      const stat = await fs.lstat(file);
      if (!stat.isFile() || stat.isSymbolicLink() || stat.size > 32 * 1024 * 1024 ||
          (process.platform !== 'win32' && ((stat.mode & 0o077) !== 0 || stat.uid !== process.getuid()))) throw profileError();
      bytes = await fs.readFile(file, 'utf8');
    } catch (error) {
      if (error.code === 'ENOENT') return [];
      throw error;
    }
    const state = JSON.parse(bytes);
    if (!state || Object.keys(state).join(',') !== 'schemaVersion,profileKey,cookies' ||
        state.schemaVersion !== 1 || state.profileKey !== profileKey || !Array.isArray(state.cookies)) throw profileError();
    for (const cookie of state.cookies) {
      if (!cookie || cookie.expires !== -1 ||
          !['name', 'value', 'domain', 'path'].every(key => typeof cookie[key] === 'string') ||
          typeof cookie.httpOnly !== 'boolean' || typeof cookie.secure !== 'boolean' ||
          !['Strict', 'Lax', 'None'].includes(cookie.sameSite)) throw profileError();
    }
    profileCookieState = bytes;
    return state.cookies;
  } catch (error) {
    if (['ENOSPC', 'EDQUOT', 'EIO'].includes(error?.code)) {
      throw storageOperationError(error, 'native_fs');
    }
    throw profileError();
  }
}

// Chromium owns cookies/localStorage/IndexedDB in the private profile. Its
// headless shell drops session-only cookies on restart, even for a persistent
// context. Keep only those cookies with the same account profile: recycling
// the shared runtime must not end its login. Clean contexts never enter this checkpoint.
function checkpointProfile() {
  clearTimeout(profileTimer);
  profileTimer = undefined;
  if (!profileDirectory || !context || browserClosed) return Promise.resolve();
  if (profileFailure) return Promise.reject(profileFailure);
  profileCheckpoint = profileCheckpoint.then(async () => {
    const cookies = (await context.cookies()).filter(cookie => cookie.expires === -1)
      .sort((a, b) => JSON.stringify([a.domain, a.path, a.name, a.partitionKey || ''])
        .localeCompare(JSON.stringify([b.domain, b.path, b.name, b.partitionKey || ''])));
    const bytes = JSON.stringify({ schemaVersion: 1, profileKey, cookies }) + '\n';
    if (Buffer.byteLength(bytes) > 32 * 1024 * 1024) throw profileError();
    if (bytes === profileCookieState) return;
    const target = path.join(profileDirectory, '.bamboo-session-cookies-v1.json');
    const temporary = `${target}.${randomBytes(12).toString('hex')}.tmp`;
    try {
      const file = await fs.open(temporary, 'wx', 0o600);
      try { await file.writeFile(bytes); await file.sync(); } finally { await file.close(); }
      await fs.rename(temporary, target);
      if (process.platform !== 'win32') {
        // The renamed cookie checkpoint must survive alongside its directory
        // entry before a successful logout reply or in-memory cache advance.
        const directory = await fs.open(profileDirectory,
          fsConstants.O_RDONLY | fsConstants.O_DIRECTORY | fsConstants.O_NOFOLLOW);
        try { await directory.sync(); } finally { await directory.close(); }
      }
      profileCookieState = bytes;
    } finally {
      await fs.rm(temporary, { force: true }).catch(() => {});
    }
  }).catch(error => {
    profileFailure = ['ENOSPC', 'EDQUOT', 'EIO'].includes(error?.code)
      ? storageOperationError(error, 'native_fs') : profileError();
    retireAfterReply = true;
    throw profileFailure;
  });
  return profileCheckpoint;
}

function scheduleProfileCheckpoint() {
  if (!profileDirectory || shuttingDown || browserClosed || profileTimer || profileFailure) return;
  profileTimer = setTimeout(() => {
    profileTimer = undefined;
    void checkpointProfile().catch(() => {});
  }, 100);
  profileTimer.unref();
}

function checkUrl(raw) {
  const value = new URL(raw);
  if (value.protocol !== 'http:' && value.protocol !== 'https:') {
    const error = new Error('only http and https pages are supported');
    error.code = 'invalid_url';
    throw error;
  }
  if (value.username || value.password) {
    const error = new Error('URLs with embedded credentials are not supported');
    error.code = 'invalid_url';
    throw error;
  }
  return value.href;
}

function checkPageUrl(raw) {
  return raw === 'about:blank' ? raw : checkUrl(raw);
}

function installEvalHelper(key) {
  const root = globalThis;
  const nativeEval = root.eval;
  const nativeError = Error;
  const arrayCtor = Array;
  const weakSetCtor = WeakSet;
  const isArray = Array.isArray;
  const isFiniteNumber = Number.isFinite;
  const isSafeInteger = Number.isSafeInteger;
  const getPrototypeOf = Object.getPrototypeOf;
  const objectKeys = Object.keys;
  const getDescriptor = Object.getOwnPropertyDescriptor;
  const create = Object.create;
  const define = Object.defineProperty;
  const setPrototypeOf = Object.setPrototypeOf;
  const hasOwn = Object.hasOwn;
  const stringify = JSON.stringify;
  const apply = Reflect.apply;
  const charCodeAt = String.prototype.charCodeAt;
  const seenHas = WeakSet.prototype.has;
  const seenAdd = WeakSet.prototype.add;
  const seenDelete = WeakSet.prototype.delete;
  const plainPrototype = Object.prototype;
  const withinUtf8Bytes = (text, limit) => {
    let bytes = 0;
    for (let index = 0; index < text.length; index++) {
      const unit = apply(charCodeAt, text, [index]);
      if (unit <= 0x7f) bytes++;
      else if (unit <= 0x7ff) bytes += 2;
      else if (unit >= 0xd800 && unit <= 0xdbff && index + 1 < text.length) {
        const next = apply(charCodeAt, text, [index + 1]);
        if (next >= 0xdc00 && next <= 0xdfff) { bytes += 4; index++; }
        else bytes += 3;
      } else bytes += 3;
      if (bytes > limit) return false;
    }
    return true;
  };

  const execute = async source => {
    const value = await (0, nativeEval)(source);
    const seen = new weakSetCtor();
    let entries = 0;
    let stringUnits = 0;
    const safe = (item, depth) => {
      if (++entries > 256 || depth > 8) throw new nativeError('browser_eval result exceeds depth or entry limit');
      if (item === null || typeof item === 'boolean') return item;
      if (typeof item === 'number' && isFiniteNumber(item)) return item;
      if (typeof item === 'string') {
        stringUnits += item.length;
        if (stringUnits > 65536) throw new nativeError('browser_eval result exceeds string limit');
        return item;
      }
      if (typeof item !== 'object' || apply(seenHas, seen, [item])) {
        throw new nativeError('browser_eval result is not JSON-safe');
      }
      apply(seenAdd, seen, [item]);
      let result;
      if (isArray(item)) {
        const length = item.length;
        if (!isSafeInteger(length) || length < 0 || length > 64) {
          throw new nativeError('browser_eval result exceeds array limit');
        }
        result = new arrayCtor(length);
        for (let index = 0; index < length; index++) {
          const descriptor = getDescriptor(item, index);
          if (!descriptor || !hasOwn(descriptor, 'value')) {
            throw new nativeError('browser_eval result contains an accessor or hole');
          }
          define(result, index, {
            value: safe(descriptor.value, depth + 1),
            enumerable: true, configurable: true, writable: true,
          });
        }
        // A hostile page may add Array.prototype.toJSON after eval. Keep the
        // transfer value free of inherited serialization hooks.
        setPrototypeOf(result, null);
      } else {
        const prototype = getPrototypeOf(item);
        if (prototype !== plainPrototype && prototype !== null) {
          throw new nativeError('browser_eval result must contain only plain objects');
        }
        const keys = objectKeys(item);
        if (keys.length > 64) throw new nativeError('browser_eval result exceeds object entry limit');
        result = create(null);
        for (let index = 0; index < keys.length; index++) {
          const property = keys[index];
          if (property.length > 256) throw new nativeError('browser_eval result key is too long');
          const descriptor = getDescriptor(item, property);
          if (!descriptor || !hasOwn(descriptor, 'value')) {
            throw new nativeError('browser_eval result contains an accessor');
          }
          define(result, property, {
            value: safe(descriptor.value, depth + 1),
            enumerable: true, configurable: true, writable: true,
          });
        }
      }
      apply(seenDelete, seen, [item]);
      return result;
    };
    const safeValue = safe(value, 0);
    const valueJson = stringify(safeValue);
    if (!withinUtf8Bytes(valueJson, 65536)) throw new nativeError('browser_eval result exceeds 64 KiB');
    const response = create(null);
    define(response, 'ok', { value: true, enumerable: true });
    define(response, 'value', { value: safeValue, enumerable: true });
    define(response, 'observed_url', { value: root.location.href, enumerable: true });
    // Playwright's object transfer can use mutable page intrinsics. Return a
    // bounded primitive and parse it with trusted Node intrinsics instead.
    const serialized = stringify(response);
    if (!withinUtf8Bytes(serialized, 75000)) throw new nativeError('browser_eval transfer exceeds limit');
    return serialized;
  };
  const run = async source => {
    try {
      return await execute(source);
    } catch {
      // Never inspect or stringify a thrown page value. Error.message and
      // toString can be hostile getters, and Playwright would transfer an
      // unbounded rejection if this helper let it escape.
      return '{"ok":false}';
    }
  };
  define(root, key, { value: run, enumerable: false, configurable: false, writable: false });
}

// Installed before site scripts to save pristine intrinsics. Only the bounded
// attempt wraps page methods; a site-installed hook makes the attempt fail.
// Captured values live in this private closure, behind a host-only secret.
function installScriptBlobCapture({ key, secret }) {
  const root = globalThis;
  const apply = Reflect.apply;
  const define = Object.defineProperty;
  const getDescriptor = Object.getOwnPropertyDescriptor;
  const createObject = Object.create;
  const json = JSON;
  const stringify = json.stringify;
  const urlClass = URL;
  const anchorClass = HTMLAnchorElement;
  const eventTargetClass = EventTarget;
  const htmlElementClass = HTMLElement;
  const weakMapClass = WeakMap;
  const stringClass = String;
  const byteArrayClass = Uint8Array;
  const isSafeInteger = Number.isSafeInteger;
  const nativeCreate = urlClass.createObjectURL;
  const nativeAnchorClick = anchorClass.prototype.click;
  const nativeBlobSize = getDescriptor(Blob.prototype, 'size').get;
  const nativeBlobArrayBuffer = Blob.prototype.arrayBuffer;
  const nativeEventTarget = getDescriptor(Event.prototype, 'target').get;
  const nativeCurrentEvent = getDescriptor(root, 'event').get;
  const nativePreventDefault = Event.prototype.preventDefault;
  const nativeStopImmediatePropagation = Event.prototype.stopImmediatePropagation;
  const nativeContains = Node.prototype.contains;
  const nativeQuerySelectorAll = root.document.querySelectorAll;
  const nativeClosest = Element.prototype.closest;
  const nativeNodeListLength = getDescriptor(NodeList.prototype, 'length').get;
  const nativeNodeListItem = NodeList.prototype.item;
  const nativeHref = getDescriptor(anchorClass.prototype, 'href').get;
  const nativeGetAttribute = Element.prototype.getAttribute;
  const nativeBtoa = root.btoa;
  const nativeFromCharCode = stringClass.fromCharCode;
  const nativeCodePointAt = stringClass.prototype.codePointAt;
  const typedArrayPrototype = Object.getPrototypeOf(byteArrayClass.prototype);
  const nativeTypedArrayLength = getDescriptor(typedArrayPrototype, 'length').get;
  const nativeTypedArrayByteLength = getDescriptor(typedArrayPrototype, 'byteLength').get;
  const nativeAdd = eventTargetClass.prototype.addEventListener;
  const nativeRemove = eventTargetClass.prototype.removeEventListener;
  const nativeOnclick = getDescriptor(htmlElementClass.prototype, 'onclick');
  const nativeEval = root.eval;
  const nativeDelete = Reflect.deleteProperty;
  const weakGet = WeakMap.prototype.get;
  const weakSet = WeakMap.prototype.set;
  const listeners = new weakMapClass();
  const maxBytes = 256 * 1024;
  let armed = false;
  let selectedElement = null;
  let selectedEvent = null;
  let trustedClicks = 0;
  let created = null;
  let creations = 0;
  let clicked = null;
  let clicks = 0;
  let ambiguous = false;
  let handlerDepth = 0;
  let matched = false;
  let onclickCapture = null;
  const reset = () => {
    armed = false;
    selectedElement = null;
    selectedEvent = null;
    trustedClicks = 0;
    created = null;
    creations = 0;
    clicked = null;
    clicks = 0;
    ambiguous = false;
    handlerDepth = 0;
    matched = false;
  };
  const inSelectedDispatch = () => armed && selectedEvent !== null &&
    apply(nativeCurrentEvent, root, []) === selectedEvent;
  const inSelectedHandler = () => inSelectedDispatch() && handlerDepth > 0;
  // A microtask can run while window.event, eventPhase and currentTarget still
  // identify the trusted click. Only a directly invoked selected-element
  // handler may produce the returned Blob, and any other creation is ambiguous.
  const wrappedAdd = function(type, listener, options) {
    if (type !== 'click' || listener === null ||
        (typeof listener !== 'function' && typeof listener !== 'object') ||
        (typeof this !== 'object' && typeof this !== 'function') || this === null) {
      return apply(nativeAdd, this, [type, listener, options]);
    }
    let byListener = apply(weakGet, listeners, [this]);
    if (!byListener) {
      byListener = new weakMapClass();
      apply(weakSet, listeners, [this, byListener]);
    }
    let wrapper = apply(weakGet, byListener, [listener]);
    if (!wrapper) {
      wrapper = function(event) {
        const direct = armed && this === selectedElement && event === selectedEvent;
        if (direct) handlerDepth++;
        try {
          if (typeof listener === 'function') return apply(listener, this, [event]);
          return apply(listener.handleEvent, listener, [event]);
        } finally {
          if (direct) handlerDepth--;
        }
      };
      apply(weakSet, byListener, [listener, wrapper]);
    }
    return apply(nativeAdd, this, [type, wrapper, options]);
  };
  const wrappedRemove = function(type, listener, options) {
    const byListener = this !== null && (typeof this === 'object' || typeof this === 'function')
      ? apply(weakGet, listeners, [this]) : null;
    const wrapper = byListener && listener !== null &&
      (typeof listener === 'function' || typeof listener === 'object')
      ? apply(weakGet, byListener, [listener]) : null;
    if (type === 'click' && wrapper) apply(nativeRemove, this, [type, wrapper, options]);
    return apply(nativeRemove, this, [type, listener, options]);
  };
  define(eventTargetClass.prototype, 'addEventListener', {
    value: wrappedAdd, writable: true, configurable: true,
  });
  define(eventTargetClass.prototype, 'removeEventListener', {
    value: wrappedRemove, writable: true, configurable: true,
  });
  apply(nativeAdd, root, ['click', event => {
    if (!armed) return;
    try {
      if (!apply(getDescriptor(event, 'isTrusted').get, event, [])) return;
      const target = apply(nativeEventTarget, event, []);
      if (target !== selectedElement && !apply(nativeContains, selectedElement, [target])) {
        ambiguous = true;
        apply(nativePreventDefault, event, []);
        apply(nativeStopImmediatePropagation, event, []);
        return;
      }
      trustedClicks++;
      if (trustedClicks === 1) selectedEvent = event;
      else ambiguous = true;
    } catch { ambiguous = true; }
  }, true]);
  const captureCreate = function(blob) {
    const url = apply(nativeCreate, this, [blob]);
    if (inSelectedDispatch()) {
      if (!inSelectedHandler()) { ambiguous = true; return url; }
      creations++;
      if (creations === 1) {
        try {
          created = { blob, url, size: apply(nativeBlobSize, blob, []) };
        } catch { ambiguous = true; }
      } else ambiguous = true;
    }
    return url;
  };
  const captureClick = function(...args) {
    if (!inSelectedDispatch()) return apply(nativeAnchorClick, this, args);
    if (!inSelectedHandler()) { ambiguous = true; return undefined; }
    clicks++;
    try {
      const url = apply(nativeHref, this, []);
      const filename = apply(nativeGetAttribute, this, ['download']);
      if (clicks === 1 && created && url === created.url && safeFilename(filename)) {
        clicked = { url, filename };
      }
      else ambiguous = true;
    } catch { ambiguous = true; }
    // Never let a script click start a native download while it is being
    // attributed. Unmatched/multiple activations fail closed at finish().
    return undefined;
  };
  const safeFilename = filename => {
    if (typeof filename !== 'string' || !filename || filename.length > 180 ||
        filename === '.' || filename === '..') return false;
    for (let index = 0; index < filename.length; index++) {
      const codePoint = apply(nativeCodePointAt, filename, [index]);
      if (codePoint <= 0x1f || (codePoint >= 0x7f && codePoint <= 0x9f) ||
          codePoint === 0x2f || codePoint === 0x3a || codePoint === 0x5c ||
          (codePoint >= 0xd800 && codePoint <= 0xdfff)) return false;
      if (codePoint > 0xffff) index++;
    }
    return true;
  };
  const captureOnclick = target => {
    if (getDescriptor(target, 'onclick')) return false;
    const original = apply(nativeOnclick.get, target, []);
    if (original === null) return true;
    if (typeof original !== 'function') return false;
    const info = { target, original, changed: false, value: original };
    info.getter = function() {
      if (this === target) return info.value;
      return apply(nativeOnclick.get, this, []);
    };
    info.setter = function(value) {
      if (this !== target) return apply(nativeOnclick.set, this, [value]);
      info.changed = true;
      info.value = value;
      ambiguous = true;
      return apply(nativeOnclick.set, target, [value]);
    };
    info.listener = function(event) {
      if (info.changed || apply(nativeOnclick.get, target, []) !== null) {
        ambiguous = true;
        return undefined;
      }
      const direct = armed && this === target && event === selectedEvent;
      if (direct) handlerDepth++;
      try {
        const result = apply(original, this, [event]);
        if (result === false) apply(nativePreventDefault, event, []);
        return result;
      } finally {
        if (direct) handlerDepth--;
      }
    };
    onclickCapture = info;
    apply(nativeOnclick.set, target, [null]);
    apply(nativeAdd, target, ['click', info.listener, false]);
    define(target, 'onclick', {
      get: info.getter, set: info.setter, enumerable: true, configurable: true,
    });
    return true;
  };
  const onclickIntact = () => !onclickCapture ||
    (getDescriptor(onclickCapture.target, 'onclick')?.get === onclickCapture.getter &&
      getDescriptor(onclickCapture.target, 'onclick')?.set === onclickCapture.setter &&
      apply(nativeOnclick.get, onclickCapture.target, []) === null &&
      !onclickCapture.changed);
  const evalIntact = () => getDescriptor(root, 'eval')?.value === nativeEval;
  const nativeMethodsIntact = () => root.URL === urlClass && root.HTMLAnchorElement === anchorClass &&
    root.EventTarget === eventTargetClass && root.HTMLElement === htmlElementClass &&
    root.WeakMap === weakMapClass &&
    urlClass.createObjectURL === nativeCreate && anchorClass.prototype.click === nativeAnchorClick &&
    eventTargetClass.prototype.addEventListener === wrappedAdd &&
    eventTargetClass.prototype.removeEventListener === wrappedRemove &&
    getDescriptor(htmlElementClass.prototype, 'onclick')?.get === nativeOnclick.get &&
    getDescriptor(htmlElementClass.prototype, 'onclick')?.set === nativeOnclick.set && evalIntact();
  const wrappersIntact = () => root.URL === urlClass && root.HTMLAnchorElement === anchorClass &&
    root.EventTarget === eventTargetClass && root.HTMLElement === htmlElementClass &&
    root.WeakMap === weakMapClass &&
    urlClass.createObjectURL === captureCreate && anchorClass.prototype.click === captureClick &&
    eventTargetClass.prototype.addEventListener === wrappedAdd &&
    eventTargetClass.prototype.removeEventListener === wrappedRemove && onclickIntact();
  const restore = () => {
    let restored = true;
    try {
      if (onclickCapture) {
        const info = onclickCapture;
        apply(nativeRemove, info.target, ['click', info.listener, false]);
        const descriptor = getDescriptor(info.target, 'onclick');
        if (descriptor?.get === info.getter && descriptor?.set === info.setter) {
          if (!apply(nativeDelete, Reflect, [info.target, 'onclick'])) restored = false;
        } else restored = false;
        const current = apply(nativeOnclick.get, info.target, []);
        if (!info.changed && current === null && restored) {
          apply(nativeOnclick.set, info.target, [info.original]);
        }
        onclickCapture = null;
      }
      if (urlClass.createObjectURL === captureCreate) {
        define(urlClass, 'createObjectURL', {
          value: nativeCreate, writable: true, configurable: true,
        });
      } else if (urlClass.createObjectURL !== nativeCreate) restored = false;
      if (anchorClass.prototype.click === captureClick) {
        define(anchorClass.prototype, 'click', {
          value: nativeAnchorClick, writable: true, configurable: true,
        });
      } else if (anchorClass.prototype.click !== nativeAnchorClick) restored = false;
    } catch { restored = false; }
    return restored;
  };
  const run = async (operation, suppliedSecret, selector) => {
    if (suppliedSecret !== secret) return '{"status":"unverifiable"}';
    if (operation === 'matches') {
      if (armed && evalIntact() && wrappersIntact() && selector === selectedElement) {
        matched = true;
        return '{"status":"matched"}';
      }
      ambiguous = true;
      return '{"status":"unverifiable"}';
    }
    if (operation === 'status') {
      return armed && matched && !ambiguous && evalIntact() && wrappersIntact()
        ? '{"status":"matched"}' : '{"status":"unverifiable"}';
    }
    if (operation === 'cancel') {
      const hadAttempt = armed;
      armed = false;
      const restored = !hadAttempt || restore();
      reset();
      return restored ? '{"status":"unverifiable"}' : '{"status":"cleanup_failed"}';
    }
    if (operation === 'arm') {
      const restored = !(armed || onclickCapture) || restore();
      reset();
      if (!restored) return '{"status":"cleanup_failed"}';
      if (!nativeMethodsIntact() || typeof selector !== 'string' || !selector ||
          selector.length > 512) {
        return '{"status":"unverifiable"}';
      }
      let target;
      try {
        const matches = apply(nativeQuerySelectorAll, root.document, [selector]);
        if (apply(nativeNodeListLength, matches, []) !== 1) return '{"status":"unverifiable"}';
        target = apply(nativeNodeListItem, matches, [0]);
        if (!target || !apply(nativeContains, root.document, [target])) {
          return '{"status":"unverifiable"}';
        }
        // A link with href is handled by the script-free private-page flow.
        // A bare <a onclick> without href can be a synchronous Blob producer.
        const anchor = apply(nativeClosest, target, ['a']);
        if (anchor && (anchor !== target || apply(nativeGetAttribute, target, ['href']) !== null)) {
          return '{"status":"unverifiable"}';
        }
      } catch { return '{"status":"unverifiable"}'; }
      try {
        if (!captureOnclick(target)) return '{"status":"unverifiable"}';
        define(urlClass, 'createObjectURL', {
          value: captureCreate, writable: true, configurable: true,
        });
        define(anchorClass.prototype, 'click', {
          value: captureClick, writable: true, configurable: true,
        });
      } catch {
        return restore() ? '{"status":"unverifiable"}' : '{"status":"cleanup_failed"}';
      }
      selectedElement = target;
      armed = true;
      return '{"status":"armed"}';
    }
    if (operation !== 'finish') return '{"status":"unverifiable"}';
    const valid = armed && evalIntact() && wrappersIntact() && !ambiguous && trustedClicks === 1 &&
      creations === 1 && clicks === 1 && clicked && created &&
      clicked.url === created.url;
    const captured = valid ? { blob: created.blob, size: created.size,
      filename: clicked.filename } : null;
    const hadAttempt = armed;
    armed = false;
    const restored = !hadAttempt || restore();
    reset();
    if (!restored) return '{"status":"cleanup_failed"}';
    if (!captured) return '{"status":"unverifiable"}';
    if (!isSafeInteger(captured.size) || captured.size > maxBytes) {
      return '{"status":"too_large"}';
    }
    try {
      const data = await apply(nativeBlobArrayBuffer, captured.blob, []);
      const bytes = new byteArrayClass(data);
      const byteLength = apply(nativeTypedArrayByteLength, bytes, []);
      const length = apply(nativeTypedArrayLength, bytes, []);
      if (byteLength !== captured.size || byteLength > maxBytes || length !== byteLength) {
        return '{"status":"unverifiable"}';
      }
      let binary = '';
      for (let index = 0; index < length; index++) {
        binary += apply(nativeFromCharCode, stringClass, [bytes[index]]);
      }
      // A page may replace Object.prototype.toJSON after init. A null-prototype
      // envelope keeps the captured native serializer from calling page code.
      const result = apply(createObject, Object, [null]);
      result.status = 'ok';
      result.filename = captured.filename;
      result.byte_count = length;
      result.data_base64 = apply(nativeBtoa, root, [binary]);
      return apply(stringify, json, [result]);
    } catch {
      return '{"status":"unverifiable"}';
    }
  };
  define(root, key, { value: run, enumerable: false, configurable: false, writable: false });
}

// Resolve the approved CSS link with pristine DOM methods. Playwright's
// ElementHandle.evaluate can be intercepted by a site's window.eval, even
// after CDP disables page scripts, so it cannot authorize a download URL.
function installDownloadLinkInspector({ key, secret }) {
  const root = globalThis;
  const document = root.document;
  const apply = Reflect.apply;
  const define = Object.defineProperty;
  const create = Object.create;
  const stringify = JSON.stringify;
  const getDescriptor = Object.getOwnPropertyDescriptor;
  const getPrototypeOf = Object.getPrototypeOf;
  const hasOwn = Object.hasOwn;
  const evalDescriptor = getDescriptor(root, 'eval');
  const nativeEval = evalDescriptor?.value;
  const queryPath = [];
  let queryOwner = document;
  while (queryOwner && !getDescriptor(queryOwner, 'querySelectorAll')) {
    queryPath.push(queryOwner);
    queryOwner = getPrototypeOf(queryOwner);
  }
  const querySelectorAll = queryOwner && getDescriptor(queryOwner, 'querySelectorAll')?.value;
  const nodeListLength = getDescriptor(NodeList.prototype, 'length').get;
  const nodeListItem = NodeList.prototype.item;
  const getAttribute = Element.prototype.getAttribute;
  const anchorHref = getDescriptor(HTMLAnchorElement.prototype, 'href').get;
  const contains = Node.prototype.contains;
  const unverifiable = '{"status":"unverifiable"}';
  let observed;
  const pristineMethods = () => {
    const currentEval = getDescriptor(root, 'eval');
    if (!currentEval || !hasOwn(currentEval, 'value') || currentEval.value !== nativeEval ||
        typeof nativeEval !== 'function') return false;
    let owner = document;
    for (const expected of queryPath) {
      if (owner !== expected || getDescriptor(owner, 'querySelectorAll')) return false;
      owner = getPrototypeOf(owner);
    }
    const currentQuery = owner && getDescriptor(owner, 'querySelectorAll');
    return owner === queryOwner && currentQuery && hasOwn(currentQuery, 'value') &&
      currentQuery.value === querySelectorAll && typeof querySelectorAll === 'function';
  };
  const inspect = (operation, suppliedSecret, selector) => {
    if (suppliedSecret !== secret || !pristineMethods()) {
      return unverifiable;
    }
    if (operation === 'matches') {
      return observed && selector === observed.element &&
        apply(contains, document, [selector]) ? '{"status":"matched"}' : unverifiable;
    }
    if ((operation !== 'inspect' && operation !== 'confirm') ||
        typeof selector !== 'string' || !selector || selector.length > 512) {
      return unverifiable;
    }
    if (operation === 'inspect') observed = undefined;
    try {
      const matches = apply(querySelectorAll, document, [selector]);
      if (apply(nodeListLength, matches, []) !== 1) return unverifiable;
      const element = apply(nodeListItem, matches, [0]);
      if (!element || !apply(contains, document, [element])) return unverifiable;
      const rawHref = apply(getAttribute, element, ['href']);
      const download = apply(getAttribute, element, ['download']);
      const href = apply(anchorHref, element, []);
      if (typeof rawHref !== 'string' || !rawHref.trim() || rawHref.length > 2_048 ||
          typeof href !== 'string' || href.length > 2_048 ||
          (download !== null && (typeof download !== 'string' || download.length > 180))) {
        return unverifiable;
      }
      if (operation === 'confirm') {
        if (!observed || observed.selector !== selector || observed.element !== element ||
            observed.rawHref !== rawHref || observed.href !== href ||
            observed.download !== download) return unverifiable;
      } else {
        observed = { selector, element, rawHref, href, download };
      }
      const result = apply(create, Object, [null]);
      result.status = 'ok';
      result.href = href;
      result.download = download;
      return apply(stringify, JSON, [result]);
    } catch { return unverifiable; }
  };
  define(root, key, { value: inspect, enumerable: false, configurable: false, writable: false });

}


// Browser state is runtime-owned; all active-page/action/event state below is
// chat-owned. Shared storage is intentional account reuse, not chat isolation.
// Native pages belong to Bodhi; the existing Host remains the only owner of
// tab selection, page epochs and tool dispatch. A socket is scoped to one
// Host lifetime. Neither remote HTTP clients nor models receive its token.
const nativeViews = new WeakMap();
const pageViewport = page => nativeViews.get(page)?.viewport || page.viewportSize();
const displayState = tab => nativeViews.has(tab.page)
  ? { native_view_id: nativeViews.get(tab.page).id }
  : { device_scale_factor: tab.deviceScaleFactor };
function nativeUnavailable() {
  return Object.assign(new Error('native browser unavailable'), { code: 'browser_unavailable' });
}

// CEF exposes one DevTools agent per view, not a browser-wide debugger.
// Give Playwright one isolated transport with a single target. Only the
// outer session is virtual; child frame/worker sessions stay with Chromium.
function cefPageTransport(target, write, requestClose) {
  const pageSession = 'cef-page';
  const browserSession = 'cef-browser';
  const targetInfo = { targetId: target, type: 'page', attached: true, title: '',
    url: 'about:blank', browserContextId: 'cef-account' };
  const pending = new Map();
  const observers = new Set();
  // CEF exposes only one real agent. Each paused request must be answered
  // exclusively by the CDP session that installed the interception.
  let fetchOwner;
  let attached = false;
  let ended = false;
  function deliver(message) {
    if (!ended) Promise.resolve().then(() => transport.onmessage?.(message));
  }
  // Playwright 1.62.1 uses tBinary to carry the in-process transport by
  // reference. Keep the documented transport methods on the binary carrier.
  const transport = Object.assign(Buffer.alloc(0), {
    send(packet) {
      if (ended) return;
      const { id, method, params, sessionId } = packet;
      const reply = result => deliver({ id, sessionId, result });
      const deny = () => deliver({ id, sessionId, error: { code: -32601, message: 'Unsupported native operation' } });
      if (!sessionId || sessionId === browserSession) {
        switch (method) {
          case 'Target.setAutoAttach':
            if (!attached && params.autoAttach) {
              attached = true;
              deliver({ method: 'Target.attachedToTarget', params: { targetInfo,
                sessionId: pageSession, waitingForDebugger: false } });
            }
            return reply({});
          case 'Target.getTargetInfo': return reply({ targetInfo });
          case 'Target.attachToBrowserTarget': return reply({ sessionId: browserSession });
          case 'Target.attachToTarget': {
            if (params.targetId !== target) return deny();
            const observer = randomBytes(12).toString('hex');
            observers.add(observer);
            return reply({ sessionId: observer });
          }
          case 'Target.detachFromTarget':
            if (!observers.delete(params.sessionId)) return deny();
            return reply({});
          case 'Target.closeTarget':
            if (params.targetId !== target) return deny();
            requestClose();
            return reply({ success: true });
          case 'Browser.getVersion': break;
          default: return deny();
        }
      }
      if (pending.size >= 4096 || pending.has(id)) return transport.close();
      pending.set(id, sessionId);
      const outer = sessionId === pageSession || observers.has(sessionId);
      if (outer && method === 'Fetch.enable') fetchOwner = sessionId;
      write(outer ? { id, method, params } : packet);
    },
    receive(packet) {
      if (ended) return;
      if (packet.id !== undefined) {
        if (!pending.has(packet.id)) return;
        const sessionId = pending.get(packet.id);
        pending.delete(packet.id);
        return deliver({ ...packet, sessionId });
      }
      if (packet.sessionId) return deliver(packet);
      if (!attached) return;
      if (packet.method === 'Fetch.requestPaused' && fetchOwner) {
        return deliver({ ...packet, sessionId: fetchOwner });
      }
      deliver({ ...packet, sessionId: pageSession });
      for (const sessionId of observers) deliver({ ...packet, sessionId });
    },
    disconnected() {
      if (ended) return;
      if (attached) deliver({ method: 'Target.detachedFromTarget',
        params: { sessionId: pageSession, targetId: target } });
      ended = true;
      observers.clear();
      pending.clear();
      Promise.resolve().then(() => transport.onclose?.());
    },
    close() {
      if (ended) return;
      requestClose();
      transport.disconnected();
    },
  });
  return transport;
}

function nativeBrowserBridge() {
  const socketPath = process.env.BODHI_CEF_SOCKET;
  const token = process.env.BODHI_CEF_TOKEN;
  if (socketPath === undefined && token === undefined) return null;
  // This capability must never reach child processes.
  delete process.env.BODHI_CEF_SOCKET;
  delete process.env.BODHI_CEF_TOKEN;
  if (process.platform !== 'darwin' || process.env.BAMBOO_BROWSER_HOST_PROTOCOL !== '2' ||
      hostStorageSettings?.cleanOnly || !socketPath || !path.isAbsolute(socketPath) ||
      !token || token.length > 512) throw nativeUnavailable();

  // Send only the profile directory identity that storage admission validated.
  // Bodhi checks the mounted image independently before opening a CEF context.
  let storage;
  if (hostStorageSettings) {
    const profile = nativeFs.lstatSync(hostStorageSettings.profile, { bigint: true });
    if (!profile.isDirectory()) throw nativeUnavailable();
    storage = { dev: String(profile.dev), ino: String(profile.ino) };
  }
  const channels = new Map();
  const limit = 16 * 1024 * 1024;
  let connection;
  let socket;
  function send(value) {
    if (!socket || socket.destroyed) return;
    const line = JSON.stringify(value) + '\n';
    if (socket.writableLength + Buffer.byteLength(line) > limit) return socket.destroy();
    socket.write(line);
  }
  function connect() {
    if (connection) return connection;
    connection = new Promise((resolve, reject) => {
      socket = require('node:net').createConnection({ path: socketPath });
      const timeout = setTimeout(() => socket.destroy(), 5000);
      let ready = false;
      socket.on('connect', () => send({ op: 'hello', token, storage }));
      socket.on('error', () => socket.destroy());
      socket.on('close', () => {
        clearTimeout(timeout);
        reject(nativeUnavailable());
        for (const channel of channels.values()) channel.end();
      });
      let buffer = '';
      socket.setEncoding('utf8');
      socket.on('data', chunk => {
        buffer += chunk;
        try {
          let end;
          while ((end = buffer.indexOf('\n')) !== -1) {
            const line = buffer.slice(0, end);
            if (Buffer.byteLength(line) > limit) throw nativeUnavailable();
            buffer = buffer.slice(end + 1);
            const record = JSON.parse(line);
            if (!ready) {
              // A v1 bridge ignoring context could silently open clean pages in the account.
              if (record.op !== 'ready' || record.contexts !== true) throw nativeUnavailable();
              clearTimeout(timeout);
              ready = true;
              resolve();
            } else channels.get(record.id)?.receive(record);
          }
          if (buffer.length > limit) throw nativeUnavailable();
        } catch { socket.destroy(); }
      });
    });
    return connection;
  }
  async function newPage(context) {
    await connect();
    if (socket.destroyed) throw nativeUnavailable();
    const id = randomBytes(16).toString('hex');
    let transport;
    let page;
    let closeTimer;
    let resolveTarget, rejectTarget;
    const created = new Promise((resolve, reject) => { resolveTarget = resolve; rejectTarget = reject; });
    function end() {
      clearTimeout(closeTimer);
      channels.delete(id);
      rejectTarget(nativeUnavailable());
      transport?.disconnected();
    }
    function close() {
      if (closeTimer || !channels.has(id)) return;
      send({ op: 'close', id });
      // A missing close acknowledgement must not leave an orphan native view.
      closeTimer = setTimeout(() => socket.destroy(), 5000);
    }
    channels.set(id, {
      end,
      receive(record) {
        if (record.op === 'closed') return end();
        if (record.op === 'popup' && page && record.userGesture === true) {
          nativeViews.get(page)?.openPopup?.(record.url);
          return;
        }
        if (record.op === 'error') {
          rejectTarget(nativeUnavailable());
          return close();
        }
        if (record.op === 'created' && typeof record.target === 'string' && record.target) {
          return resolveTarget(record.target);
        }
        if (record.op === 'cdp' && transport) transport.receive(record.message);
      },
    });
    const timer = setTimeout(() => rejectTarget(nativeUnavailable()), 10000);
    try {
      send({ op: 'create', id, context });
      const target = await created;
      if (!channels.has(id)) throw nativeUnavailable();
      transport = cefPageTransport(target, message => send({ op: 'cdp', id, message }), close);
      const client = await require('playwright-core').chromium.connectOverCDP(transport, {
        noDefaults: true, timeout: 15000,
      });
      const [nativeContext] = client.contexts();
      [page] = nativeContext.pages();
      if (!page || nativeContext.pages().length !== 1 || page.url() !== 'about:blank') throw nativeUnavailable();
      page.once('close', close);
      await configureContext(nativeContext);
      const cdp = await nativeContext.newCDPSession(page);
      const view = { id, cdp, viewport: null };
      nativeViews.set(page, view);
      await measureNativeView(page);
      return page;
    } catch (error) {
      close();
      throw error;
    } finally { clearTimeout(timer); }
  }
  // The native request context outlives individual tabs. Never derive its
  // identity from a chat ID: a re-open must acquire a fresh empty store.
  function createContext(mode) {
    const key = mode === 'shared' ? 'shared' : randomBytes(16).toString('hex');
    const creations = new Set();
    let released = false;
    return {
      async newPage() {
        if (released) throw nativeUnavailable();
        const promise = newPage(key).then(async page => {
          if (!released) return page;
          await page.close();
          throw nativeUnavailable();
        });
        creations.add(promise);
        try { return await promise; }
        finally { creations.delete(promise); }
      },
      newCDPSession: page => page.context().newCDPSession(page),
      async close() {
        if (released) return;
        released = true;
        await Promise.allSettled([...creations]);
        if (mode === 'clean') send({ op: 'release', id: key });
      },
    };
  }
  return { createContext, close: () => socket?.end() };
}

async function measureNativeView(page) {
  const view = nativeViews.get(page);
  if (!view) return false;
  const { cssLayoutViewport: size } = await view.cdp.send('Page.getLayoutMetrics');
  const width = size.clientWidth, height = size.clientHeight;
  if (!Number.isSafeInteger(width) || !Number.isSafeInteger(height) || width <= 0 || height <= 0) {
    throw nativeUnavailable();
  }
  const changed = !!view.viewport && (width !== view.viewport.width || height !== view.viewport.height);
  view.viewport = { width, height };
  return changed;
}

function createChatScope({ id, generation, profileMode, context, downloadDir,
    downloadContextId, runtime }) {
  const browser = runtime.browser;
  const downloadCdp = runtime.downloadCdp;
  // Reserve disjoint safe-integer epochs for the dedicated tool process.
  let epoch = randomBytes(6).readUIntBE(0, 6) + (ISOLATED ? 2 ** 52 : 0);
  const tabs = [];
  const tabByPage = new WeakMap();
  let activeTabId;
  let activeCapture;
  let desiredCapture;
  let captureGeneration = 0;
  let captureTask = Promise.resolve();
  let captureTimer;
  let nativeFrameTimer;
  let frameSeq = 0;
  let lastFrameAt = 0;
  let closing = false;
  let shuttingDown = false;
  let pendingDialog;
  let inFlightAction;
  const dialogWaiters = new Set();
  let activeDownloadAttempt;
  let transientPageCreation;
  const transientPages = new WeakSet();
  const orphanDownloads = new Set();
  let downloadSweep = Promise.resolve();
  let scopeClose;
  let commandTail = Promise.resolve();
  let queuedCommands = 0;
  const ownedPages = new Set();
  const emit = message => {
    if (!closing) runtime.emitScope(api, message);
  };

  function bounded(value, maximum) {
    return value.length > maximum ? value.slice(0, maximum) : value;
  }

  function staleEpochError() {
    const error = new Error('browser page changed; refresh state and retry');
    error.code = 'stale_epoch';
    return error;
  }

  function activeTab() {
    return tabs.find(tab => tab.id === activeTabId);
  }

  function requireActiveTab() {
    const tab = activeTab();
    if (!tab || tab.page.isClosed()) throw staleEpochError();
    return tab;
  }

  function tabSummary(tab) {
    return {
      tab_id: tab.id,
      url: tab.page.url(),
      title: tab.title,
      active: tab.id === activeTabId,
    };
  }

  function dialogError(code, message) {
    const error = new Error(message);
    error.code = code;
    return error;
  }

  function dialogState() {
    const tab = requireActiveTab();
    const pending = pendingDialog;
    const message = pending && boundedUnicodeText(pending.message, MAX_DIALOG_CHARS);
    const defaultValue = pending && boundedUnicodeText(pending.defaultValue, MAX_DIALOG_CHARS);
    return {
      page_epoch: epoch,
      active_tab_id: tab.id,
      url: tab.page.url(),
      title: tab.title,
      frame_seq: frameSeq,
      viewport: pageViewport(tab.page),
      ...displayState(tab),
      can_go_back: false,
      can_go_forward: false,
      tabs: tabs.map(tabSummary),
      pending_dialog: pending ? {
        dialog_id: pending.id,
        tab_id: pending.tabId,
        page_epoch: pending.pageEpoch,
        url: pending.url,
        type: pending.type,
        message: message.text,
        message_truncated: message.truncated,
        default_value: defaultValue.text,
        default_value_truncated: defaultValue.truncated,
        expires_at_ms: pending.expiresAt,
        status: pending.expired ? 'expired' : 'pending',
      } : null,
    };
  }

  async function stableRead(read) {
    for (let attempt = 0; attempt < 3; attempt++) {
      const tab = requireActiveTab();
      const readEpoch = epoch;
      const readUrl = tab.page.url();
      checkPageUrl(readUrl);
      try {
        const value = await read(tab);
        if (epoch === readEpoch && activeTabId === tab.id &&
            !tab.page.isClosed() && tab.page.url() === readUrl) {
          return { page_epoch: readEpoch, active_tab_id: tab.id, url: readUrl, ...value };
        }
      } catch (error) {
        if (epoch === readEpoch && activeTabId === tab.id &&
            !tab.page.isClosed() && tab.page.url() === readUrl) throw error;
      }
    }
    throw staleEpochError();
  }

  async function refreshNativeSize() {
    const current = activeTab();
    if (nativeViews.has(current?.page) && await measureNativeView(current.page) && activeTab() === current) {
      advanceEpoch();
    }
  }

  async function state() {
    // Browser title/history CDP calls can block while a JavaScript dialog is
    // open. The synchronous page metadata still identifies the authoritative
    // tab and pending dialog without wedging the host command loop.
    if (pendingDialog && activeTab()) return dialogState();
    if (!activeTab()) {
      return {
        page_epoch: epoch,
        active_tab_id: null,
        url: '',
        title: '',
        frame_seq: frameSeq,
        viewport: { width: 1000, height: 720 },
        can_go_back: false,
        can_go_forward: false,
        tabs: [],
        pending_dialog: null,
      };
    }
    if (nativeViews.has(activeTab().page)) await refreshNativeSize();
    return stableRead(async tab => {
      const viewport = pageViewport(tab.page);
      // CEF can throttle its renderer while another window has focus. Do
      // not block every input acknowledgement on a page-script round trip.
      const native = nativeViews.has(tab.page);
      let title = native ? tab.title : await tab.page.title();
      let canGoBack = false;
      let canGoForward = false;
      try {
        const cdp = await tab.cdp;
        const history = await cdp.send('Page.getNavigationHistory');
        const entry = history.entries[history.currentIndex];
        if (native && entry?.url === tab.page.url() && entry.title) title = entry.title;
        canGoBack = history.currentIndex > 0;
        canGoForward = history.currentIndex < history.entries.length - 1;
      } catch {
        // Navigation history is a hint and may be briefly unavailable.
      }
      tab.title = title;
      return {
        frame_seq: frameSeq, title, viewport, ...displayState(tab),
        can_go_back: canGoBack, can_go_forward: canGoForward,
        tabs: tabs.map(tabSummary),
      };
    });
  }

  function checkEpoch(args) {
    if (args.expected_epoch !== epoch) {
      throw staleEpochError();
    }
  }

  function checkEvalArgs(args) {
    if (typeof args.code !== 'string' || !args.code.trim() ||
        Buffer.byteLength(args.code, 'utf8') > MAX_EVAL_CODE_BYTES) {
      const error = new Error('browser_eval code must be nonempty and at most 8 KiB');
      error.code = 'invalid_request';
      throw error;
    }
    if (!Number.isSafeInteger(args.expected_epoch) || args.expected_epoch < 0) {
      const error = new Error('browser_eval requires a safe expected_epoch');
      error.code = 'invalid_request';
      throw error;
    }
    if (typeof args.expected_url !== 'string' ||
        Buffer.byteLength(args.expected_url, 'utf8') > 8192) {
      const error = new Error('browser_eval requires a bounded expected_url');
      error.code = 'invalid_request';
      throw error;
    }
    checkPageUrl(args.expected_url);
    checkEpoch(args);
  }

  // Playwright installs this before document scripts in every page and frame.
  // The non-writable function keeps pristine intrinsics in its closure, so page
  // scripts cannot replace the bounded serializer before or during model eval.
  function validateEvalResult(value) {
    // The pre-document helper transfers a bounded JSON primitive. Validate its
    // parsed value again with trusted Node intrinsics before returning it.
    const stack = [[value, 0]];
    let entries = 0;
    let stringUnits = 0;
    while (stack.length) {
      const [item, depth] = stack.pop();
      if (++entries > 256 || depth > 8) {
        const error = new Error('browser_eval result exceeds depth or entry limit');
        error.code = 'browser_eval_error';
        throw error;
      }
      if (item === null || typeof item === 'boolean') continue;
      if (typeof item === 'number' && Number.isFinite(item)) continue;
      if (typeof item === 'string') {
        stringUnits += item.length;
        if (stringUnits <= 65536) continue;
      } else if (Array.isArray(item)) {
        if (item.length <= 64) {
          let valid = true;
          for (let index = 0; index < item.length; index++) {
            const descriptor = Object.getOwnPropertyDescriptor(item, String(index));
            if (!descriptor || !Object.hasOwn(descriptor, 'value')) {
              valid = false;
              break;
            }
            stack.push([descriptor.value, depth + 1]);
          }
          if (valid) continue;
        }
      } else if (typeof item === 'object') {
        const keys = Object.keys(item);
        const prototype = Object.getPrototypeOf(item);
        if ((prototype === Object.prototype || prototype === null) &&
            keys.length <= 64 && keys.every(key => key.length <= 256)) {
          let valid = true;
          for (const key of keys) {
            const descriptor = Object.getOwnPropertyDescriptor(item, key);
            if (!descriptor || !Object.hasOwn(descriptor, 'value')) {
              valid = false;
              break;
            }
            stack.push([descriptor.value, depth + 1]);
          }
          if (valid) continue;
        }
      }
      const error = new Error('browser_eval result is not JSON-safe or exceeds limits');
      error.code = 'browser_eval_error';
      throw error;
    }
    return value;
  }

  async function evalInActivePage(args) {
    checkEvalArgs(args);
    const tab = requireActiveTab();
    const page = tab.page;
    let popupStarted = false;
    let cdp;
    const onWindowOpen = () => { popupStarted = true; };
    const onPopup = () => { popupStarted = true; };
    const unchanged = () => epoch === args.expected_epoch && activeTabId === tab.id &&
      !page.isClosed() && page.url() === args.expected_url &&
      // Playwright can adopt a popup after window.open returns if its destination
      // response is slow. CDP reports the intent before the new tab is visible.
      !popupStarted &&
      // A same-URL reload can keep the old URL/epoch until its slow response
      // commits. Never return a value from the document being replaced.
      tab.pendingNavigations.size === 0;
    if (!unchanged()) throw staleEpochError();
    let transferred;
    try {
      // Playwright's page.evaluate compiles its callback through the page's
      // mutable window.eval. CDP compiles this fixed call independently while
      // the protected helper still evaluates the model source in the page realm.
      cdp = await tab.cdp;
      if (!cdp) throw new Error('browser_eval page session unavailable');
      page.on('popup', onPopup);
      cdp.on('Page.windowOpen', onWindowOpen);
      await cdp.send('Page.enable');
      if (!unchanged()) throw staleEpochError();
      const expression = `window[${JSON.stringify(EVAL_HELPER_KEY)}](${JSON.stringify(args.code)})`;
      const reply = await cdp.send('Runtime.evaluate', {
        expression, awaitPromise: true, returnByValue: true,
      });
      if (reply.exceptionDetails) throw new Error('browser_eval page helper unavailable');
      const serialized = reply.result?.value;
      if (typeof serialized !== 'string' || Buffer.byteLength(serialized, 'utf8') > 75000) {
        throw new Error('browser_eval transfer exceeds limit');
      }
      const evaluated = JSON.parse(serialized);
      if (evaluated?.ok !== true) throw new Error('browser_eval JavaScript failed');
      if (evaluated.observed_url !== args.expected_url) throw staleEpochError();
      // A synchronous location assignment may schedule navigation after eval
      // resolves. Give Chromium a turn to commit it, then recheck from the host.
      // A second page.evaluate here would expose its Promise/timeout result to
      // page-controlled globals before any transfer limit is enforced.
      await new Promise(resolve => setTimeout(resolve, 25));
      if (!unchanged()) throw staleEpochError();
      transferred = evaluated.value;
    } catch (error) {
      // Chromium may destroy the execution context before Playwright's frame
      // navigation event advances our epoch. Never surface that result as a
      // script exception from the old document.
      if (error?.code === 'stale_epoch' || !unchanged() ||
          String(error?.message || error).includes('Execution context was destroyed')) {
        throw staleEpochError();
      }
      const boundedError = new Error(bounded(String(error?.message || error), 2048));
      boundedError.code = 'browser_eval_error';
      throw boundedError;
    } finally {
      page.off('popup', onPopup);
      cdp?.off('Page.windowOpen', onWindowOpen);
    }
    if (!unchanged()) throw staleEpochError();
    const value = validateEvalResult(transferred);
    if (Buffer.byteLength(JSON.stringify(value), 'utf8') > MAX_EVAL_JSON_BYTES) {
      const error = new Error('browser_eval result exceeds 64 KiB');
      error.code = 'browser_eval_error';
      throw error;
    }
    if (!unchanged()) throw staleEpochError();
    return {
      page_epoch: epoch,
      active_tab_id: tab.id,
      url: page.url(),
      value,
    };
  }

  function requireTabId(raw) {
    if (typeof raw !== 'string' || !/^[0-9a-f]{24}$/.test(raw)) {
      const error = new Error('invalid browser tab ID');
      error.code = 'invalid_request';
      throw error;
    }
    return raw;
  }

  function captureIsCurrent(capture) {
    return captureGeneration === capture.generation && desiredCapture === capture &&
      activeTabId === capture.tabId && epoch === capture.epoch &&
      !capture.page.isClosed() && !shuttingDown && !closing;
  }

  function clearCaptureTimer() {
    if (captureTimer) clearTimeout(captureTimer);
    captureTimer = undefined;
  }

  // Keep the JPEG plus base64, scope envelope and metadata under the existing
  // 2 MiB IPC line limit. A photo/noise-heavy page must not retire the host.
  const maxJpegBytes = 1500 * 1024;

  async function captureScaledJpeg(cdp, viewport, density, quality, devicePixels) {
    let clip;
    if (!devicePixels || quality === 8) {
      // CDP clips use document coordinates, including after horizontal scroll.
      const { cssVisualViewport } = await cdp.send('Page.getLayoutMetrics');
      clip = { x: cssVisualViewport.pageX, y: cssVisualViewport.pageY, ...viewport, scale: 1 / density };
    }
    return cdp.send('Page.captureScreenshot', {
      format: 'jpeg', quality, captureBeyondViewport: false, clip,
    });
  }

  async function captureStill(tab, devicePixels, timeout) {
    const { page, deviceScaleFactor } = tab;
    const viewport = pageViewport(page);
    const deadline = Date.now() + timeout;
    for (const quality of [devicePixels ? 75 : 80, 30, 8]) {
      const remaining = deadline - Date.now();
      if (remaining <= 0) break;
      let data;
      if (deviceScaleFactor === 1) {
        data = await page.screenshot({ type: 'jpeg', quality, scale: 'css', timeout: remaining });
      } else {
        // Playwright's screenshot restores the context's default DPR. Keep
        // this tab's override intact, even for CSS-size agent screenshots.
        const cdp = await tab.cdp;
        let timer;
        try {
          const result = await Promise.race([
            captureScaledJpeg(cdp, viewport, deviceScaleFactor, quality, devicePixels),
            new Promise((_, reject) => {
              timer = setTimeout(() => reject(new Error('browser screenshot timed out')), remaining);
            }),
          ]);
          data = Buffer.from(result.data, 'base64');
        } finally {
          clearTimeout(timer);
        }
      }
      if (data.length <= maxJpegBytes) return data;
    }
    throw new Error('browser screenshot exceeded capture budget');
  }

  function emitCaptureFrame(capture, data, viewportWidth, viewportHeight) {
    if (!captureIsCurrent(capture) || data.length > maxJpegBytes) return false;
    const now = Date.now();
    if (now - lastFrameAt < 100) return false;
    lastFrameAt = now;
    emit({
      event: 'frame', active_tab_id: capture.tabId, page_epoch: capture.epoch,
      frame_seq: ++frameSeq, viewport_width: viewportWidth,
      viewport_height: viewportHeight, data: data.toString('base64'),
    });
    return true;
  }

  function armCaptureRecovery(capture, delay = CAPTURE_FIRST_FRAME_WAIT_MS) {
    if (!captureIsCurrent(capture) || capture.screencastSeen) return;
    clearCaptureTimer();
    captureTimer = setTimeout(() => {
      captureTimer = undefined;
      void recoverCapture(capture);
    }, delay);
  }

  async function recoverCapture(capture) {
    if (!captureIsCurrent(capture) || capture.screencastSeen) return;
    if (!capture.reportedStall) {
      capture.reportedStall = true;
      console.warn('browser screencast produced no current frame; recovering');
    }
    // A direct Chromium screenshot keeps the shared picture stream usable while
    // Playwright's asynchronous screencast stop/start recovers. Its result may
    // complete after a navigation or tab switch, so fence it on both sides.
    try {
      const viewport = pageViewport(capture.page);
      const url = capture.page.url();
      const data = await captureStill(capture.tab, true, CAPTURE_STILL_TIMEOUT_MS);
      const currentViewport = pageViewport(capture.page);
      if (!capture.screencastSeen && viewport && currentViewport &&
          url === capture.url && url === capture.page.url() &&
          viewport.width === currentViewport.width && viewport.height === currentViewport.height) {
        emitCaptureFrame(capture, data, viewport.width, viewport.height);
      }
    } catch {
      if (captureIsCurrent(capture)) console.warn('browser recovery screenshot failed');
    }
    if (!captureIsCurrent(capture) || capture.screencastSeen) return;
    if (!capture.startSettled) {
      // A channel start can remain pending while direct screenshots still work.
      // Keep the fallback alive without queuing a second start behind it.
      armCaptureRecovery(capture, CAPTURE_FALLBACK_INTERVAL_MS);
    } else if (capture.restart < CAPTURE_RESTART_LIMIT) {
      scheduleCapture(capture.restart + 1, capture.quality);
    } else {
      // At most one 3-second screenshot every 1.5 seconds for the active tab;
      // normal screencast frames immediately cancel this fallback timer.
      armCaptureRecovery(capture, CAPTURE_FALLBACK_INTERVAL_MS);
    }
  }

  function scheduleCapture(restart = 0, quality = 75) {
    const generation = ++captureGeneration;
    clearCaptureTimer();
    const tab = activeTab();
    const capture = tab && !tab.page.isClosed() && (!nativeViews.has(tab.page) || nativeFrameTimer) ? {
      tab, page: tab.page, tabId: tab.id, url: tab.page.url(), epoch, generation, restart, quality,
      screencastSeen: false, reportedStall: restart > 0, startSettled: false,
    } : undefined;
    desiredCapture = capture;
    // The previous Playwright stop may itself remain pending. A fenced direct
    // screenshot can still seed the new epoch while the serialized restart waits.
    if (capture) armCaptureRecovery(capture);
    captureTask = captureTask.catch(() => {}).then(async () => {
      if (generation !== captureGeneration || shuttingDown || closing) return;
      if (activeCapture) {
        const previous = activeCapture;
        activeCapture = undefined;
        // Playwright marks a screencast started before its channel call returns.
        // Even a failed start must be stopped before another start is attempted.
        // Exercise a permanently pending stop in the real Chromium host test.
        if (TEST_STALL_SCREENCAST_STOP) await new Promise(() => {});
        await previous.page.screencast.stop().catch(() => {
          if (!previous.page.isClosed() && !shuttingDown && !closing) {
            console.warn('browser screencast stop failed; retrying capture');
          }
        });
      }
      if (generation !== captureGeneration || shuttingDown || closing) return;
      if (!capture || tab.page.isClosed()) return;
      activeCapture = capture;
      try {
        const viewport = pageViewport(tab.page);
        const scale = quality === 8 ? 1 : tab.deviceScaleFactor;
        const native = nativeViews.has(tab.page);
        // Playwright rounds odd limits down to even dimensions. Round the
        // limit up so a 733-wide tab is not rescaled to 732 × 1398.
        const size = native ? { width: 1200, height: 1000 } : {
          width: Math.ceil(viewport.width * scale / 2) * 2,
          height: Math.ceil(viewport.height * scale / 2) * 2,
        };
        await tab.page.screencast.start({
          quality, size,
          onFrame: ({ data, viewportWidth, viewportHeight }) => {
            if (!captureIsCurrent(capture) || TEST_SUPPRESS_SCREENCAST_FRAMES) return;
            if (!native && (viewportWidth !== viewport.width || viewportHeight !== viewport.height ||
                !matchesCastSize(data, size))) return;
            if (data.length > maxJpegBytes && quality > 8) {
              scheduleCapture(restart, quality === 75 ? 30 : 8);
              return;
            }
            if (emitCaptureFrame(capture, data, viewportWidth, viewportHeight)) {
              capture.screencastSeen = true;
              clearCaptureTimer();
            }
          },
        });
      } catch {
        if (captureIsCurrent(capture)) console.warn('browser screencast start failed; recovering');
      } finally {
        capture.startSettled = true;
      }
    });
  }

  function advanceEpoch() {
    epoch++;
    if (pendingDialog && pendingDialog.pageEpoch !== epoch) {
      expireDialog(pendingDialog);
    }
    lastFrameAt = 0;
    // Reset the server's cached JPEG before replying with the new active state.
    emit({ event: 'frame_reset', active_tab_id: activeTabId || null, page_epoch: epoch });
    // Restarting screencast yields a first current-epoch JPEG even if a hidden
    // iframe changes without repainting the visible page.
    void scheduleCapture();
  }

  function expireDialog(pending) {
    if (pendingDialog !== pending || pending.expired) return;
    pending.expired = true;
    clearTimeout(pending.timer);
    void pending.dialog.dismiss().catch(() => {}).finally(() => {
      if (pendingDialog === pending && (!pending.owner || pending.owner.settled)) {
        pendingDialog = undefined;
      }
    });
  }

  function captureDialog(tab, dialog) {
    if (shuttingDown || closing || pendingDialog ||
        !['alert', 'confirm', 'prompt'].includes(dialog.type())) {
      void dialog.dismiss().catch(() => {});
      return;
    }
    const owner = inFlightAction;
    if (owner) owner.hadDialog = true;
    const pending = {
      id: randomBytes(12).toString('hex'),
      tabId: tab.id,
      pageEpoch: epoch,
      url: tab.page.url(),
      type: dialog.type(),
      message: dialog.message(),
      defaultValue: dialog.defaultValue(),
      dialog,
      owner,
      expired: false,
      expiresAt: Date.now() + DIALOG_TIMEOUT_MS,
    };
    pending.timer = setTimeout(() => expireDialog(pending), DIALOG_TIMEOUT_MS);
    pending.timer.unref();
    pendingDialog = pending;
    owner?.notify?.();
    for (const notify of dialogWaiters) notify();
  }

  function targetError(code, message) {
    const error = new Error(message);
    error.code = code;
    return error;
  }

  function pointerTimeout(deadlineAt) {
    if (deadlineAt === undefined) return 10_000;
    const remaining = deadlineAt - Date.now();
    if (remaining <= 0) {
      throw targetError('navigation_timeout', 'browser pointer action timed out');
    }
    return Math.min(10_000, remaining);
  }

  function semanticString(target, name, maximum, required = false) {
    const value = target[name];
    if (value === undefined && !required) return undefined;
    if (typeof value !== 'string' || !value.trim() || value.length > maximum) {
      throw targetError('invalid_target', `invalid browser target ${name}`);
    }
    return value;
  }

  function selectOptionArgs(args) {
    if (typeof args.selector !== 'string' || !args.selector.trim() ||
        args.selector.length > 512) {
      throw targetError('invalid_target', 'browser select requires a bounded CSS selector');
    }
    if (!Array.isArray(args.values) || args.values.length < 1 || args.values.length > 16 ||
        args.values.some(value => typeof value !== 'string' || Buffer.byteLength(value, 'utf8') > 512)) {
      throw targetError('invalid_target', 'browser select requires 1..16 option values of at most 512 bytes each');
    }
    return args.values;
  }

  function downloadError(code, message) {
    return targetError(code, message);
  }

  function downloadDeadline(promise, deadlineAt) {
    const remaining = deadlineAt - Date.now();
    if (remaining <= 0) {
      return Promise.reject(downloadError('download_timeout', 'browser download timed out'));
    }
    return new Promise((resolve, reject) => {
      const timer = setTimeout(() => reject(downloadError('download_timeout', 'browser download timed out')), remaining);
      Promise.resolve(promise).then(
        value => { clearTimeout(timer); resolve(value); },
        error => { clearTimeout(timer); reject(error); },
      );
    });
  }

  async function inspectDownloadLink(cdp, selector, operation, deadlineAt) {
    const expression = `window[${JSON.stringify(DOWNLOAD_LINK_KEY)}](` +
      `${JSON.stringify(operation)},${JSON.stringify(DOWNLOAD_LINK_SECRET)},` +
      `${JSON.stringify(selector)})`;
    let answer;
    try {
      answer = await downloadDeadline(cdp.send('Runtime.evaluate', {
        expression, awaitPromise: true, returnByValue: true,
      }), deadlineAt);
    } catch (error) {
      if (error?.code === 'download_timeout') throw error;
      throw downloadError('download_unverifiable', 'browser download cannot verify the selected link');
    }
    if (answer.exceptionDetails || answer.result?.type !== 'string' ||
        typeof answer.result.value !== 'string' || answer.result.value.length > 4_096) {
      throw downloadError('download_unverifiable', 'browser download cannot verify the selected link');
    }
    let link;
    try { link = JSON.parse(answer.result.value); } catch { /* Fail closed below. */ }
    if (link?.status !== 'ok' || typeof link.href !== 'string' || link.href.length > 2_048 ||
        (link.download !== null && (typeof link.download !== 'string' || link.download.length > 180))) {
      throw downloadError('download_unverifiable', 'browser download cannot verify the selected link');
    }
    return link;
  }

  async function scriptBlobCommand(cdp, operation, selector, deadlineAt) {
    const expression = `window[${JSON.stringify(SCRIPT_BLOB_KEY)}](` +
      `${JSON.stringify(operation)},${JSON.stringify(SCRIPT_BLOB_SECRET)},` +
      `${JSON.stringify(selector)})`;
    let answer;
    try {
      answer = await downloadDeadline(cdp.send('Runtime.evaluate', {
        expression, awaitPromise: true, returnByValue: true,
      }), deadlineAt);
    } catch (error) {
      if (error?.code === 'download_timeout') throw error;
      throw downloadError('download_unverifiable', 'browser download cannot verify the selected script');
    }
    if (answer.exceptionDetails || answer.result?.type !== 'string' ||
        typeof answer.result.value !== 'string' || answer.result.value.length > 360_000) {
      throw downloadError('download_unverifiable', 'browser download cannot verify the selected script');
    }
    let result;
    try { result = JSON.parse(answer.result.value); } catch { /* Fail closed below. */ }
    if (!result || typeof result !== 'object' || Array.isArray(result) ||
        !['armed', 'matched', 'ok', 'too_large', 'unverifiable', 'cleanup_failed'].includes(result.status)) {
      throw downloadError('download_unverifiable', 'browser download cannot verify the selected script');
    }
    return result;
  }

  function verifiedDownloadUrl(value, previousUrl) {
    if (typeof value !== 'string' || !value || value.length > 2_048 || /[\x00-\x1f\x7f]/.test(value)) return null;
    try {
      const url = new URL(value, previousUrl);
      if (!['http:', 'https:'].includes(url.protocol) || url.username || url.password ||
          (previousUrl?.startsWith('https://') && url.protocol !== 'https:')) return null;
      url.hash = '';
      return url.href.length <= 2_048 ? url.href : null;
    } catch { return null; }
  }

  function downloadResponseHeader(event, name) {
    if (!Array.isArray(event.responseHeaders)) return null;
    const values = event.responseHeaders.filter(header =>
      header && typeof header.name === 'string' && header.name.toLowerCase() === name);
    return values.length === 1 && typeof values[0].value === 'string' ? values[0].value : null;
  }

  // CEF has no browser-wide download manager endpoint. A private hidden
  // tab owns the verified GET. Drain its paused body in bounded chunks, never
  // handing that response to the renderer or creating a user-visible file.
  async function readNativeDownload(attempt, cdp, event, deadlineAt) {
    const call = (method, params) => downloadDeadline(cdp.send(method, params), deadlineAt);
    const requestId = event.requestId;
    const chunks = [];
    let count = 0, handle;
    try {
      const length = downloadResponseHeader(event, 'content-length');
      if (length !== null && Number(length) > MAX_DOWNLOAD_BYTES) {
        attempt.oversized = true;
        return;
      }
      ({ stream: handle } = await call('Fetch.takeResponseBodyAsStream', { requestId }));
      for (;;) {
        const part = await call('IO.read', { handle, size: Math.min(64 * 1024, MAX_DOWNLOAD_BYTES + 1 - count) });
        const bytes = Buffer.from(part.data, part.base64Encoded ? 'base64' : 'utf8');
        count += bytes.length;
        if (count > MAX_DOWNLOAD_BYTES) {
          attempt.oversized = true;
          return;
        }
        chunks.push(bytes);
        if (part.eof) break;
      }
      if (length !== null && !downloadResponseHeader(event, 'content-encoding') &&
          Number(length) !== count) throw downloadError('download_failed', 'browser download incomplete');
      const header = downloadResponseHeader(event, 'content-disposition');
      const filename = /;\s*filename\s*=\s*(?:"([^"]*)"|([^;]*))/i.exec(header || '');
      const sameOrigin = new URL(attempt.verifiedFinalUrl).origin === attempt.nativeSourceOrigin;
      attempt.filename = cleanDownloadFilename(filename?.[1] || filename?.[2] ||
        (sameOrigin && attempt.suggestion) || path.posix.basename(new URL(attempt.verifiedFinalUrl).pathname));
      attempt.bytes = Buffer.concat(chunks, count);
    } finally {
      if (handle) await call('IO.close', { handle });
      await call('Fetch.failRequest', { requestId, errorReason: 'Aborted' });
    }
  }

  async function observeDownloadRedirects(attempt, cdp, initialUrl, nativeDownloadAttribute, deadlineAt) {
    let current;
    let hops = 0;
    let failed = false;
    let enabled = true;
    let disablePromise;
    const pending = new Set();
    const reject = () => {
      failed = true;
      attempt.verifiedFinalUrl = null;
      attempt.resolveUnverifiable();
    };
    const disable = until => {
      if (!enabled) return Promise.resolve();
      if (!disablePromise) {
        if (attempt.native) cdp.off('Network.requestWillBeSent', onNetwork);
        cdp.off('Fetch.requestPaused', onPaused);
        disablePromise = cdp.send('Fetch.disable').then(() => { enabled = false; });
      }
      return downloadDeadline(disablePromise, until);
    };
    // CEF may allocate a new Fetch job at each redirect with no
    // redirectedRequestId. Require the original Network request, the same
    // private frame and the actual redirect response as independent proof.
    const onNetwork = event => {
      if (!current?.redirectUrl || !current.networkId || event.requestId !== current.networkId) return;
      current.networkRedirect = event.frameId === attempt.frameId &&
        event.type === 'Document' && event.request?.method === 'GET' &&
        event.redirectResponse?.status === current.redirectStatus &&
        verifiedDownloadUrl(event.redirectResponse?.url) === current.url &&
        verifiedDownloadUrl(event.request.url) === current.redirectUrl;
    };
    const onPaused = event => {
      const requestUrl = verifiedDownloadUrl(event.request?.url);
      const responseStage = Number.isInteger(event.responseStatusCode);
      let finalResponse = false;
      if (failed || !attempt.accepting || event.frameId !== attempt.frameId ||
          event.resourceType !== 'Document' || event.request?.method !== 'GET' || !requestUrl) {
        reject();
      } else if (!responseStage) {
        if (!current) {
          if (event.redirectedRequestId || requestUrl !== initialUrl) reject();
        } else {
          const linked = event.redirectedRequestId === current.id ||
            (attempt.native && event.redirectedRequestId === undefined &&
             current.networkRedirect && current.networkId === event.networkId);
          if (!current.redirectUrl || !linked || requestUrl !== current.redirectUrl) reject();
        }
        if (!failed) current = { id: event.requestId, networkId: event.networkId,
          url: requestUrl, responseSeen: false };
      } else if (!current || current.id !== event.requestId || current.url !== requestUrl ||
                 current.responseSeen) {
        reject();
      } else {
        current.responseSeen = true;
        const status = event.responseStatusCode;
        if ([301, 302, 303, 307, 308].includes(status)) {
          const next = verifiedDownloadUrl(downloadResponseHeader(event, 'location'), current.url);
          if (!next || ++hops > 5) reject();
          else { current.redirectUrl = next; current.redirectStatus = status; }
        } else {
          const type = downloadResponseHeader(event, 'content-type');
          const disposition = downloadResponseHeader(event, 'content-disposition');
          const refresh = Array.isArray(event.responseHeaders) && event.responseHeaders.some(header =>
            typeof header?.name === 'string' && header.name.toLowerCase() === 'refresh');
          // Keep all terminal documents paused until their headers prove they
          // cannot render HTML or load resources in the private page. Redirects
          // receive no exception to the direct-download policy.
          const nativeDownload = /^\s*attachment\s*(?:;|$)/i.test(disposition || '') ||
            (nativeDownloadAttribute && new URL(current.url).origin === new URL(initialUrl).origin) ||
            /^\s*application\/octet-stream\s*(?:;|$)/i.test(type || '');
          if (![200, 206].includes(status) || refresh || !type ||
              /^\s*(?:text\/html|application\/xhtml\+xml)\s*(?:;|$)/i.test(type) ||
              !nativeDownload || attempt.verifiedFinalUrl) {
            reject();
          } else {
            attempt.verifiedFinalUrl = current.url;
            finalResponse = true;
          }
        }
      }
      const method = failed ? 'Fetch.failRequest' :
        responseStage ? 'Fetch.continueResponse' : 'Fetch.continueRequest';
      const params = method === 'Fetch.failRequest'
        ? { requestId: event.requestId, errorReason: 'BlockedByClient' }
        : { requestId: event.requestId };
      const command = finalResponse && attempt.native
        ? readNativeDownload(attempt, cdp, event, deadlineAt)
        : downloadDeadline(cdp.send(method, params), deadlineAt);
      const continuation = command
        .then(async () => {
          if (finalResponse && !failed) {
            await disable(deadlineAt);
            attempt.resolveVerified();
          }
        })
        .catch(reject).finally(() => pending.delete(continuation));
      pending.add(continuation);
    };
    if (attempt.native) cdp.on('Network.requestWillBeSent', onNetwork);
    cdp.on('Fetch.requestPaused', onPaused);
    try {
      await downloadDeadline(cdp.send('Fetch.enable', { patterns: [
        { urlPattern: '*', requestStage: 'Request' },
        { urlPattern: '*', requestStage: 'Response' },
      ] }), deadlineAt);
    } catch (error) {
      if (attempt.native) cdp.off('Network.requestWillBeSent', onNetwork);
      cdp.off('Fetch.requestPaused', onPaused);
      throw error;
    }
    return async cleanupDeadlineAt => {
      if (attempt.native) cdp.off('Network.requestWillBeSent', onNetwork);
      cdp.off('Fetch.requestPaused', onPaused);
      // Closing the private target tears down its Fetch domain. Sending
      // Fetch.disable afterward fails because the CDP session is detached.
      if (attempt.page?.isClosed()) return;
      await disable(cleanupDeadlineAt);
      await downloadDeadline(Promise.all(pending), cleanupDeadlineAt);
    };
  }

  async function createTransientDownloadPage(deadlineAt) {
    // Hold page events until the private newPage identity is known.
    const creation = { observed: [], page: null };
    transientPageCreation = creation;
    const pending = Promise.resolve().then(async () => {
      const page = await runtime.createPage(api, true);
      if (TEST_PRIVATE_PAGE_FAILURE === 'reject') throw new Error('private page setup failed');
      if (TEST_PRIVATE_PAGE_FAILURE === 'timeout') await new Promise(resolve => setTimeout(resolve, 6_000));
      return page;
    });
    let failed = false;
    try {
      creation.page = await downloadDeadline(pending, deadlineAt);
      transientPages.add(creation.page);
      return creation.page;
    } catch (error) {
      // An emitted page without proven identity must never enter shared tabs.
      failed = true;
      shuttingDown = true;
      retireAfterReply = true;
      void pending.then(page => page.close().catch(() => {})).catch(() => {});
      throw error;
    } finally {
      transientPageCreation = undefined;
      for (const page of creation.observed) {
        if (failed) void page.close().catch(() => {});
        else if (page !== creation.page) adoptPage(page);
      }
    }
  }

  function escapeHtmlAttribute(value) {
    return value.replace(/&/g, '&amp;').replace(/"/g, '&quot;').replace(/</g, '&lt;').replace(/>/g, '&gt;');
  }

  function cleanDownloadFilename(value) {
    const basename = path.posix.basename(String(value || '').slice(0, 1024).replace(/\\/g, '/'))
      .replace(/[\x00-\x1f\x7f]/g, '')
      .trim();
    if (!basename || basename === '.' || basename === '..') return 'download.bin';
    let cleaned = '';
    for (const character of basename) {
      if (Buffer.byteLength(cleaned + character, 'utf8') > 180) break;
      cleaned += character;
    }
    return cleaned || 'download.bin';
  }

  function cancelDownloadGuid(guid) {
    return downloadCdp?.send('Browser.cancelDownload', {
      guid, ...(downloadContextId ? { browserContextId: downloadContextId } : {}),
    }).catch(() => {});
  }

  async function removeDownloadArtifacts(guid) {
    // allowAndName uses the CDP guid for both the final file and its partial
    // .crdownload file. Never use a browser-supplied path or suggested filename.
    if (!downloadDir || !/^[a-zA-Z0-9_-]{1,128}$/.test(guid)) return;
    await Promise.all([
      fs.rm(path.join(downloadDir, guid), { force: true }),
      fs.rm(path.join(downloadDir, `${guid}.crdownload`), { force: true }),
    ]);
  }

  async function clearDownloadDirectory() {
    if (!downloadDir) return;
    const entries = await fs.readdir(downloadDir).catch(error => {
      if (error.code === 'ENOENT') return [];
      throw error;
    });
    await Promise.all(entries.map(name => fs.rm(path.join(downloadDir, name), { recursive: true, force: true })));
  }

  async function settleDownloadDirectory(deadlineAt) {
    // Chromium can recreate a .crdownload shortly after reporting cancellation.
    // Do not return a reusable host until its private directory stays empty.
    let emptySince = 0;
    while (true) {
      const entries = await downloadDeadline(fs.readdir(downloadDir), deadlineAt);
      if (entries.length) {
        await downloadDeadline(clearDownloadDirectory(), deadlineAt);
        emptySince = 0;
      } else if (emptySince && Date.now() - emptySince >= 100) {
        return;
      } else if (!emptySince) {
        emptySince = Date.now();
      }
      await downloadDeadline(new Promise(resolve => setTimeout(resolve, 25)), deadlineAt);
    }
  }

  function sweepOrphanDownloads() {
    const sweep = downloadSweep.then(async () => {
      if (!activeDownloadAttempt) await clearDownloadDirectory();
    });
    downloadSweep = sweep.catch(() => {});
    return sweep;
  }

  function onDownloadWillBegin(event) {
    const attempt = activeDownloadAttempt;
    if (attempt?.mode === 'script_blob') {
      attempt.nativeDownloadObserved = true;
      cancelDownloadGuid(event.guid);
      return;
    }
    if (attempt?.accepting && event.frameId === attempt.frameId &&
        event.url !== attempt.verifiedFinalUrl) {
      attempt.resolveUnverifiable();
    }
    if (!attempt?.accepting || attempt.guid || event.frameId !== attempt.frameId ||
        event.url !== attempt.verifiedFinalUrl) {
      cancelDownloadGuid(event.guid);
      return;
    }
    attempt.guid = event.guid;
    attempt.resolveGuid(event.guid);
  }

  function onDownloadProgress(event) {
    const attempt = activeDownloadAttempt;
    if (attempt?.mode === 'script_blob') {
      attempt.nativeDownloadObserved = true;
      if (event.state === 'inProgress') cancelDownloadGuid(event.guid);
      else void removeDownloadArtifacts(event.guid).catch(() => {});
      return;
    }
    if (!attempt || event.guid !== attempt.guid) {
      if (event.state === 'inProgress') cancelDownloadGuid(event.guid);
      else void removeDownloadArtifacts(event.guid).catch(() => {});
      return;
    }
    if (event.state !== 'inProgress') {
      attempt.terminal = true;
      attempt.terminalState = event.state;
      attempt.resolveTerminal();
    }
    if (event.receivedBytes > MAX_DOWNLOAD_BYTES) {
      attempt.oversized = true;
      cancelDownloadGuid(event.guid);
      if (attempt.download) void attempt.download.cancel().catch(() => {});
    }
  }

  function onPageDownload(page, download) {
    const attempt = activeDownloadAttempt;
    if (attempt?.mode === 'script_blob') attempt.nativeDownloadObserved = true;
    if (attempt?.accepting && attempt.page === page && download.url() !== attempt.verifiedFinalUrl) {
      attempt.resolveUnverifiable();
    }
    if (!attempt?.accepting || attempt.page !== page || attempt.download ||
        download.url() !== attempt.verifiedFinalUrl) {
      const cleanup = download.cancel().catch(() => {})
        .then(() => download.delete().catch(() => {}));
      orphanDownloads.add(cleanup);
      void cleanup.finally(() => {
        orphanDownloads.delete(cleanup);
        void sweepOrphanDownloads().catch(() => {
          // This directory contains only this host's browser downloads. A
          // failed sweep must not leave unapproved bytes in a reusable session.
          shuttingDown = true;
          void closeHost().finally(() => process.exit(1));
        });
      });
      return;
    }
    attempt.download = download;
    attempt.resolveDownload(download);
    if (attempt.oversized) void download.cancel().catch(() => {});
  }

  async function boundedDownload(args, deadlineAt = Date.now() + DOWNLOAD_ACTION_BUDGET_MS) {
    // The 20-second action budget includes cancellation and artifact removal.
    // Reserve its last slice for cleanup even when the transfer never settles.
    const cleanupBudget = Math.min(2_000, Math.floor(DOWNLOAD_ACTION_BUDGET_MS / 4));
    const workDeadlineAt = deadlineAt - cleanupBudget;
    const cancelDeadlineAt = deadlineAt - Math.ceil(cleanupBudget / 2);
    const terminalDeadlineAt = deadlineAt - Math.ceil(cleanupBudget / 4);
    checkEpoch(args);
    if (typeof args.selector !== 'string' || !args.selector.trim() || args.selector.length > 512) {
      throw downloadError('invalid_target', 'browser download requires a bounded CSS selector');
    }
    await downloadDeadline(downloadSweep, workDeadlineAt);
    const tab = requireActiveTab();
    const cdp = await downloadDeadline(tab.cdp, workDeadlineAt);
    if (!cdp || (!downloadCdp && !nativeViews.has(tab.page))) {
      throw downloadError('download_failed', 'browser download observer unavailable');
    }
    checkEpoch(args);
    let resolveDownload;
    let resolveGuid;
    let resolveTerminal;
    let resolveUnverifiable;
    let resolveVerified;
    let scriptsDisabled = false;
    let transientPage;
    let closeGuard;
    const attempt = {
      native: nativeViews.has(tab.page),
      page: null,
      frameId: null,
      accepting: false,
      download: null,
      guid: null,
      verifiedFinalUrl: null,
      oversized: false,
      terminal: false,
      downloadPromise: new Promise(resolve => { resolveDownload = resolve; }),
      guidPromise: new Promise(resolve => { resolveGuid = resolve; }),
      terminalPromise: new Promise(resolve => { resolveTerminal = resolve; }),
      unverifiablePromise: new Promise(resolve => { resolveUnverifiable = resolve; }),
      verifiedPromise: new Promise(resolve => { resolveVerified = resolve; }),
      resolveDownload: download => resolveDownload(download),
      resolveGuid: guid => resolveGuid(guid),
      resolveTerminal: () => resolveTerminal(),
      resolveUnverifiable: () => resolveUnverifiable(),
      resolveVerified: () => resolveVerified(),
    };
    activeDownloadAttempt = attempt;
    try {
      // Freeze page timers and handlers before resolving the selected link.
      // Otherwise a getter invoked during target inspection could schedule a
      // same-URL download in the gap before the native click.
      scriptsDisabled = true;
      await downloadDeadline(cdp.send('Emulation.setScriptExecutionDisabled', { value: true }),
        workDeadlineAt);
      await downloadDeadline(new Promise(resolve => setTimeout(resolve, 25)), workDeadlineAt);
      let link;
      try {
        link = await inspectDownloadLink(cdp, args.selector, 'inspect', workDeadlineAt);
      } catch (error) {
        // Only a failed initial inspection can enter the script-Blob path.
        // Later failures may follow a private click/request; retrying the same
        // selector could act on a different DOM node in the shared page.
        if (error?.code === 'download_unverifiable') error.scriptFallbackEligible = true;
        throw error;
      }
      await downloadDeadline(withPinnedTarget(args, async handle => {
        checkEpoch(args);
        if (await handle.ownerFrame() !== tab.page.mainFrame()) {
          throw downloadError('download_unverifiable',
            'browser download requires a link in the main page');
        }
        // The pinned ElementHandle must be the inspector's exact DOM node. Its
        // evaluate result is used only for identity, after the helper checked
        // that page eval is pristine; href bytes still come solely from CDP.
        let pinnedMatch;
        try {
          pinnedMatch = await downloadDeadline(handle.evaluate((element, identity) =>
            window[identity.key]('matches', identity.secret, element), {
            key: DOWNLOAD_LINK_KEY, secret: DOWNLOAD_LINK_SECRET,
          }), workDeadlineAt);
        } catch (error) {
          if (error?.code === 'download_timeout') throw error;
        }
        if (pinnedMatch !== '{"status":"matched"}') {
          throw downloadError('download_unverifiable',
            'browser download target changed before trial click');
        }
        try {
          // Verify the selected element could receive a native click, without
          // running its handlers or starting the download in the shared page.
          await handle.click({ trial: true,
            timeout: Math.min(1_500, pointerTimeout(workDeadlineAt)) });
        } catch {
          throw downloadError('download_unverifiable',
            'browser download requires an actionable link');
        }
        checkEpoch(args);
        // The helper pins the unique DOM element and compares it after the
        // trial click, so a replaced selector cannot authorize another href.
        const confirmed = await inspectDownloadLink(cdp, args.selector, 'confirm', workDeadlineAt);
        if (confirmed.href !== link.href || confirmed.download !== link.download) {
          throw downloadError('download_unverifiable', 'browser download selected link changed');
        }
        let href;
        try {
          const resolved = new URL(link.href);
          // Fragments never reach the HTTP request or Chromium's download URL.
          resolved.hash = '';
          href = resolved.href;
        } catch {
          throw downloadError('download_unverifiable',
            'browser download requires a direct HTTP(S) link');
        }
        if (typeof href !== 'string' || href.length > 2_048 ||
            !(href.startsWith('http://') || href.startsWith('https://'))) {
          throw downloadError('download_unverifiable',
            'browser download requires a direct HTTP(S) link');
        }
        try {
          checkUrl(href);
        } catch {
          throw downloadError('download_unverifiable',
            'browser download requires a direct HTTP(S) link');
        }
        // Download requests lack reliable Network events; use a private frame ID.
        const sharedUrl = tab.page.url();
        if (sharedUrl === 'about:blank') throw downloadError('download_unverifiable',
          'browser download requires an HTTP(S) page');
        let documentUrl;
        try {
          documentUrl = new URL(checkUrl(sharedUrl));
          documentUrl.hash = '';
        } catch {
          throw downloadError('download_unverifiable',
            'browser download requires an HTTP(S) page');
        }
        const sourceResponse = tab.mainDocumentResponse;
        if (!sourceResponse || tab.mainDocumentUrl !== documentUrl.href) throw downloadError(
          'download_unverifiable', 'browser download cannot verify the source page policy');
        const sourceHeaders = await downloadDeadline(sourceResponse.headersArray(), workDeadlineAt).catch(() => null);
        if (!sourceHeaders || sourceHeaders.some(header =>
          header.name.toLowerCase() === 'content-security-policy' &&
          header.value.split(/[;,]/).some(policyDirective =>
            policyDirective.trim().split(/\s+/, 1)[0].toLowerCase() === 'sandbox'))) {
          throw downloadError('download_unverifiable', 'browser download cannot verify the source page policy');
        }
        transientPage = await createTransientDownloadPage(workDeadlineAt);
        transientPage.on('download', download => onPageDownload(transientPage, download));
        transientPage.on('framenavigated', frame => {
          if (attempt.accepting && frame === transientPage.mainFrame() &&
              !(attempt.native && attempt.verifiedFinalUrl && frame.url().startsWith('chrome-error:'))) {
            attempt.resolveUnverifiable();
          }
        });
        const privateCdp = await downloadDeadline(context.newCDPSession(transientPage), workDeadlineAt);
        await downloadDeadline(privateCdp.send('Emulation.setScriptExecutionDisabled', { value: true }),
          workDeadlineAt);
        if (attempt.native) {
          // Playwright routing cannot replace a service worker's response.
          // Only the inert synthetic document may become the click source.
          await downloadDeadline(privateCdp.send('Network.setBypassServiceWorker', { bypass: true }),
            workDeadlineAt);
        }
        // A native download attribute bypasses Fetch in some Chromium
        // versions. Use a regular navigation in this script-disabled tab.
        attempt.nativeSourceOrigin = documentUrl.origin;
        attempt.suggestion = link.download;
        const downloadAttribute = attempt.native || link.download === null ? '' :
          ` download="${escapeHtmlAttribute(link.download)}"`;
        const html = `<a id="bamboo-download" href="${escapeHtmlAttribute(href)}"${downloadAttribute}>Download</a>`;
        await downloadDeadline(transientPage.route(url => url.href === documentUrl.href,
          route => route.fulfill({
            status: 200, contentType: 'text/html',
            headers: { 'content-security-policy': "default-src 'none'; script-src 'none'; object-src 'none'",
              'referrer-policy': 'no-referrer' },
            body: html,
          }), { times: 1 }), workDeadlineAt);
        await downloadDeadline(transientPage.goto(documentUrl.href, {
          waitUntil: 'domcontentloaded', timeout: pointerTimeout(workDeadlineAt),
        }), workDeadlineAt);
        if (attempt.native) {
          // This Playwright context belongs only to the transient CEF tab.
          // Transfer sole Fetch ownership to the verified response guard.
          await downloadDeadline(transientPage.context().unrouteAll(), workDeadlineAt);
        } else {
          await downloadDeadline(transientPage.route('**/*', route => {
            const request = route.request();
            let mainNavigation = false;
            try {
              mainNavigation = request.isNavigationRequest() &&
                request.frame() === transientPage.mainFrame();
            } catch { /* Unknown provenance is blocked. */ }
            if (mainNavigation) {
              return route.continue();
            }
            return route.abort('blockedbyclient');
          }), workDeadlineAt);
        }
        const frameTree = await downloadDeadline(privateCdp.send('Page.getFrameTree'), workDeadlineAt);
        attempt.page = transientPage;
        attempt.frameId = frameTree.frameTree.frame.id;
        if (verifiedDownloadUrl(href) !== href) {
          throw downloadError('download_unverifiable', 'browser download requires a safe HTTP(S) link');
        }
        closeGuard = await observeDownloadRedirects(attempt, privateCdp, href,
          link.download !== null && documentUrl.origin === new URL(href).origin, workDeadlineAt);
        checkEpoch(args);
        if (activeTabId !== tab.id || tab.page.url() !== sharedUrl) throw staleEpochError();
        if (TEST_DOWNLOAD_CLICK_DELAY_MS) {
          await downloadDeadline(new Promise(resolve => setTimeout(resolve, TEST_DOWNLOAD_CLICK_DELAY_MS)),
            workDeadlineAt);
        }
        attempt.accepting = true;
        await transientPage.locator('#bamboo-download').click({
          timeout: pointerTimeout(workDeadlineAt), noWaitAfter: true,
        });
      }, workDeadlineAt), workDeadlineAt);
      if (attempt.native) {
        const verified = await downloadDeadline(Promise.race([
          attempt.verifiedPromise.then(() => true), attempt.unverifiablePromise.then(() => false),
        ]), workDeadlineAt);
        if (attempt.oversized) throw downloadError('download_too_large', 'browser download exceeds 256 KiB');
        if (!verified || !attempt.verifiedFinalUrl || !attempt.bytes) {
          throw downloadError('download_unverifiable', 'browser download redirect cannot be verified');
        }
        const current = await downloadDeadline(state(), workDeadlineAt);
        checkEpoch(args);
        if (current.active_tab_id !== tab.id || tab.page.isClosed()) throw staleEpochError();
        return { page_epoch: current.page_epoch, active_tab_id: current.active_tab_id,
          url: current.url, filename: attempt.filename, byte_count: attempt.bytes.length,
          sha256: createHash('sha256').update(attempt.bytes).digest('hex'),
          data_base64: attempt.bytes.toString('base64') };
      }
      const accepted = await downloadDeadline(Promise.race([
        Promise.all([attempt.downloadPromise, attempt.guidPromise, attempt.verifiedPromise])
          .then(([download]) => ({ download })),
        attempt.unverifiablePromise.then(() => ({ unverifiable: true })),
      ]), workDeadlineAt);
      if (accepted.unverifiable) {
        throw downloadError('download_unverifiable',
          'browser download redirect cannot be verified');
      }
      const { download } = accepted;
      if (attempt.oversized) {
        throw downloadError('download_too_large', 'browser download exceeds 256 KiB');
      }
      let artifact;
      try {
        // Playwright's Artifact path is launch-wide, whereas the native CDP
        // download path is now owned by this chat. Await native completion and
        // read only the verified GUID in the scope directory; never trust a
        // suggested filename or another chat's launch-wide Artifact path.
        await downloadDeadline(attempt.terminalPromise, workDeadlineAt);
        if (attempt.terminalState !== 'completed' || await downloadDeadline(download.failure(), workDeadlineAt)) {
          throw downloadError('download_failed', 'browser download failed');
        }
        if (!/^[a-zA-Z0-9_-]{1,128}$/.test(attempt.guid)) throw downloadError('download_failed', 'browser download identity unavailable');
        artifact = path.join(downloadDir, attempt.guid);
      } catch (error) {
        if (attempt.oversized) {
          throw downloadError('download_too_large', 'browser download exceeds 256 KiB');
        }
        if (error?.code === 'download_timeout') throw error;
        throw downloadError('download_failed', 'browser download failed');
      }
      const size = await downloadDeadline(fs.lstat(artifact), workDeadlineAt);
      if (!size.isFile() || size.isSymbolicLink()) throw downloadError('download_failed', 'browser download artifact unavailable');
      if (size.size > MAX_DOWNLOAD_BYTES || attempt.oversized) {
        throw downloadError('download_too_large', 'browser download exceeds 256 KiB');
      }
      const bytes = await downloadDeadline(fs.readFile(artifact), workDeadlineAt);
      if (bytes.length > MAX_DOWNLOAD_BYTES || attempt.oversized) {
        throw downloadError('download_too_large', 'browser download exceeds 256 KiB');
      }
      checkEpoch(args);
      if (activeTabId !== tab.id || tab.page.isClosed()) throw staleEpochError();
      const current = await downloadDeadline(state(), workDeadlineAt);
      checkEpoch(args);
      if (current.active_tab_id !== tab.id) throw staleEpochError();
      return {
        page_epoch: current.page_epoch,
        active_tab_id: current.active_tab_id,
        url: current.url,
        filename: cleanDownloadFilename(download.suggestedFilename()),
        byte_count: bytes.length,
        sha256: createHash('sha256').update(bytes).digest('hex'),
        data_base64: bytes.toString('base64'),
      };
    } catch (error) {
      if (['stale_epoch', 'invalid_target', 'target_not_found', 'ambiguous_target',
        'download_timeout', 'download_too_large', 'download_failed',
        'download_unverifiable'].includes(error?.code)) {
        throw error;
      }
      // Playwright errors can quote a selected URL or filename. Never forward
      // them through the host's generic error envelope.
      throw downloadError('download_failed', 'browser download failed');
    } finally {
      attempt.accepting = false;
      let cleanupError;
      if (scriptsDisabled) {
        try {
          await downloadDeadline(cdp.send('Emulation.setScriptExecutionDisabled', { value: false }),
            cancelDeadlineAt);
        } catch (error) {
          cleanupError = error;
        }
      }
      const cancellation = [];
      if (attempt.guid && !attempt.terminal) cancellation.push(cancelDownloadGuid(attempt.guid));
      if (attempt.download && !attempt.terminal) cancellation.push(attempt.download.cancel().catch(() => {}));
      try {
        if (TEST_DOWNLOAD_CLEANUP_DELAY_MS && attempt.guid) {
          await downloadDeadline(new Promise(resolve => setTimeout(resolve, TEST_DOWNLOAD_CLEANUP_DELAY_MS)),
            cancelDeadlineAt);
        }
        await downloadDeadline(Promise.all(cancellation), cancelDeadlineAt);
        if (attempt.guid && !attempt.terminal) {
          await downloadDeadline(attempt.terminalPromise, terminalDeadlineAt);
        }
      } catch (error) {
        cleanupError = error;
      }
      if (attempt.download) {
        try {
          await downloadDeadline(attempt.download.delete().catch(() => {}), deadlineAt);
        } catch (error) {
          cleanupError ||= error;
        }
      }
      if (attempt.guid) {
        try {
          await downloadDeadline(removeDownloadArtifacts(attempt.guid), deadlineAt);
        } catch (error) {
          cleanupError ||= error;
        }
      }
      if (transientPage) {
        try {
          await downloadDeadline(transientPage.close(), deadlineAt);
        } catch (error) {
          cleanupError ||= error;
        }
      }
      if (closeGuard) {
        try {
          await closeGuard(deadlineAt);
        } catch (error) {
          cleanupError ||= error;
        }
      }
      if (activeDownloadAttempt === attempt) activeDownloadAttempt = undefined;
      try {
        await downloadDeadline(Promise.all([...orphanDownloads]), deadlineAt);
        await downloadDeadline(clearDownloadDirectory(), deadlineAt);
        await settleDownloadDirectory(deadlineAt);
      } catch (error) {
        cleanupError ||= error;
      }
      if (cleanupError) {
        // A nonterminal transfer can recreate a partial file after cleanup.
        // Retire the host; Rust owns and removes its per-session TMPDIR on exit.
        shuttingDown = true;
        retireAfterReply = true;
        throw downloadError(cleanupError.code === 'download_timeout' ? 'download_timeout' : 'download_failed',
          'browser download cleanup failed');
      }
    }
  }

  async function boundedScriptBlobDownload(args, deadlineAt) {
    const cleanupBudget = Math.min(2_000, Math.floor(DOWNLOAD_ACTION_BUDGET_MS / 4));
    const workDeadlineAt = deadlineAt - cleanupBudget;
    checkEpoch(args);
    if (typeof args.selector !== 'string' || !args.selector.trim() || args.selector.length > 512) {
      throw downloadError('invalid_target', 'browser download requires a bounded CSS selector');
    }
    await downloadDeadline(downloadSweep, workDeadlineAt);
    const tab = requireActiveTab();
    const cdp = await downloadDeadline(tab.cdp, workDeadlineAt);
    if (!cdp || (!downloadCdp && !nativeViews.has(tab.page))) throw downloadError('download_failed', 'browser download observer unavailable');
    const sharedUrl = tab.page.url();
    let documentUrl;
    try {
      documentUrl = new URL(checkUrl(sharedUrl));
      documentUrl.hash = '';
    } catch {
      throw downloadError('download_unverifiable', 'browser download requires an HTTP(S) page');
    }
    if (!tab.mainDocumentResponse || tab.mainDocumentUrl !== documentUrl.href) {
      throw downloadError('download_unverifiable', 'browser download cannot verify the source page policy');
    }
    const sourceHeaders = await downloadDeadline(tab.mainDocumentResponse.headersArray(), workDeadlineAt)
      .catch(() => null);
    if (!sourceHeaders || sourceHeaders.some(header =>
      header.name.toLowerCase() === 'content-security-policy' &&
      header.value.split(/[;,]/).some(directive =>
        directive.trim().split(/\s+/, 1)[0].toLowerCase() === 'sandbox'))) {
      throw downloadError('download_unverifiable', 'browser download cannot verify the source page policy');
    }
    checkEpoch(args);
    const attempt = { mode: 'script_blob', accepting: false, nativeDownloadObserved: false };
    activeDownloadAttempt = attempt;
    let helperArmed = false;
    let cleanupError;
    let response;
    try {
      const captured = await downloadDeadline(withPinnedTarget(args, async handle => {
        checkEpoch(args);
        let owner;
        try { owner = await handle.ownerFrame(); } catch { /* Tampered page eval can spoof a Node. */ }
        if (owner !== tab.page.mainFrame()) {
          throw downloadError('download_unverifiable',
            'browser script download requires a target in the main page');
        }
        try {
          await handle.click({ trial: true,
            timeout: Math.min(1_500, pointerTimeout(workDeadlineAt)) });
        } catch {
          throw downloadError('download_unverifiable',
            'browser script download requires an actionable target');
        }
        checkEpoch(args);
        const armed = await scriptBlobCommand(cdp, 'arm', args.selector, workDeadlineAt);
        if (armed.status === 'cleanup_failed') {
          cleanupError = downloadError('download_failed', 'browser script download cleanup failed');
          throw cleanupError;
        }
        if (armed.status !== 'armed') {
          throw downloadError('download_unverifiable',
            'browser download cannot verify the selected script');
        }
        helperArmed = true;
        try {
          // Playwright evaluates against the pinned ElementHandle, but page eval
          // may be tampered with. Trust only the helper's separate CDP status:
          // a forged evaluate return cannot set its private matched bit.
          await downloadDeadline(handle.evaluate((element, identity) =>
            window[identity.key]('matches', identity.secret, element), {
            key: SCRIPT_BLOB_KEY, secret: SCRIPT_BLOB_SECRET,
          }), workDeadlineAt).catch(error => {
            if (error?.code === 'download_timeout') throw error;
          });
          const identity = await scriptBlobCommand(cdp, 'status', null, workDeadlineAt);
          if (identity.status !== 'matched' || attempt.nativeDownloadObserved) {
            throw downloadError('download_unverifiable',
              'browser download target changed before click');
          }
          if (TEST_DOWNLOAD_CLICK_DELAY_MS) {
            await downloadDeadline(new Promise(resolve => setTimeout(resolve, TEST_DOWNLOAD_CLICK_DELAY_MS)),
              workDeadlineAt);
          }
          if (attempt.nativeDownloadObserved) {
            throw downloadError('download_unverifiable', 'browser download attribution is ambiguous');
          }
          checkEpoch(args);
          if (activeTabId !== tab.id || tab.page.url() !== sharedUrl ||
              tab.pendingNavigations.size) throw staleEpochError();
          await downloadDeadline(handle.click({
            noWaitAfter: true, timeout: pointerTimeout(workDeadlineAt),
          }), workDeadlineAt);
          checkEpoch(args);
          if (activeTabId !== tab.id || tab.page.url() !== sharedUrl ||
              tab.pendingNavigations.size) throw staleEpochError();
          const result = await scriptBlobCommand(cdp, 'finish', null, workDeadlineAt);
          helperArmed = result.status === 'cleanup_failed';
          if (result.status === 'cleanup_failed') {
            cleanupError = downloadError('download_failed', 'browser script download cleanup failed');
            throw cleanupError;
          }
          return result;
        } finally {
          if (helperArmed) {
            try {
              const cancelled = await scriptBlobCommand(cdp, 'cancel', null, deadlineAt);
              if (cancelled.status === 'cleanup_failed') {
                cleanupError = downloadError('download_failed', 'browser script download cleanup failed');
              }
            } catch (error) { cleanupError = error; }
            helperArmed = false;
          }
        }
      }, workDeadlineAt), workDeadlineAt);
      if (attempt.nativeDownloadObserved) {
        throw downloadError('download_unverifiable', 'browser download attribution is ambiguous');
      }
      if (captured.status === 'too_large') {
        throw downloadError('download_too_large', 'browser download exceeds 256 KiB');
      }
      if (captured.status !== 'ok' || typeof captured.filename !== 'string' ||
          cleanDownloadFilename(captured.filename) !== captured.filename ||
          Buffer.byteLength(captured.filename, 'utf8') > 180 ||
          typeof captured.data_base64 !== 'string' ||
          !/^(?:[A-Za-z0-9+/]{4})*(?:[A-Za-z0-9+/]{2}==|[A-Za-z0-9+/]{3}=)?$/.test(captured.data_base64)) {
        throw downloadError('download_unverifiable', 'browser download cannot verify the selected script');
      }
      const bytes = Buffer.from(captured.data_base64, 'base64');
      if (bytes.length > MAX_DOWNLOAD_BYTES) {
        throw downloadError('download_too_large', 'browser download exceeds 256 KiB');
      }
      if (bytes.length !== captured.byte_count ||
          bytes.toString('base64') !== captured.data_base64) {
        throw downloadError('download_unverifiable', 'browser download bytes could not be verified');
      }
      const current = await downloadDeadline(state(), workDeadlineAt);
      checkEpoch(args);
      if (current.active_tab_id !== tab.id || current.url !== sharedUrl ||
          tab.pendingNavigations.size) throw staleEpochError();
      response = {
        page_epoch: current.page_epoch,
        active_tab_id: current.active_tab_id,
        url: current.url,
        filename: captured.filename,
        byte_count: bytes.length,
        sha256: createHash('sha256').update(bytes).digest('hex'),
        data_base64: captured.data_base64,
      };
    } catch (error) {
      const pageChanged = epoch !== args.expected_epoch || activeTabId !== tab.id ||
        tab.page.isClosed() || tab.page.url() !== sharedUrl || tab.pendingNavigations.size > 0;
      if (pageChanged || error?.code === 'stale_epoch' || error?.code === 'download_timeout' ||
          attempt.nativeDownloadObserved) {
        shuttingDown = true;
        retireAfterReply = true;
      }
      if (['stale_epoch', 'invalid_target', 'target_not_found', 'ambiguous_target',
        'download_timeout', 'download_too_large', 'download_failed',
        'download_unverifiable'].includes(error?.code)) throw error;
      throw downloadError('download_failed', 'browser script download failed');
    } finally {
      try {
        await downloadDeadline(Promise.all([...orphanDownloads]), deadlineAt);
        await downloadDeadline(clearDownloadDirectory(), deadlineAt);
        await settleDownloadDirectory(deadlineAt);
      } catch (error) { cleanupError ||= error; }
      if (activeDownloadAttempt === attempt) activeDownloadAttempt = undefined;
      if (cleanupError || attempt.nativeDownloadObserved) {
        shuttingDown = true;
        retireAfterReply = true;
        if (cleanupError) {
          throw downloadError(cleanupError.code === 'download_timeout' ? 'download_timeout' : 'download_failed',
            'browser script download cleanup failed');
        }
        throw downloadError('download_unverifiable', 'browser download attribution is ambiguous');
      }
    }
    return response;
  }

  function fileInputArgs(args) {
    const invalid = () => targetError('invalid_request', 'invalid browser in-memory file input');
    if (!args || typeof args !== 'object' || Array.isArray(args) ||
        Object.keys(args).some(key => !['selector', 'filename', 'mime_type', 'data_base64', 'expected_epoch'].includes(key))) {
      throw invalid();
    }
    const { selector, filename, mime_type: mimeType, data_base64: dataBase64 } = args;
    if (typeof selector !== 'string' || !selector.trim() || selector.length > 512 ||
        typeof filename !== 'string' || !filename.trim() || filename.length > 128 ||
        filename === '.' || filename === '..' || /[\p{Cc}/\\:]/u.test(filename) ||
        typeof mimeType !== 'string' || mimeType.length > 128 ||
        !/^[A-Za-z0-9!#$&^_.+-]+\/[A-Za-z0-9!#$&^_.+-]+$/.test(mimeType) ||
        typeof dataBase64 !== 'string' || dataBase64.length > 1398104 ||
        dataBase64.length % 4 !== 0 ||
        !/^(?:[A-Za-z0-9+/]{4})*(?:[A-Za-z0-9+/]{2}==|[A-Za-z0-9+/]{3}=)?$/.test(dataBase64)) {
      throw invalid();
    }
    const buffer = Buffer.from(dataBase64, 'base64');
    if (buffer.length > 1024 * 1024 || buffer.toString('base64') !== dataBase64) throw invalid();
    return { name: filename, mimeType, buffer };
  }

  async function waitForTarget(locator, missingMessage, deadlineAt) {
    try {
      await locator.first().waitFor({ state: 'attached', timeout: pointerTimeout(deadlineAt) });
    } catch (error) {
      if (error.name !== 'TimeoutError') throw error;
      if (deadlineAt !== undefined && Date.now() >= deadlineAt) pointerTimeout(deadlineAt);
      throw targetError('target_not_found', missingMessage);
    }
  }

  async function targetLocator(args, page, deadlineAt) {
    let locator;
    if (args.target === undefined) {
      if (typeof args.selector !== 'string' || !args.selector.trim()) {
        throw targetError('invalid_target', 'browser action requires a selector or target');
      }
      locator = page.locator(args.selector);
    } else {
      if (args.selector !== undefined && args.selector !== null) {
        throw targetError('invalid_target', 'selector and target are mutually exclusive');
      }
      const target = args.target;
      if (!target || typeof target !== 'object' || Array.isArray(target)) {
        throw targetError('invalid_target', 'invalid browser semantic target');
      }
      const kind = target.kind;
      const allowed = kind === 'role'
        ? ['kind', 'role', 'name', 'exact', 'frame_selector']
        : kind === 'label' || kind === 'text'
          ? ['kind', 'value', 'exact', 'frame_selector']
          : null;
      if (!allowed || Object.keys(target).some(key => !allowed.includes(key)) ||
          (target.exact !== undefined && typeof target.exact !== 'boolean')) {
        throw targetError('invalid_target', 'invalid browser semantic target');
      }
      const frameSelector = semanticString(target, 'frame_selector', 512);
      let scope = page;
      if (frameSelector) {
        const owner = page.frameLocator(frameSelector).owner();
        await waitForTarget(owner, 'browser target iframe not found', deadlineAt);
        const count = await owner.count();
        if (count === 0) throw targetError('target_not_found', 'browser target iframe not found');
        if (count !== 1) {
          throw targetError('ambiguous_target', `browser target iframe matched ${count} elements`);
        }
        scope = page.frameLocator(frameSelector);
      }
      const exact = target.exact ?? true;
      if (kind === 'role') {
        const role = semanticString(target, 'role', 64, true);
        if (!/^[a-z-]+$/.test(role)) {
          throw targetError('invalid_target', 'invalid browser target role');
        }
        const name = semanticString(target, 'name', 256);
        locator = scope.getByRole(role, name === undefined ? {} : { name, exact });
      } else {
        const value = semanticString(target, 'value', 256, true);
        locator = kind === 'label'
          ? scope.getByLabel(value, { exact })
          : scope.getByText(value, { exact });
      }
    }
    await waitForTarget(locator, 'browser target not found', deadlineAt);
    const count = await locator.count();
    if (count === 0) throw targetError('target_not_found', 'browser target not found');
    if (count !== 1) {
      throw targetError('ambiguous_target', `browser target matched ${count} elements`);
    }
    return locator;
  }

  async function withPinnedTarget(args, act, deadlineAt) {
    const page = requireActiveTab().page;
    const locator = await targetLocator(args, page, deadlineAt);
    checkEpoch(args);
    // A Locator may re-resolve after navigation while waiting for an old
    // disabled element. An ElementHandle stays bound to its document.
    const handle = await locator.elementHandle({ timeout: pointerTimeout(deadlineAt) });
    if (!handle) throw targetError('target_not_found', 'browser target not found');
    try {
      const count = await locator.count();
      if (count !== 1) {
        throw targetError(
          count === 0 ? 'target_not_found' : 'ambiguous_target',
          `browser target matched ${count} elements`,
        );
      }
      checkEpoch(args);
      return await act(handle);
    } finally {
      await handle.dispose().catch(() => {});
    }
  }

  function pointerPoint(args, xName, yName, page) {
    const viewport = pageViewport(page);
    const x = args[xName];
    const y = args[yName];
    if (!Number.isFinite(x) || !Number.isFinite(y) ||
        x < 0 || y < 0 || x >= viewport.width || y >= viewport.height) {
      throw targetError('invalid_request', 'browser pointer coordinate is outside the viewport');
    }
    return { x, y };
  }

  function pointerSelector(value) {
    if (typeof value !== 'string' || !value.trim() || value.length > 512) {
      throw targetError('invalid_request', 'invalid browser pointer selector');
    }
    return value;
  }

  function pointerButton(value) {
    const button = value ?? 'left';
    if (!['left', 'right', 'middle'].includes(button)) {
      throw targetError('invalid_request', 'invalid browser pointer button');
    }
    return button;
  }

  async function assertDragPoint(handle, point, deadlineAt, trial) {
    const hitsTarget = () => handle.evaluate((element, { x, y }) => {
      let hit = element.ownerDocument.elementFromPoint(x, y);
      while (hit?.shadowRoot) {
        const inner = hit.shadowRoot.elementFromPoint(x, y);
        if (!inner || inner === hit) break;
        hit = inner;
      }
      for (let node = hit; node; node = node.parentNode ?? node.getRootNode()?.host) {
        if (node === element) return true;
      }
      return false;
    }, point);
    pointerTimeout(deadlineAt);
    try {
      if (!await hitsTarget()) throw new Error('pointer intercepted');
      // Trial performs Playwright's receives-events checks before mouse-down.
      // During an active drag, use the exact hit test without altering mouse state.
      if (trial) await handle.click({ trial: true, scroll: 'none', timeout: pointerTimeout(deadlineAt) });
      if (!await hitsTarget()) throw new Error('pointer intercepted');
    } catch {
      throw targetError('target_not_actionable', 'browser drag target is obscured or detached');
    }
  }

  function navigationResponseKind(response) {
    const status = response.status();
    if ([301, 302, 303, 307, 308].includes(status)) return 'redirect';
    if (status === 204 || status === 205 ||
        /^\s*attachment(?:\s*;|\s*$)/i.test(response.headers()['content-disposition'] ?? '')) {
      return 'no_document';
    }
    return null;
  }

  async function observeExistingTabNavigations(page, deadlineAt, onNavigation) {
    const candidates = tabs.filter(tab => tab.page !== page);
    if (!candidates.length) return null;

    const sessions = [];
    const scripts = new Map();
    const observed = new Map();
    const isSourceScript = ({ scriptId, url }) => scripts.has(scriptId) && scripts.get(scriptId) === url;
    let observing = true;
    const dispose = () => {
      if (!observing) return;
      observing = false;
      for (const client of sessions) void client.detach().catch(() => {});
    };
    async function attach(target) {
      const client = await target.context().newCDPSession(target);
      if (!observing) {
        void client.detach().catch(() => {});
        return null;
      }
      sessions.push(client);
      return client;
    }
    async function setup() {
      const sourceClient = await attach(page);
      if (!sourceClient) return;
      const { id: sourceIsolate } = await sourceClient.send('Runtime.getIsolateId');
      const tabsByFrame = new Map();
      const isWindowNavigation = event => event.reason === 'other' && event.disposition === 'currentTab';
      sourceClient.on('Page.frameRequestedNavigation', event => {
        // For a destination in another renderer, Chromium reports the exact
        // target frame to the initiating page.
        const tab = tabsByFrame.get(event.frameId);
        if (observing && tab && isWindowNavigation(event)) onNavigation(tab, false);
      });
      function followIfMatched(tab, navigation) {
        const { initiator, committed, isolate } = navigation;
        if (observing && isolate?.id === sourceIsolate && isSourceScript(initiator)) {
          observed.delete(tab);
          onNavigation(tab, committed);
        }
      }
      sourceClient.on('Debugger.scriptParsed', ({ scriptId, url, executionContextAuxData }) => {
        if (!executionContextAuxData?.isDefault) return;
        scripts.set(scriptId, url);
        // A lazily compiled inline handler and its navigation arrive through
        // different CDP sessions. Either notification can be delivered first.
        for (const [tab, navigation] of observed) {
          if (navigation.initiator.scriptId === scriptId) followIfMatched(tab, navigation);
        }
      });
      await sourceClient.send('Debugger.setSkipAllPauses', { skip: true });
      await Promise.all([sourceClient.send('Debugger.enable'), sourceClient.send('Page.enable')]);

      await Promise.allSettled(candidates.map(async tab => {
        const client = await attach(tab.page);
        if (!client) return;
        const { frameTree: { frame: { id: frameId } } } = await client.send('Page.getFrameTree');
        tabsByFrame.set(frameId, tab);
        let currentIsolate;
        async function refreshIsolate() {
          const probe = { id: undefined };
          currentIsolate = probe;
          const { id } = await client.send('Runtime.getIsolateId');
          if (currentIsolate !== probe) return;
          probe.id = id;
          const navigation = observed.get(tab);
          if (navigation?.isolate === probe) followIfMatched(tab, navigation);
        }
        let requested;
        client.on('Page.frameRequestedNavigation', event => {
          if (event.frameId !== frameId) return;
          requested = isWindowNavigation(event) ? { url: event.url, isolate: currentIsolate } : undefined;
        });
        client.on('Network.requestWillBeSent', event => {
          if (!observing || event.frameId !== frameId || event.type !== 'Document') return;
          if (event.redirectResponse && observed.get(tab)?.loaderId === event.loaderId) return;
          const request = requested;
          requested = undefined;
          observed.delete(tab);
          const initiator = event.initiator?.stack?.callFrames[0];
          const url = event.request.url + (event.request.urlFragment ?? '');
          if (request?.url !== url || !initiator) return;
          const navigation = { initiator, loaderId: event.loaderId, committed: false, isolate: request.isolate };
          observed.set(tab, navigation);
          followIfMatched(tab, navigation);
        });
        client.on('Page.frameNavigated', ({ frame }) => {
          if (frame.id !== frameId) return;
          const pending = observed.get(tab);
          if (pending && pending.loaderId === frame.loaderId) pending.committed = true;
          // A renderer can change between two requests. Probe after the
          // commit, since a new in-flight navigation can suspend CDP replies.
          void refreshIsolate().catch(() => {});
        });
        await Promise.all([client.send('Page.enable'), client.send('Network.enable'), refreshIsolate()]);
      }));
    }

    let setupTimer;
    const wait = Math.min(pointerTimeout(deadlineAt), EXISTING_TAB_OBSERVER_SETUP_BUDGET_MS);
    try {
      // Keep the gesture responsive when an unrelated tab closes or its CDP
      // setup stalls. Already armed observers remain usable until disposal.
      await Promise.race([setup(), new Promise(resolve => { setupTimer = setTimeout(resolve, wait); })]);
    } catch {
      dispose();
    } finally {
      clearTimeout(setupTimer);
    }
    return {
      dispose,
      hasUnconfirmedNavigation() {
        // Matching script data cannot prove a handoff while the destination's
        // renderer is still being verified. Keep the opener from claiming a
        // settled reply in that window.
        return observing && [...observed].some(([tab, { isolate, initiator }]) =>
          !tab.page.isClosed() && isolate?.id === undefined && isSourceScript(initiator));
      },
    };
  }

  async function observeActionNavigation(page, deadlineAt) {
    let started = false;
    let committed = false;
    let failed = false;
    const pendingRequests = new Map();
    let revision = 0;
    let observedPage = page;
    let existingTab;
    let blankPopupExpected = false;
    let pendingPopupOpens = 0;
    const listeners = [];
    let cdp;
    let existingTabObserver;
    const onWindowOpen = event => {
      // Playwright's popup/page events can be delayed until a slow destination
      // response starts. CDP reports window.open at the triggering gesture.
      started = true;
      committed = false;
      failed = false;
      pendingRequests.clear();
      blankPopupExpected = !event.url || event.url === 'about:blank';
      pendingPopupOpens++;
      revision++;
    };
    const watch = (target, navigationCommitted = null) => {
      if (listeners.some(item => item.page === target)) return;
      if (navigationCommitted !== null) {
        observedPage = target;
        started = true;
        committed = navigationCommitted;
        failed = false;
        pendingRequests.clear();
        revision++;
      }
      const onRequest = request => {
        if (target !== observedPage || (target === page && pendingPopupOpens) ||
            !request.isNavigationRequest()) return;
        started = true;
        committed = false;
        failed = false;
        let frame = null;
        try { frame = request.frame(); } catch { /* A new frame may not exist yet. */ }
        const redirectedFrom = request.redirectedFrom();
        if (redirectedFrom) pendingRequests.delete(redirectedFrom);
        pendingRequests.set(request, frame);
        revision++;
      };
      const onFailed = request => {
        if (target !== observedPage || (target === page && pendingPopupOpens) ||
            !pendingRequests.has(request)) return;
        const frame = pendingRequests.get(request);
        pendingRequests.delete(request);
        // A newer request for the same frame supersedes this failure.
        if (![...pendingRequests.values()].includes(frame)) failed = true;
        revision++;
      };
      const onFinished = request => {
        if (target !== observedPage || (target === page && pendingPopupOpens) ||
            !pendingRequests.has(request)) return;
        // A redirect remains pending until its successor request arrives. A
        // 204/205/download has no document commit, so it completes here.
        const kind = tabByPage.get(target)?.navigationResponses.get(request);
        if (kind === 'redirect' || (pendingRequests.get(request) !== null && kind !== 'no_document')) return;
        pendingRequests.delete(request);
        committed = pendingRequests.size === 0;
        revision++;
      };
      const onFrame = frame => {
        if (target !== observedPage) return;
        if (target === page && pendingPopupOpens) return;
        if (target !== page && frame === target.mainFrame() &&
            frame.url() === 'about:blank' && !blankPopupExpected) return;
        for (const [request, requestedFrame] of pendingRequests) {
          if (requestedFrame === frame) pendingRequests.delete(request);
        }
        started = true;
        committed = pendingRequests.size === 0;
        revision++;
      };
      const onClose = () => {
        if (target !== observedPage || (target === page && pendingPopupOpens)) return;
        failed = true;
        revision++;
      };
      target.on('request', onRequest);
      target.on('requestfailed', onFailed);
      target.on('requestfinished', onFinished);
      target.on('framenavigated', onFrame);
      target.on('close', onClose);
      listeners.push({ page: target, onRequest, onFailed, onFinished, onFrame, onClose });
      // Adopted pages track navigation requests from their creation. A slow
      // request may already be in flight before this action subscribes.
      const inFlight = tabByPage.get(target)?.pendingNavigations;
      if (inFlight?.size) {
        for (const [request, frame] of inFlight) pendingRequests.set(request, frame);
        started = true;
        committed = false;
        revision++;
      }
    };
    const onPopup = target => {
      if (pendingPopupOpens) pendingPopupOpens--;
      // An initial about:blank page is only settled for a blank popup request.
      watch(target, target.url() !== 'about:blank' || blankPopupExpected);
    };
    const dispose = () => {
      existingTabObserver?.dispose();
      cdp?.off('Page.windowOpen', onWindowOpen);
      page.off('popup', onPopup);
      for (const { page: target, onRequest, onFailed, onFinished, onFrame, onClose } of listeners) {
        target.off('request', onRequest);
        target.off('requestfailed', onFailed);
        target.off('requestfinished', onFinished);
        target.off('framenavigated', onFrame);
        target.off('close', onClose);
      }
    };
    // A navigation request can start before CDP setup finishes while the old
    // document still owns the epoch. Observe Playwright events first so a
    // pointer action cannot run into that in-flight navigation.
    watch(page);
    page.on('popup', onPopup);
    try {
      cdp = await tabByPage.get(page)?.cdp;
      if (!cdp) throw targetError('browser_error', 'browser page navigation observer unavailable');
      cdp.on('Page.windowOpen', onWindowOpen);
      await cdp.send('Page.enable');
      existingTabObserver = await observeExistingTabNavigations(page, deadlineAt, (tab, committed) => {
        if (observedPage !== page || pendingPopupOpens || tab.page.isClosed()) return;
        existingTab = tab;
        watch(tab.page, committed);
      });
      if (TEST_OBSERVER_SETUP_DELAY_MS) {
        emit({ event: 'test_observer_setup_waiting' });
        await new Promise(resolve => setTimeout(resolve, TEST_OBSERVER_SETUP_DELAY_MS));
      }
    } catch (error) {
      dispose();
      throw error;
    }
    return {
      get started() { return started || Boolean(existingTabObserver?.hasUnconfirmedNavigation()); },
      async finish() {
        // A newly committed document can immediately request another navigation.
        // Each request invalidates the prior commit; return only after the latest
        // request commits and navigation events have settled for one short turn.
        const deadline = Math.min(deadlineAt ?? Infinity, Date.now() + 20_000);
        if (Date.now() >= deadline) {
          throw targetError('navigation_timeout', 'browser pointer action timed out');
        }
        let observedRevision = revision;
        while (Date.now() < deadline) {
          await new Promise(resolve => setTimeout(resolve, 50));
          if (observedRevision !== revision) {
            observedRevision = revision;
            continue;
          }
          if (failed) break;
          if (!pendingPopupOpens && (!started || committed)) {
            if (observedPage === page && existingTabObserver?.hasUnconfirmedNavigation()) {
              throw targetError('navigation_pending', 'a navigation to another browser tab is still being confirmed');
            }
            if (observedPage === existingTab?.page) activateTab(existingTab);
            return;
          }
        }
        if (deadlineAt !== undefined && Date.now() >= deadlineAt) pointerTimeout(deadlineAt);
        if (!failed && (pendingPopupOpens || (started && !committed))) {
          throw targetError('navigation_timeout', 'browser navigation did not complete');
        }
        if (failed) throw targetError('navigation_failed', 'browser navigation failed');
      },
      dispose,
    };
  }

  async function hoverWithNavigation(page, expectedEpoch, hover, deadlineAt) {
    pointerTimeout(deadlineAt);
    const navigation = await observeActionNavigation(page, deadlineAt);
    try {
      if (expectedEpoch !== epoch) throw staleEpochError();
      if (!navigation.started) {
        try { await hover(navigation); } catch (error) {
          if (!navigation.started && expectedEpoch === epoch) throw error;
        }
      }
      await navigation.finish();
    } finally {
      navigation.dispose();
    }
  }

  async function dragBetween(page, source, destination, expectedEpoch, button = 'left', deadlineAt, existingNavigation, validateTarget) {
    if (expectedEpoch !== epoch) throw staleEpochError();
    pointerTimeout(deadlineAt);
    const navigation = existingNavigation ?? await observeActionNavigation(page, deadlineAt);
    const ownsNavigation = !existingNavigation;
    const interrupted = () => expectedEpoch !== epoch || navigation.started;
    const tab = tabByPage.get(page);
    let downAttempted = false;
    let safeDrop = false;
    let failure;
    async function sendInput(stage, send) {
      const remaining = deadlineAt - Date.now();
      const timeout = targetError('navigation_timeout', `browser drag timed out while ${stage}`);
      let timer;
      try {
        if (remaining <= 0) throw timeout;
        const deadline = new Promise((_, reject) => {
          timer = setTimeout(() => reject(timeout), remaining);
        });
        await Promise.race([send(), deadline]);
      } catch (error) {
        if (error === timeout && (remaining > 0 || downAttempted)) {
          // A native input command can still complete after its deadline.
          // Retire its tab before another action can address it.
          removeTab(tab);
          void page.close().catch(() => {});
        }
        throw error;
      } finally {
        clearTimeout(timer);
      }
    }
    try {
      if (expectedEpoch !== epoch) throw staleEpochError();
      if (!navigation.started) {
        try {
          if (validateTarget) await validateTarget('source', source);
          await sendInput('moving to the source', () => page.mouse.move(source.x, source.y));
          if (!interrupted()) {
            if (validateTarget) await validateTarget('source', source);
            await sendInput('pressing the button', () => {
              downAttempted = true;
              return page.mouse.down({ button });
            });
            // A mousedown handler can start navigation before Chromium
            // acknowledges its input. Let the observed document settle before
            // any held-button movement starts a drag in the wrong document.
            if (!nativeViews.has(page)) await navigation.finish();
            let current = source;
            if (!interrupted() && typeof destination === 'function') {
              const viewport = pageViewport(page);
              current = {
                x: source.x + (source.x + 8 < viewport.width ? 8 : -8),
                y: source.y + (source.y + 8 < viewport.height ? 8 : -8),
              };
              await sendInput('starting the drag', () => page.mouse.move(current.x, current.y));
              if (!interrupted()) destination = await destination();
            }
            if (!interrupted()) {
              if (validateTarget) await validateTarget('destination', destination);
              for (let step = 1; step <= 12; step++) {
                if (interrupted()) break;
                await sendInput('moving the drag', () => page.mouse.move(
                  current.x + (destination.x - current.x) * step / 12,
                  current.y + (destination.y - current.y) * step / 12,
                ));
              }
              if (!interrupted()) {
                if (validateTarget) await validateTarget('destination', destination);
                safeDrop = true;
              }
            }
          }
        } catch (error) {
          if (error?.code === 'navigation_timeout') throw error;
          if (!interrupted()) failure = error;
        } finally {
          if (downAttempted && tabs.includes(tab)) {
            // Clear button state without finishing a rejected gesture over an
            // unrelated overlay or on a new page.
            if (interrupted() || !safeDrop) {
              await sendInput('moving off the page', () => page.mouse.move(-1, -1).catch(() => {}));
            }
            await sendInput('releasing the button', () => page.mouse.up({ button }).catch(() => {}));
          }
        }
      }
      if (ownsNavigation) await navigation.finish();
      if (failure) throw failure;
    } finally {
      if (ownsNavigation) navigation.dispose();
    }
  }

  function activateTab(tab) {
    if (activeTabId === tab.id) return;
    activeTabId = tab.id;
    advanceEpoch();
  }

  function removeTab(tab) {
    const closedIndex = tabs.indexOf(tab);
    if (closedIndex < 0) return;
    if (pendingDialog?.tabId === tab.id) expireDialog(pendingDialog);
    tabs.splice(closedIndex, 1);
    if (activeTabId !== tab.id) return;
    activeTabId = tabs[Math.min(closedIndex, tabs.length - 1)]?.id;
    if (!shuttingDown) advanceEpoch();
  }

  // CEF cancels creation of unmanaged windows. Only the authenticated
  // opener's channel can request a new managed tab in this chat. A hidden
  // transient page never registers this handler.
  async function openNativePopup(opener, raw) {
    if (typeof raw !== 'string' || raw.length > 8192 || !raw ||
        activeTab() !== opener || opener.page.isClosed() ||
        shuttingDown || tabs.length >= MAX_TABS || opener.openingPopup) return;
    let url;
    try { url = checkUrl(raw); } catch { return; }
    opener.openingPopup = true;
    const sourceEpoch = epoch;
    let child;
    try {
      child = await runtime.createPage(api, false);
      if (sourceEpoch !== epoch || activeTab() !== opener || opener.page.isClosed() ||
          shuttingDown || tabs.length >= MAX_TABS || child.isClosed()) {
        await child.close();
        return;
      }
      if (!adoptPage(child)) return;
      opener.page.emit('popup', child);
      await child.goto(url, { waitUntil: 'domcontentloaded', timeout: 20_000 });
    } catch {
      if (child && !child.isClosed()) await child.close().catch(() => {});
    } finally {
      opener.openingPopup = false;
    }
  }

  function adoptPage(target) {
    if (shuttingDown) {
      void target.close().catch(() => {});
      return null;
    }
    const existing = tabByPage.get(target);
    if (existing) return existing;
    if (tabs.length >= MAX_TABS) {
      void target.close().catch(() => {});
      return null;
    }
    const tab = {
      id: randomBytes(12).toString('hex'),
      page: target,
      deviceScaleFactor: 1,
      cdp: nativeViews.has(target) ? Promise.resolve(nativeViews.get(target).cdp) :
        context.newCDPSession(target).catch(() => null),
      title: '',
      pendingNavigations: new Map(),
      navigationResponses: new WeakMap(),
      pendingDocumentResponse: null,
      mainDocumentResponse: null,
      mainDocumentUrl: null,
    };
    tabs.push(tab);
    tabByPage.set(target, tab);
    runtime.recordPage(api, target, false);
    const view = nativeViews.get(target);
    if (view) view.openPopup = url => { void openNativePopup(tab, url); };
    target.setDefaultTimeout(10_000);
    target.on('domcontentloaded', () => {
      void target.title().then(title => { tab.title = title; }).catch(() => {});
    });
    target.on('request', request => {
      if (!request.isNavigationRequest()) return;
      let frame = null;
      try { frame = request.frame(); } catch { /* A new frame may not exist yet. */ }
      const redirectedFrom = request.redirectedFrom();
      if (redirectedFrom) tab.pendingNavigations.delete(redirectedFrom);
      tab.pendingNavigations.set(request, frame);
    });
    target.on('response', response => {
      const kind = navigationResponseKind(response);
      if (kind) tab.navigationResponses.set(response.request(), kind);
      try {
        if (response.request().isNavigationRequest() && response.frame() === target.mainFrame()) {
          tab.pendingDocumentResponse = response;
        }
      } catch { /* A response without a committed main frame is not authoritative. */ }
    });
    target.on('requestfailed', request => tab.pendingNavigations.delete(request));
    target.on('download', download => onPageDownload(target, download));
    target.on('requestfinished', request => {
      if (!tab.pendingNavigations.has(request)) return;
      const kind = tab.navigationResponses.get(request);
      if (kind !== 'redirect' && (tab.pendingNavigations.get(request) === null || kind === 'no_document')) {
        tab.pendingNavigations.delete(request);
      }
    });
    target.on('dialog', dialog => captureDialog(tab, dialog));
    target.on('framenavigated', frame => {
      const mainFrame = target.mainFrame();
      const pendingMainRequest = frame === mainFrame && [...tab.pendingNavigations]
        .reverse().find(([, requestedFrame]) => requestedFrame === frame || requestedFrame === null)?.[0];
      const hadDocumentRequest = Boolean(pendingMainRequest);
      for (const [request, requestedFrame] of tab.pendingNavigations) {
        if (requestedFrame === frame) tab.pendingNavigations.delete(request);
      }
      if (frame === mainFrame) {
        const url = frame.url();
        const committedUrl = url.split('#', 1)[0];
        const response = hadDocumentRequest &&
          tab.pendingDocumentResponse?.request() === pendingMainRequest &&
          tab.pendingDocumentResponse.url() === committedUrl
          ? tab.pendingDocumentResponse : null;
        if (response) {
          tab.mainDocumentResponse = response;
          tab.mainDocumentUrl = committedUrl;
        } else if (!hadDocumentRequest && tab.mainDocumentResponse &&
                   tab.mainDocumentUrl && committedUrl.startsWith('http')) {
          // Hash/history API transitions keep the same document and enforcing
          // response policy. A new document request without a matching response
          // still loses provenance and fails closed at download time.
          try {
            if (new URL(committedUrl).origin === new URL(tab.mainDocumentUrl).origin) {
              tab.mainDocumentUrl = committedUrl;
            } else {
              tab.mainDocumentResponse = null;
              tab.mainDocumentUrl = null;
            }
          } catch {
            tab.mainDocumentResponse = null;
            tab.mainDocumentUrl = null;
          }
        } else {
          tab.mainDocumentResponse = null;
          tab.mainDocumentUrl = null;
        }
        tab.pendingDocumentResponse = null;
        if (hadDocumentRequest) tab.title = '';
        if (url !== 'about:blank') {
          try { checkUrl(url); } catch { void target.goto('about:blank').catch(() => {}); }
        }
      }
      // Every frame navigation invalidates coordinates and semantic targets in
      // the active view, including iframe content.
      if (activeTabId === tab.id) advanceEpoch();
    });
    target.on('close', () => removeTab(tab));
    // A popup becomes the visible workbench tab. Explicit new tabs use this same
    // path, so a page cannot exist without an opaque ID and navigation guard.
    activateTab(tab);
    return tab;
  }

  async function answerDialog(args = {}) {
    const pending = pendingDialog;
    if (!pending || pending.expired || args.dialog_id !== pending.id) {
      throw dialogError('stale_dialog', 'browser dialog is no longer pending');
    }
    if (args.expected_epoch !== pending.pageEpoch || epoch !== pending.pageEpoch ||
        !tabs.some(tab => tab.id === pending.tabId && !tab.page.isClosed())) {
      throw staleEpochError();
    }
    // Rust serializes an omitted Option<String> as null. Both null and an
    // absent field mean "use the page's prompt default" or no alert text.
    const text = args.text == null ? undefined : args.text;
    if (typeof args.accept !== 'boolean' ||
        (text !== undefined && (pending.type !== 'prompt' || !args.accept ||
          typeof text !== 'string' || text.length > MAX_DIALOG_CHARS))) {
      throw dialogError('invalid_request', 'invalid browser dialog response');
    }
    clearTimeout(pending.timer);
    pendingDialog = undefined;
    const owner = pending.owner;
    let nextDialog;
    if (owner && !owner.settled) {
      nextDialog = new Promise(resolve => { owner.notify = resolve; });
    }
    try {
      if (args.accept) {
        await pending.dialog.accept(pending.type === 'prompt' ? (text ?? pending.defaultValue) : undefined);
      } else {
        await pending.dialog.dismiss();
      }
    } catch {
      throw dialogError('browser_error', 'browser dialog response failed');
    }
    if (owner && !owner.settled) {
      const outcome = await Promise.race([
        owner.done,
        nextDialog.then(() => ({ kind: 'dialog' })),
      ]);
      owner.notify = undefined;
      if (pendingDialog) return dialogState();
      if (outcome.kind === 'error') {
        throw dialogError('browser_error', 'browser action failed after dialog response');
      }
    }
    return stateAfterDialog();
  }

  async function stateAfterDialog() {
    if (pendingDialog) return dialogState();
    let notify;
    const nextDialog = new Promise(resolve => {
      notify = resolve;
      dialogWaiters.add(resolve);
    });
    try {
      const outcome = await Promise.race([
        (async () => {
          if (TEST_DIALOG_STATE_DELAY_MS) {
            await new Promise(resolve => setTimeout(resolve, TEST_DIALOG_STATE_DELAY_MS));
          }
          return state();
        })().then(result => ({ result }), error => ({ error })),
        nextDialog.then(() => ({ dialog: true })),
      ]);
      if (pendingDialog || outcome.dialog) return dialogState();
      if (outcome.error) throw outcome.error;
      return outcome.result;
    } finally {
      dialogWaiters.delete(notify);
    }
  }

  async function dispatch(action, args = {}) {
    if (action === 'dialog_respond') return answerDialog(args);
    if (action === 'close') {
      if (pendingDialog) expireDialog(pendingDialog);
      return command(action, args);
    }
    if (pendingDialog || inFlightAction) {
      if (action === 'state' || action === 'tab_list') return dialogState();
      throw dialogError('dialog_pending', 'answer the pending browser dialog first');
    }
    // These reads bypass commandTail, so they must not acquire mutation
    // ownership. Keep dialog-aware, epoch-stable reads without rejecting a
    // concurrent write merely because its metadata read is still in flight.
    if (action === 'state' || action === 'tab_list') return stateAfterDialog();
    const owner = { settled: false, hadDialog: false };
    const nextDialog = new Promise(resolve => { owner.notify = resolve; });
    inFlightAction = owner;
    owner.done = Promise.resolve().then(() => command(action, args)).then(
      result => ({ kind: 'done', result }),
      error => ({ kind: 'error', error }),
    );
    void owner.done.then(() => {
      owner.settled = true;
      if (inFlightAction === owner) inFlightAction = undefined;
      if (pendingDialog?.owner === owner && pendingDialog.expired) pendingDialog = undefined;
    });
    const outcome = await Promise.race([
      owner.done,
      nextDialog.then(() => ({ kind: 'dialog' })),
    ]);
    owner.notify = undefined;
    if (pendingDialog) {
      if (action === 'dom' || action === 'screenshot') {
        throw dialogError('dialog_pending', 'answer the pending browser dialog first');
      }
      return dialogState();
    }
    if (outcome.kind === 'error') {
      if (owner.hadDialog) {
        throw dialogError('browser_error', 'browser action failed after dialog');
      }
      throw outcome.error;
    }
    return outcome.result;
  }

  async function command(action, args = {}) {
    // A local AppKit resize can precede the next state poll. Reject stale
    // coordinates against the live CSS geometry before dispatching input.
    if (nativeViews.has(activeTab()?.page) && ['input', 'hover_at', 'drag_at', 'screenshot'].includes(action)) {
      await refreshNativeSize();
    }
    switch (action) {
      case 'state':
      case 'tab_list':
        return state();
      case 'tab_create':
        checkEpoch(args);
        if (tabs.length >= MAX_TABS) {
          const error = new Error('browser tab limit reached');
          error.code = 'invalid_request';
          throw error;
        }
        var targetUrl = args.url === undefined ? null : checkUrl(args.url);
        var previousActiveTabId = activeTabId;
        var createdPage = await runtime.createPage(api, false);
        adoptPage(createdPage);
        if (targetUrl) {
          try {
            await createdPage.goto(targetUrl, { waitUntil: 'domcontentloaded', timeout: 20_000 });
          } catch (error) {
            await createdPage.close().catch(() => {});
            const previousTab = tabs.find(tab => tab.id === previousActiveTabId);
            if (previousTab) activateTab(previousTab);
            throw error;
          }
        }
        return state();
      case 'tab_activate': {
        checkEpoch(args);
        const tabId = requireTabId(args.tab_id);
        const tab = tabs.find(tab => tab.id === tabId);
        if (!tab) {
          const error = new Error('browser tab not found');
          error.code = 'invalid_request';
          throw error;
        }
        activateTab(tab);
        return state();
      }
      case 'tab_close': {
        checkEpoch(args);
        const tabId = requireTabId(args.tab_id);
        const tab = tabs.find(tab => tab.id === tabId);
        if (!tab) {
          const error = new Error('browser tab not found');
          error.code = 'invalid_request';
          throw error;
        }
        await tab.page.close();
        return state();
      }
      case 'navigate':
        checkEpoch(args);
        var url = checkUrl(args.url);
        var createdFirstPage = !activeTab();
        var page = createdFirstPage ? await runtime.createPage(api, false) : requireActiveTab().page;
        if (createdFirstPage) adoptPage(page);
        try {
          await page.goto(url, { waitUntil: 'domcontentloaded', timeout: 20_000 });
        } catch (error) {
          if (createdFirstPage) await page.close().catch(() => {});
          throw error;
        }
        return state();
      case 'history':
        checkEpoch(args);
        page = requireActiveTab().page;
        if (args.direction === 'back') await page.goBack({ waitUntil: 'domcontentloaded', timeout: 20_000 });
        else if (args.direction === 'forward') await page.goForward({ waitUntil: 'domcontentloaded', timeout: 20_000 });
        else if (args.direction === 'reload') await page.reload({ waitUntil: 'domcontentloaded', timeout: 20_000 });
        else throw new Error('invalid history direction');
        return state();
      case 'viewport': {
        checkEpoch(args);
        const tab = requireActiveTab();
        const { width, height, device_scale_factor: density = 1 } = args;
        if (!Number.isInteger(width) || !Number.isInteger(height) ||
            width < 320 || width > 2048 || height < 240 || height > 2048 ||
            !Number.isFinite(density) || density < 1 || density > 2) {
          throw new Error('expected viewport 320..2048 by 240..2048 CSS pixels at 1..2x');
        }
        if (nativeViews.has(tab.page)) return state();
        const viewport = pageViewport(tab.page);
        const resized = viewport.width !== width || viewport.height !== height;
        if (resized || density !== tab.deviceScaleFactor) {
          const cdp = await tab.cdp;
          if (!cdp) throw new Error('browser viewport unavailable');
          checkEpoch(args);
          try {
            if (resized) {
              await tab.page.setViewportSize({ width, height });
              tab.deviceScaleFactor = 1;
            }
            if (density !== tab.deviceScaleFactor) {
              await cdp.send('Emulation.setDeviceMetricsOverride', {
                width, height, screenWidth: width, screenHeight: height,
                mobile: false, deviceScaleFactor: density,
              });
              tab.deviceScaleFactor = density;
            }
          } finally {
            // Fence old frames even if the second step failed after resize.
            advanceEpoch();
          }
        }
        return state();
      }
      case 'input':
        checkEpoch(args);
        page = requireActiveTab().page;
        if (args.kind === 'click') {
          await page.mouse.click(args.x, args.y, { button: args.button || 'left' });
        } else if (args.kind === 'scroll') {
          await page.mouse.move(args.x, args.y);
          await page.mouse.wheel(args.delta_x, args.delta_y);
        } else if (args.kind === 'type') {
          await page.keyboard.insertText(args.text);
        } else if (args.kind === 'key') {
          await page.keyboard.press(args.key);
        } else {
          throw new Error('invalid input kind');
        }
        return state();
      case 'dom': {
        if (TEST_DIALOG_READ_DELAY_MS) {
          await new Promise(resolve => setTimeout(resolve, TEST_DIALOG_READ_DELAY_MS));
        }
        return stableRead(async tab => {
          const page = tab.page;
          const snapshot = boundedUnicodeText(
            await page.ariaSnapshot({ mode: 'ai', depth: 12, timeout: 10_000 }), MAX_SNAPSHOT_CHARS);
          const html = boundedUnicodeText(await page.content(), MAX_HTML_CHARS);
          return {
            title: await page.title(),
            snapshot: snapshot.text,
            html: html.text,
            snapshot_truncated: snapshot.truncated,
            html_truncated: html.truncated,
          };
        });
      }
      case 'click_selector':
        checkEpoch(args);
        await withPinnedTarget(args, handle => handle.click({ timeout: 10_000 }));
        return state();
      case 'fill_selector':
        checkEpoch(args);
        await withPinnedTarget(args, handle => handle.fill(args.text, { timeout: 10_000 }));
        return state();
      case 'press_selector':
        checkEpoch(args);
        if (args.selector || args.target !== undefined) {
          await withPinnedTarget(args, handle => handle.press(args.key, { timeout: 10_000 }));
        } else {
          await requireActiveTab().page.keyboard.press(args.key);
        }
        return state();
      case 'select_option': {
        checkEpoch(args);
        const values = selectOptionArgs(args);
        try {
          const selectedValues = await withPinnedTarget(args, async handle => {
            const identity = await handle.evaluate(element => ({
              tag_name: element.tagName,
              multiple: element.multiple,
            }));
            if (identity.tag_name !== 'SELECT') {
              throw targetError('invalid_target', 'browser select target must be a native select element');
            }
            if (!identity.multiple && values.length > 1) {
              throw targetError('invalid_target', 'single-select target accepts exactly one value');
            }
            return handle.selectOption(values, { timeout: 10_000 });
          });
          return { ...await state(), selected_values: selectedValues };
        } catch (error) {
          if (['invalid_target', 'target_not_found', 'ambiguous_target', 'stale_epoch'].includes(error?.code)) {
            throw error;
          }
          // Playwright's call log can quote option values. Keep the failure
          // actionable without copying page data into the tool error.
          throw targetError('selection_failed', 'browser select option failed; refresh the page and retry');
        }
      }
      case 'download': {
        const deadlineAt = Date.now() + DOWNLOAD_ACTION_BUDGET_MS;
        try {
          return await boundedDownload(args, deadlineAt);
        } catch (error) {
          if (error?.code !== 'download_unverifiable' ||
              error.scriptFallbackEligible !== true || retireAfterReply) throw error;
          // Initial inspection failed before any private navigation or download
          // request. The Blob helper independently requires a unique non-link
          // target; a direct attempt that progressed past inspection never
          // authorizes a second click after a same-epoch DOM replacement.
          return boundedScriptBlobDownload(args, deadlineAt);
        }
      }
      case 'set_file_input': {
        checkEpoch(args);
        const file = fileInputArgs(args);
        try {
          await withPinnedTarget(args, async handle => {
            const isFileInput = await handle.evaluate(element =>
              element instanceof HTMLInputElement && element.type === 'file');
            if (!isFileInput) {
              throw targetError('invalid_target', 'browser target must be a file input');
            }
            await handle.setInputFiles(file, { timeout: 10_000 });
          });
          return state();
        } catch (error) {
          if (['invalid_request', 'invalid_target', 'stale_epoch'].includes(error?.code)) throw error;
          // Playwright errors may quote the filename or page content.
          throw targetError('file_input_failed', 'browser file input failed; refresh the page and retry');
        }
      }
      case 'hover_selector': {
        const deadlineAt = Date.now() + POINTER_ACTION_BUDGET_MS;
        checkEpoch(args);
        page = requireActiveTab().page;
        await hoverWithNavigation(page, args.expected_epoch,
          navigation => withPinnedTarget(args, async handle => {
            if (navigation.started) return;
            await handle.scrollIntoViewIfNeeded({ timeout: pointerTimeout(deadlineAt) });
            // The scroll handler may start a navigation while the old document
            // still owns the epoch. Never let hover's own scrolling hide that gap.
            await new Promise(resolve => setTimeout(resolve, 50));
            if (navigation.started) return;
            if (args.expected_epoch !== epoch) throw staleEpochError();
            await handle.hover({ scroll: 'none', timeout: pointerTimeout(deadlineAt) });
          }, deadlineAt), deadlineAt);
        return state();
      }
      case 'hover_at': {
        const deadlineAt = Date.now() + POINTER_ACTION_BUDGET_MS;
        checkEpoch(args);
        page = requireActiveTab().page;
        const hoverPoint = pointerPoint(args, 'x', 'y', page);
        checkEpoch(args);
        await hoverWithNavigation(page, args.expected_epoch,
          () => page.mouse.move(hoverPoint.x, hoverPoint.y), deadlineAt);
        return state();
      }
      case 'drag_selector': {
        const deadlineAt = Date.now() + POINTER_ACTION_BUDGET_MS;
        checkEpoch(args);
        page = requireActiveTab().page;
        const sourceSelector = pointerSelector(args.source_selector);
        const targetSelector = pointerSelector(args.target_selector);
        const navigation = await observeActionNavigation(page, deadlineAt);
        try {
          checkEpoch(args);
          try {
            await withPinnedTarget({ selector: sourceSelector, expected_epoch: args.expected_epoch }, async source => {
              await withPinnedTarget({ selector: targetSelector, expected_epoch: args.expected_epoch }, async destination => {
                await source.scrollIntoViewIfNeeded({ timeout: pointerTimeout(deadlineAt) });
                // A page scroll handler can start navigation before the first
                // mouse event, while the old document still owns the epoch.
                await new Promise(resolve => setTimeout(resolve, 50));
                if (navigation.started || args.expected_epoch !== epoch) return;
                const from = await source.boundingBox();
                const to = await destination.boundingBox();
                if (!from || !to) throw targetError('target_not_found', 'browser drag target is detached');
                const start = pointerPoint({ x: from.x + from.width / 2, y: from.y + from.height / 2 }, 'x', 'y', page);
                const viewport = pageViewport(page);
                const targetX = to.x + to.width / 2;
                const targetY = to.y + to.height / 2;
                const targetVisible = targetX >= 0 && targetY >= 0 &&
                  targetX < viewport.width && targetY < viewport.height;
                const end = targetVisible
                  ? pointerPoint({ x: targetX, y: targetY }, 'x', 'y', page)
                  : async () => {
                    // Begin the drag on the visible source before scrolling a distant
                    // destination into view; both elements need not fit together.
                    await destination.scrollIntoViewIfNeeded({ timeout: pointerTimeout(deadlineAt) });
                    const box = await destination.boundingBox();
                    if (!box) throw targetError('target_not_found', 'browser drag target is detached');
                    return pointerPoint({ x: box.x + box.width / 2, y: box.y + box.height / 2 }, 'x', 'y', page);
                  };
                checkEpoch(args);
                await dragBetween(page, start, end, args.expected_epoch, 'left', deadlineAt, navigation,
                  (kind, point) => assertDragPoint(kind === 'source' ? source : destination, point, deadlineAt,
                    kind === 'source'));
              }, deadlineAt);
            }, deadlineAt);
          } catch (error) {
            if (error?.code === 'navigation_timeout' ||
                (!navigation.started && args.expected_epoch === epoch)) throw error;
          }
          await navigation.finish();
          return state();
        } finally {
          navigation.dispose();
        }
      }
      case 'drag_at': {
        const deadlineAt = Date.now() + POINTER_ACTION_BUDGET_MS;
        checkEpoch(args);
        page = requireActiveTab().page;
        const from = pointerPoint(args, 'x', 'y', page);
        const to = pointerPoint(args, 'to_x', 'to_y', page);
        const button = pointerButton(args.button);
        checkEpoch(args);
        await dragBetween(page, from, to, args.expected_epoch, button, deadlineAt);
        return state();
      }
      case 'screenshot': {
        if (TEST_DIALOG_READ_DELAY_MS) {
          await new Promise(resolve => setTimeout(resolve, TEST_DIALOG_READ_DELAY_MS));
        }
        return stableRead(async tab => {
          const page = tab.page;
          const viewport = pageViewport(page);
          const data = await captureStill(tab, false, 10_000);
          return { viewport, mime_type: 'image/jpeg', data: data.toString('base64') };
        });
      }
      case 'eval':
        return evalInActivePage(args);
      case 'close':
        await closeScope();
        return { closed: true };
      default:
        throw new Error(`unknown browser action: ${action}`);
    }
  }


  function closeScope() {
    if (scopeClose) return scopeClose;
    // Revoke events/queued work before awaiting page close. The shared context
    // and account data are not owned by this chat and must remain alive.
    shuttingDown = true;
    closing = true;
    clearTimeout(nativeFrameTimer);
    clearCaptureTimer();
    captureGeneration++;
    desiredCapture = undefined;
    activeCapture = undefined;
    if (pendingDialog) expireDialog(pendingDialog);
    activeDownloadAttempt?.download?.cancel().catch(() => {});
    scopeClose = (async () => {
      const results = await Promise.allSettled([...ownedPages].map(page => page.close()));
      const failure = results.find(result => result.status === 'rejected');
      if (profileMode === 'clean') await context.close();
      if (failure) throw failure.reason;
      await sweepOrphanDownloads();
      // Keep scratch until the whole browser's close is confirmed. Page close
      // and a cancellation reply alone do not prove every native file writer
      // has stopped; another chat still legitimately owns this browser.
    })();
    return scopeClose;
  }

  async function invoke(action, args) {
    runtime.assertRunning();
    if (shuttingDown) throw runtime.error('browser_scope_closed', 'browser scope closed');
    if (action === 'frame_request') {
      // Native rendering needs no JPEGs. A remote /frame request enables
      // capture long enough to cover a full long-poll and a renewal.
      const start = !nativeFrameTimer;
      clearTimeout(nativeFrameTimer);
      nativeFrameTimer = setTimeout(() => {
        nativeFrameTimer = undefined;
        if (!shuttingDown && nativeViews.has(activeTab()?.page)) {
          scheduleCapture();
          emit({ event: 'frame_reset', active_tab_id: activeTabId, page_epoch: epoch });
        }
      }, 30000);
      nativeFrameTimer.unref();
      if (start && nativeViews.has(activeTab()?.page)) scheduleCapture();
      return {};
    }
    const run = async () => {
      runtime.assertRunning();
      if (shuttingDown) throw runtime.error('browser_scope_closed', 'browser scope closed');
      const result = action === 'download'
        ? await runtime.withDownload(api, () => dispatch(action, args))
        : await dispatch(action, args);
      return { ...result, profile_mode: profileMode, storage_shared: profileMode === 'shared' };
    };
    // Dialog responses/state must reach a pending action instead of queuing
    // behind it. Mutations remain serialized within this chat only.
    if (['state', 'tab_list', 'dialog_respond'].includes(action)) return run();
    if (queuedCommands >= 8) throw runtime.error('browser_scope_busy', 'browser scope queue full');
    queuedCommands++;
    const result = commandTail.then(run);
    commandTail = result.catch(() => {});
    try { return await result; } finally { queuedCommands--; }
  }

  const api = { id, generation, profileMode, context, downloadDir, downloadContextId,
    ownedPages, invoke, close: closeScope, adoptPage, onDownloadWillBegin, onDownloadProgress,
    isClosed: () => shuttingDown, markTransient: page => transientPages.add(page) };
  return api;
}

// The private stdio v2 protocol multiplexes chat owners; it is not a public
// authentication channel. Rust binds opaque scope handles to canonical chats.
function createHostRuntime({ browser, sharedContext, downloadCdp, contextOptions, cleanOnly = false, native = null }) {
  const hostGeneration = randomBytes(12).toString('hex');
  const instanceId = randomBytes(12).toString('hex');
  const entries = new Map();
  const spentGenerations = new Set();
  const pageOwners = new WeakMap();
  const allPages = new Set();
  const pendingCreations = new Map();
  const downloadOwners = new Map();
  let pageCreation = Promise.resolve();
  let contextCreation = Promise.resolve();
  let activeDownloadScope;
  let stopping = false;
  const error = (code, message) => Object.assign(new Error(message), { code });
  const validHandle = value => typeof value === 'string' && /^[a-f0-9]{24}$/.test(value);
  const scopeKey = request => `${request.scope_id}:${request.scope_generation}`;
  const scopeMatches = (scope, request) => scope.id === request.scope_id && scope.generation === request.scope_generation;
  const closed = () => error('browser_scope_closed', 'browser scope closed or generation retired');
  function assertRunning() {
    if (stopping) throw error('browser_unavailable', 'browser runtime stopping');
  }
  function emitScope(scope, message) {
    const entry = entries.get(scope.id);
    if (stopping || entry?.scope !== scope || entry.closing || scope.isClosed()) return;
    emit({ ...message, version: 2, host_generation: hostGeneration,
      scope_id: scope.id, scope_generation: scope.generation });
  }
  function recordPage(scope, page, privatePage) {
    const known = pageOwners.get(page);
    if (known) {
      if (known.scope !== scope || known.privatePage !== privatePage) throw error('browser_page_owner_conflict', 'page owner conflict');
      return;
    }
    if (scope.isClosed() || stopping || allPages.size >= 32) {
      void page.close().catch(() => {});
      throw error('browser_scope_busy', 'browser page capacity unavailable');
    }
    pageOwners.set(page, { scope, privatePage });
    allPages.add(page); scope.ownedPages.add(page);
    if (privatePage) scope.markTransient(page);
    page.once('close', () => { allPages.delete(page); scope.ownedPages.delete(page); pageOwners.delete(page); });
  }
  async function routePopup(page) {
    try {
      if (pageOwners.has(page)) return;
      const opener = await page.opener();
      const owner = opener && pageOwners.get(opener);
      if (!owner || owner.privatePage || owner.scope.isClosed() || stopping) {
        await page.close(); return;
      }
      owner.scope.adoptPage(page);
    } catch { await page.close().catch(() => {}); }
  }
  function watchContext(ownedContext) {
    ownedContext.on('page', page => {
      if (pageOwners.has(page)) return;
      const pending = pendingCreations.get(ownedContext);
      if (pending) { pending.observed.add(page); return; }
      void routePopup(page);
    });
  }
  if (!native) watchContext(sharedContext);
  function createPage(scope, privatePage) {
    const result = pageCreation.then(async () => {
      if (scope.isClosed() || stopping) throw closed();
      if (allPages.size >= 32) throw error('browser_scope_busy', 'browser page capacity unavailable');
      const pending = { observed: new Set() };
      pendingCreations.set(scope.context, pending);
      let created;
      try {
        created = await scope.context.newPage();
        if (scope.isClosed() || stopping) { await created.close(); throw closed(); }
        recordPage(scope, created, privatePage);
        return created;
      } finally {
        pendingCreations.delete(scope.context);
        // A concurrent popup must inherit its actual opener, never the chat
        // whose newPage promise happened to be in flight.
        for (const page of pending.observed) if (page !== created) void routePopup(page);
      }
    });
    pageCreation = result.catch(() => {});
    return result;
  }
  async function withDownload(scope, operation) {
    // Browser.setDownloadBehavior is context-wide. Only this bounded operation
    // is globally arbitrated; other chat page commands remain independent.
    if (activeDownloadScope) throw error('browser_download_busy', 'another download is active');
    if (scope.isClosed() || stopping) throw closed();
    activeDownloadScope = scope;
    if (native) {
      try { return await operation(); }
      finally { activeDownloadScope = undefined; }
    }
    try {
      await downloadCdp.send('Browser.setDownloadBehavior', {
        behavior: 'allowAndName', downloadPath: scope.downloadDir, eventsEnabled: true,
        ...(scope.downloadContextId ? { browserContextId: scope.downloadContextId } : {}),
      });
      return await operation();
    } finally {
      try {
        await downloadCdp.send('Browser.setDownloadBehavior', { behavior: 'deny', eventsEnabled: true,
          ...(scope.downloadContextId ? { browserContextId: scope.downloadContextId } : {}) });
      } catch {
        // A rejected policy restore leaves this context's write destination
        // unknown. Do not reuse the browser behind a released busy flag.
        stopping = true;
        retireAfterReply = true;
        throw error('browser_unavailable', 'browser download policy restoration unconfirmed');
      } finally { activeDownloadScope = undefined; }
    }
  }
  downloadCdp?.on('Browser.downloadWillBegin', event => {
    if (!activeDownloadScope) {
      void downloadCdp.send('Browser.cancelDownload', { guid: event.guid }).catch(() => {});
      return;
    }
    downloadOwners.set(event.guid, activeDownloadScope);
    activeDownloadScope.onDownloadWillBegin(event);
  });
  downloadCdp?.on('Browser.downloadProgress', event => {
    const owner = downloadOwners.get(event.guid);
    if (owner) owner.onDownloadProgress(event);
    if (event.state !== 'inProgress') downloadOwners.delete(event.guid);
  });
  async function makeScope(request, profileMode) {
    let ownedContext = sharedContext;
    let contextId = downloadContextId;
    if (native) {
      ownedContext = native.createContext(profileMode);
    } else if (profileMode === 'clean') {
      const makeContext = contextCreation.then(async () => {
        const before = new Set((await downloadCdp.send('Target.getBrowserContexts')).browserContextIds);
        const clean = await browser.newContext(contextOptions);
        try {
          await configureContext(clean);
          const added = (await downloadCdp.send('Target.getBrowserContexts')).browserContextIds.filter(id => !before.has(id));
          if (added.length !== 1) throw error('browser_context_unavailable', 'clean context identity unavailable');
          watchContext(clean);
          await downloadCdp.send('Browser.setDownloadBehavior', { behavior: 'deny', eventsEnabled: true, browserContextId: added[0] });
          return { clean, contextId: added[0] };
        } catch (failure) { await clean.close().catch(() => {}); throw failure; }
      });
      contextCreation = makeContext.catch(() => {});
      const created = await makeContext;
      ownedContext = created.clean; contextId = created.contextId;
    }
    let scratch;
    try {
      scratch = await fs.mkdtemp(path.join(downloadDir, 'chat-'));
      return createChatScope({ id: request.scope_id, generation: request.scope_generation,
        profileMode, context: ownedContext, downloadContextId: contextId, downloadDir: scratch, runtime });
    } catch (failure) {
      if (profileMode === 'clean') await ownedContext.close().catch(() => {});
      if (scratch) await fs.rm(scratch, { recursive: true, force: true });
      throw failure;
    }
  }
  async function open(request) {
    const args = request.args || {};
    if (typeof args !== 'object' || Array.isArray(args) || Object.keys(args).some(key => key !== 'profile_mode') ||
        args.profile_mode !== undefined && !['shared', 'clean'].includes(args.profile_mode)) {
      throw error('invalid_request', 'profile_mode must be shared or clean');
    }
    let entry = entries.get(request.scope_id);
    if (entry) {
      if (entry.generation !== request.scope_generation || entry.closing) throw closed();
      if (args.profile_mode !== undefined && entry.profileMode !== args.profile_mode) {
        throw error('browser_profile_mode_conflict', 'close this chat browser before changing profile mode');
      }
      return entry.promise;
    }
    if ((cleanOnly || ISOLATED) && args.profile_mode !== 'clean') {
      throw storageUnavailable('browser_shared_profile_unsupported');
    }
    if (spentGenerations.has(scopeKey(request))) throw closed();
    if (entries.size >= 16 || spentGenerations.size >= 1024) throw error('browser_scope_busy', 'browser scope capacity unavailable');
    entry = { generation: request.scope_generation, profileMode: args.profile_mode || 'shared', closing: false };
    entries.set(request.scope_id, entry);
    entry.promise = makeScope(request, entry.profileMode).then(async scope => {
      entry.scope = scope;
      if (entry.closing || stopping) { await scope.close(); throw closed(); }
      return scope;
    }).catch(failure => {
      if (entries.get(request.scope_id) === entry) entries.delete(request.scope_id);
      spentGenerations.add(scopeKey(request));
      throw failure;
    });
    return entry.promise;
  }
  async function closeEntry(request) {
    const entry = entries.get(request.scope_id);
    if (!entry || entry.generation !== request.scope_generation) throw closed();
    if (entry.close) return entry.close;
    entry.closing = true;
    spentGenerations.add(scopeKey(request));
    entry.close = (async () => {
      let scope;
      try { scope = await entry.promise; }
      catch (failure) { if (failure.code === 'browser_scope_closed') return { closed: true }; throw failure; }
      await scope.close();
      if (entries.get(request.scope_id) === entry) entries.delete(request.scope_id);
      return { closed: true };
    })().catch(failure => { retireAfterReply = true; throw failure; });
    return entry.close;
  }
  async function handle(request) {
    if (request.action === 'runtime_state') return { protocol_version: 2, host_generation: hostGeneration,
      browser_instance_id: instanceId, scope_count: entries.size,
      ...(ISOLATED ? { instance: 'isolated' } : {}),
      profile_modes: cleanOnly || ISOLATED ? ['clean'] : ['shared', 'clean'],
      storage_boundary: cleanOnly ? { provider: 'ephemeral_clean_v1', persistent: false } :
        hostStorageSettings ? { provider: 'mac_apfs_fixed_v1', image_bytes: IMAGE_BYTES,
          quota_bytes: QUOTA_BYTES, native_root_tracking: 1, native_group: 'host_inherited_v1' } : null };
    if (stopping) throw error('browser_unavailable', 'browser runtime stopping');
    if (request.version !== 2 || request.host_generation !== hostGeneration ||
        !validHandle(request.scope_id) || !validHandle(request.scope_generation)) {
      throw error('browser_scope_closed', 'invalid or stale browser owner');
    }
    if (request.action === 'scope_close' || request.action === 'close') return closeEntry(request);
    if (request.action === 'scope_open') return (await open(request)).invoke('state', {});
    const entry = entries.get(request.scope_id);
    if (!entry || entry.closing || !scopeMatches({ id: request.scope_id, generation: entry.generation }, request)) throw closed();
    const scope = await entry.promise;
    return scope.invoke(request.action, request.args || {});
  }
  async function closeScopes() {
    stopping = true;
    const results = await Promise.allSettled([...entries].map(async ([id, entry]) => {
      if (entry.close) return entry.close;
      entry.closing = true;
      spentGenerations.add(`${id}:${entry.generation}`);
      const scope = await entry.promise;
      return scope.close();
    }));
    native?.close();
    const failure = results.find(result => result.status === 'rejected' && result.reason?.code !== 'browser_scope_closed');
    if (failure) throw failure.reason;
  }
  const runtime = { browser, downloadCdp, handle, closeScopes, error, createPage, recordPage,
    withDownload, emitScope, assertRunning, generation: hostGeneration };
  return runtime;
}

async function configureContext(ownedContext) {
  await ownedContext.addInitScript(installEvalHelper, EVAL_HELPER_KEY);
  await ownedContext.addInitScript(installScriptBlobCapture, { key: SCRIPT_BLOB_KEY, secret: SCRIPT_BLOB_SECRET });
  await ownedContext.addInitScript(installDownloadLinkInspector, { key: DOWNLOAD_LINK_KEY, secret: DOWNLOAD_LINK_SECRET });
  await ownedContext.route('**/*', route => {
    if (route.request().isNavigationRequest()) {
      try { checkUrl(route.request().url()); } catch { return route.abort('blockedbyclient'); }
    }
    return route.continue();
  });
}

function encodeHostLine(message) {
  const line = JSON.stringify(message) + '\n';
  if (Buffer.byteLength(line) <= MAX_HOST_LINE_BYTES) return line;
  // Even a bounded JPEG can overflow the shared pipe when stableRead adds
  // a long page URL. Keep the request identity so only this operation fails.
  if (message.event) return null;
  const failure = replyEnvelope(message, {
    ok: false, code: 'browser_error', error: 'browser response too large',
  }, message.version === 2, message.host_generation);
  const fallback = JSON.stringify(failure) + '\n';
  if (Buffer.byteLength(fallback) > MAX_HOST_LINE_BYTES) throw new Error('invalid browser reply envelope');
  return fallback;
}

function emit(message) {
  if (closing) return;
  const line = encodeHostLine(message);
  if (line) process.stdout.write(line);
}

function replyEnvelope(request, payload, v2, hostGeneration) {
  // Keep internal capacity subtypes while emitting the canonical v2 busy code
  // already mapped by the native client to HTTP 503 browser_busy.
  const response = v2 && payload.ok === false &&
    ['browser_download_busy', 'browser_scope_busy'].includes(payload.code)
    ? { ...payload, code: 'browser_busy' } : payload;
  return { id: Number.isSafeInteger(request?.id) ? request.id : null, ...response,
    ...(v2 ? { version: 2, host_generation: hostGeneration,
      scope_id: request?.scope_id, scope_generation: request?.scope_generation } : {}) };
}

function isScopeCleanup(request, hostGeneration) {
  return request?.action === 'scope_close' && request.host_generation === hostGeneration &&
    typeof request.scope_id === 'string' && /^[0-9a-f]{24}$/.test(request.scope_id) &&
    typeof request.scope_generation === 'string' && /^[0-9a-f]{24}$/.test(request.scope_generation);
}

function createRequestBudget() {
  let total = 0; let ordinary = 0;
  return {
    acquire(cleanup) {
      // Reserve one cleanup slot per admitted chat. Cancelled read waiters can
      // leave native work pending, so this bound also lives in the actual host.
      if (total >= 64 || !cleanup && ordinary >= 48) {
        throw Object.assign(new Error('browser request capacity unavailable'), { code: 'browser_busy' });
      }
      total++; if (!cleanup) ordinary++;
      let released = false;
      return () => {
        if (released) return;
        released = true; total--; if (!cleanup) ordinary--;
      };
    },
  };
}

function closeHost() {
  if (hostClose) return hostClose;
  shuttingDown = true;
  hostClose = finishCloseHost();
  return hostClose;
}

async function finishCloseHost() {
  clearTimeout(profileTimer);
  clearInterval(profileInterval);
  let checkpointError;
  // Stop document timers/network writers before taking the final snapshot.
  // Do not run beforeunload handlers or enqueue a close behind a hung action.
  try {
    if (hostRuntime) await hostRuntime.closeScopes();
    if (context) await Promise.all(context.pages().map(page => page.close()));
  } catch (error) { checkpointError = error; }
  try { await checkpointProfile(); } catch (error) { checkpointError = error; }
  let writerCloseError;
  try { await context?.close(); } catch (error) { writerCloseError = error; }
  try { await browser?.close(); } catch (error) { writerCloseError ||= error; }
  try { await nativeRoots?.waitClosed(); } catch (error) { writerCloseError ||= error; }
  // A rejected close is not evidence that the writer stopped. Preserve the
  // scratch and do not publish browserClosed; the native owner must retain its
  // resources until the independent writer domain is actually confirmed.
  if (writerCloseError) {
    nativeRoots?.stopCapturedRoots?.();
    throw writerCloseError;
  }
  browserClosed = true;
  downloadCdp = undefined;
  downloadContextId = undefined;
  if (retireAfterReply && TEST_RETIRE_CLOSE_DELAY_MS) {
    await new Promise(resolve => setTimeout(resolve, TEST_RETIRE_CLOSE_DELAY_MS));
  }
  if (downloadDir && !retireAfterReply) {
    await fs.rm(downloadDir, { recursive: true, force: true }).catch(() => {});
    downloadDir = undefined;
  }
  if (checkpointError) throw checkpointError;
}

function recordClosedLaunch(control, generation) {
  const marker = path.join(control, '.bamboo-profile-launch-active-v1');
  const launch = `BAMBOO_BROWSER_LAUNCH_V1\n${generation}\n`;
  const closed = Buffer.from(`BAMBOO_BROWSER_CLOSED_V1\n${process.pid}\n`);
  const descriptor = nativeFs.openSync(marker, fsConstants.O_RDWR |
    fsConstants.O_NOFOLLOW | fsConstants.O_NONBLOCK);
  try {
    const stat = nativeFs.fstatSync(descriptor);
    assert.ok(stat.isFile() && stat.uid === process.getuid() && stat.nlink === 1 &&
      (stat.mode & 0o777) === 0o600 && stat.size === launch.length);
    const bytes = Buffer.alloc(launch.length);
    assert.equal(nativeFs.readSync(descriptor, bytes, 0, bytes.length, 0), bytes.length);
    assert.equal(bytes.toString('utf8'), launch);
    assert.equal(nativeFs.writeSync(descriptor, closed, 0, closed.length, bytes.length), closed.length);
    nativeFs.fsyncSync(descriptor);
  } finally {
    nativeFs.closeSync(descriptor);
  }
}

async function launchHeadlessRuntime(managedGroup) {
  // Keep native admission and writer tracking, but never open an account
  // profile or import credentials in the isolated process.
  const sessionCookies = ISOLATED ? [] : await readProfile();
  // Chromium caps screencasts at the compositor density, independently of
  // the per-tab emulated DPR. Bound the encoded size separately for each tab.
  const launchOptions = { headless: true, downloadsPath: downloadDir,
    args: ['--force-device-scale-factor=2'],
    ...(process.env.BAMBOO_BROWSER_EXECUTABLE ? { executablePath: process.env.BAMBOO_BROWSER_EXECUTABLE } : {}) };
  const contextOptions = { viewport: { width: 1000, height: 720 }, deviceScaleFactor: 1,
    acceptDownloads: true, serviceWorkers: 'block' };
  nativeRoots = createNativeRootTracker(require('node:child_process'), profileDirectory, { managedGroup });
  if (profileDirectory) {
    context = await nativeRoots.launch(() => {
      const { chromium } = require('playwright-core');
      return chromium.launchPersistentContext(profileDirectory, { ...launchOptions, ...contextOptions });
    });
    browser = context.browser();
    if (!browser) throw profileError();
    if (sessionCookies.length) await context.addCookies(sessionCookies);
    for (const page of context.pages()) await page.close();
    await checkpointProfile();
    context.on('response', scheduleProfileCheckpoint);
    profileInterval = setInterval(scheduleProfileCheckpoint, 5000); profileInterval.unref();
  } else {
    // Standalone hosts and the explicit Linux/Windows clean-only provider use
    // Playwright's temporary profile. They never import the account context.
    browser = await nativeRoots.launch(() => {
      const { chromium } = require('playwright-core');
      return chromium.launch(launchOptions);
    });
    context = await browser.newContext(contextOptions);
  }
  await configureContext(context);
  downloadCdp = await browser.newBrowserCDPSession();
  const ids = (await downloadCdp.send('Target.getBrowserContexts')).browserContextIds;
  downloadContextId = profileDirectory ? undefined : ids[0];
  if (!profileDirectory && ids.length !== 1) throw profileError();
  await downloadCdp.send('Browser.setDownloadBehavior', { behavior: 'deny', eventsEnabled: true,
    ...(downloadContextId ? { browserContextId: downloadContextId } : {}) });
  return createHostRuntime({ browser, sharedContext: context, downloadCdp, contextOptions,
    cleanOnly: hostStorageSettings?.cleanOnly === true });
}

async function main() {
  const admission = await prepareNativeLaunch();
  hostStorageSettings = productionStorageSettings(admission?.environment || process.env);
  if (hostStorageSettings) process.chdir(hostStorageSettings.scratch);
  const downloadRoot = process.env.BAMBOO_BROWSER_DOWNLOAD_ROOT || os.tmpdir();
  downloadDir = await fs.mkdtemp(path.join(downloadRoot, 'bamboo-browser-download-'));
  const nativeBridge = nativeBrowserBridge();
  if (ISOLATED && nativeBridge) {
    throw storageUnavailable('browser_isolation_unsupported');
  }
  const managedGroup = hostStorageSettings && !hostStorageSettings.cleanOnly ? verifyOwnedHostGroup() : false;
  // Native mode owns all views, including clean chats. It never starts a
  // fallback Chromium, opens its profile or acquires a browser-wide debugger.
  hostRuntime = nativeBridge
    ? createHostRuntime({ native: nativeBridge })
    : await launchHeadlessRuntime(managedGroup);
  const v2 = process.env.BAMBOO_BROWSER_HOST_PROTOCOL === '2';
  const legacy = { scope_id: '0'.repeat(24), scope_generation: '0'.repeat(24), host_generation: hostRuntime.generation, version: 2 };
  if (!v2) await hostRuntime.handle({ ...legacy, action: 'scope_open', args: {} });
  const lines = admission?.lines || readline.createInterface({ input: process.stdin, crlfDelay: Infinity });
  const requests = admission?.requests || lines[Symbol.asyncIterator]();
  const pending = new Set();
  const budget = createRequestBudget();
  let lastRequestId = 0;
  const disconnected = () => {
    lines.close(); process.stdin.pause(); closing = true;
    void closeHost().catch(() => { process.exitCode = 1; });
  };
  process.stdin.once('end', disconnected);
  process.stdout.on('error', error => { if (error.code !== 'EPIPE') process.exitCode = 1; disconnected(); });
  async function answer(request) {
    try {
      if (profileFailure) throw profileFailure;
      const owned = v2 ? request : { ...request, ...legacy };
      const result = await hostRuntime.handle(owned);
      if (!v2 || result.profile_mode === 'shared') await checkpointProfile();
      emit(replyEnvelope(request, { ok: true, result }, v2, hostRuntime.generation));
    } catch (error) {
      emit(replyEnvelope(request, { ok: false, code: error.code || 'browser_error',
        error: String(error.message || error) }, v2, hostRuntime.generation));
    }
  }
  for await (const line of requests) {
    if (shuttingDown) break;
    let request;
    let envelopeValid = false;
    let release;
    try {
      if (Buffer.byteLength(line) > MAX_HOST_LINE_BYTES) throw new Error('browser request too large');
      request = JSON.parse(line);
      if (!Number.isSafeInteger(request.id) || request.id <= lastRequestId ||
          typeof request.action !== 'string' || v2 && request.version !== 2) throw new Error('invalid browser request envelope');
      lastRequestId = request.id;
      envelopeValid = true;
      release = budget.acquire(v2 && isScopeCleanup(request, hostRuntime.generation));
    } catch (error) {
      emit(replyEnvelope(request, { ok: false, code: error.code || 'invalid_request', error: error.message }, v2, hostRuntime.generation));
      if (v2 && !envelopeValid) {
        // An unbindable/replayed internal frame is a protocol failure, not a
        // request that can safely be left waiting behind an anonymous error.
        retireAfterReply = true;
        process.exitCode = 1;
        disconnected();
        break;
      }
      continue;
    }
    const work = answer(request); pending.add(work);
    void work.finally(() => {
      pending.delete(work);
      release();
      if (retireAfterReply) { process.exitCode = 1; disconnected(); }
    });
    if (!v2) {
      await work;
      if (request.action === 'close') break;
    }
    if (retireAfterReply) break;
  }
  closing = true;
  shuttingDown = true;
  lines.close(); process.stdin.pause();
  if (retireAfterReply) {
    // Never keep a timed-out Chromium transfer alive for the next request.
    // Native forced retirement must quarantine the unconfirmed writer domain.
    await Promise.race([closeHost(), new Promise(resolve => setTimeout(resolve, 250))]);
    process.exit(1);
  }
  await closeHost();
  await Promise.allSettled([...pending]);
  if (managedGroup && !retireAfterReply && !process.exitCode &&
      process.env.BAMBOO_BROWSER_PERSIST_CLOSE_V1 === '1') {
    // Bamboo can die before it waits for this host. Record the completed close
    // in the same launch fence, so the next owner can finish the group check.
    recordClosedLaunch(hostStorageSettings.control, admission.environment.BAMBOO_BROWSER_STORAGE_GENERATION);
  }
}

if (require.main === module) {
  const arguments_ = process.argv.slice(2);
  if (arguments_.length) {
    // Native reset uses this read-only helper under its exclusive stable gate.
    // It neither imports Playwright nor creates/mounts/erases storage. Its JSON
    // is not an erasure grant; the native owner still holds and verifies paths.
    try {
      assert.equal(arguments_.length, 2);
      assert.ok(['--storage-inspect-v1', '--storage-reset-inspect-v1', '--storage-prepare-inspect-v1',
        '--storage-backing-inspect-v1'].includes(arguments_[0]));
      assert.equal(process.platform, 'darwin');
      const plan = macSharedStoragePlan(arguments_[1]);
      if (arguments_[0] === '--storage-backing-inspect-v1') {
        process.stdout.write(JSON.stringify(inspectMacStorageBacking(plan)) + '\n');
      } else {
      const result = arguments_[0] === '--storage-prepare-inspect-v1' ? inspectMacStorageForPreparation(plan) :
        arguments_[0] === '--storage-reset-inspect-v1' ?
        inspectMacStorageForReset(plan) : inspectMacSharedStorage(plan);
      const receipt = { kind: result.validation.kind,
        volumeUuid: result.validation.volumeUuid, imageBytes: IMAGE_BYTES, quotaBytes: QUOTA_BYTES,
        mountDevice: result.observation.mount.device, imageDevice: result.observation.image.device };
      if (arguments_[0] === '--storage-prepare-inspect-v1') {
        receipt.mountMode = result.observation.mount.mode & 0o777;
        receipt.pathsComplete = Object.values(result.observation.paths).every(value => value !== null);
        receipt.pathsAbsent = Object.values(result.observation.paths).every(value => value === null);
      }
      process.stdout.write(JSON.stringify(receipt) + '\n');
      }
    } catch (error) {
      process.stderr.write('browser storage inspection unavailable\n');
      process.exitCode = 2;
      // Private failure codes consumed by storage/reset.rs. No receipt or OS
      // message may escape on failure, including paths embedded in errors.
      if (arguments_[0] === '--storage-backing-inspect-v1') {
        if (error?.code === 'ETIMEDOUT') process.exitCode = 75;
        if (error instanceof UnmountedBackingError) process.exitCode = 76;
      }
    }
  } else main().catch(async error => {
    process.stderr.write(`browser host failed: ${error.message || error}\n`);
    process.exitCode = 1;
    await closeHost().catch(() => {});
  });
} else {
  module.exports = { matchesCastSize, encodeHostLine, installScriptBlobCapture, installDownloadLinkInspector, boundedUnicodeText,
    IMAGE_BYTES, QUOTA_BYTES, ACCOUNT_KEY, macSharedStoragePlan,
    validateMacStorageObservation, inspectMacSharedStorage,
    validateMacStorageResetObservation, inspectMacStorageForReset,
    validateMacStoragePreparationObservation, inspectMacStorageForPreparation, inspectMacStorageBacking };
}
