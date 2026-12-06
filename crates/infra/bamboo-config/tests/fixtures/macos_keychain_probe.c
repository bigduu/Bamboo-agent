#include <Security/Security.h>
#include <errno.h>
#include <stdbool.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/stat.h>
#include <unistd.h>

// This executable is compiled by the diagnostic test. Its namespace, record
// and database name are reserved for the disposable fixture.
#define DIRECTORY_ID "36420000-0000-4000-8000-000000000001"
#define OTHER_DIRECTORY_ID "36420000-0000-4000-8000-000000000002"
#define GENERATION_ID "36420000-0000-4000-8000-000000000003"
#define OTHER_GENERATION_ID "36420000-0000-4000-8000-000000000004"

static const char name[] = "bamboo-master-key-fixture.keychain-db";
static const char passphrase[] = "Bamboo disposable probe passphrase";
static const char service[] = "io.github.bigduu.bamboo.keychain-probe.v1";
static const char selected[] = DIRECTORY_ID "/" GENERATION_ID;
static const char wrong_directory[] = OTHER_DIRECTORY_ID "/" GENERATION_ID;
static const char wrong_generation[] = DIRECTORY_ID "/" OTHER_GENERATION_ID;
// The fixture key is the synthetic sequence [42; 32].
static const char record[] = "v1:" DIRECTORY_ID ":" GENERATION_ID
    ":KioqKioqKioqKioqKioqKioqKioqKioqKioqKioqKio=";

static void require(bool condition, const char *message) {
    if (!condition) {
        fprintf(stderr, "%s\n", message);
        exit(1);
    }
}

static void checked(OSStatus status, const char *operation) {
    if (status != errSecSuccess) {
        fprintf(stderr, "%s returned %d\n", operation, (int)status);
        exit(1);
    }
}

static char *fixture_path(void) {
    struct stat directory;
    require(lstat(".", &directory) == 0 && S_ISDIR(directory.st_mode) &&
            directory.st_uid == geteuid() && (directory.st_mode & 0777) == 0700,
            "probe requires a private fixture directory");
    char *cwd = getcwd(NULL, 0);
    require(cwd != NULL, "could not resolve private fixture directory");
    char *path = NULL;
    require(asprintf(&path, "%s/%s", cwd, name) >= 0, "could not form fixture path");
    free(cwd);
    return path;
}

static SecKeychainRef open_fixture(const char *path) {
    struct stat database;
    if (lstat(path, &database) != 0) {
        require(errno == ENOENT, "could not inspect fixture database");
        return NULL;
    }
    require(S_ISREG(database.st_mode) && database.st_uid == geteuid() &&
            database.st_nlink == 1 && (database.st_mode & 0077) == 0,
            "fixture database must be an owned, private regular file");
    SecKeychainRef keychain = NULL;
    checked(SecKeychainOpen(path, &keychain), "open private fixture database");
    require(keychain != NULL, "native open returned no fixture database");
    return keychain;
}

static SecKeychainRef copy_default(void) {
    SecKeychainRef keychain = NULL;
    OSStatus status = SecKeychainCopyDefault(&keychain);
    if (status != errSecNoDefaultKeychain) {
        checked(status, "check the default keychain");
    }
    return keychain;
}

static void seed(const char *path, const char *authorized_reader) {
    struct stat existing;
    require(lstat(path, &existing) != 0 && errno == ENOENT, "fixture database already exists");
    CFArrayRef before = NULL, after = NULL;
    SecKeychainRef default_before = copy_default();
    checked(SecKeychainCopySearchList(&before), "check the initial search list");

    SecTrustedApplicationRef reader = NULL;
    checked(SecTrustedApplicationCreateFromPath(authorized_reader, &reader), "authorize fixture reader");
    const void *readers[] = {reader};
    CFArrayRef applications = CFArrayCreate(NULL, readers, 1, &kCFTypeArrayCallBacks);
    require(applications != NULL, "could not allocate fixture reader ACL");
    SecAccessRef access_control = NULL;
    checked(SecAccessCreate(CFSTR("Bamboo disposable diagnostic"), applications, &access_control),
            "create fixture ACL");

    SecKeychainRef keychain = NULL;
    checked(SecKeychainCreate(path, sizeof(passphrase) - 1, passphrase, false, NULL, &keychain),
            "create private fixture database");
    checked(SecKeychainCopySearchList(&after), "check the search list after creation");
    SecKeychainRef default_after = copy_default();
    bool same_default = default_before == default_after ||
        (default_before && default_after && CFEqual(default_before, default_after));
    if (!same_default || !CFEqual(before, after)) {
        checked(SecKeychainDelete(keychain), "remove registered fixture database");
        require(false, "fixture creation changed the default keychain or search list");
    }
    if (default_before) CFRelease(default_before);
    if (default_after) CFRelease(default_after);
    CFRelease(before);
    CFRelease(after);

    SecKeychainAttribute attributes[] = {
        {kSecServiceItemAttr, sizeof(service) - 1, (void *)service},
        {kSecAccountItemAttr, sizeof(selected) - 1, (void *)selected},
    };
    SecKeychainAttributeList list = {2, attributes};
    checked(SecKeychainItemCreateFromContent(kSecGenericPasswordItemClass, &list,
                sizeof(record) - 1, record, keychain, access_control, NULL),
            "write the synthetic record");
    CFRelease(keychain);
    CFRelease(access_control);
    CFRelease(applications);
    CFRelease(reader);
}

static void probe(const char *path) {
    struct stat input, output;
    require(fstat(STDIN_FILENO, &input) == 0 && S_ISFIFO(input.st_mode) &&
            fstat(STDOUT_FILENO, &output) == 0 && S_ISFIFO(output.st_mode),
            "probe requires inherited pipes");
    char request[sizeof(selected)];
    size_t size = fread(request, 1, sizeof(request), stdin);
    if (size != sizeof(selected) - 1 || !feof(stdin) ||
            (memcmp(request, selected, size) != 0 &&
             memcmp(request, wrong_directory, size) != 0 &&
             memcmp(request, wrong_generation, size) != 0)) {
        puts("invalid_request");
        return;
    }

    // Security.framework's dialog policy belongs to this short-lived process.
    // A locked database or a denied ACL remains an error at the native call.
    checked(SecKeychainSetUserInteractionAllowed(false), "suppress probe dialogs");
    Boolean interaction = true;
    checked(SecKeychainGetUserInteractionAllowed(&interaction), "verify probe dialog policy");
    require(!interaction, "probe interaction policy remained enabled");
    SecKeychainRef keychain = open_fixture(path);
    if (!keychain) {
        puts("collection_missing");
        return;
    }
    SecKeychainStatus flags = 0;
    checked(SecKeychainGetStatus(keychain, &flags), "inspect fixture lock state");
    UInt32 length = 0;
    void *bytes = NULL;
    OSStatus status = SecKeychainFindGenericPassword(keychain, sizeof(service) - 1, service,
        (UInt32)size, request, &length, &bytes, NULL);
    CFRelease(keychain);
    if (status == errSecSuccess) {
        bool matches = length == sizeof(record) - 1 && memcmp(bytes, record, length) == 0;
        memset_s(bytes, length, 0, length);
        checked(SecKeychainItemFreeContent(NULL, bytes), "release synthetic record");
        puts(matches ? "verified" : "record_mismatch");
    } else if (status == errSecItemNotFound) {
        puts("missing");
    } else if (status == errSecInteractionNotAllowed || status == errSecAuthFailed) {
        puts(flags & kSecUnlockStateStatus ? "denied" : "locked");
    } else {
        checked(status, "read fixture record");
    }
}

int main(int argc, char **argv) {
    // Bodhi's native component installer verifies this synthetic artifact's version.
    if (argc == 2 && strcmp(argv[1], "--version") == 0) {
        puts("bamboo 0.0.1");
        return 0;
    }
    umask(0077);
    alarm(10);
    char *path = fixture_path();
    if (argc == 3 && strcmp(argv[1], "seed") == 0) {
        seed(path, argv[2]);
    } else if (argc == 2 && strcmp(argv[1], "probe") == 0) {
        probe(path);
    } else if (argc == 2 && (strcmp(argv[1], "lock") == 0 || strcmp(argv[1], "delete") == 0)) {
        SecKeychainRef keychain = open_fixture(path);
        require(keychain != NULL, "fixture database does not exist");
        if (strcmp(argv[1], "lock") == 0) {
            checked(SecKeychainLock(keychain), "lock the fixture database");
        } else {
            checked(SecKeychainDelete(keychain), "delete the fixture database");
        }
        CFRelease(keychain);
    } else {
        require(false, "unexpected fixture operation");
    }
    free(path);
    return 0;
}
