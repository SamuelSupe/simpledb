/* Linux test fixture. Loaded in disposable Server children only.
 * Limit injection to the exact per-node Raft journal path. No production
 * feature, override of a successful sync, or system-wide configuration. */
#define _GNU_SOURCE
#include <errno.h>
#include <fcntl.h>
#include <limits.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/syscall.h>
#include <time.h>
#include <unistd.h>

static int delay_journal(int fd) {
    const char *node = getenv("SIMPLEDB_TEST_DISK_ROOT");
    if (!node || node[0] != '/') return 0;
    char path[PATH_MAX], file[PATH_MAX], mode[24];
    char handle[48];
    snprintf(handle, sizeof handle, "/proc/self/fd/%d", fd);
    ssize_t n = readlink(handle, path, sizeof path - 1);
    if (n < 1 || n == sizeof path - 1) return 0;
    path[n] = '\0';
    size_t base = strlen(node);
    if ((size_t)n <= base + 6 || memcmp(path, node, base)) return 0;
    char *lane = path + base;
    if (strncmp(lane,"/data/",6) && strncmp(lane,"/meta/",6)) return 0;
    const char *rel = lane + 6;
    if (!strncmp(lane, "/data/lane-", 11)) {
        const char *slash = strchr(lane + 11, '/');
        if (!slash) return 0;
        rel = slash + 1;
    }
    const char *suffix = strrchr(rel, '.');
    if (!suffix || strcmp(suffix, ".raftlog") || strchr(rel, '/')) return 0;
    if (snprintf(file, sizeof file, "%s/%.4s.delay", node, lane+1) >= (int)sizeof file) return 0;
    int config = open(file, O_RDONLY | O_CLOEXEC | O_NOFOLLOW);
    if (config < 0) return 0;
    n = read(config, mode, sizeof mode - 1);
    close(config);
    if (n < 1) return 0;
    mode[n] = '\0';
    int full = !strcmp(mode, "full");
    char *end;
    long ms = strtol(mode, &end, 10);
    if (!full && (*end || ms < 1 || ms > 5000)) return 0;
    if (snprintf(file, sizeof file, "%s/events", node) >= (int)sizeof file) return 0;
    int events = open(file, O_WRONLY | O_APPEND | O_CLOEXEC | O_CREAT | O_NOFOLLOW, 0600);
    if (events >= 0) {
        struct timespec t;
        clock_gettime(CLOCK_MONOTONIC, &t);
        dprintf(events, "%lld.%09ld %.4s %s\n", (long long)t.tv_sec, t.tv_nsec, lane+1, mode);
        close(events);
    }
    if (full) {
        errno = ENOSPC;
        return -1;
    }
    struct timespec t = {ms / 1000, (ms % 1000) * 1000000};
    while (nanosleep(&t, &t) < 0 && errno == EINTR) {}
    return 0;
}

int fdatasync(int fd) {
    int saved = errno;
    if (delay_journal(fd)) return -1;
    errno = saved;
    return (int)syscall(SYS_fdatasync, fd);
}
