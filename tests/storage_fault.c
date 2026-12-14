/* Linux/glibc test fixture, loaded only by the temporary ViaMQ subprocess. */
#define _GNU_SOURCE
#include <dlfcn.h>
#include <errno.h>
#include <limits.h>
#include <stdio.h>
#include <sys/socket.h>
#include <stdlib.h>
#include <string.h>
#include <unistd.h>

ssize_t pwrite64(int fd, const void *buf, size_t size, off64_t offset)
{
    static ssize_t (*real_write)(int, const void *, size_t, off64_t);
    if (!real_write)
        real_write = dlsym(RTLD_NEXT, "pwrite64");

    char link[64], path[PATH_MAX];
    snprintf(link, sizeof(link), "/proc/self/fd/%d", fd);
    ssize_t len = readlink(link, path, sizeof(path) - 1);
    if (len >= 0) {
        path[len] = '\0';
        if (strcmp(path, getenv("TEST_SQLITE_JOURNAL")) == 0) {
            if (access(getenv("TEST_DISK_FULL"), F_OK) == 0) {
                errno = ENOSPC;
                return -1;
            }
            if (rename(getenv("TEST_SLOW_WRITE"), getenv("TEST_WRITE_STARTED")) == 0) {
                usleep(200000);
                /* The probe releases the write after checking PINGRESP and PUBACK. */
                while (access(getenv("TEST_WRITE_STARTED"), F_OK) == 0)
                    usleep(1000);
            }
        }
    }
    return real_write(fd, buf, size, offset);
}

/* Stop before the first outgoing QoS 1 PUBLISH reaches the test socket. */
ssize_t send(int fd, const void *buf, size_t size, int flags)
{
    static ssize_t (*real_send)(int, const void *, size_t, int);
    if (!real_send)
        real_send = dlsym(RTLD_NEXT, "send");
    const char *crash = getenv("TEST_CRASH_BEFORE_SEND");
    if (size && *(const unsigned char *)buf == 0x32 && crash && access(crash, F_OK) == 0)
        _exit(86);
    return real_send(fd, buf, size, flags);
}
