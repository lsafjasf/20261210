/* block_calls is an ordinary request workload used by the rpath acceptance suite. */
#define _GNU_SOURCE

#include <errno.h>
#include <fcntl.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <time.h>
#include <unistd.h>
#include <sys/stat.h>

static const char *data_path = "testdata/fixture-data.txt";
static int requests = 20;
static int block_ms = 20;

static void block_sleep(void) {
    struct timespec ts;
    ts.tv_sec = block_ms / 1000;
    ts.tv_nsec = (long)(block_ms % 1000) * 1000000L;
    while (nanosleep(&ts, &ts) == -1) {
        if (errno != EINTR) {
            perror("nanosleep");
            exit(2);
        }
    }
}

static int read_data(void) {
    int fd = open(data_path, O_RDONLY);
    if (fd < 0) {
        perror("open data");
        return 1;
    }
    char buffer[256];
    ssize_t total = 0;
    while (total < (ssize_t)sizeof(buffer)) {
        ssize_t n = read(fd, buffer + total, sizeof(buffer) - (size_t)total);
        if (n == 0) {
            break;
        }
        if (n < 0) {
            perror("read data");
            (void)close(fd);
            return 1;
        }
        total += n;
    }
    if (close(fd) != 0) {
        perror("close data");
        return 1;
    }
    return 0;
}

static int write_and_remove_marker(int request) {
    char path[4096];
    char payload[128];
    int path_len = snprintf(path, sizeof(path), "%s.request-%d.marker", data_path, request);
    int payload_len = snprintf(payload, sizeof(payload), "request=%d\n", request);
    if (path_len < 0 || (size_t)path_len >= sizeof(path) || payload_len < 0) {
        return 1;
    }

    int fd = open(path, O_WRONLY | O_CREAT | O_TRUNC, 0644);
    if (fd < 0) {
        perror("open marker");
        return 1;
    }
    if (write(fd, payload, (size_t)payload_len) != payload_len) {
        perror("write marker");
        (void)close(fd);
        return 1;
    }
    if (close(fd) != 0) {
        perror("close marker");
        return 1;
    }
    if (unlink(path) != 0) {
        perror("unlink marker");
        return 1;
    }
    return 0;
}

static int process_request(int request) {
    if (read_data() != 0) {
        return 1;
    }
    if (write_and_remove_marker(request) != 0) {
        return 1;
    }
    block_sleep();
    return 0;
}

static int parse_args(int argc, char **argv) {
    for (int i = 1; i < argc; ++i) {
        if (strcmp(argv[i], "--requests") == 0 && i + 1 < argc) {
            requests = atoi(argv[++i]);
        } else if (strcmp(argv[i], "--block-ms") == 0 && i + 1 < argc) {
            block_ms = atoi(argv[++i]);
        } else if (strcmp(argv[i], "--data") == 0 && i + 1 < argc) {
            data_path = argv[++i];
        } else {
            fprintf(stderr, "unknown argument: %s\n", argv[i]);
            return 1;
        }
    }
    if (requests <= 0 || block_ms < 0) {
        fprintf(stderr, "requests must be positive and block-ms non-negative\n");
        return 1;
    }
    return 0;
}

int main(int argc, char **argv) {
    if (parse_args(argc, argv) != 0) {
        return 2;
    }
    for (int request = 0; request < requests; ++request) {
        if (process_request(request) != 0) {
            return 1;
        }
        if (request % 10 == 0) {
            printf("completed request %d/%d\n", request + 1, requests);
            fflush(stdout);
        }
    }
    printf("completed %d requests\n", requests);
    return 0;
}
