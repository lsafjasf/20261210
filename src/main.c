#include <errno.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>

#include "bp_proto.h"

#define EXIT_CLASS_BASE 10

static int read_file(const char *path, uint8_t **buf_out, size_t *len_out)
{
    FILE *fp = fopen(path, "rb");
    if (fp == NULL) {
        return -1;
    }
    if (fseek(fp, 0, SEEK_END) != 0) {
        fclose(fp);
        return -1;
    }
    long end = ftell(fp);
    if (end < 0) {
        fclose(fp);
        return -1;
    }
    rewind(fp);

    size_t len = (size_t)end;
    uint8_t *buf = malloc(len ? len : 1u);
    if (buf == NULL) {
        fclose(fp);
        return -1;
    }
    size_t got = fread(buf, 1u, len, fp);
    fclose(fp);
    if (got != len) {
        free(buf);
        return -1;
    }
    *buf_out = buf;
    *len_out = len;
    return 0;
}

static void usage(const char *prog)
{
    fprintf(stderr,
            "usage: %s [--strict] --file PATH [PATH ...]\n"
            "       %s [--strict] --batch LIST_FILE\n"
            "exit codes: 0 OK, 2 bad arguments/IO, 10+ parser class\n",
            prog, prog);
}

int main(int argc, char **argv)
{
    int strict = 0;
    int batch = 0;
    const char *list_path = NULL;
    const char **paths = NULL;
    size_t path_count = 0;

    for (int i = 1; i < argc; ++i) {
        if (strcmp(argv[i], "--strict") == 0) {
            strict = 1;
        } else if (strcmp(argv[i], "--file") == 0) {
            if (++i >= argc) {
                usage(argv[0]);
                return 2;
            }
            paths = realloc(paths,
                            (path_count + 1u) * sizeof(*paths));
            paths[path_count++] = argv[i];
        } else if (strcmp(argv[i], "--batch") == 0) {
            if (++i >= argc) {
                usage(argv[0]);
                return 2;
            }
            batch = 1;
            list_path = argv[i];
        } else {
            usage(argv[0]);
            return 2;
        }
    }

    if (batch) {
        FILE *list = fopen(list_path, "r");
        if (list == NULL) {
            fprintf(stderr, "cannot open list %s: %s\n", list_path,
                    strerror(errno));
            return 2;
        }
        char line[4096];
        int first_error = 0;
        while (fgets(line, sizeof(line), list) != NULL) {
            size_t n = strlen(line);
            while (n > 0u && (line[n - 1u] == '\n' ||
                              line[n - 1u] == '\r')) {
                line[--n] = '\0';
            }
            if (n == 0u) {
                continue;
            }
            uint8_t *buf = NULL;
            size_t len = 0;
            if (read_file(line, &buf, &len) != 0) {
                printf("%s\tIO_ERROR\n", line);
                if (first_error == 0) {
                    first_error = 2;
                }
                continue;
            }
            bp_packet_t pkt;
            bp_status_t st = strict ? bp_parse_strict(buf, len, &pkt)
                                    : bp_parse_legacy(buf, len, &pkt);
            printf("%s\t%s\n", line, bp_status_name(st));
            free(buf);
            if (st != BP_OK && first_error == 0) {
                first_error = EXIT_CLASS_BASE + (int)st;
            }
        }
        fclose(list);
        free(paths);
        return first_error;
    }

    if (path_count == 0u) {
        usage(argv[0]);
        free(paths);
        return 2;
    }

    int first_error = 0;
    for (size_t i = 0; i < path_count; ++i) {
        uint8_t *buf = NULL;
        size_t len = 0;
        if (read_file(paths[i], &buf, &len) != 0) {
            fprintf(stderr, "cannot read %s: %s\n", paths[i],
                    strerror(errno));
            first_error = 2;
            continue;
        }
        bp_packet_t pkt;
        bp_status_t st = strict ? bp_parse_strict(buf, len, &pkt)
                                : bp_parse_legacy(buf, len, &pkt);
        printf("%s\t%s\n", paths[i], bp_status_name(st));
        free(buf);
        if (st != BP_OK && first_error == 0) {
            first_error = EXIT_CLASS_BASE + (int)st;
        }
    }
    free(paths);
    return first_error;
}
