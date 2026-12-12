/* Linux kernel experiment. Build with cc -O2 -Wall -Wextra -Werror. */
#include <errno.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/epoll.h>
#include <sys/socket.h>
#include <time.h>
#include <unistd.h>

enum { PAIRS = 600, ROUNDS = 50, BATCH = 256 };

static void require(int ok, const char *what) {
    if (!ok) {
        fprintf(stderr, "%s failed (errno %d)\n", what, errno);
        exit(1);
    }
}

static void control(int ep, int op, int fd, uint64_t token, int oneshot) {
    struct epoll_event event = {
        .events = EPOLLIN | (oneshot ? EPOLLONESHOT : 0),
        .data.u64 = token,
    };
    require(epoll_ctl(ep, op, fd, &event) == 0, "epoll_ctl");
}

static void make_pair(int fds[2]) {
    require(socketpair(AF_UNIX, SOCK_STREAM | SOCK_NONBLOCK, 0, fds) == 0, "socketpair");
}

static void send_byte(int fd) {
    require(write(fd, "x", 1) == 1, "write");
}

static void receive_byte(int fd) {
    char byte;
    require(read(fd, &byte, 1) == 1 && byte == 'x', "read");
}

static double seconds(clockid_t clock) {
    struct timespec ts;
    require(clock_gettime(clock, &ts) == 0, "clock");
    return ts.tv_sec + ts.tv_nsec * 1e-9;
}

/* An alias deliberately keeps the old open file description alive. */
static void check_reuse(int ep) {
    int old[2], fresh[2];
    make_pair(old);
    make_pair(fresh);
    int alias = dup(old[0]);
    require(alias >= 0, "dup");
    control(ep, EPOLL_CTL_ADD, old[0], 1, 1);
    send_byte(old[1]);
    require(dup2(fresh[0], old[0]) == old[0], "reuse fd number");
    struct epoll_event new_event = {.events = EPOLLIN | EPOLLONESHOT, .data.u64 = 2};
    require(epoll_ctl(ep, EPOLL_CTL_MOD, old[0], &new_event) == -1 && errno == ENOENT,
            "rearm must miss on a different open file description");
    control(ep, EPOLL_CTL_ADD, old[0], 2, 1);
    struct epoll_event event;
    require(epoll_wait(ep, &event, 1, 1000) == 1 && event.data.u64 == 1,
            "old pending event carries retired token");
    require(epoll_wait(ep, &event, 1, 0) == 0, "fresh waiter still idle");
    send_byte(fresh[1]);
    require(epoll_wait(ep, &event, 1, 1000) == 1 && event.data.u64 == 2,
            "fresh waiter gets fresh token");
    close(alias);
    close(old[0]);
    close(old[1]);
    close(fresh[0]);
    close(fresh[1]);
}

int main(int argc, char **argv) {
    require(argc == 3, "usage: bench_epoll_rearm add-del|oneshot dense|sparse");
    int reuse = strcmp(argv[1], "oneshot") == 0;
    int dense = strcmp(argv[2], "dense") == 0;
    require(reuse || strcmp(argv[1], "add-del") == 0, "strategy");
    require(dense || strcmp(argv[2], "sparse") == 0, "workload");
    int ep = epoll_create1(EPOLL_CLOEXEC);
    require(ep >= 0, "epoll_create1");
    check_reuse(ep);
    int fds[PAIRS][2];
    for (int i = 0; i < PAIRS; i++) make_pair(fds[i]);
    int active = dense ? PAIRS : 1;
    int rounds = dense ? ROUNDS : PAIRS * ROUNDS;
    unsigned adds = 0, mods = 0, dels = 0;
    double wall = seconds(CLOCK_MONOTONIC), cpu = seconds(CLOCK_PROCESS_CPUTIME_ID);
    for (int r = 0; r < rounds; r++) {
        for (int i = 0; i < (r == 0 ? PAIRS : active); i++) {
            int op = reuse && r > 0 ? EPOLL_CTL_MOD : EPOLL_CTL_ADD;
            control(ep, op, fds[i][0], (uint64_t)r * PAIRS + i, reuse);
            if (op == EPOLL_CTL_ADD) adds++; else mods++;
        }
        for (int i = 0; i < active; i++) send_byte(fds[i][1]);
        int delivered = 0;
        while (delivered < active) {
            struct epoll_event events[BATCH];
            int n = epoll_wait(ep, events, BATCH, 1000);
            require(n > 0, "delivery timed out");
            for (int j = 0; j < n; j++) {
                uint64_t token = events[j].data.u64;
                int i = token % PAIRS;
                require(token / PAIRS == (uint64_t)r && i < active, "unexpected token");
                receive_byte(fds[i][0]);
                if (!reuse) {
                    control(ep, EPOLL_CTL_DEL, fds[i][0], token, 0);
                    dels++;
                }
            }
            delivered += n;
        }
    }
    cpu = seconds(CLOCK_PROCESS_CPUTIME_ID) - cpu;
    wall = seconds(CLOCK_MONOTONIC) - wall;
    printf("%.6f %.6f %u %u %u\n", cpu, wall, adds, mods, dels);
    close(ep);
    for (int i = 0; i < PAIRS; i++) {
        close(fds[i][0]);
        close(fds[i][1]);
    }
    return 0;
}
