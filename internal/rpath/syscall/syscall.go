// Package syscall provides the Linux/x86_64 syscall names and the default
// set of external calls observed by the runtime path sampler.
package syscall

import "strconv"

// Names maps x86_64 syscall numbers to stable names.
var Names = map[int]string{
	0: "read", 1: "write", 2: "open", 3: "close", 4: "stat", 5: "fstat",
	6: "lstat", 7: "poll", 8: "lseek", 9: "mmap", 10: "mprotect",
	11: "munmap", 12: "brk", 13: "rt_sigaction", 14: "rt_sigprocmask",
	16: "ioctl", 17: "pread64", 18: "pwrite64", 19: "readv", 20: "writev",
	21: "access", 22: "pipe", 23: "select", 24: "sched_yield", 25: "mremap",
	26: "msync", 27: "mincore", 28: "madvise", 32: "dup", 33: "dup2",
	35: "nanosleep", 39: "getpid", 40: "sendfile", 41: "socket",
	42: "connect", 43: "accept", 44: "sendto", 45: "recvfrom",
	46: "sendmsg", 47: "recvmsg", 48: "shutdown", 49: "bind", 50: "listen",
	51: "getsockname", 52: "getpeername", 53: "socketpair", 54: "setsockopt",
	55: "getsockopt", 56: "clone", 57: "fork", 58: "vfork", 59: "execve",
	60: "exit", 61: "wait4", 62: "kill", 72: "fcntl", 73: "flock",
	74: "fsync", 75: "fdatasync", 76: "truncate", 77: "ftruncate",
	78: "getdents", 79: "getcwd", 80: "chdir", 81: "fchdir", 82: "rename",
	83: "mkdir", 84: "rmdir", 85: "creat", 86: "link", 87: "unlink",
	88: "symlink", 89: "readlink", 90: "chmod", 91: "fchmod", 92: "chown",
	93: "fchown", 94: "lchown", 96: "gettimeofday", 97: "getrlimit",
	98: "getrusage", 99: "sysinfo", 101: "ptrace", 102: "getuid",
	104: "getgid", 107: "geteuid", 108: "getegid", 109: "setpgid",
	110: "getppid", 111: "getpgrp", 112: "setsid", 121: "getpgid",
	133: "mknod", 137: "statfs", 138: "fstatfs", 158: "arch_prctl",
	160: "setrlimit", 161: "chroot", 162: "sync", 165: "mount",
	166: "umount2", 186: "gettid", 200: "tkill", 202: "futex",
	217: "getdents64", 218: "set_tid_address", 220: "semtimedop",
	221: "fadvise64", 222: "timer_create", 223: "timer_settime",
	224: "timer_gettime", 226: "timer_delete", 227: "clock_settime",
	228: "clock_gettime", 229: "clock_getres", 230: "clock_nanosleep",
	231: "exit_group", 232: "epoll_wait", 233: "epoll_ctl", 234: "tgkill",
	235: "utimes", 257: "openat", 258: "mkdirat", 259: "mknodat",
	260: "fchownat", 261: "futimesat", 262: "newfstatat", 263: "unlinkat",
	264: "renameat", 265: "linkat", 266: "symlinkat", 267: "readlinkat",
	268: "fchmodat", 269: "faccessat", 270: "pselect6", 271: "ppoll",
	272: "unshare", 273: "set_robust_list", 274: "get_robust_list",
	275: "splice", 276: "tee", 277: "sync_file_range", 278: "vmsplice",
	279: "move_pages", 280: "utimensat", 281: "epoll_pwait", 282: "signalfd",
	283: "timerfd_create", 284: "eventfd", 285: "fallocate",
	286: "timerfd_settime", 287: "timerfd_gettime", 288: "accept4",
	289: "signalfd4", 290: "eventfd2", 291: "epoll_create1", 292: "dup3",
	293: "pipe2", 294: "inotify_init1", 295: "preadv", 296: "pwritev",
	298: "perf_event_open", 299: "recvmmsg", 302: "prlimit64",
	303: "name_to_handle_at", 304: "open_by_handle_at", 305: "clock_adjtime",
	306: "syncfs", 307: "sendmmsg", 308: "setns", 309: "getcpu",
	310: "process_vm_readv", 311: "process_vm_writev", 312: "kcmp",
	316: "renameat2", 317: "seccomp", 318: "getrandom",
	319: "memfd_create", 320: "kexec_file_load", 322: "execveat",
	323: "userfaultfd", 324: "membarrier", 325: "mlock2",
	326: "copy_file_range", 327: "preadv2", 328: "pwritev2",
	329: "pkey_mprotect", 330: "pkey_alloc", 331: "pkey_free",
	332: "statx", 333: "io_pgetevents", 334: "rseq", 435: "clone3",
	437: "openat2", 438: "pidfd_getfd", 439: "faccessat2", 449: "futex_waitv",
}

// External is the default curated set. It includes calls that cross the
// process/kernel boundary and can explain request latency or ownership.
var External = map[int]bool{
	0: true, 1: true, 2: true, 3: true, 4: true, 5: true, 6: true,
	7: true, 8: true, 9: true, 10: true, 11: true, 16: true, 17: true,
	18: true, 19: true, 20: true, 21: true, 22: true, 25: true, 26: true,
	28: true, 32: true, 33: true, 35: true, 40: true, 41: true, 42: true,
	43: true, 44: true, 45: true, 46: true, 47: true, 48: true, 49: true,
	50: true, 51: true, 52: true, 53: true, 54: true, 55: true, 56: true,
	57: true, 58: true, 59: true, 61: true, 62: true, 72: true, 73: true,
	74: true, 75: true, 76: true, 77: true, 78: true, 80: true, 81: true,
	82: true, 83: true, 84: true, 85: true, 86: true, 87: true, 88: true,
	89: true, 90: true, 91: true, 92: true, 93: true, 94: true, 133: true,
	137: true, 138: true, 165: true, 166: true, 200: true, 217: true,
	220: true, 221: true, 222: true, 223: true, 224: true, 226: true,
	227: true, 228: true, 230: true, 232: true, 233: true, 234: true,
	235: true, 257: true, 258: true, 259: true, 260: true, 261: true,
	262: true, 263: true, 264: true, 265: true, 266: true, 267: true,
	268: true, 269: true, 270: true, 271: true, 275: true, 276: true,
	277: true, 278: true, 279: true, 280: true, 281: true, 282: true,
	283: true, 284: true, 285: true, 286: true, 287: true, 288: true,
	289: true, 290: true, 291: true, 292: true, 293: true, 294: true,
	295: true, 296: true, 298: true, 299: true, 302: true, 304: true,
	306: true, 307: true, 308: true, 310: true, 311: true, 316: true,
	318: true, 319: true, 322: true, 326: true, 327: true, 328: true,
	329: true, 332: true, 435: true, 437: true, 439: true,
}

// Name returns the syscall name or a stable numeric fallback.
func Name(number int) string {
	if name, ok := Names[number]; ok {
		return name
	}
	return "syscall_" + strconv.Itoa(number)
}

// Included reports whether a syscall belongs to the selected sampling set.
func Included(number int, all bool) bool {
	return all || External[number]
}
