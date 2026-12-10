package syscall

import "testing"

func TestLinuxAMD64Names(t *testing.T) {
	tests := map[int]string{
		0: "read", 3: "close", 9: "mmap", 56: "clone", 59: "execve",
		200: "tkill", 230: "clock_nanosleep", 257: "openat", 258: "mkdirat",
		262: "newfstatat", 263: "unlinkat", 269: "faccessat", 288: "accept4",
		293: "pipe2", 318: "getrandom", 332: "statx", 435: "clone3", 439: "faccessat2",
	}
	for number, want := range tests {
		if got := Name(number); got != want {
			t.Fatalf("Name(%d)=%q, want %q", number, got, want)
		}
	}
	if !Included(257, false) || !Included(230, false) {
		t.Fatal("expected openat and clock_nanosleep in default external set")
	}
	if !Included(999999, true) || Included(999999, false) {
		t.Fatal("all-syscalls should include unknown numbers while default set should not")
	}
}
