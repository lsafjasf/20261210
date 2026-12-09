package hotpatch

import "syscall"

type unixRusage struct {
	utime syscall.Timeval
	stime syscall.Timeval
}

func getrusage(r *unixRusage) error {
	var ru syscall.Rusage
	if err := syscall.Getrusage(syscall.RUSAGE_SELF, &ru); err != nil {
		return err
	}
	r.utime = ru.Utime
	r.stime = ru.Stime
	return nil
}

func (r *unixRusage) userNano() int64 {
	return r.utime.Nano()
}

func (r *unixRusage) sysNano() int64 {
	return r.stime.Nano()
}
