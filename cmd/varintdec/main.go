// Command varintdec decodes strict canonical LEB128 varints.
//
// Usage:
//
//	varintdec hex 8000          decode hex bytes as one unsigned value
//	varintdec hex -s 7f         decode hex bytes as one signed value
//	varintdec stream [file]     stream unsigned values from a file or stdin
//	varintdec stream -s [file]  stream signed values
//
// Every rejected input exits non-zero and prints the classified error
// category (truncated / overflow / non-canonical / empty).
package main

import (
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"os"

	"varintcodec/leb128"
)

func main() {
	if len(os.Args) < 2 {
		usage()
	}
	var err error
	switch os.Args[1] {
	case "hex":
		err = runHex(os.Args[2:])
	case "stream":
		err = runStream(os.Args[2:])
	case "-h", "--help", "help":
		usage()
	default:
		usage()
	}
	if err != nil {
		fmt.Fprintln(os.Stderr, "error:", classify(err))
		os.Exit(1)
	}
}

func usage() {
	fmt.Fprint(os.Stderr,
		"usage:\n"+
			"  varintdec hex [-s] <hex-bytes>\n"+
			"  varintdec stream [-s] [file]\n")
	os.Exit(2)
}

func parseSigned(args []string) (bool, []string) {
	if len(args) > 0 && args[0] == "-s" {
		return true, args[1:]
	}
	return false, args
}

func runHex(args []string) error {
	signed, rest := parseSigned(args)
	if len(rest) != 1 {
		usage()
	}
	data, err := hex.DecodeString(rest[0])
	if err != nil {
		return err
	}
	if signed {
		v, n, err := leb128.DecodeVarint(data)
		if err != nil {
			return err
		}
		fmt.Printf("value=%d bytes=%d\n", v, n)
		return nil
	}
	v, n, err := leb128.DecodeUvarint(data)
	if err != nil {
		return err
	}
	fmt.Printf("value=%d bytes=%d\n", v, n)
	return nil
}

func runStream(args []string) error {
	signed, rest := parseSigned(args)
	var in io.Reader = os.Stdin
	if len(rest) == 1 {
		f, err := os.Open(rest[0])
		if err != nil {
			return err
		}
		defer f.Close()
		in = f
	} else if len(rest) > 1 {
		usage()
	}

	r := leb128.NewReader(in)
	var accepted, rejected int
	for {
		var v any
		var err error
		if signed {
			var sv int64
			sv, err = r.ReadVarint()
			v = sv
		} else {
			var uv uint64
			uv, err = r.ReadUvarint()
			v = uv
		}
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			fmt.Fprintf(os.Stderr, "offset=%d %s: %v\n", r.Offset(), classify(err), err)
			rejected++
			return err
		}
		accepted++
		if accepted <= 20 {
			fmt.Println(v)
		}
	}
	fmt.Fprintf(os.Stderr, "accepted=%d rejected=%d bytes=%d\n",
		accepted, rejected, r.Offset())
	return nil
}

func classify(err error) string {
	switch {
	case errors.Is(err, leb128.ErrEmpty):
		return "empty"
	case errors.Is(err, leb128.ErrTruncated):
		return "truncated"
	case errors.Is(err, leb128.ErrOverflow):
		return "overflow"
	case errors.Is(err, leb128.ErrNonCanonical):
		return "non-canonical"
	case errors.Is(err, leb128.ErrTooManyValues):
		return "too-many-values"
	default:
		return err.Error()
	}
}
