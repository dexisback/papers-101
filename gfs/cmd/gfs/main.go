//command gfs is a small command lineclient, built on the client library
//gfs [- master addr ] [ - test ] <command> [args]

package main

import (
	"flag"
	"fmt"
	"os"
	"strconv"
	"strings"

	"github.com/dexisback/papers-101/gfs/internal/client"
	"github.com/dexisback/papers-101/gfs/internal/common"
)

//	create <path>                     make an empty file
//	ls     [prefix]                   list files
//	rm     <path>                     delete a file
//	write  <path> <offset> <text>     write text at a byte offset
//	read   <path> [offset length]     print bytes (whole file if no range)
//	put    <local-file> <path>        copy a local file into GFS
//	get    <path> <local-file>        copy a GFS file to local disk
//	snapshot <src> <dst>              instant copy of a file or directory

func main() {
	masterAddr := flag.String("master", "127.0.0.1:7000", "master address")
	shadows := flag.String("shadows", "", "comma-separated shadow masters, used for reads when the master is down") // NEW
	test := flag.Bool("test", false, "use small test sizes (must match the cluster)")
	flag.Usage = usage
	flag.Parse()

	args := flag.Args()
	if len(args) == 0 {
		usage()
		os.Exit(2)
	}

	cfg := common.DefaultConfig()
	if *test {
		cfg = common.TestConfig()
	}
	// c := client.New(cfg, *masterAddr)
	c := client.New(cfg, *masterAddr, splitList(*shadows)...) //also passes the shadows

	if err := run(c, args[0], args[1:]); err != nil {
		fmt.Fprintln(os.Stderr, "gfs:", err)
		os.Exit(1)
	}
}

func run(c *client.Client, cmd string, args []string) error {
	switch cmd {
	case "create":
		if len(args) != 1 {
			return fmt.Errorf("usage: create <path>")
		}
		return c.Create(args[0])

	case "ls":
		prefix := "/"
		if len(args) == 1 {
			prefix = args[0]
		}
		paths, err := c.List(prefix)
		if err != nil {
			return err
		}
		for _, p := range paths {
			fmt.Println(p)
		}
		return nil

	case "rm":
		if len(args) != 1 {
			return fmt.Errorf("usage: rm <path>")
		}
		return c.Delete(args[0])

	case "write":
		if len(args) != 3 {
			return fmt.Errorf("usage: write <path> <offset> <text>")
		}
		off, err := strconv.ParseInt(args[1], 10, 64)
		if err != nil {
			return fmt.Errorf("bad offset %q", args[1])
		}
		return c.Write(args[0], off, []byte(args[2]))

	case "read":
		var data []byte
		var err error
		switch len(args) {
		case 1:
			data, err = c.ReadFile(args[0])
		case 3:
			off, err1 := strconv.ParseInt(args[1], 10, 64)
			n, err2 := strconv.ParseInt(args[2], 10, 64)
			if err1 != nil || err2 != nil {
				return fmt.Errorf("offset and length must be numbers")
			}
			data, err = c.Read(args[0], off, n)
		default:
			return fmt.Errorf("usage: read <path> [offset length]")
		}
		if err != nil {
			return err
		}
		_, err = os.Stdout.Write(data)
		return err

	case "put":
		if len(args) != 2 {
			return fmt.Errorf("usage: put <local-file> <path>")
		}
		data, err := os.ReadFile(args[0])
		if err != nil {
			return err
		}
		if err := c.Create(args[1]); err != nil {
			return err
		}
		return c.Write(args[1], 0, data)

	case "get":
		if len(args) != 2 {
			return fmt.Errorf("usage: get <path> <local-file>")
		}
		data, err := c.ReadFile(args[0])
		if err != nil {
			return err
		}
		return os.WriteFile(args[1], data, 0o644)

	case "snapshot":
		if len(args) != 2 {
			return fmt.Errorf("usage: snapshot <src> <dst>")
		}
		return c.Snapshot(args[0], args[1])

	default:
		return fmt.Errorf("unknown command %q (try -h)", cmd)
	}
}

func usage() {
	fmt.Fprint(os.Stderr, `usage: gfs [-master addr] [-test] <command> [args]

commands:
  create <path>                    make an empty file
  ls     [prefix]                  list files
  rm     <path>                    delete a file
  write  <path> <offset> <text>    write text at a byte offset
  read   <path> [offset length]    print bytes (whole file if no range)
  put    <local-file> <path>       copy a local file into GFS
  get    <path> <local-file>       copy a GFS file to local disk
  snapshot <src> <dst>             instant copy of a file or directory
`)
}

func splitList(s string) []string {
	if s == "" {
		return nil
	}
	return strings.Split(s, ",")
}
