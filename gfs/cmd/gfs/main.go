// Command gfs is a small command-line client, built on the client library.
//
//	gfs [-master addr] [-shadows a,b] [-test] <command> [args]
//
//	create <path>                     make an empty file
//	ls     [prefix]                   list files
//	rm     <path>                     delete a file
//	write  <path> <offset> <text>     write text at a byte offset
//	append <path> <text>              record-append text, print where it landed
//	read   <path> [offset length]     print bytes (whole file if no range)
//	put    <local-file> <path>        copy a local file into GFS
//	get    <path> <local-file>        copy a GFS file to local disk
//	snapshot <src> <dst>              instant copy of a file or directory
//	undelete <hidden-path>            bring back a deleted file (see: ls /.deleted/)
//	setrep <path> <n>                 keep n copies of each chunk of path
//	status                            the master's view of servers and chunks
package main

import (
	"flag"
	"fmt"
	"os"
	"strconv"
	"strings"
	"text/tabwriter"

	"github.com/dexisback/papers-101/gfs/internal/client"
	"github.com/dexisback/papers-101/gfs/internal/common"
	"github.com/dexisback/papers-101/gfs/internal/rpc"
)

func main() {
	masterAddr := flag.String("master", "127.0.0.1:7000", "master address")
	shadows := flag.String("shadows", "", "comma-separated shadow masters, used for reads when the master is down")
	test := flag.Bool("test", false, "use small test sizes (must match the cluster)")
	flag.Usage = usage // what to print on -h or a bad flag
	flag.Parse()

	// flag.Args() is everything left after the flags, e.g. ["write", "/f", "0", "hi"].
	args := flag.Args()
	if len(args) == 0 {
		usage()
		os.Exit(2)
	}

	cfg := common.DefaultConfig()
	if *test {
		cfg = common.TestConfig()
	}
	c := client.New(cfg, *masterAddr, splitList(*shadows)...)

	if err := run(c, args[0], args[1:]); err != nil {
		fmt.Fprintln(os.Stderr, "gfs:", err)
		os.Exit(1)
	}
}

// run dispatches one command. Returning an error (instead of exiting inside
// each case) keeps all the "print and exit 1" handling in one place in main.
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
		off, err := strconv.ParseInt(args[1], 10, 64) // base 10, fits in int64
		if err != nil {
			return fmt.Errorf("bad offset %q", args[1])
		}
		return c.Write(args[0], off, []byte(args[2]))

	case "append": // record append; the primary picks the offset
		if len(args) != 2 {
			return fmt.Errorf("usage: append <path> <text>")
		}
		off, err := c.Append(args[0], []byte(args[1]))
		if err != nil {
			return err
		}
		fmt.Println("appended at offset", off)
		return nil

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
		// Write raw bytes, not fmt.Println, so binary files come out unchanged.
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

	case "undelete":
		if len(args) != 1 {
			return fmt.Errorf("usage: undelete <hidden-path>   (find it with: ls /.deleted/)")
		}
		return c.Undelete(args[0])

	case "setrep":
		if len(args) != 2 {
			return fmt.Errorf("usage: setrep <path> <n>")
		}
		n, err := strconv.Atoi(args[1])
		if err != nil {
			return fmt.Errorf("bad replication factor %q", args[1])
		}
		return c.SetReplication(args[0], n)

	case "status":
		st, err := c.Status()
		if err != nil {
			return err
		}
		printStatus(st)
		return nil

	default:
		return fmt.Errorf("unknown command %q (try -h)", cmd)
	}
}

func usage() {
	fmt.Fprint(os.Stderr, `usage: gfs [-master addr] [-shadows a,b] [-test] <command> [args]

commands:
  create <path>                    make an empty file
  ls     [prefix]                  list files
  rm     <path>                    delete a file
  write  <path> <offset> <text>    write text at a byte offset
  append <path> <text>             record-append text, print where it landed
  read   <path> [offset length]    print bytes (whole file if no range)
  put    <local-file> <path>       copy a local file into GFS
  get    <path> <local-file>       copy a GFS file to local disk
  snapshot <src> <dst>             instant copy of a file or directory
  undelete <hidden-path>           bring back a deleted file (see: ls /.deleted/)
  setrep <path> <n>                keep n copies of each chunk of path
  status                           the master's view of servers and chunks
`)
}

// splitList turns "a,b" into ["a", "b"], and "" into nothing.
func splitList(s string) []string {
	if s == "" {
		return nil
	}
	return strings.Split(s, ",")
}

// printStatus shows a Status reply as a small report. tabwriter
// lines up the columns of the server table.
func printStatus(st *rpc.StatusResp) {
	role := "primary"
	if st.Shadow {
		role = "shadow (read-only)"
	}
	fmt.Printf("master: %s, log at record %d\n", role, st.Seq)
	fmt.Printf("files: %d (+%d deleted, waiting for GC)   chunks: %d   under-replicated: %d   lost: %d\n\n",
		st.Files, st.Deleted, st.Chunks, st.UnderReplicated, st.Lost)

	w := tabwriter.NewWriter(os.Stdout, 0, 0, 2, ' ', 0)
	fmt.Fprintln(w, "SERVER\tRACK\tSTATE\tCHUNKS\tFREE")
	for _, s := range st.Servers {
		state := "up"
		if !s.Alive {
			state = "DOWN"
		}
		fmt.Fprintf(w, "%s\t%s\t%s\t%d\t%s\n", s.Addr, s.Rack, state, s.Chunks, humanBytes(s.FreeBytes))
	}
	w.Flush()
}

// humanBytes formats a byte count like "1.5 GB".
func humanBytes(n int64) string {
	const unit = 1024
	if n < unit {
		return fmt.Sprintf("%d B", n)
	}
	div, exp := int64(unit), 0
	for v := n / unit; v >= unit; v /= unit {
		div *= unit
		exp++
	}
	return fmt.Sprintf("%.1f %cB", float64(n)/float64(div), "KMGTPE"[exp])
}
