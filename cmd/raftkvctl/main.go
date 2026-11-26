// Command raftkvctl is a command-line client for raftkv.
//
//	raftkvctl [--servers host:port,...] put <key> <value>
//	raftkvctl get <key>
//	raftkvctl delete <key>
//	raftkvctl status
//	raftkvctl member add <id> <host:port>
//	raftkvctl member remove <id>
package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"os"
	"strconv"
	"strings"
	"text/tabwriter"
	"time"

	"github.com/Josh2106/raftlog/kv"
)

func main() {
	if err := run(); err != nil {
		fmt.Fprintln(os.Stderr, "raftkvctl:", err)
		os.Exit(1)
	}
}

func usage() {
	fmt.Fprintf(flag.CommandLine.Output(), `usage: raftkvctl [flags] <command> [args]

commands:
  put <key> <value>            set a key (linearizable, retried safely)
  get <key>                    linearizable read via ReadIndex
  delete <key>                 remove a key
  status                       show Raft status of every server
  member add <id> <host:port>  add a voting member
  member remove <id>           remove a voting member

flags:
`)
	flag.PrintDefaults()
}

func run() error {
	servers := flag.String("servers", "127.0.0.1:7001,127.0.0.1:7002,127.0.0.1:7003", "comma-separated server addresses")
	timeout := flag.Duration("timeout", 10*time.Second, "overall request timeout")
	asJSON := flag.Bool("json", false, "print status as JSON")
	flag.Usage = usage
	flag.Parse()
	args := flag.Args()
	if len(args) == 0 {
		usage()
		return errors.New("missing command")
	}
	addrs := strings.Split(*servers, ",")
	c := kv.NewClient(addrs)
	defer c.Close()
	ctx, cancel := context.WithTimeout(context.Background(), *timeout)
	defer cancel()

	switch args[0] {
	case "put":
		if len(args) != 3 {
			return errors.New("usage: put <key> <value>")
		}
		if err := c.Put(ctx, args[1], args[2]); err != nil {
			return err
		}
		fmt.Println("OK")
	case "get":
		if len(args) != 2 {
			return errors.New("usage: get <key>")
		}
		v, err := c.Get(ctx, args[1])
		if err != nil {
			return err
		}
		fmt.Println(v)
	case "delete", "del":
		if len(args) != 2 {
			return errors.New("usage: delete <key>")
		}
		if err := c.Delete(ctx, args[1]); err != nil {
			return err
		}
		fmt.Println("OK")
	case "status":
		return status(ctx, c, addrs, *asJSON)
	case "member":
		return member(ctx, c, args[1:])
	default:
		usage()
		return fmt.Errorf("unknown command %q", args[0])
	}
	return nil
}

func member(ctx context.Context, c *kv.Client, args []string) error {
	if len(args) < 2 {
		return errors.New("usage: member add <id> <host:port> | member remove <id>")
	}
	id, err := strconv.ParseUint(args[1], 10, 64)
	if err != nil || id == 0 {
		return fmt.Errorf("bad member id %q", args[1])
	}
	switch args[0] {
	case "add":
		if len(args) != 3 {
			return errors.New("usage: member add <id> <host:port>")
		}
		err = c.AddMember(ctx, id, args[2])
	case "remove":
		err = c.RemoveMember(ctx, id)
	default:
		return fmt.Errorf("unknown member command %q", args[0])
	}
	if err != nil {
		return err
	}
	fmt.Println("OK")
	return nil
}

func status(ctx context.Context, c *kv.Client, addrs []string, asJSON bool) error {
	w := tabwriter.NewWriter(os.Stdout, 0, 4, 2, ' ', 0)
	if !asJSON {
		fmt.Fprintln(w, "ADDR\tID\tROLE\tTERM\tLEADER\tCOMMIT\tAPPLIED\tLAST\tSNAPSHOT\tMATCH (leader only)")
	}
	for _, a := range addrs {
		sctx, cancel := context.WithTimeout(ctx, 2*time.Second)
		st, err := c.Status(sctx, a)
		cancel()
		if err != nil {
			if !asJSON {
				fmt.Fprintf(w, "%s\t-\tunreachable\t\t\t\t\t\t\t\n", a)
			}
			continue
		}
		if asJSON {
			b, _ := json.MarshalIndent(st, "", "  ")
			fmt.Println(string(b))
			continue
		}
		var match []string
		for _, m := range st.Members {
			if p, ok := st.Progress[m.ID]; ok {
				match = append(match, fmt.Sprintf("%d:%d", m.ID, p.Match))
			}
		}
		fmt.Fprintf(w, "%s\t%d\t%s\t%d\t%d\t%d\t%d\t%d\t%d\t%s\n", a, st.ID, st.Role, st.Term, st.Lead,
			st.Commit, st.Applied, st.LastIndex, st.SnapshotIndex, strings.Join(match, " "))
	}
	return w.Flush()
}
