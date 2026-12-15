package main

import (
	"bufio"
	"context"
	"flag"
	"fmt"
	"io"
	"os"
	"strings"
	//"path/filepath"
	//"sort"
	"time"

	//rpc "github.com/glycerine/rpc_hybrid"
	"github.com/glycerine/ipaddr"
	"github.com/glycerine/rpc_hybrid/tube"
	"github.com/glycerine/rpc_hybrid/tube/leased"
)

var sep = string(os.PathSeparator)

type ConfigTup struct {
	ContactName string // -c name of node to contact
	Help        bool   // -h for help, false, show this help
	Verbose     bool   // -v verbose: show config/connection attempts.
}

func (c *ConfigTup) SetFlags(fs *flag.FlagSet) {
	fs.StringVar(&c.ContactName, "c", "", "name of node to contact (defaults to leader)")
	fs.BoolVar(&c.Help, "h", false, "show this help")
	fs.BoolVar(&c.Verbose, "v", false, "verbose diagnostics logging to stdout")
}

func (c *ConfigTup) FinishConfig(fs *flag.FlagSet) (err error) {
	return
}
func (c *ConfigTup) SetDefaults() {}

func main() {
	cmdCfg := &ConfigTup{}

	fs := flag.NewFlagSet("tup", flag.ExitOnError)
	cmdCfg.SetFlags(fs)
	fs.Parse(os.Args[1:])
	cmdCfg.SetDefaults()
	err := cmdCfg.FinishConfig(fs)
	panicOn(err)

	if cmdCfg.Verbose {
		verboseVerbose = true
		tube.VerboseVerbose.Store(true)
	}
	if cmdCfg.Help {
		fmt.Fprintf(os.Stderr, "tup help:\n")
		fs.PrintDefaults()
		return
	}

	// first connect, then run repl
	dir := tube.GetConfigDir()
	pathCfg := dir + "/" + tube.DefaultTupConfig
	if fileExists(pathCfg) {
		pp("using config file: '%v'", pathCfg)
	} else {
		fd, err := os.Create(pathCfg)
		panicOn(err)
		cfg := &tube.TubeConfig{
			// distinguish multiple tup clients
			MyName:          "tup_" + tube.CryRand15B(),
			PeerServiceName: tube.TUBE_CLIENT,
		}
		fmt.Fprintf(fd, "%v\n", cfg.SexpString(nil))
		fd.Close()
		fmt.Fprintf(os.Stderr, "tup error: no config file. Created one from template in '%v'. Please complete it.\n", pathCfg)
		os.Exit(1)
	}
	by, err := os.ReadFile(pathCfg)
	panicOn(err)
	pp("got by = '%v'", string(by))

	cfg, err := tube.NewTubeConfigFromSexpString(string(by), nil)
	panicOn(err)
	// distinguish multiple tup clients
	cfg.MyName = "tup_" + tube.CryRand15B()
	cfg.PeerServiceName = tube.TUBE_CLIENT

	myHost := ipaddr.GetExternalIP()
	myPort := ipaddr.GetAvailPort()
	cfg.RpcCfg.ServerAddr = fmt.Sprintf("%v:%v", myHost, myPort)

	// set up our config
	const quiet = false
	const isTest = false
	cfg.Init(quiet, isTest)

	cfg.UseSimNet = false

	cfg.RpcCfg.TCPonly_no_TLS = cfg.TCPonly_no_TLS
	cfg.RpcCfg.ServerAutoCreateClientsToDialOtherServers = true
	cfg.RpcCfg.QuietTestMode = true

	cfg.ClientProdConfigSaneOrPanic()

	cfg.ConvertToExternalAddr()

	pp("cfg = '%v'", cfg.ShortSexpString(nil))

	//nodeID := rpc.NewCallID("")
	name := cfg.MyName
	node := tube.NewTubeNode(name, cfg)

	err = node.InitAndStart()
	panicOn(err)
	defer node.Close()

	// Use HelperFindLeader for better chance of locating a leader

	ctx := context.Background()

	// If requireOnlyContact is true,
	// then HelperFindLeader will
	// immediately exit(1) if the contactName is
	// not also the current leader.
	const requireOnlyContact = false

	ctx5, canc := context.WithTimeout(ctx, time.Second*5)
	leaderURL, leaderName, _, reallyLeader, _, err := node.HelperFindLeader(ctx5, cfg, cmdCfg.ContactName, requireOnlyContact, tube.KEEP_CKT_ONLY_IF_LEADER)
	canc()
	panicOn(err)
	if !reallyLeader {
		panic("could not find leader")
	}

	// when no leader, we hang, our tkt in awaitingLeader.
	pp("%v: calling node.CreateNewSession(leaderURL = '%v')", cfg.MyName, leaderURL)
	sess, redir, err := node.CreateNewSession(ctx, leaderName, leaderURL)
	panicOn(err)
	defer sess.Close()
	//pp("back from node.CreateNewSession(leaderURL='%v')", leaderURL)
	_ = redir

	needNewSess := func(sess *tube.Session, err error) (s2 *tube.Session) {
		if err == nil {
			return sess
		}
		for {
			errs := err.Error()
			if strings.Contains(errs, "call CreateNewSession first") ||
				strings.Contains(errs, "no leader known") {
				sess.Close()

				s2, redir, err = node.CreateNewSession(ctx, leaderName, leaderURL)
				if err == nil {
					return
				}
				time.Sleep(time.Second)

				ctx5, canc := context.WithTimeout(ctx, time.Second*5)
				leaderURL, leaderName, _, reallyLeader, _, err = node.HelperFindLeader(ctx5, cfg, cmdCfg.ContactName, requireOnlyContact, tube.KEEP_CKT_ONLY_IF_LEADER)
				canc()
				panicOn(err)
				if !reallyLeader {
					panic("could not find leader")
				}
				s2, redir, err = node.CreateNewSession(ctx, leaderName, leaderURL)
				if err == nil {
					return
				}
				continue
			}
			return sess
		}
	}
	// repl loop

	reader := bufio.NewReader(os.Stdin)

	// cwd is the current directory; relative paths resolve against it.
	var cwd tube.Path
	if cfg.TupDefaultTable != "" {
		cwd, err = resolvePath(nil, cfg.TupDefaultTable)
		panicOn(err)
	}
	fmt.Printf(`tup: the tube updater; use tup -v for diagnostics.
commands: launch zeus        : launch ZeusDB on Tube voters and shadows
          launch hermes      : launch Hermes on Tube voters and shadows
          ps                 : show the nodes and membership, as tubels does
          ps -ckt | -ckt2    :  ... with circuits (-ckt2: only those with dups)
          ps -c node         :  ... contacting node first
          ,,                 : list the current directory
          .key               : read key from current directory
          key                : read key from current directory (if not keyword)
          !key newval        : write newval to key in current directory
          &10s key newval    : write newval to key in current directory, 10s lease
          @dir key newval    : write newval to key in dir
          ,dir key           : read key from dir
          +dir {key} {endx}  : read  ascending key, key+1, ..., endx from dir
          -dir {key} {endx}  : read descending key, key-1, ..., endx from dir
                             :  {key} {endx} optional. + alone for current directory
          ^prefix {dir}      : prefix scan dir, returning only keys with prefix.
          del key            : delete key from current directory
          ls {dir}           : list dir's directories (ending in /) and keys
          show {dir}         : same as ls
          cd {dir}           : dir becomes the current directory; cd alone: /
          mkdir dir          : make dir, and any missing parents
          rmdir dir          : delete dir and its keys; fails if dir has subdirectories
          rmdir -r dir       : delete dir and everything below it
          mv old new         : move directory old to new
          ln -s target link  : make link, a symbolic link to target (a key or a
                             :  directory); the -s is optional. With no link, it is
                             :  made here under target's name; if link is a directory,
                             :  inside it. del link deletes a link.
paths: a/b/c is relative to the current directory, /a/b/c is absolute;
       .. is the parent; \/ is a slash inside a name.
          cas key old new    : if key holds old, replace old with new (compare and swap).

keywords: launch, ps, cas, cd, ls, show, mkdir, rmdir, mv, ln, del

`)
repl:
	for {
		targetTable := "." // the directory a command acts on: cwd unless named
		lead, ok := node.MyPeer.UserMeta.Get("leaderName")
		if ok && lead != "" {
			leaderName = lead
		}
		fmt.Printf("[%v connected](%v) > ", leaderName, cwd)
		line, err := getLine(reader)
		if err != nil {
			if err != io.EOF {
				fmt.Fprintf(os.Stderr, "error at repl getting a line: '%v'\n", err)
			}
			os.Exit(1)
		}
		args := strings.Fields(line)
		//pp("line '%v' -> args '%#v'", line, args)

		if len(args) == 0 {
			continue repl
		}

		if args[0] == "ps" {
			psCmd(ctx, os.Stdout, node, cfg, args[1:])
			continue repl
		}

		if args[0] == "ln" {
			if err := lnCmd(ctx, os.Stdout, sess, cwd, args[1:]); err != nil {
				fmt.Printf("error: %v\n", err)
				sess = needNewSess(sess, err)
			}
			continue repl
		}

		if args[0] == "launch" {
			if len(args) != 2 {
				fmt.Println("usage: launch zeus | launch hermes")
				continue repl
			}
			err := sess.Launch(ctx, args[1])
			if err != nil {
				fmt.Printf("launch: %v\n", err)
				sess = needNewSess(sess, err)
			} else {
				fmt.Printf("launch %s acknowledged\n", args[1])
			}
			continue repl
		}

		na := len(args)
		if na > 4 {
			fmt.Fprintf(os.Stderr, "tup syntax error: too many words.\n{cd,mv,ls,show {dir},cas key old new\n!x 100 will assign 100 to x.")
			continue repl
		}

		isSet := false
		isGet := false
		isDel := false
		isRenameTable := false
		isShowKeys := false
		isMakeTable := false
		isDeleteTable := false
		isRangeScan := false
		isRangeScanDescend := false
		isPrefixScan := false
		isPrefixScanDescend := false
		var leaseDur time.Duration
		var recursive bool

		var newTableName, keyEndx string
		key := args[0]
		var value string
		switch len(args) {
		case 1:
			switch key {
			case "show", ",,", "ls": // list the current directory
				isShowKeys = true
				key = ""
			case "cd":
				cwd = nil
				continue repl
			default:
				if key[0] == '.' {
					if key == "." {
						continue repl
					}
					key = key[1:]
					isGet = true
				} else if key[0] == ',' {
					if key == "," {
						fmt.Printf("no directory to read from\n")
						continue repl
					}
					targetTable = key[1:]
					fmt.Printf("error: from directory '%v': no key requested\n", targetTable)
					continue repl
				} else if key[0] == '+' {
					// full table key range scan, ascending
					if key == "+" {
						// use default targetTable
					} else {
						targetTable = key[1:]
					}
					isRangeScan = true
					isRangeScanDescend = false
					key = ""
				} else if key[0] == '^' {
					// prefix scan, ascending
					if key == "^" {
						fmt.Printf("error: ^ not follow by prefix; cannot have space after ^\n")
						continue repl
					} else {
						key = key[1:]
						isPrefixScan = true
					}
				} else if key[0] == '-' {
					// full table key range scan, descending
					if key == "-" {
						// use default targetTable
					} else {
						targetTable = key[1:]
					}
					isRangeScan = true
					isRangeScanDescend = true
					key = ""
				} else {
					isGet = true
				}
			}
		case 2:
			switch key {
			case "cd":
				dir, err := resolvePath(cwd, args[1])
				if err != nil {
					fmt.Printf("error: %v\n", err)
					continue repl
				}
				if _, err := sess.ListDir(ctx, dir.Text(), 0); err != nil {
					fmt.Printf("cd %v: %v\n", dir, err)
					sess = needNewSess(sess, err)
					continue repl
				}
				cwd = dir
			case "del":
				isDel = true
				key = args[1]
			case "show":
				isShowKeys = true
				key = args[1]
			case "ls":
				isShowKeys = true
				key = args[1]
			case "mkdir":
				isMakeTable = true
				key = args[1]
			case "rmdir":
				isDeleteTable = true
				key = args[1]
			default:
				if key[0] == '!' {
					if key == "!" {
						fmt.Printf("no key to set\n")
						continue repl
					}
					isSet = true
					key = key[1:]
					value = args[1]
				} else if key[0] == ',' {
					if key == "," {
						fmt.Printf("no directory to read from\n")
						continue repl
					}
					targetTable = key[1:]
					key = args[1]
					//pp("isGet: targetTable = '%v', key='%v'", targetTable, key)
					isGet = true
				} else if key[0] == '@' {
					if key == "@" {
						fmt.Printf("no directory to write to\n")
						continue repl
					}
					targetTable = key[1:]
					key = args[1]
					fmt.Printf("error: no value supplied to write to key '%v' in directory '%v'\n", key, targetTable)
					continue

				} else if key[0] == '+' {
					// key range scan, ascending, no endx
					if key == "+" {
						fmt.Printf("no directory to read key range from\n")
						continue repl
					}
					isRangeScan = true
					isRangeScanDescend = false
					targetTable = key[1:]
					key = args[1]
					//keyEndx = args[2]
					//pp("rangeScan targetTable='%v'; key='%v'; keyEndx='%v'", targetTable, key, keyEndx)
				} else if key[0] == '^' {
					// prefix scan, ascending
					if key == "^" {
						fmt.Printf("error: ^ not follow by prefix; cannot have space after ^\n")
						continue repl
					} else {
						key = key[1:]
						isPrefixScan = true
						targetTable = args[1]
					}
				} else if key[0] == '-' {
					// key range scan, descending, no endx
					if key == "-" {
						fmt.Printf("no directory to read key range from\n")
						continue repl
					}
					isRangeScan = true
					isRangeScanDescend = true
					targetTable = key[1:]
					key = args[1]
					//keyEndx = args[2]
					//pp("rangeScan targetTable='%v'; key='%v'; keyEndx='%v'", targetTable, key, keyEndx)
				}
			} // end switch key
		case 3:
			switch key {
			case "mv": // ,"rename":
				isRenameTable = true
				key = args[1]
				newTableName = args[2]
			case "rmdir":
				if args[1] != "-r" {
					fmt.Printf("usage: rmdir dir | rmdir -r dir\n")
					continue repl
				}
				isDeleteTable = true
				recursive = true
				key = args[2]
			default:
				if key[0] == '@' {
					if key == "@" {
						fmt.Printf("no directory to write to\n")
						continue repl
					}
					isSet = true
					targetTable = key[1:]
					key = args[1]
					value = args[2]
				} else if key[0] == '&' {
					// &10s key newval    : write newval to key in current table, 10s lease
					if key == "&" {
						fmt.Printf("& leased write error: no lease duration provided\n")
						continue repl
					}
					dur, err := time.ParseDuration(key[1:])
					if err != nil {
						fmt.Printf("& lease duration parsing error, could not parse '%v' as duration: '%v'\n", key[1:], err)
						continue repl
					}
					isSet = true
					leaseDur = dur
					key = args[1]
					value = args[2]

				} else if key[0] == '+' {
					// key range scan, ascending
					if key == "+" {
						fmt.Printf("no directory to read key range from\n")
						continue repl
					}
					isRangeScan = true
					isRangeScanDescend = false
					targetTable = key[1:]
					key = args[1]
					keyEndx = args[2]
					//pp("rangeScan targetTable='%v'; key='%v'; keyEndx='%v'", targetTable, key, keyEndx)
				} else if key[0] == '-' {
					// key range scan, descending
					if key == "-" {
						fmt.Printf("no directory to read key range from\n")
						continue repl
					}
					isRangeScan = true
					isRangeScanDescend = true
					targetTable = key[1:]
					key = args[1]
					keyEndx = args[2]
					//pp("rangeScan targetTable='%v'; key='%v'; keyEndx='%v'", targetTable, key, keyEndx)
				} else {
					fmt.Printf("syntax error: the 3 word commands start with 'mv' and '@'.\n")
					continue repl
				}
			}
		case 4:
			switch key {
			case "cas":
				// cas key old new
				key = args[1]
				oldval := args[2]
				if oldval == "''" {
					oldval = "" // empty string
				}
				newval := args[3]
				const leaseAutoDel = false
				tkt, err := sess.CAS(ctx, cwd.Text(), tube.Key(key), tube.Val(oldval), tube.Val(newval), 0, "", leaseDur, leaseAutoDel, 0, 0)
				if err != nil {
					fmt.Printf("error: %v\n", err)
					sess = needNewSess(sess, err)
				} else {
					if tkt.CASwapped {
						fmt.Printf("cas accepted: %v <- %v\n", key, string(newval))
					} else {
						fmt.Printf("cas rejected, cur val: %v\n", tube.StringFromVtype(tkt.CASRejectedBecauseCurVal, tkt.Vtype))
					}
				}
			default:
				fmt.Printf("syntax error: the only 4 word command is 'cas'\n")
				continue repl
			}
		}

		dir, err := resolvePath(cwd, targetTable)
		if err != nil {
			fmt.Printf("error: %v\n", err)
			continue repl
		}
		switch {
		case isPrefixScan:
			tktRange, err := sess.ReadPrefixRange(ctx, dir.Text(), tube.Key(key), isPrefixScanDescend, 0)
			if err != nil {
				fmt.Printf("error in prefix-range scan of directory '%v' for keys prefixed with '%v'; error= %v\n", dir, key, err)
				sess = needNewSess(sess, err)
			} else {
				if tktRange.Err != nil {
					fmt.Printf("error in prefix-range scan of directory '%v' with prefix '%v': %v\n", dir, key, tktRange.Err)
					sess = needNewSess(sess, err)

				} else {
					if tktRange.KeyValRangeScan == nil {
						fmt.Printf("(0 keys back)\n") // empty result set back (from range scan of table from '%v' to '%v').\n", dir, key, keyEndx)
					} else {
						seen := 0
						if isPrefixScanDescend {
							for k, leaf := range tktRange.KeyValRangeScan.Descend() {
								var leaseInfo string
								if leaf.Leasor != "" {
									leaseInfo = leaseInfoFromLeaf(leaf)
								}
								fmt.Printf("\n[%03d] (from directory '%v') read key '%v' of type '%v': %v%v\n", seen, dir, string(k), leaf.Vtype, tube.StringFromVtype(leaf.Value, leaf.Vtype), leaseInfo)
								seen++
							}
						} else {
							for k, leaf := range tktRange.KeyValRangeScan.Ascend() {
								var leaseInfo string
								if leaf.Leasor != "" {
									leaseInfo = leaseInfoFromLeaf(leaf)
								}

								fmt.Printf("\n[%03d] (from directory '%v') read key '%v' of type '%v': %v%v\n", seen, dir, string(k), leaf.Vtype, tube.StringFromVtype(leaf.Value, leaf.Vtype), leaseInfo)
								seen++
							}
						}
						fmt.Printf("(%v keys back)\n", seen)
					}
				}
			}

		case isRangeScan:
			tktRange, err := sess.ReadKeyRange(ctx, dir.Text(), tube.Key(key), tube.Key(keyEndx), isRangeScanDescend, 0)
			if err != nil {
				fmt.Printf("error in range scan of directory '%v' for keys from '%v':'%v'; error= %v\n", dir, key, keyEndx, err)
				sess = needNewSess(sess, err)
			} else {
				if tktRange.Err != nil {
					fmt.Printf("error in range scan of directory '%v' from '%v' to '%v': %v\n", dir, key, keyEndx, tktRange.Err)
					sess = needNewSess(sess, err)

				} else {
					if tktRange.KeyValRangeScan == nil {
						fmt.Printf("(0 keys back)\n") // empty result set back (from range scan of table from '%v' to '%v').\n", dir, key, keyEndx)
					} else {
						seen := 0
						if isRangeScanDescend {
							for k, leaf := range tktRange.KeyValRangeScan.Descend() {
								var leaseInfo string
								if leaf.Leasor != "" {
									leaseInfo = leaseInfoFromLeaf(leaf)
								}

								fmt.Printf("\n[%03d] (from directory '%v') read key '%v' (version: %v) of type '%v': %v%v\n", seen, dir, string(k), leaf.Version, leaf.Vtype, tube.StringFromVtype(leaf.Value, leaf.Vtype), leaseInfo)
								seen++
							}
						} else {
							for k, leaf := range tktRange.KeyValRangeScan.Ascend() {
								var leaseInfo string
								if leaf.Leasor != "" {
									leaseInfo = leaseInfoFromLeaf(leaf)
								}

								fmt.Printf("\n[%03d] (from directory '%v') read key '%v' (version %v) of type '%v': %v%v\n", seen, dir, string(k), leaf.Version, leaf.Vtype, tube.StringFromVtype(leaf.Value, leaf.Vtype), leaseInfo)
								seen++
							}
						}
						fmt.Printf("(%v keys back)\n", seen)
					}
				}
			}

		case isRenameTable:
			from, err := resolvePath(cwd, key)
			if err == nil {
				var to tube.Path
				if to, err = resolvePath(cwd, newTableName); err == nil {
					if _, err = sess.MoveDir(ctx, from.Text(), to.Text(), 0); err == nil {
						fmt.Printf("moved directory: '%v' -> '%v'\n", from, to)
						continue repl
					}
				}
			}
			fmt.Printf("error moving directory '%v' to '%v': %v\n", key, newTableName, err)
			sess = needNewSess(sess, err)

		case isMakeTable:
			mk, err := resolvePath(cwd, key)
			if err == nil {
				_, err = sess.MakeDir(ctx, mk.Text(), 0)
			}
			if err != nil {
				fmt.Printf("error on mkdir '%v': %v\n", key, err)
				sess = needNewSess(sess, err)
			} else {
				fmt.Printf("made directory: '%v'\n", mk)
			}

		case isDeleteTable:
			rm, err := resolvePath(cwd, key)
			if err == nil {
				_, err = sess.DeleteDir(ctx, rm.Text(), recursive, 0)
			}
			if err != nil {
				fmt.Printf("error on rmdir '%v': %v\n", key, err)
				sess = needNewSess(sess, err)
			} else {
				fmt.Printf("deleted directory: '%v' (recursive: %v)\n", rm, recursive)
				if rm.Contains(cwd) && !rm.Equal(nil) {
					cwd = rm.Parent()
				}
			}

		case isDel:
			_, err := sess.DeleteKey(ctx, cwd.Text(), tube.Key(key), 0)
			if err != nil {
				fmt.Printf("error on delete key '%v' from '%v': %v\n", key, cwd, err)
				sess = needNewSess(sess, err)

			} else {
				fmt.Printf("deleted from '%v' key: '%v'\n", cwd, key)
			}

		case isShowKeys:
			ls, err := resolvePath(cwd, key)
			if err == nil {
				err = lsDir(ctx, os.Stdout, sess, ls)
			}
			if err != nil {
				fmt.Printf("error: %v\n", err)
				sess = needNewSess(sess, err)
			}

		case isSet:
			const leaseAutoDelFalse = false
			_, err := sess.Write(ctx, dir.Text(), tube.Key(key), tube.Val(value), 0, "", leaseDur, leaseAutoDelFalse)
			if err != nil {
				fmt.Printf("error: %v\n", err)
				sess = needNewSess(sess, err)

			} else {
				if leaseDur > 0 {
					fmt.Printf("wrote: %v <- %v (in directory '%v') (leaseDur: %v)\n", key, value, dir, leaseDur)
				} else {
					fmt.Printf("wrote: %v <- %v (in directory '%v')\n", key, value, dir)
				}
			}

		case isGet:
			tktR, err := sess.Read(ctx, dir.Text(), tube.Key(key), 0)
			if err != nil {
				fmt.Printf("error on read key '%v': %v\n", key, err)
				sess = needNewSess(sess, err)

			} else {
				readVal := tktR.Val
				var leaseInfo string
				if tktR.Leasor != "" {
					leaf := &leased.Leaf{
						Leasor:       tktR.Leasor,
						LeaseEpoch:   tktR.LeaseEpoch,
						LeaseUntilTm: tktR.LeaseUntilTm,
						Version:      tktR.VersionRead,
						AutoDelete:   tktR.LeaseAutoDel,
					}
					leaseInfo = leaseInfoFromLeaf(leaf)
				}
				fmt.Printf("(from directory '%v') read key '%v' (version %v) of type '%v': %v%v\n", dir, key, tktR.VersionRead, tktR.Vtype, tube.StringFromVtype(readVal, tktR.Vtype), leaseInfo)
			}
		}
	} // end repl for loop
}

func getLine(reader *bufio.Reader) (string, error) {
	line := make([]byte, 0)
	for {
		linepart, hasMore, err := reader.ReadLine()
		if err != nil {
			return "", err
		}
		line = append(line, linepart...)
		if !hasMore {
			break
		}
	}
	return string(line), nil
}

func leaseInfoFromLeaf(leaf *leased.Leaf) string {
	left := leaf.LeaseUntilTm.Sub(time.Now())
	var lefts string
	if left <= 0 {
		lefts = fmt.Sprintf("(lease expired %v ago)", -left)
	} else {
		lefts = fmt.Sprintf("(%v left)", left)
	}
	return fmt.Sprintf(" %v   Leasor:'%v'; LeaseEpoch='%v' (T0:%v ago at %v);  LeaseUntilTm='%v' %v (leaf.Version='%v'; auto-delete: %v; LeaseRenewalElap: '%v')", nice(time.Now()), leaf.Leasor, leaf.LeaseEpoch, time.Since(leaf.LeaseEpochT0), nice(leaf.LeaseEpochT0), nice(leaf.LeaseUntilTm), lefts, leaf.Version, leaf.AutoDelete, leaf.LeaseRenewalElap)
}
