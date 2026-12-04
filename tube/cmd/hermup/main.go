// Command hermup explores and updates a running Hermes database.
package main

import (
	"os"

	"github.com/glycerine/rpc_hybrid/tube/dbclient"
	"github.com/glycerine/rpc_hybrid/tube/kvrepl"
)

func main() { os.Exit(kvrepl.Main(dbclient.Hermes, "hermup")) }
