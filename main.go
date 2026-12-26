// duolink merges the Mac's Wi-Fi and a USB-tethered iPhone into one faster connection through our own server.
package main

import (
	"fmt"
	"log"
	"os"
)

func main() {
	cmd := ""
	if len(os.Args) > 1 {
		cmd = os.Args[1]
	}
	var err error
	switch cmd {
	case "server":
		err = serve()
	case "client":
		err = runClient()
	case "on":
		err = turnOn()
	case "off":
		err = turnOff()
	case "status":
		err = printStatus()
	case "bench":
		err = bench()
	case "merge", "wifi", "phone":
		err = os.WriteFile(configPath("mode"), []byte(cmd), 0o600)
	default:
		fmt.Println("usage: duolink on | off | status | bench | merge | wifi | phone")
		os.Exit(2)
	}
	if err != nil {
		log.Fatal(err)
	}
}
