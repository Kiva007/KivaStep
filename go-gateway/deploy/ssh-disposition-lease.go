// Synthetic Linux writer-lease contender; intentionally not the gateway.
package main

import (
 "fmt"
 "io"
 "os"
 "syscall"
)

func main() {
 if len(os.Args) != 2 { os.Exit(2) }
 f, err := os.OpenFile(os.Args[1], os.O_RDWR|syscall.O_NOFOLLOW, 0)
 if err != nil { panic(err) }
 defer f.Close()
 if err := syscall.Flock(int(f.Fd()), syscall.LOCK_EX|syscall.LOCK_NB); err != nil {
  if err == syscall.EWOULDBLOCK { os.Exit(73) }
  panic(err)
 }
 fmt.Println("ready")
 if _, err := io.Copy(io.Discard, os.Stdin); err != nil { panic(err) }
}
