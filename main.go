package main

import (
	"flag"
	"fmt"
	"os"
)

func main() {
	var (
		mode       = flag.String("mode", "both", "运行方式: fuzz | serve | both")
		seed       = flag.Int64("seed", 42, "随机种子")
		objects    = flag.Int("objects", 30000, "自测对象规模")
		steps      = flag.Int("steps", 120, "自测步数")
		addr       = flag.String("addr", ":8080", "网页监听地址")
		webObjects = flag.Int("web-objects", 2500, "网页演示对象规模")
	)
	flag.Parse()

	if *mode == "fuzz" || *mode == "both" {
		fmt.Printf("== 自测: seed=%d objects=%d steps=%d ==\n", *seed, *objects, *steps)
		if err := RunFuzz(*seed, *steps, *objects, true); err != nil {
			fmt.Println("自测失败:", err)
			os.Exit(1)
		}
		fmt.Println("自测通过: 每一步与参照结果全部吻合,该删的都删了,不该删的一个没少")
	}
	if *mode == "serve" || *mode == "both" {
		fmt.Printf("网页: http://localhost%s\n", *addr)
		Serve(*addr, *seed+1, *webObjects)
	}
}
