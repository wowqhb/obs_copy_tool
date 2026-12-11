package main

import (
	"flag"
	"log"
	"os"

	"github.com/wowqhb/obs_copy_tool"

	"github.com/huaweicloud/huaweicloud-sdk-go-obs/obs"
)

func main() {
	log.Println("========start running========")
	configFile := flag.String("config", obs_copy_tool.DefaultConfigFile, "config.yaml path")
	workers := flag.Int("workers", 4, "concurrent copy workers")
	dryRun := flag.Bool("dry-run", false, "only list objects and print the copy plan")
	overwrite := flag.Bool("overwrite", false, "overwrite existing objects in destination bucket")
	flag.Parse()

	cfg, err := obs_copy_tool.LoadConfig(*configFile)
	if err != nil {
		log.Fatalf("load config: %v", err)
	}

	srcClient, err := obs.New(cfg.OBS.AccessKey, cfg.OBS.AccessSec, cfg.OBS.Endpoint,
		obs.WithSignature(obs.SignatureV2))
	if err != nil {
		log.Fatalf("create source client: %v", err)
	}
	dstClient, err := obs.New(cfg.OBS.AccessKey, cfg.OBS.AccessSec, cfg.OBS.Endpoint,
		obs.WithSignature(obs.SignatureV2))
	if err != nil {
		srcClient.Close()
		log.Fatalf("create destination client: %v", err)
	}
	defer srcClient.Close()
	defer dstClient.Close()

	c := &obs_copy_tool.Copier{SrcClient: srcClient, DstClient: dstClient, Cfg: cfg}
	if *dryRun {
		if err := c.DryRun(); err != nil {
			log.Fatalf("dry run: %v", err)
		}
		return
	}

	if err := c.Run(*workers, *overwrite); err != nil {
		log.Fatalf("copy: %v", err)
	}
	log.Printf("all done: copied=%d skipped=%d failed=%d bytes=%d",
		c.Copied.Load(), c.Skipped.Load(), c.Failed.Load(), c.Bytes.Load())
	if c.Failed.Load() > 0 {
		os.Exit(1)
	}
	log.Println("========end running========")
}
