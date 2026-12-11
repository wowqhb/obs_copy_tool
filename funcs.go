// obs_copy_tool 在同一个华为 OBS 账号内跨 bucket 复制对象。
// 使用 OBS 服务端 CopyObject / CopyPart 接口，数据不经过本机。
package obs_copy_tool

import (
	"errors"
	"fmt"
	"log"
	"os"
	"strings"
	"sync"
	"sync/atomic"

	"github.com/huaweicloud/huaweicloud-sdk-go-obs/obs"
	"gopkg.in/yaml.v3"
)

const (
	DefaultConfigFile = "config.yaml"
	ListPageSize      = 1000
	// CopyObject 单次复制源对象最大 5 GB；超过则使用分段复制。
	MaxSingleCopySize int64 = 5 * 1024 * 1024 * 1024
	CopyPartSize      int64 = 100 * 1024 * 1024
	MinMultipartSize  int64 = 100 * 1024 * 1024
)

type Config struct {
	OBS struct {
		AccessKey string       `yaml:"accessKey"`
		AccessSec string       `yaml:"accessSec"`
		Endpoint  string       `yaml:"endpoint"`
		Src       BucketConfig `yaml:"src"`
		Dst       BucketConfig `yaml:"dst"`
	} `yaml:"obs"`
}

type BucketConfig struct {
	Bucket  string `yaml:"bucket"`
	RootDir string `yaml:"root_dir"`
}

type Copier struct {
	SrcClient *obs.ObsClient
	DstClient *obs.ObsClient
	Cfg       Config

	Copied  atomic.Int64
	Skipped atomic.Int64
	Failed  atomic.Int64
	Bytes   atomic.Int64
}

func LoadConfig(filename string) (Config, error) {
	var cfg Config
	data, err := os.ReadFile(filename)
	if err != nil {
		return cfg, err
	}
	if err := yaml.Unmarshal(data, &cfg); err != nil {
		return cfg, err
	}
	if cfg.OBS.AccessKey == "" || cfg.OBS.AccessSec == "" || cfg.OBS.Endpoint == "" {
		return cfg, errors.New("config: obs.accessKey / accessSec / endpoint are required")
	}
	if cfg.OBS.Src.Bucket == "" || cfg.OBS.Dst.Bucket == "" {
		return cfg, errors.New("config: obs.src.bucket / obs.dst.bucket are required")
	}
	if cfg.OBS.Src.Bucket == cfg.OBS.Dst.Bucket && PrefixOf(cfg.OBS.Src.RootDir) == PrefixOf(cfg.OBS.Dst.RootDir) {
		return cfg, errors.New("config: source and destination are the same location")
	}
	return cfg, nil
}

// PrefixOf 把 root_dir 规范化为 OBS 对象键前缀：无前导 /，非空时末尾补 /。
func PrefixOf(root string) string {
	p := strings.Trim(strings.TrimSpace(root), "/")
	if p == "" {
		return ""
	}
	return p + "/"
}

// ListObjects 列出 rootDir 下所有对象（含子目录），自动处理分页。
func ListObjects(client *obs.ObsClient, bucket, prefix string) ([]string, error) {
	var keys []string
	marker := ""
	for {
		output, err := client.ListObjects(&obs.ListObjectsInput{
			Bucket: bucket,
			Marker: marker,
			ListObjsInput: obs.ListObjsInput{
				Prefix:  prefix,
				MaxKeys: ListPageSize,
			},
		})
		if err != nil {
			return nil, err
		}
		if output.StatusCode >= 300 {
			return nil, fmt.Errorf("ListObjects status=%d requestId=%s", output.StatusCode, output.RequestId)
		}
		for _, item := range output.Contents {
			// 跳过目录占位对象（大小为 0 且以 / 结尾）。
			if strings.HasSuffix(item.Key, "/") && item.Size == 0 {
				continue
			}
			keys = append(keys, item.Key)
		}
		if !output.IsTruncated {
			break
		}
		nextMarker := output.NextMarker
		if nextMarker == "" && len(output.Contents) > 0 {
			nextMarker = output.Contents[len(output.Contents)-1].Key
		}
		if nextMarker == "" || nextMarker == marker {
			return nil, errors.New("ListObjects pagination did not advance")
		}
		marker = nextMarker
	}
	return keys, nil
}

func (c *Copier) DestinationKey(srcKey string) string {
	rel := strings.TrimPrefix(srcKey, PrefixOf(c.Cfg.OBS.Src.RootDir))
	return PrefixOf(c.Cfg.OBS.Dst.RootDir) + rel
}

func (c *Copier) DryRun() error {
	src, dst := c.Cfg.OBS.Src, c.Cfg.OBS.Dst
	keys, err := ListObjects(c.SrcClient, src.Bucket, PrefixOf(src.RootDir))
	if err != nil {
		return fmt.Errorf("list source bucket: %w", err)
	}
	log.Printf("dry run: %d object(s) under %s/%s", len(keys), src.Bucket, src.RootDir)
	for _, key := range keys {
		fmt.Printf("%s/%s  ->  %s/%s\n", src.Bucket, key, dst.Bucket, c.DestinationKey(key))
	}
	return nil
}

func (c *Copier) Run(workers int, overwrite bool) error {
	if workers < 1 {
		return errors.New("workers must be >= 1")
	}
	src := c.Cfg.OBS.Src
	keys, err := ListObjects(c.SrcClient, src.Bucket, PrefixOf(src.RootDir))
	if err != nil {
		return fmt.Errorf("list source bucket: %w", err)
	}
	log.Printf("found %d object(s) under %s/%s", len(keys), src.Bucket, src.RootDir)

	jobs := make(chan string)
	var wg sync.WaitGroup
	for i := 0; i < workers && i < len(keys); i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for key := range jobs {
				if err := c.CopyOne(key, overwrite); err != nil {
					c.Failed.Add(1)
					log.Printf("FAIL %s -> %s: %v", key, c.DestinationKey(key), err)
				}
			}
		}()
	}
	for _, key := range keys {
		jobs <- key
	}
	close(jobs)
	wg.Wait()
	return nil
}

func (c *Copier) CopyOne(srcKey string, overwrite bool) error {
	src, dst := c.Cfg.OBS.Src, c.Cfg.OBS.Dst
	dstKey := c.DestinationKey(srcKey)

	if !overwrite && c.ObjectExists(dst.Bucket, dstKey) {
		c.Skipped.Add(1)
		log.Printf("SKIP %s/%s (already exists)", dst.Bucket, dstKey)
		return nil
	}

	meta, err := c.SrcClient.GetObjectMetadata(&obs.GetObjectMetadataInput{Bucket: src.Bucket, Key: srcKey})
	if err != nil {
		return fmt.Errorf("GetObjectMetadata: %w", err)
	}
	if meta.StatusCode >= 300 {
		return fmt.Errorf("GetObjectMetadata status=%d requestId=%s", meta.StatusCode, meta.RequestId)
	}
	size := meta.ContentLength

	if size < MinMultipartSize || size > MaxSingleCopySize {
		err = c.SimpleCopy(srcKey, dstKey)
	} else {
		err = c.MultipartCopy(srcKey, dstKey, size, meta)
	}
	if err != nil {
		return err
	}
	c.Copied.Add(1)
	c.Bytes.Add(size)
	log.Printf("OK %s/%s -> %s/%s (%d bytes)", src.Bucket, srcKey, dst.Bucket, dstKey, size)
	return nil
}

func (c *Copier) ObjectExists(bucket, key string) bool {
	out, err := c.DstClient.GetObjectMetadata(&obs.GetObjectMetadataInput{Bucket: bucket, Key: key})
	return err == nil && out != nil && out.StatusCode >= 200 && out.StatusCode < 300
}

func (c *Copier) SimpleCopy(srcKey, dstKey string) error {
	src, dst := c.Cfg.OBS.Src, c.Cfg.OBS.Dst
	out, err := c.DstClient.CopyObject(&obs.CopyObjectInput{
		Bucket:           dst.Bucket,
		Key:              dstKey,
		CopySourceBucket: src.Bucket,
		CopySourceKey:    srcKey,
		// COPY 保留源对象的元数据、ContentType 和 ACL。
		MetadataDirective: obs.CopyMetadata,
	})
	if err != nil {
		return fmt.Errorf("CopyObject: %w", err)
	}
	if out.StatusCode >= 300 {
		return fmt.Errorf("CopyObject status=%d requestId=%s", out.StatusCode, out.RequestId)
	}
	return nil
}

func (c *Copier) MultipartCopy(srcKey, dstKey string, size int64, meta *obs.GetObjectMetadataOutput) error {
	src, dst := c.Cfg.OBS.Src, c.Cfg.OBS.Dst

	// 分段复制阶段保留源对象的存储类型；简单复制由服务端自动保留。
	storageClass := meta.StorageClass
	if storageClass == "" {
		storageClass = obs.StorageClassStandard
	}

	init, err := c.DstClient.InitiateMultipartUpload(&obs.InitiateMultipartUploadInput{
		ObjectOperationInput: obs.ObjectOperationInput{
			Bucket:       dst.Bucket,
			Key:          dstKey,
			StorageClass: storageClass,
			Metadata:     meta.Metadata,
		},
		HttpHeader: meta.HttpHeader,
	})
	if err != nil {
		return fmt.Errorf("InitiateMultipartUpload: %w", err)
	}
	uploadID := init.UploadId
	if uploadID == "" {
		return errors.New("InitiateMultipartUpload returned empty uploadId")
	}
	abort := func() {
		if _, err := c.DstClient.AbortMultipartUpload(&obs.AbortMultipartUploadInput{
			Bucket: dst.Bucket, Key: dstKey, UploadId: uploadID,
		}); err != nil {
			log.Printf("WARN abort multipart upload %s: %v", uploadID, err)
		}
	}

	var parts []obs.Part
	for partNum, start := 1, int64(0); start < size; partNum, start = partNum+1, start+CopyPartSize {
		end := start + CopyPartSize - 1
		if end >= size {
			end = size - 1
		}
		out, err := c.DstClient.CopyPart(&obs.CopyPartInput{
			Bucket:               dst.Bucket,
			Key:                  dstKey,
			UploadId:             uploadID,
			PartNumber:           partNum,
			CopySourceBucket:     src.Bucket,
			CopySourceKey:        srcKey,
			CopySourceRangeStart: start,
			CopySourceRangeEnd:   end,
		})
		if err != nil {
			abort()
			return fmt.Errorf("CopyPart %d: %w", partNum, err)
		}
		if out.StatusCode >= 300 {
			abort()
			return fmt.Errorf("CopyPart %d status=%d requestId=%s", partNum, out.StatusCode, out.RequestId)
		}
		parts = append(parts, obs.Part{PartNumber: partNum, ETag: out.ETag})
	}

	if _, err := c.DstClient.CompleteMultipartUpload(&obs.CompleteMultipartUploadInput{
		Bucket:   dst.Bucket,
		Key:      dstKey,
		UploadId: uploadID,
		Parts:    parts,
	}); err != nil {
		abort()
		return fmt.Errorf("CompleteMultipartUpload: %w", err)
	}
	return nil
}
