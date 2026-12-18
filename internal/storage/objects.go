// Copyright 2026 ClarityNxt
// SPDX-License-Identifier: Apache-2.0

package storage

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"sync"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/aws-sdk-go-v2/service/s3/types"
)

// objects is direct object-storage access for what Lance doesn't do: deleting retired
// datasets, writing catalog files, copying windows to the disk cache.
type objects struct{ c *s3.Client }

func (s *Store) objectClient(ctx context.Context) (*objects, error) {
	s.objOnce.Do(func() {
		var c *s3.Client
		c, s.objErr = s3Client(ctx, s.opts.StorageOptions)
		s.obj = &objects{c}
	})
	return s.obj, s.objErr
}

func splitS3(uri string) (bucket, key string, err error) {
	u, err := url.Parse(uri)
	if err != nil || u.Scheme != "s3" {
		return "", "", fmt.Errorf("not an s3:// URI: %s", uri)
	}
	return u.Host, strings.TrimPrefix(u.Path, "/"), nil
}

// deletePrefix deletes every object under uri/ (a dataset directory).
func (o *objects) deletePrefix(ctx context.Context, uri string) error {
	bucket, prefix, err := splitS3(strings.TrimRight(uri, "/"))
	if err != nil {
		return err
	}
	prefix += "/"
	p := s3.NewListObjectsV2Paginator(o.c, &s3.ListObjectsV2Input{Bucket: &bucket, Prefix: &prefix})
	for p.HasMorePages() {
		page, err := p.NextPage(ctx)
		if err != nil {
			return err
		}
		if len(page.Contents) == 0 {
			continue
		}
		ids := make([]types.ObjectIdentifier, len(page.Contents))
		for i, obj := range page.Contents {
			ids[i] = types.ObjectIdentifier{Key: obj.Key}
		}
		out, err := o.c.DeleteObjects(ctx, &s3.DeleteObjectsInput{Bucket: &bucket, Delete: &types.Delete{Objects: ids, Quiet: aws.Bool(true)}})
		if err != nil {
			return err
		}
		if len(out.Errors) > 0 {
			return fmt.Errorf("delete %s: %s", aws.ToString(out.Errors[0].Key), aws.ToString(out.Errors[0].Message))
		}
	}
	return nil
}

func (o *objects) put(ctx context.Context, uri string, data []byte, contentType string) error {
	bucket, key, err := splitS3(uri)
	if err != nil {
		return err
	}
	_, err = o.c.PutObject(ctx, &s3.PutObjectInput{Bucket: &bucket, Key: &key, Body: bytes.NewReader(data), ContentType: &contentType})
	return err
}

// writeFile writes data to a local path or an s3:// URI (atomically for local files).
func (s *Store) writeFile(ctx context.Context, uri string, data []byte, contentType string) error {
	if strings.HasPrefix(uri, "s3://") {
		o, err := s.objectClient(ctx)
		if err != nil {
			return err
		}
		return o.put(ctx, uri, data, contentType)
	}
	if strings.Contains(uri, "://") {
		return fmt.Errorf("storage: unsupported URI %s", uri)
	}
	if err := os.MkdirAll(filepath.Dir(uri), 0o755); err != nil {
		return err
	}
	tmp := uri + ".tmp"
	if err := os.WriteFile(tmp, data, 0o644); err != nil {
		return err
	}
	return os.Rename(tmp, uri)
}

func removeAll(path string) error { return os.RemoveAll(path) }

// downloadPrefix copies every object under uri/ (a dataset directory) into dst, with 16
// parallel downloads.
func (o *objects) downloadPrefix(ctx context.Context, uri, dst string) error {
	bucket, prefix, err := splitS3(strings.TrimRight(uri, "/"))
	if err != nil {
		return err
	}
	prefix += "/"
	var keys []string
	p := s3.NewListObjectsV2Paginator(o.c, &s3.ListObjectsV2Input{Bucket: &bucket, Prefix: &prefix})
	for p.HasMorePages() {
		page, err := p.NextPage(ctx)
		if err != nil {
			return err
		}
		for _, obj := range page.Contents {
			keys = append(keys, *obj.Key)
		}
	}
	jobs := make(chan string)
	errc := make(chan error, 1)
	var wg sync.WaitGroup
	for range 16 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for k := range jobs {
				if err := o.download(ctx, bucket, k, filepath.Join(dst, filepath.FromSlash(strings.TrimPrefix(k, prefix)))); err != nil {
					select {
					case errc <- err:
					default:
					}
				}
			}
		}()
	}
	for _, k := range keys {
		jobs <- k
	}
	close(jobs)
	wg.Wait()
	select {
	case err := <-errc:
		return err
	default:
		return nil
	}
}

func (o *objects) download(ctx context.Context, bucket, key, dst string) error {
	if err := os.MkdirAll(filepath.Dir(dst), 0o755); err != nil {
		return err
	}
	out, err := o.c.GetObject(ctx, &s3.GetObjectInput{Bucket: &bucket, Key: &key})
	if err != nil {
		return err
	}
	defer out.Body.Close()
	f, err := os.Create(dst)
	if err != nil {
		return err
	}
	if _, err := io.Copy(f, out.Body); err != nil {
		f.Close()
		return err
	}
	return f.Close()
}
