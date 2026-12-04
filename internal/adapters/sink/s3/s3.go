// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at https://mozilla.org/MPL/2.0/.
// SPDX-License-Identifier: MPL-2.0

// Package s3 writes OTLP signal groups to S3-compatible object storage.
package s3

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"strings"
	"sync"
	"time"
	"uuid"

	"github.com/go-playground/validator/v10"
	"github.com/minio/minio-go/v7"
	"github.com/minio/minio-go/v7/pkg/s3utils"
	"golang.org/x/sync/errgroup"
	"google.golang.org/protobuf/proto"

	"github.com/go-tram/tram/internal/adapters/sink/base"
	"github.com/go-tram/tram/internal/adapters/sink/celentry"
	"github.com/go-tram/tram/internal/core/domain"
)

const (
	Type = "s3"

	defaultExtension = "pb"
	defaultTimeout   = 5 * time.Second
	protobufType     = "application/x-protobuf"
	gzipEncoding     = "gzip"

	// Bounds the uploads of one event that run at the same time, e.g. one per
	// prefix group of an object_key expression.
	maxConcurrentUploads = 16
)

type objectUploader interface {
	PutObject(context.Context, string, string, io.Reader, int64, minio.PutObjectOptions) (minio.UploadInfo, error)
}

type object struct {
	key     string
	signal  domain.Signal
	payload proto.Message
	data    []byte
}

type Sink struct {
	*base.Sink[Spec]

	client       objectUploader
	closeClient  func()
	destinations celentry.Programs
	logger       *slog.Logger
	timeout      time.Duration
}

func New(spec domain.SinkSpec, validator *validator.Validate, logger *slog.Logger) (*Sink, error) {
	baseSink, err := base.New[Spec](spec.Name, spec.From, spec.Spec, validator)
	if err != nil {
		return nil, fmt.Errorf("invalid S3 sink spec: %w", err)
	}

	config := baseSink.Spec()
	if err = s3utils.CheckValidBucketName(config.Bucket); err != nil {
		return nil, fmt.Errorf("invalid S3 bucket: %w", err)
	}
	extension := strings.TrimPrefix(config.FilenameExtension, ".")
	switch {
	case config.FilenameExtension == "":
		config.FilenameExtension = defaultExtension
	case extension == "" || strings.ContainsAny(extension, `/\\`) || strings.TrimSpace(extension) != extension:
		return nil, fmt.Errorf("invalid filename_extension %q", config.FilenameExtension)
	default:
		config.FilenameExtension = extension
	}
	timeout, err := parseTimeout(config.Timeout)
	if err != nil {
		return nil, err
	}
	keys := config.ObjectKey
	destinations, err := celentry.Compile(celentry.Expressions{
		Logs: keys.Logs, Metrics: keys.Metrics, Traces: keys.Traces,
	})
	if err != nil {
		return nil, fmt.Errorf("invalid object_key expression: %w", err)
	}

	client, closeClient, err := newClient(config)
	if err != nil {
		return nil, err
	}
	return &Sink{
		Sink: baseSink, client: client, closeClient: closeClient, destinations: destinations,
		logger: logger.With(slog.String("sink", spec.Name)), timeout: timeout,
	}, nil
}

func parseTimeout(raw string) (time.Duration, error) {
	if raw == "" {
		return defaultTimeout, nil
	}
	timeout, err := time.ParseDuration(raw)
	if err != nil {
		return 0, fmt.Errorf("invalid timeout: %w", err)
	}
	if timeout < 0 {
		return 0, fmt.Errorf("invalid timeout: %s is negative", raw)
	}
	return timeout, nil
}

func (s *Sink) Notify(ctx context.Context, event *domain.Event) error {
	if event == nil {
		return nil
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	objects, err := s.partition(event, celentry.WithCapturedAt(time.Now()))
	if err != nil {
		s.logger.WarnContext(ctx, "Could not resolve S3 object key, rejecting event", slog.Any("error", err))
		return fmt.Errorf("%w: could not resolve S3 object key: %w", domain.ErrEventRejected, err)
	}
	// Check and encode every group before uploading any of them.
	if err = prepareObjects(objects); err != nil {
		return fmt.Errorf("%w: %w", domain.ErrEventRejected, err)
	}
	return s.uploadAll(ctx, objects)
}

// uploadAll uploads the objects concurrently. A temporary failure wins over a rejection, so the
// event is retried; the store rejects the same object again once the temporary failures are gone.
func (s *Sink) uploadAll(ctx context.Context, objects []object) error {
	var mu sync.Mutex
	var transient, rejected []error
	var group errgroup.Group
	group.SetLimit(maxConcurrentUploads)
	for _, object := range objects {
		group.Go(func() error {
			err := s.upload(ctx, object)
			if err == nil {
				return nil
			}
			mu.Lock()
			defer mu.Unlock()
			if objectRejected(err) {
				rejected = append(
					rejected,
					fmt.Errorf("%w: upload %s object: %w", domain.ErrEventRejected, object.signal, err),
				)
			} else {
				transient = append(transient, fmt.Errorf("upload %s object: %w", object.signal, err))
			}
			return nil
		})
	}
	_ = group.Wait()

	if len(transient) > 0 {
		if len(rejected) > 0 {
			s.logger.WarnContext(ctx, "S3 rejected objects; retrying the event because other uploads failed",
				slog.Any("rejected", errors.Join(rejected...)))
		}
		return errors.Join(transient...)
	}
	if len(rejected) > 0 {
		s.logger.WarnContext(ctx, "S3 rejected objects, rejecting event", slog.Any("error", errors.Join(rejected...)))
	}
	return errors.Join(rejected...)
}

func prepareObjects(objects []object) error {
	keys := make(map[string]domain.Signal, len(objects))
	for i := range objects {
		part := &objects[i]
		if err := checkObjectKey(part.key); err != nil {
			return fmt.Errorf("invalid %s object key: %w", part.signal, err)
		}
		if previous, found := keys[part.key]; found {
			return fmt.Errorf("%s and %s resolve to the same S3 key %q", previous, part.signal, part.key)
		}
		keys[part.key] = part.signal
		data, err := proto.Marshal(part.payload)
		if err != nil {
			return fmt.Errorf("marshal %s object: %w", part.signal, err)
		}
		part.data = data
	}
	return nil
}

// checkObjectKey also rejects keys that AWS accepts but other S3-compatible stores such as
// MinIO refuse: a leading slash, empty segments and "." or ".." segments.
func checkObjectKey(key string) error {
	if err := s3utils.CheckValidObjectName(key); err != nil {
		return err
	}
	for segment := range strings.SplitSeq(key, "/") {
		switch segment {
		case "":
			return fmt.Errorf("key %q has a leading slash or an empty path segment", key)
		case ".", "..":
			return fmt.Errorf("key %q has a %q path segment", key, segment)
		}
	}
	return nil
}

// objectRejected reports whether the store refused the object itself. Retrying the same key or
// payload fails again, so the sink rejects the event instead.
func objectRejected(err error) bool {
	response, ok := errors.AsType[minio.ErrorResponse](err)
	if !ok {
		return false
	}
	switch response.Code {
	case "InvalidArgument", "InvalidObjectName", "KeyTooLongError", "EntityTooLarge", "XMinioInvalidObjectName":
		return true
	default:
		return false
	}
}

func (s *Sink) partition(event *domain.Event, capturedAt celentry.Option) ([]object, error) {
	var objects []object
	if event.Logs != nil && s.Spec().ObjectKey.Logs != "" {
		key := celentry.LogKey(s.destinations.Logs, celentry.String, capturedAt)
		parts, err := domain.PartitionLogs(event.Logs, key)
		if err != nil {
			return nil, fmt.Errorf("logs: %w", err)
		}
		for _, part := range parts {
			objects = append(objects, object{
				key: s.objectName(part.Key), signal: domain.SignalLogs, payload: part.Data,
			})
		}
	}
	if event.Metrics != nil && s.Spec().ObjectKey.Metrics != "" {
		key := celentry.MetricKey(s.destinations.Metrics, celentry.String, capturedAt)
		parts, err := domain.PartitionMetrics(event.Metrics, key)
		if err != nil {
			return nil, fmt.Errorf("metrics: %w", err)
		}
		for _, part := range parts {
			objects = append(objects, object{
				key: s.objectName(part.Key), signal: domain.SignalMetrics, payload: part.Data,
			})
		}
	}
	if event.Traces != nil && s.Spec().ObjectKey.Traces != "" {
		key := celentry.SpanKey(s.destinations.Traces, celentry.String, capturedAt)
		parts, err := domain.PartitionSpans(event.Traces, key)
		if err != nil {
			return nil, fmt.Errorf("traces: %w", err)
		}
		for _, part := range parts {
			objects = append(objects, object{
				key: s.objectName(part.Key), signal: domain.SignalTraces, payload: part.Data,
			})
		}
	}
	return objects, nil
}

func (s *Sink) upload(ctx context.Context, object object) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	contentEncoding := ""
	if s.Spec().Compression == gzipEncoding {
		data, err := gzipBytes(object.data)
		if err != nil {
			return fmt.Errorf("compress S3 object: %w", err)
		}
		object.data = data
		contentEncoding = gzipEncoding
	}

	if s.timeout > 0 {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, s.timeout)
		defer cancel()
	}
	bucket := s.Spec().Bucket
	options := minio.PutObjectOptions{ContentType: protobufType, ContentEncoding: contentEncoding}
	if _, err := s.client.PutObject(
		ctx, bucket, object.key, bytes.NewReader(object.data), int64(len(object.data)), options,
	); err != nil {
		return fmt.Errorf("put s3://%s/%s: %w", bucket, object.key, err)
	}
	s.logger.DebugContext(ctx, "Uploaded OTLP object to S3",
		slog.String("bucket", bucket), slog.String("key", object.key),
		slog.String("signal", string(object.signal)), slog.Int("bytes", len(object.data)))
	return nil
}

func (s *Sink) objectName(prefix string) string {
	name := prefix
	if appendUUID := s.Spec().FilenameAppendUUID; appendUUID == nil || *appendUUID {
		name += uuid.NewV7().String()
	}
	if name != "" {
		name += "."
	}
	name += s.Spec().FilenameExtension
	if s.Spec().Compression == gzipEncoding {
		name += ".gz"
	}
	return name
}

func (s *Sink) Stop() error {
	s.closeClient()
	return nil
}
