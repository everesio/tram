// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at https://mozilla.org/MPL/2.0/.
// SPDX-License-Identifier: MPL-2.0

package s3

// Spec configures an S3-compatible object storage sink using the MinIO client.
type Spec struct {
	// HTTP or HTTPS object storage endpoint, including its scheme.
	Endpoint string `json:"endpoint" validate:"required,url"`
	// Existing destination bucket.
	Bucket string `json:"bucket" validate:"required"`
	// S3 region when the endpoint requires one.
	Region string `json:"region,omitempty"`
	// Use path-style addressing (/bucket/key).
	ForcePathStyle bool `json:"force_path_style,omitempty" default:"false"`

	// Static credentials. By default the sink reads AWS environment credentials.
	Credentials *CredentialsSpec `json:"credentials,omitempty"`

	// CEL key prefix expression for each signal to upload.
	ObjectKey *ObjectKeySpec `json:"object_key" validate:"required"`

	// Extension appended to generated object names.
	FilenameExtension string `json:"filename_extension,omitempty" default:"pb"`
	// Append a UUIDv7 before the extension so every upload gets its own key and keys with the same prefix sort
	// by creation time. Without it, a later upload to the same key overwrites the object.
	FilenameAppendUUID *bool `json:"filename_append_uuid,omitempty" default:"true"`
	// Timeout for each object upload as a Go duration. Use 0s for no timeout.
	Timeout string `json:"timeout,omitempty" default:"5s"`
	// Payload compression, either none or gzip.
	Compression string `json:"compression,omitempty" validate:"omitempty,oneof=none gzip" default:"none"`
}

type CredentialsSpec struct {
	// Access key for static credentials.
	AccessKeyID string `json:"access_key_id" validate:"required"`
	// Secret key for static credentials.
	SecretAccessKey string `json:"secret_access_key" validate:"required"`
	// Session token for temporary static credentials.
	SessionToken string `json:"session_token,omitempty"`
}

// ObjectKeySpec holds a CEL expression per signal; signals without an expression
// are not uploaded.
type ObjectKeySpec struct {
	// CEL expression returning the key prefix of a log record.
	Logs string `json:"logs,omitempty" validate:"required_without_all=Metrics Traces"`
	// CEL expression returning the key prefix of a metric data point.
	Metrics string `json:"metrics,omitempty" validate:"required_without_all=Logs Traces"`
	// CEL expression returning the key prefix of a span.
	Traces string `json:"traces,omitempty" validate:"required_without_all=Logs Metrics"`
}
