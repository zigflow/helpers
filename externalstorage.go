/*
 * Copyright 2026 Zigflow authors <https://github.com/zigflow/helpers/graphs/contributors>
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package temporal

// This file contains the external storage helpers, which keep payloads too
// large to send to the Temporal server inline out of the workflow history by
// offloading them to object storage. Amazon S3 and Google Cloud Storage (GCS)
// are supported.
//
// The pieces fit together in one direction: a backend config (S3Config or
// GCSConfig) describes the bucket and how to reach it, the matching factory
// (ExternalConfigS3Factory or ExternalConfigGCSFactory) turns that into an
// ExternalConfigFactory which builds the s3driver or gcsdriver storage driver
// when it is called, and ExternalConfig pairs that factory with the settings
// that apply whatever the backend. Pass the ExternalConfig to
// WithExternalStorageFactory to attach it to a connection.
//
// For S3, Bucket and Region are the only fields most deployments set. The
// credential fields are optional: when AccessKeyID and SecretAccessKey are
// empty the AWS SDK resolves credentials through its default chain, so an
// application running under an instance or workload identity needs none of
// them, and SessionToken may only be set alongside both of the others.
// Endpoint and UsePathStyle are for S3-compatible storage rather than S3
// itself, and DriverName and MaxPayloadSize override the s3driver defaults.
//
// For GCS, Bucket is the only field most deployments set. Credentials are
// resolved through Application Default Credentials, so an application running
// under workload identity or with GOOGLE_APPLICATION_CREDENTIALS set needs
// nothing else. DriverName and MaxPayloadSize override the gcsdriver defaults.

import (
	"context"
	"fmt"
	"net/url"
	"time"

	"cloud.google.com/go/storage"
	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/config"
	"github.com/aws/aws-sdk-go-v2/credentials"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"go.temporal.io/sdk/contrib/aws/s3driver"
	"go.temporal.io/sdk/contrib/aws/s3driver/awssdkv2"
	"go.temporal.io/sdk/contrib/gcp/gcsdriver"
	"go.temporal.io/sdk/contrib/gcp/gcsdriver/gcssdk"
	"go.temporal.io/sdk/converter"
	"google.golang.org/api/option"
)

const externalStorageConnectionTimeout = 10 * time.Second

const (
	urlSchemeHTTP  = "http"
	urlSchemeHTTPS = "https"
)

type ExternalConfigFactory func() ([]converter.StorageDriver, error)

type ExternalConfig struct {
	Factory               ExternalConfigFactory
	PayloadSizeThreshold  int
	StorageDriverSelector converter.StorageDriverSelector
}

type S3Config struct {
	Bucket string
	Region string

	// These are all optional - ignored if empty
	DriverName      string
	MaxPayloadSize  int
	Endpoint        string
	AccessKeyID     string
	SecretAccessKey string
	SessionToken    string
	UsePathStyle    bool
}

func ExternalConfigS3Factory(ctx context.Context, cfg *S3Config) ExternalConfigFactory {
	return func() ([]converter.StorageDriver, error) {
		if cfg == nil {
			return nil, fmt.Errorf("s3factory: config missing as second argument")
		}
		if cfg.SessionToken != "" && (cfg.AccessKeyID == "" || cfg.SecretAccessKey == "") {
			return nil, fmt.Errorf("s3factory: SessionToken requires AccessKeyID and SecretAccessKey to also be set")
		}

		configOpts := []func(*config.LoadOptions) error{
			config.WithRegion(cfg.Region),
		}

		if cfg.AccessKeyID != "" && cfg.SecretAccessKey != "" {
			configOpts = append(configOpts, config.WithCredentialsProvider(
				credentials.NewStaticCredentialsProvider(
					cfg.AccessKeyID,
					cfg.SecretAccessKey,
					cfg.SessionToken, // fine to be empty
				),
			))
		}

		c, err := config.LoadDefaultConfig(ctx, configOpts...)
		if err != nil {
			return nil, err
		}

		client := s3.NewFromConfig(c, func(o *s3.Options) {
			if cfg.Endpoint != "" {
				o.BaseEndpoint = aws.String(cfg.Endpoint)
			}
			o.UsePathStyle = cfg.UsePathStyle
		})

		validationCtx, cancel := context.WithTimeout(ctx, externalStorageConnectionTimeout)
		defer cancel()

		if _, err := client.HeadBucket(validationCtx, &s3.HeadBucketInput{
			Bucket: aws.String(cfg.Bucket),
		}); err != nil {
			return nil, fmt.Errorf("validate external storage bucket %q: %w", cfg.Bucket, err)
		}

		opts := s3driver.Options{
			Client:         awssdkv2.NewClient(client),
			Bucket:         s3driver.StaticBucket(cfg.Bucket),
			MaxPayloadSize: cfg.MaxPayloadSize, // Defaults to 50MiB
		}
		if d := cfg.DriverName; d != "" {
			opts.DriverName = d // Defaults to "aws.s3driver"
		}

		driver, err := s3driver.NewDriver(opts)
		if err != nil {
			return nil, err
		}

		return []converter.StorageDriver{driver}, nil
	}
}

type GCSConfig struct {
	Bucket string

	// These are all optional - ignored if empty
	DriverName     string
	MaxPayloadSize int

	// Endpoint overrides the GCS base URL, for example http://localhost:4443.
	Endpoint string

	// CredentialsFile is the path to a service-account JSON file.
	// If empty, the SDK uses Application Default Credentials when authentication is enabled.
	CredentialsFile string

	// NoAuthentication disables authentication, for example when using a local emulator.
	NoAuthentication bool
}

func ExternalConfigGCSFactory(ctx context.Context, cfg *GCSConfig) ExternalConfigFactory {
	return func() ([]converter.StorageDriver, error) {
		if cfg == nil {
			return nil, fmt.Errorf("gcsfactory: config missing as second argument")
		}
		if cfg.Bucket == "" {
			return nil, fmt.Errorf("gcsfactory: Bucket is required")
		}

		clientOpts := []option.ClientOption{storage.WithJSONReads()}
		if cfg.Endpoint != "" {
			endpoint, err := gcsEndpoint(cfg.Endpoint, cfg.NoAuthentication)
			if err != nil {
				return nil, fmt.Errorf("gcsfactory: invalid Endpoint: %w", err)
			}
			clientOpts = append(clientOpts, option.WithEndpoint(endpoint))
		}

		if c := cfg.CredentialsFile; c != "" {
			clientOpts = append(clientOpts, option.WithAuthCredentialsFile(option.ServiceAccount, c))
		}

		if cfg.NoAuthentication {
			clientOpts = append(clientOpts, option.WithoutAuthentication())
		}

		gcsClient, err := storage.NewClient(ctx, clientOpts...)
		if err != nil {
			return nil, fmt.Errorf("create GCS client: %w", err)
		}

		validationCtx, cancel := context.WithTimeout(ctx, externalStorageConnectionTimeout)
		defer cancel()

		if _, err := gcsClient.Bucket(cfg.Bucket).Attrs(validationCtx); err != nil {
			_ = gcsClient.Close()
			return nil, fmt.Errorf("validate external storage bucket %q: %w", cfg.Bucket, err)
		}

		driver, err := gcsdriver.NewDriver(gcsdriver.Options{
			Client:         gcssdk.NewClient(gcsClient),
			Bucket:         gcsdriver.StaticBucket(cfg.Bucket),
			DriverName:     cfg.DriverName, // Defaults to "gcp.gcsdriver"
			MaxPayloadSize: cfg.MaxPayloadSize,
		})
		if err != nil {
			_ = gcsClient.Close()
			return nil, fmt.Errorf("create GCS storage driver: %w", err)
		}

		return []converter.StorageDriver{driver}, nil
	}
}

func gcsEndpoint(endpoint string, noAuthentication bool) (string, error) {
	u, err := url.Parse(endpoint)
	if err != nil {
		return "", err
	}
	if (u.Scheme != urlSchemeHTTP && u.Scheme != urlSchemeHTTPS) || u.Hostname() == "" {
		return "", fmt.Errorf("expected an absolute HTTP or HTTPS URL")
	}
	if u.Scheme == urlSchemeHTTP && !noAuthentication {
		return "", fmt.Errorf("HTTP endpoints require NoAuthentication")
	}
	if (u.Path != "" && u.Path != "/") || u.User != nil ||
		u.ForceQuery || u.RawQuery != "" || u.Fragment != "" {
		return "", fmt.Errorf("expected a base URL without a path, credentials, query or fragment")
	}

	u.Path = "/storage/v1/"
	return u.String(), nil
}
