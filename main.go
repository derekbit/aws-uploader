package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"log"
	"net/http"
	"os"
	"path/filepath"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/aws/retry"
	"github.com/aws/aws-sdk-go-v2/config"
	"github.com/aws/aws-sdk-go-v2/credentials"
	"github.com/aws/aws-sdk-go-v2/feature/s3/manager"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/smithy-go"
	smithyhttp "github.com/aws/smithy-go/transport/http"
)

const (
	virtualHostedStyleEnv = "VIRTUAL_HOSTED_STYLE"
	awsEndpointsEnv       = "AWS_ENDPOINTS"

	awsRetryMaxAttempts     = 5
	awsRetryMaximumAttempts = 10
	awsRetryMaximumBackoff  = 300 * time.Second
)

type service struct {
	Region       string
	Bucket       string
	EndpointURL  string
	UsePathStyle bool
	HTTPClient   *http.Client
	Profile      string
	AccessKey    string
	SecretKey    string
	SessionTok   string
}

func main() {
	var (
		bucket      = flag.String("bucket", "", "S3 bucket name (required)")
		key         = flag.String("key", "", "S3 object key (optional; defaults to file base name)")
		filePath    = flag.String("file", "", "Local file path to upload (required)")
		region      = flag.String("region", "", "AWS region (required if not set in env/config)")
		contentType = flag.String("content-type", "", "Optional content type")
		singlePart  = flag.Bool("single-part", false, "Upload with single PutObject request (max 5 GiB)")
		endpointURL = flag.String("endpoint-url", "", "Optional custom S3 endpoint URL (e.g. http://localhost:4566)")
		pathStyle   = flag.Bool("force-path-style", false, "Use path-style S3 addressing (recommended for custom endpoints)")
		profile     = flag.String("profile", "", "Optional AWS shared config profile")
		accessKey   = flag.String("access-key-id", "", "Optional AWS access key id")
		secretKey   = flag.String("secret-access-key", "", "Optional AWS secret access key")
		sessionTok  = flag.String("session-token", "", "Optional AWS session token")
	)

	flag.Usage = func() {
		name := filepath.Base(os.Args[0])
		fmt.Fprintf(flag.CommandLine.Output(), "Usage: %s -bucket <bucket> -key <key> -file <path> [options]\n\n", name)
		flag.PrintDefaults()
	}
	flag.Parse()

	if *bucket == "" || *filePath == "" {
		flag.Usage()
		os.Exit(2)
	}
	if *key == "" {
		*key = filepath.Base(*filePath)
	}

	file, err := os.Open(*filePath)
	if err != nil {
		log.Fatalf("open file: %v", err)
	}
	defer file.Close()

	ctx := context.Background()
	svc := &service{
		Region:       *region,
		Bucket:       *bucket,
		EndpointURL:  *endpointURL,
		UsePathStyle: *pathStyle,
		HTTPClient:   http.DefaultClient,
		Profile:      *profile,
		AccessKey:    *accessKey,
		SecretKey:    *secretKey,
		SessionTok:   *sessionTok,
	}
	if *singlePart {
		if err := svc.PutObjectSinglePart(ctx, *key, file, *contentType); err != nil {
			log.Fatalf("%v", err)
		}
	} else {
		if err := svc.PutObject(ctx, *key, file, *contentType); err != nil {
			log.Fatalf("%v", err)
		}
	}
	fmt.Printf("Uploaded %q to s3://%s/%s\n", *filePath, *bucket, *key)
}

func (s *service) newInstance(ctx context.Context, retryBackoff bool) (*s3.Client, error) {
	cfgOpts := []func(*config.LoadOptions) error{
		config.WithRetryMaxAttempts(awsRetryMaxAttempts),
		config.WithRequestChecksumCalculation(aws.RequestChecksumCalculationWhenRequired),
		config.WithResponseChecksumValidation(aws.ResponseChecksumValidationWhenRequired),
	}
	if s.Region != "" {
		cfgOpts = append(cfgOpts, config.WithRegion(s.Region))
	}
	if s.Profile != "" {
		cfgOpts = append(cfgOpts, config.WithSharedConfigProfile(s.Profile))
	}
	if s.AccessKey != "" && s.SecretKey != "" {
		provider := credentials.NewStaticCredentialsProvider(s.AccessKey, s.SecretKey, s.SessionTok)
		cfgOpts = append(cfgOpts, config.WithCredentialsProvider(provider))
	}

	cfg, err := config.LoadDefaultConfig(ctx, cfgOpts...)
	if err != nil {
		return nil, err
	}

	endpoint := s.EndpointURL
	if endpoint == "" {
		endpoint = os.Getenv(awsEndpointsEnv)
	}
	usePathStyle := s.UsePathStyle
	if !s.UsePathStyle {
		v := os.Getenv(virtualHostedStyleEnv)
		if v == "false" {
			usePathStyle = true
		}
		if v == "true" {
			usePathStyle = false
		}
	}
	if endpoint != "" {
		cfg.BaseEndpoint = aws.String(endpoint)
	}
	if s.HTTPClient != nil {
		cfg.HTTPClient = s.HTTPClient
	}

	return s3.NewFromConfig(cfg, func(o *s3.Options) {
		o.UsePathStyle = usePathStyle
		if retryBackoff {
			o.Retryer = retry.NewStandard(func(so *retry.StandardOptions) {
				so.MaxAttempts = awsRetryMaximumAttempts
				so.MaxBackoff = awsRetryMaximumBackoff
			})
		}
	}), nil
}

func (s *service) PutObject(ctx context.Context, key string, reader io.ReadSeeker, contentType string) error {
	svc, err := s.newInstance(ctx, true)
	if err != nil {
		return err
	}
	uploader := manager.NewUploader(svc)

	if _, err := reader.Seek(0, io.SeekStart); err != nil {
		return fmt.Errorf("failed to seek reader to start: %v", err)
	}

	params := &s3.PutObjectInput{
		Bucket: aws.String(s.Bucket),
		Key:    aws.String(key),
		Body:   reader,
	}
	if contentType != "" {
		params.ContentType = aws.String(contentType)
	}
	if _, err := uploader.Upload(ctx, params); err != nil {
		return fmt.Errorf("failed to put object: %v error: %v", key, parseAwsError(err))
	}
	return nil
}

func (s *service) PutObjectSinglePart(ctx context.Context, key string, reader io.ReadSeeker, contentType string) error {
	const singlePartMaxSize = int64(5 * 1024 * 1024 * 1024)

	svc, err := s.newInstance(ctx, true)
	if err != nil {
		return err
	}
	size, err := readerSize(reader)
	if err != nil {
		return err
	}
	if size > singlePartMaxSize {
		return fmt.Errorf("single-part upload supports up to 5 GiB, file is %d bytes", size)
	}
	if _, err := reader.Seek(0, io.SeekStart); err != nil {
		return fmt.Errorf("failed to seek reader to start: %v", err)
	}

	params := &s3.PutObjectInput{
		Bucket: aws.String(s.Bucket),
		Key:    aws.String(key),
		Body:   reader,
	}
	if contentType != "" {
		params.ContentType = aws.String(contentType)
	}
	if _, err := svc.PutObject(ctx, params); err != nil {
		return fmt.Errorf("failed to put object (single-part): %v error: %v", key, parseAwsError(err))
	}
	return nil
}

func readerSize(r io.ReadSeeker) (int64, error) {
	cur, err := r.Seek(0, io.SeekCurrent)
	if err != nil {
		return 0, fmt.Errorf("failed to get current reader position: %v", err)
	}
	end, err := r.Seek(0, io.SeekEnd)
	if err != nil {
		return 0, fmt.Errorf("failed to seek reader to end: %v", err)
	}
	if _, err := r.Seek(cur, io.SeekStart); err != nil {
		return 0, fmt.Errorf("failed to restore reader position: %v", err)
	}
	return end, nil
}

func parseAwsError(err error) error {
	var ae smithy.APIError
	if errors.As(err, &ae) {
		return fmt.Errorf("AWS Error: %s %s", ae.ErrorCode(), ae.ErrorMessage())
	}
	var re *smithyhttp.ResponseError
	if errors.As(err, &re) {
		return fmt.Errorf("AWS HTTP Error: %d %v", re.HTTPStatusCode(), re.Err)
	}
	var oe *smithy.OperationError
	if errors.As(err, &oe) {
		return fmt.Errorf("AWS Operation Error %s %v", oe.Operation(), oe.Err)
	}
	return err
}
