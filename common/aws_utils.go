package common

import (
	"context"
	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/config"
	"github.com/aws/aws-sdk-go-v2/credentials"
	"log"
	"os"
)

type AwsOverrides struct {
	region       string
	baseEndpoint *string
	credentials  aws.CredentialsProvider
}

func InitOverrides() AwsOverrides {
	return AwsOverrides{
		region:       envOrDefault("AWS_REGION", "us-east-1"),
		baseEndpoint: envOrNil("AWS_BASE_ENDPOINT"),
		credentials:  createStaticCredentials(),
	}
}

func createStaticCredentials() aws.CredentialsProvider {
	accessKeyID, hasID := os.LookupEnv("AWS_ACCESS_KEY_ID")
	secretAccessKey, hasSecret := os.LookupEnv("AWS_SECRET_ACCESS_KEY")
	if hasID && hasSecret {
		return credentials.StaticCredentialsProvider{
			Value: aws.Credentials{
				AccessKeyID:     accessKeyID,
				SecretAccessKey: secretAccessKey,
			},
		}
	} else {
		return nil
	}
}

func InitConfig(ctx context.Context, overrides *AwsOverrides) aws.Config {
	cfg, err := config.LoadDefaultConfig(ctx, func(options *config.LoadOptions) error {
		options.Region = overrides.region
		if overrides.baseEndpoint != nil {
			options.BaseEndpoint = *overrides.baseEndpoint
		}
		if overrides.credentials != nil {
			options.Credentials = overrides.credentials
		}
		return nil
	})

	if err != nil {
		log.Panicln(err)
	}

	return cfg
}

func envOrDefault(key, defaultValue string) string {
	value, ok := os.LookupEnv(key)
	if !ok {
		return defaultValue
	}

	return value
}

func envOrNil(key string) *string {
	value, ok := os.LookupEnv(key)
	if !ok {
		return nil
	}

	return &value
}
